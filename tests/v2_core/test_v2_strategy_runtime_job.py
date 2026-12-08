"""Pure boundary tests: never create a socket, live DB or exchange request.

SQL-shape assertions below are not PostgreSQL query/lock acceptance. The real
typed gate and request wrappers are constructed without calling external I/O.
"""

import json
import pickle
import threading
from contextlib import contextmanager
from dataclasses import FrozenInstanceError, asdict, replace
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest

from services import v2_managed_testnet as managed
from services import v2_strategy_market_reader as market
from services import v2_strategy_runtime_job as module
from services import v2_strategy_signal_maintenance as maintenance
from services.v2_management_runtime import ManagementBinding
from services.v2_strategy_entry_job import EntryJobSpec
from v2_core.account_risk import AccountScope
from v2_core.errors import SubmissionNotSent
from v2_core.strategy_plan import PLAN_SCHEMA


def configuration(enabled=False):
    binding = ManagementBinding(
        AccountScope("BINANCE", "runtime-job-qa", "SANDBOX", "FUTURES"),
        str(uuid4()),
        str(uuid4()),
        2,
        7,
        str(uuid4()),
    )
    entry = EntryJobSpec(
        binding,
        "causal-trend-v1",
        (module.SPEC,),
        (module.SPEC.entry_handler,),
        (module.SPEC.exit_handler,),
        (PLAN_SCHEMA,),
    )
    return module.StrategyJobConfig(entry, entries_enabled=enabled)


def test_release_source_dropin_is_work_capacity_not_trading_permission(monkeypatch):
    folder = Path(__file__).resolve().parents[2] / "deploy/v2-testnet"
    assert (
        "EnvironmentFile=/etc/trade-engine-v2/typed-source-capacity.env"
        in (folder / "typed-source-capacity-20261203.conf").read_text().splitlines()
    )
    values = {}
    for line in (
        (folder / "typed-source-capacity-20261203.env").read_text().splitlines()
    ):
        if line.startswith("V2_"):
            key, value = line.split("=", 1)
            values[key] = value
    assert set(values) == {
        "V2_TYPED_QUANT_BATCH_LIMIT",
        "V2_TYPED_QUANT_BATCH_BUDGET_MS",
        "V2_TYPED_QUANT_RETRY_EVERY",
        "V2_TYPED_DISPATCH_BUSY_BUDGET_MS",
        "V2_TYPED_DISPATCH_BUSY_RETRY_MS",
        "V2_TYPED_TV_BATCH_LIMIT",
        "V2_TYPED_TV_BATCH_BUDGET_MS",
        "V2_TYPED_S3_BATCH_LIMIT",
        "V2_TYPED_S3_BATCH_BUDGET_MS",
        "V2_TYPED_ACCOUNT_READ_WORKERS",
        "V2_TYPED_S3_HISTORY_RECOVERY_EVERY",
        "V2_ENTRY_IDLE_MS",
    }
    binding = configuration().entry.binding
    monkeypatch.setattr(managed, "scope_for", lambda *_: binding.scope)
    ports = module.typed_entry_ports_for(
        binding.tenant_id,
        {
            "target_registry": binding.registry_id,
            "binding_version": binding.binding_version,
            "epoch": binding.epoch,
            "worker_token": binding.worker_token,
        },
        values,
    )
    assert ports.job_args[0].entries_enabled is False
    assert ports.job_args[0].source_batches == (
        ("quant", 100, 6000),
        ("tv_bridge", 16, 4000),
        ("s3", 400, 25000),
    )
    assert values["V2_ENTRY_IDLE_MS"] == "100"
    assert ports.job_args[0].quant_retry_every == 3
    assert ports.job_args[0].s3_history_recovery_every == 10
    assert ports.job_args[0].dispatch_busy_budget_ms == 4000
    assert ports.job_args[0].dispatch_busy_retry_ms == 100
    assert ports.job_args[0].selected_leverage == 2
    assert ports.job_args[0].account_read_workers == 2


class Rows:
    def __init__(self, rows=()):
        self.rows = list(rows)

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


class Database:
    def __init__(self):
        self.events, self.statements, self.orders = [], [], []
        self.cursor = None
        self.cursor_failure = None
        self.active = False

    @contextmanager
    def connect(self):
        assert self.active is False, "no nested business transactions"
        self.active = True
        self.events.append("BEGIN")
        previous = self.cursor
        try:
            yield self
        except BaseException:
            self.cursor = previous
            self.events.append("ROLLBACK")
            raise
        else:
            self.events.append("COMMIT")
        finally:
            self.active = False

    def execute(self, sql, params=()):
        self.statements.append((sql, params))
        if "SELECT order_id FROM v2_strategy_dispatch_cursors" in sql:
            return Rows(() if self.cursor is None else ((self.cursor,),))
        if sql.startswith("SELECT o.order_id::text FROM v2_orders"):
            after, limit = params[-2:]
            values = sorted(self.orders, key=lambda value: (value <= after, value))
            return Rows((value,) for value in values[:limit])
        if sql.startswith("INSERT INTO v2_strategy_dispatch_cursors"):
            if self.cursor_failure:
                raise self.cursor_failure
            self.cursor = params[1]
            self.events.append(("CHECKPOINT", self.cursor))
        return Rows()


class Guard:
    def __init__(self, binding, db):
        self._args, self.db = binding.guard_args, db
        self.failure = self.preflight_failure = None

    def preflight(self, *, scope):
        self.db.events.append("PREFLIGHT")
        if self.preflight_failure:
            raise self.preflight_failure

    def require_transaction(self, conn, *, scope, operation):
        assert conn is self.db and self.db.active
        assert scope.environment == "SANDBOX"
        self.db.events.append(("FENCE", operation))
        if self.failure:
            raise self.failure

    @contextmanager
    def __call__(self, *, operation="OPEN"):
        self.db.events.append(("SIGNED_FENCE", operation))
        if self.failure:
            raise self.failure
        yield


def forbidden(*_, **__):
    pytest.fail("pure test attempted an unauthorized external dependency")


@pytest.mark.parametrize(
    "configured,expected", [(60000, 60000), (90000, 90000), (180000, 90000)]
)
def test_real_producer_market_age_uses_existing_policy_with_reference_hard_ceiling(
    monkeypatch, configured, expected
):
    from services import v2_strategy_account_facts as account_module
    from services import v2_strategy_candidate_producer as producer_module

    config = configuration(True)
    db = Database()
    guard = Guard(config.entry.binding, db)
    monkeypatch.setattr(
        module.MarketPolicy,
        "read",
        lambda *_args: module.MarketPolicy(context_max_age_ms=configured),
    )
    monkeypatch.setattr(
        account_module, "SandboxStrategyAccountFacts", lambda *_a, **_kw: object()
    )
    monkeypatch.setattr(
        producer_module, "CandidateProducer", lambda *_a, **kwargs: kwargs
    )
    captured, _ = module._real_producer(
        forbidden,
        config=config,
        source="quant",
        stop=threading.Event(),
        guard=guard,
        reader=object(),
        private={"api_key": "qa", "api_secret": "qa"},
    )
    assert captured["market_max_age_ms"] == expected


def test_history_diagnostic_exposes_stage_not_sensitive_payload(capsys):
    module._history_diagnostic(
        {
            "history_error": "QueryCanceled",
            "history_diagnostics": {
                "phase": "DISCOVERY_WRITE",
                "scanned": 100,
                "elapsed_ms": 501,
                "sql": "sensitive-value",
            },
            "pending": [{"signal_id": "sensitive-value"}],
        },
        "quant",
    )
    output = capsys.readouterr().out
    assert "sensitive-value" not in output
    report = json.loads(output)
    assert report["phase"] == "DISCOVERY_WRITE"
    assert report["error_code"] == "QueryCanceled"
    assert report["scanned"] == 100


@pytest.mark.parametrize("error", ["secret=private-value", "PRIVATE_TOKEN_ABC123"])
def test_history_diagnostic_ignores_success_and_sanitizes_unknowns(capsys, error):
    module._history_diagnostic({"history_error": None}, "quant")
    assert capsys.readouterr().out == ""
    module._history_diagnostic(
        {
            "history_error": error,
            "history_diagnostics": {
                "phase": "private-value",
                "scanned": "private-value",
            },
        },
        "private-value",
    )
    output = capsys.readouterr().out
    assert "private-value" not in output
    assert error not in output
    assert json.loads(output)["error_code"] == "HISTORY_UNAVAILABLE"


def test_history_diagnostic_failure_cannot_interrupt_work(monkeypatch):
    def fail(*args, **kwargs):
        raise OSError("unavailable journal")

    monkeypatch.setattr("builtins.print", fail)
    module._history_diagnostic({"history_error": "QueryCanceled"}, "quant")


class Public:
    environment = "SANDBOX"
    __call__ = forbidden


@pytest.fixture
def job_case(monkeypatch):
    config = configuration(True)
    db = Database()
    stop = threading.Event()
    guard = Guard(config.entry.binding, db)
    client = SimpleNamespace(close=lambda: db.events.append("CLIENT_CLOSE"))
    value = SimpleNamespace(
        config=config,
        db=db,
        stop=stop,
        guard=guard,
        client=client,
        entry_result={"status": "COMPLETED"},
        dispatch_results={},
        producer=object(),
        reader=object(),
        public=Public(),
        runtime=object(),
        configuration_preflight=module._configuration_preflight,
    )

    def private_for(tenant, target, scope):
        assert ("FENCE", "OPEN") in db.events
        assert db.active is False
        assert tenant == config.entry.binding.tenant_id
        assert target == {
            "target_registry": config.entry.binding.registry_id,
            "binding_version": config.entry.binding.binding_version,
            "epoch": config.entry.binding.epoch,
            "worker_token": config.entry.binding.worker_token,
        }
        assert scope == config.entry.binding.scope
        db.events.append("PRIVATE")
        return {"api_key": "not-a-real-key", "api_secret": "not-a-real-secret"}

    def producer(connect, **kwargs):
        assert not db.active
        assert kwargs["reader"] is value.reader
        assert kwargs["guard"] is guard
        assert kwargs["stop"] is stop
        db.events.append("PRODUCER")
        return value.producer, value.public

    def work(connect, **kwargs):
        assert kwargs["deployment_window"] is True
        assert kwargs["candidate_producer"] is value.producer
        assert kwargs["store_factory"] is maintenance.MaintainedEntryStore
        assert kwargs["binding"] == config.entry.binding
        db.events.append("WORK")
        return value.entry_result

    def dispatch_runtime(connect, **kwargs):
        assert not db.active
        assert kwargs["public"] is value.public
        assert kwargs["reader"] is value.reader
        assert kwargs["stop"] is stop
        db.events.append("DISPATCH_FACTORY")
        return value.runtime

    def dispatch(connect, **kwargs):
        assert kwargs["runtime"] is value.runtime
        assert kwargs["config"] == value.config
        assert kwargs["limit"] == 1
        db.events.append("DISPATCH")
        return value.dispatch_results

    monkeypatch.setattr(managed, "database", lambda: db.connect)
    monkeypatch.setattr(managed, "private_for", private_for)
    monkeypatch.setattr(
        module, "create_execution_guard", lambda *_args, **_kwargs: guard
    )
    monkeypatch.setattr(
        maintenance,
        "run_signal_maintenance",
        lambda *_args, **_kwargs: (
            db.events.append("MAINTENANCE") or {"status": "COMPLETED"}
        ),
    )
    monkeypatch.setattr(
        maintenance, "SignalMaintenance", lambda *_args, **_kwargs: object()
    )
    monkeypatch.setattr(
        module, "scan_catalog_cycle", lambda *_args, **_kwargs: db.events.append("SCAN")
    )
    monkeypatch.setattr(
        module.MarketPolicy, "read", lambda *_a, **_kw: module.MarketPolicy()
    )
    monkeypatch.setattr(module, "_market_client", lambda: client)
    monkeypatch.setattr(
        module, "_configuration_preflight", lambda *_: db.events.append("CONFIGURATION")
    )
    monkeypatch.setattr(
        market, "ClosedMarketReader", lambda *_args, **_kwargs: value.reader
    )
    monkeypatch.setattr(module, "_real_producer", producer)
    monkeypatch.setattr(module, "run_entry_work", work)
    monkeypatch.setattr(module, "_dispatch_runtime", dispatch_runtime)
    monkeypatch.setattr(module, "dispatch_prepared", dispatch)
    return value


@pytest.mark.parametrize("source", ["quant", "tv_bridge", "s3"])
@pytest.mark.parametrize("configured", [False, True])
def test_disabled_job_never_reads_keys_or_market_client(
    job_case, monkeypatch, source, configured
):
    value = job_case
    value.config = replace(
        value.config, source_batches=SOURCE_BATCHES if configured else ()
    )
    monkeypatch.setattr(managed, "private_for", forbidden)
    monkeypatch.setattr(module, "_market_client", forbidden)
    monkeypatch.setattr(module, "_real_producer", forbidden)
    monkeypatch.setattr(module, "run_entry_work", forbidden)
    monkeypatch.setattr(module, "_dispatch_runtime", forbidden)
    monkeypatch.setattr(module, "dispatch_prepared", forbidden)
    monkeypatch.setattr(module, "_configuration_preflight", forbidden)
    assert (
        module.typed_runtime_job(
            value.stop, replace(value.config, entries_enabled=False), source
        )
        == "COMPLETED"
    )
    assert value.db.events == ["PREFLIGHT", "MAINTENANCE"] + (
        ["SCAN"] if source == "quant" else []
    )


@pytest.mark.parametrize("configured", [False, True])
def test_pre_stopped_job_does_not_open_database(job_case, monkeypatch, configured):
    job_case.config = replace(
        job_case.config, source_batches=SOURCE_BATCHES if configured else ()
    )
    job_case.stop.set()
    monkeypatch.setattr(managed, "database", forbidden)
    assert (
        module.typed_runtime_job(job_case.stop, job_case.config, "quant") == "STOPPED"
    )
    assert job_case.db.events == []


@pytest.mark.parametrize("source", ["s2", "unknown", "", None, True, [], {}])
def test_unknown_source_rejected_before_resources(job_case, monkeypatch, source):
    monkeypatch.setattr(managed, "database", forbidden)
    with pytest.raises(ValueError, match="TYPED_STRATEGY_JOB_REQUIRED"):
        module.typed_runtime_job(job_case.stop, job_case.config, source)


def test_enabled_job_order_and_cleanup_are_explicit(job_case):
    value = job_case
    assert module.typed_runtime_job(value.stop, value.config, "quant") == "COMPLETED"
    assert value.db.events == [
        "PREFLIGHT",
        "MAINTENANCE",
        "SCAN",
        "BEGIN",
        ("FENCE", "OPEN"),
        "COMMIT",
        "CONFIGURATION",
        "PRIVATE",
        "PRODUCER",
        "DISPATCH_FACTORY",
        "DISPATCH",
        "WORK",
        "CLIENT_CLOSE",
    ]
    assert any("statement_timeout='3s'" in sql for sql, _ in value.db.statements)
    assert any(
        "idle_in_transaction_session_timeout='5s'" in sql
        for sql, _ in value.db.statements
    )


def test_previous_source_busy_order_retries_before_next_six_second_batch(
    job_case, monkeypatch
):
    """Reproduce 4s lock retries followed by a different source's 6s work."""
    value = job_case
    value.config = replace(value.config, dispatch_busy_budget_ms=4000)
    signal = str(uuid4())
    clock = SimpleNamespace(now_ms=0, prepared=False, deadline_ms=8000)
    events = []

    def work(*_args, **kwargs):
        events.append((kwargs["source"], "WORK", clock.now_ms))
        if kwargs["source"] == "s3":
            clock.prepared = True
            return {"status": "COMPLETED", "signals": {signal: "PREPARED"}}
        assert not clock.prepared, "retry must precede the unrelated source batch"
        clock.now_ms += 6000
        return {"status": "COMPLETED"}

    def dispatch(*_args, **kwargs):
        assert kwargs["limit"] == 1
        assert kwargs["config"].dispatch_busy_budget_ms == 4000
        if not clock.prepared:
            return {}
        if kwargs.get("preferred_signals"):
            assert kwargs["preferred_signals"] == (signal,)
            clock.now_ms += 4000
            events.append(("original-order", "BUSY", clock.now_ms))
            return {"original-order": "DEFERRED_ACCOUNT_PROTOCOL_BUSY"}
        assert clock.now_ms < clock.deadline_ms
        events.append(("original-order", "ACKNOWLEDGED", clock.now_ms))
        clock.prepared = False
        return {"original-order": "ACKNOWLEDGED"}

    monkeypatch.setattr(module, "run_entry_work", work)
    monkeypatch.setattr(module, "dispatch_prepared", dispatch)
    assert module.typed_runtime_job(value.stop, value.config, "s3") == "BLOCKED"
    assert module.typed_runtime_job(value.stop, value.config, "quant") == "COMPLETED"
    assert events == [
        ("s3", "WORK", 0),
        ("original-order", "BUSY", 4000),
        ("original-order", "ACKNOWLEDGED", 4000),
        ("quant", "WORK", 4000),
    ]
    assert clock.now_ms == 10000 and clock.deadline_ms == 8000


@pytest.mark.parametrize("recovery", ["DENIED", "DEFERRED_ACCOUNT_PROTOCOL_BUSY"])
@pytest.mark.parametrize("prepares", [False, True])
def test_one_old_preparation_cannot_drain_backlog_or_skip_source(
    job_case, monkeypatch, recovery, prepares
):
    value = job_case
    signal = str(uuid4())
    events = []

    def dispatch(*_args, **kwargs):
        assert kwargs["limit"] == 1
        hints = kwargs.get("preferred_signals", ())
        events.append(("DISPATCH", hints))
        return {"new": "ACKNOWLEDGED"} if hints else {"old": recovery}

    def work(*_args, **_kwargs):
        events.append(("WORK", ()))
        return {
            "status": "COMPLETED",
            "signals": {signal: "PREPARED"} if prepares else {},
        }

    monkeypatch.setattr(module, "run_entry_work", work)
    monkeypatch.setattr(module, "dispatch_prepared", dispatch)
    assert module.typed_runtime_job(value.stop, value.config, "quant") == "BLOCKED"
    assert events == [("DISPATCH", ()), ("WORK", ())] + (
        [("DISPATCH", (signal,))] if prepares else []
    )


def test_stop_during_prepared_recovery_skips_source(job_case, monkeypatch):
    def dispatch(*_args, **_kwargs):
        job_case.stop.set()
        return {}

    monkeypatch.setattr(module, "dispatch_prepared", dispatch)
    monkeypatch.setattr(module, "run_entry_work", forbidden)
    assert (
        module.typed_runtime_job(job_case.stop, job_case.config, "quant") == "STOPPED"
    )
    assert job_case.db.events[-1] == "CLIENT_CLOSE"


@pytest.mark.parametrize("ending", ["completed", "disabled", "failed"])
def test_finite_job_owns_optional_connection_context(job_case, monkeypatch, ending):
    value = job_case

    def factory():
        pytest.fail("finite job must use its owned connection factory")

    @contextmanager
    def context():
        value.db.events.append("JOB_CONNECTIONS_OPEN")
        try:
            yield value.db.connect
        finally:
            value.db.events.append("JOB_CONNECTIONS_CLOSE")

    factory.job_context = context
    monkeypatch.setattr(managed, "database", lambda: factory)
    if ending == "failed":
        value.guard.preflight_failure = RuntimeError("QA_FENCE_FAILED")
        with pytest.raises(RuntimeError, match="QA_FENCE_FAILED"):
            module.typed_runtime_job(value.stop, value.config, "s3")
    else:
        value.config = replace(value.config, entries_enabled=ending != "disabled")
        assert module.typed_runtime_job(value.stop, value.config, "s3") == "COMPLETED"
    assert value.db.events[0] == "JOB_CONNECTIONS_OPEN"
    assert value.db.events[-1] == "JOB_CONNECTIONS_CLOSE"
    if ending == "completed":
        assert value.db.events[-2] == "CLIENT_CLOSE"


@pytest.mark.parametrize("source", ["quant", "s3", "tv_bridge"])
@pytest.mark.parametrize("valid", [True, False])
def test_actual_release_preflight_precedes_keys_and_market(
    job_case, monkeypatch, capsys, source, valid
):
    from tests.v2_core.test_v2_strategy_deployment_execution import binding
    from v2_core import strategy_deployment

    value = job_case
    path = (
        Path(__file__).resolve().parents[2] / "deploy/v2-testnet/causal-trend-v1.json"
    )
    raw_config = json.loads(path.read_text())
    if not valid:
        raw_config["sizing"]["policy"]["pool_fraction"] = "0.70"
    published = binding(config=raw_config)

    class Deployments:
        def __init__(self, connect, registry):
            assert callable(connect)
            assert registry is not None

        def read(self, scope, producer):
            assert scope == value.config.entry.binding.scope
            assert producer == value.config.entry.producer
            assert value.db.events[-1] == "COMMIT"
            value.db.events.append("CONFIGURATION")
            return published

    monkeypatch.setattr(strategy_deployment, "StrategyDeployments", Deployments)
    monkeypatch.setattr(
        module, "_configuration_preflight", value.configuration_preflight
    )
    if valid:
        assert module.typed_runtime_job(value.stop, value.config, source) == "COMPLETED"
        assert value.db.events.index("CONFIGURATION") < value.db.events.index("PRIVATE")
        return
    monkeypatch.setattr(managed, "private_for", forbidden)
    monkeypatch.setattr(module, "_market_client", forbidden)
    with pytest.raises(ValueError, match="^STRATEGY_PRODUCER_FROZEN_POLICY_MISMATCH$"):
        module.typed_runtime_job(value.stop, value.config, source)
    reports = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    report = next(row for row in reports if row["component"] == "typed-entry-batch")
    assert report["failure_counts"] == [
        {
            "stage": "CONFIGURATION",
            "reason": "STRATEGY_PRODUCER_FROZEN_POLICY_MISMATCH",
            "count": 1,
        }
    ]
    assert "PRIVATE" not in value.db.events
    assert "pool_fraction" not in json.dumps(report)


def test_configuration_read_failure_is_sanitized_before_private_ports(
    job_case, monkeypatch, capsys
):
    def fail(*_):
        raise RuntimeError("sensitive-config-and-query")

    monkeypatch.setattr(module, "_configuration_preflight", fail)
    monkeypatch.setattr(managed, "private_for", forbidden)
    monkeypatch.setattr(module, "_market_client", forbidden)
    with pytest.raises(RuntimeError):
        module.typed_runtime_job(job_case.stop, job_case.config, "s3")
    output = capsys.readouterr().out
    assert "sensitive-config-and-query" not in output
    reports = [json.loads(line) for line in output.splitlines()]
    report = next(row for row in reports if row["component"] == "typed-entry-batch")
    assert report["failure_counts"] == [
        {
            "stage": "CONFIGURATION",
            "reason": "STRATEGY_PRODUCER_CONFIG_UNAVAILABLE",
            "count": 1,
        }
    ]


@pytest.mark.parametrize("phase", ["preflight", "open"])
@pytest.mark.parametrize("configured", [False, True])
@pytest.mark.parametrize("source", ["quant", "tv_bridge", "s3"])
def test_fence_denial_precedes_private_dependencies(
    job_case, monkeypatch, phase, configured, source
):
    value = job_case
    value.config = replace(
        value.config, source_batches=SOURCE_BATCHES if configured else ()
    )
    if phase == "preflight":
        value.guard.preflight_failure = ValueError("FENCED")
    else:
        value.guard.failure = ValueError("FENCED")
    monkeypatch.setattr(managed, "private_for", forbidden)
    monkeypatch.setattr(module, "_market_client", forbidden)
    with pytest.raises(ValueError, match="FENCED"):
        module.typed_runtime_job(value.stop, value.config, source)
    assert "PRIVATE" not in value.db.events


def test_stop_after_maintenance_skips_scan_and_private_ports(job_case, monkeypatch):
    monkeypatch.setattr(
        maintenance,
        "run_signal_maintenance",
        lambda *_args, **_kwargs: job_case.stop.set() or {"status": "COMPLETED"},
    )
    monkeypatch.setattr(module, "scan_catalog_cycle", forbidden)
    monkeypatch.setattr(managed, "private_for", forbidden)
    assert (
        module.typed_runtime_job(job_case.stop, job_case.config, "quant") == "STOPPED"
    )


@pytest.mark.parametrize("enabled", [False, True])
def test_maintenance_failure_remains_visible_but_does_not_skip_other_entry_work(
    job_case, monkeypatch, enabled
):
    job_case.config = replace(job_case.config, entries_enabled=enabled)
    monkeypatch.setattr(
        maintenance,
        "run_signal_maintenance",
        lambda *_a, **_kw: {
            "status": "COMPLETED",
            "signals": {"poison": {"status": "BLOCKED"}},
        },
    )
    assert (
        module.typed_runtime_job(job_case.stop, job_case.config, "quant") == "BLOCKED"
    )
    assert ("DISPATCH" in job_case.db.events) is enabled


@pytest.mark.parametrize(
    "stage", ["reader", "producer", "work", "dispatch_factory", "dispatch"]
)
def test_enabled_failure_closes_market_client(job_case, monkeypatch, stage):
    def fail(*_args, **_kwargs):
        raise ValueError("FIXED_FAILURE")

    if stage == "reader":
        monkeypatch.setattr(market, "ClosedMarketReader", fail)
    else:
        monkeypatch.setattr(
            module,
            {
                "producer": "_real_producer",
                "work": "run_entry_work",
                "dispatch_factory": "_dispatch_runtime",
                "dispatch": "dispatch_prepared",
            }[stage],
            fail,
        )
    with pytest.raises(ValueError, match="FIXED_FAILURE"):
        module.typed_runtime_job(job_case.stop, job_case.config, "quant")
    assert job_case.db.events[-1] == "CLIENT_CLOSE"
    assert job_case.db.events.count("CLIENT_CLOSE") == 1


@pytest.mark.parametrize("configured", [False, True])
def test_stop_after_consume_never_dispatches_new_preparation(
    job_case, monkeypatch, configured
):
    job_case.config = replace(
        job_case.config, source_batches=SOURCE_BATCHES if configured else ()
    )

    def work(*_args, **_kwargs):
        job_case.stop.set()
        return {"status": "COMPLETED", "signals": {str(uuid4()): "PREPARED"}}

    monkeypatch.setattr(module, "run_entry_work", work)
    assert module.typed_runtime_job(job_case.stop, job_case.config, "s3") == "STOPPED"
    assert job_case.db.events.count("DISPATCH_FACTORY") == 1
    assert job_case.db.events.count("DISPATCH") == 1
    assert job_case.db.events[-1] == "CLIENT_CLOSE"


@pytest.mark.parametrize(
    "outcome", ["RECONCILIATION_REQUIRED", "UNKNOWN", "DENIED", "REJECTED", "RACE_LOST"]
)
def test_dispatch_failure_is_not_reported_as_completed(job_case, outcome):
    job_case.dispatch_results = {"order": outcome}
    assert module.typed_runtime_job(job_case.stop, job_case.config, "s3") == "BLOCKED"
    assert job_case.db.events[-1] == "CLIENT_CLOSE"


@pytest.mark.parametrize("outcome", ["ACKNOWLEDGED", "FILLED", "PARTIALLY_FILLED"])
def test_confirmed_dispatch_does_not_mask_consumption_blocker(job_case, outcome):
    job_case.dispatch_results = {"order": outcome}
    job_case.entry_result = {"status": "BLOCKED"}
    assert module.typed_runtime_job(job_case.stop, job_case.config, "s3") == "BLOCKED"


@pytest.mark.parametrize("source", ["quant", "s3", "tv_bridge"])
def test_runtime_phase_timings_are_separate_from_business_outcomes(
    job_case, monkeypatch, capsys, source
):
    ticks = iter(range(0, 1000, 10))
    monkeypatch.setattr(module, "_diagnostic_tick", lambda: next(ticks))
    job_case.entry_result = {"status": "BLOCKED"}
    job_case.dispatch_results = {"order": "ACKNOWLEDGED"}
    assert module.typed_runtime_job(job_case.stop, job_case.config, source) == "BLOCKED"
    reports = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    report = next(row for row in reports if row["component"] == "typed-entry-job")
    assert report == {
        "component": "typed-entry-job",
        "source": source,
        "status": "BLOCKED",
        "metrics": {
            "elapsed_ms": 90 if source == "quant" else 70,
            "maintenance_ms": 10,
            **({"scan_ms": 10} if source == "quant" else {}),
            "recovery_dispatch_ms": 10,
            "entry_ms": 10,
        },
    }
    assert "DISPATCH" in job_case.db.events
    assert job_case.db.events[-1] == "CLIENT_CLOSE"


@pytest.mark.parametrize("stage", ["maintenance", "scan", "entry", "dispatch"])
def test_runtime_timing_preserves_original_exception_and_partial_stage_cost(
    job_case, monkeypatch, capsys, stage
):
    failure = RuntimeError("sensitive-original-failure")

    def fail(*_a, **_kw):
        raise failure

    ticks = iter(range(0, 1000, 10))
    monkeypatch.setattr(module, "_diagnostic_tick", lambda: next(ticks))
    if stage == "maintenance":
        monkeypatch.setattr(maintenance, "run_signal_maintenance", fail)
    else:
        monkeypatch.setattr(
            module,
            {
                "scan": "scan_catalog_cycle",
                "entry": "run_entry_work",
                "dispatch": "dispatch_prepared",
            }[stage],
            fail,
        )
    with pytest.raises(RuntimeError) as caught:
        module.typed_runtime_job(job_case.stop, job_case.config, "quant")
    assert caught.value is failure
    output = capsys.readouterr().out
    assert "sensitive-original-failure" not in output
    reports = [json.loads(line) for line in output.splitlines()]
    report = next(row for row in reports if row["component"] == "typed-entry-job")
    phases = ("maintenance", "scan", "recovery_dispatch", "entry")
    phase = "recovery_dispatch" if stage == "dispatch" else stage
    attempted = phases[: phases.index(phase) + 1]
    assert report["status"] == "FAILED"
    assert report["metrics"] == {
        "elapsed_ms": 10 * (2 * len(attempted) + 1),
        **{name + "_ms": 10 for name in attempted},
    }
    if stage in {"entry", "dispatch"}:
        assert job_case.db.events[-1] == "CLIENT_CLOSE"


@pytest.mark.parametrize("failure_port", ["clock", "stdout"])
def test_runtime_diagnostic_failure_never_prevents_dispatch(
    job_case, monkeypatch, failure_port
):
    def fail(*_a, **_kw):
        raise OSError("unavailable diagnostic")

    if failure_port == "clock":
        monkeypatch.setattr(module.time, "monotonic_ns", fail)
    else:
        monkeypatch.setattr("builtins.print", fail)
    assert (
        module.typed_runtime_job(job_case.stop, job_case.config, "quant") == "COMPLETED"
    )
    assert "DISPATCH" in job_case.db.events
    assert job_case.db.events[-1] == "CLIENT_CLOSE"


def test_failed_diagnostics_preserve_original_error_and_resource_cleanup(
    job_case, monkeypatch
):
    original = RuntimeError("original-business-error")

    def fail_work(*_args, **_kwargs):
        raise original

    def fail_diagnostics(*_args, **_kwargs):
        raise OSError("diagnostic-output-unavailable")

    job_case.config = replace(job_case.config, source_batches=SOURCE_BATCHES)
    monkeypatch.setattr(module, "run_entry_work", fail_work)
    monkeypatch.setattr("builtins.print", fail_diagnostics)
    monkeypatch.setattr(module.time, "monotonic_ns", fail_diagnostics)
    with pytest.raises(RuntimeError) as caught:
        module.typed_runtime_job(job_case.stop, job_case.config, "s3")
    assert caught.value is original
    assert job_case.db.events[-1] == "CLIENT_CLOSE"
    assert job_case.db.events.count("DISPATCH") == 1


def test_paused_runtime_reports_only_executed_phases(job_case, monkeypatch, capsys):
    ticks = iter(range(0, 1000, 10))
    monkeypatch.setattr(module, "_diagnostic_tick", lambda: next(ticks))
    assert (
        module.typed_runtime_job(
            job_case.stop, replace(job_case.config, entries_enabled=False), "s3"
        )
        == "COMPLETED"
    )
    report = json.loads(capsys.readouterr().out)
    assert report["metrics"] == {"elapsed_ms": 30, "maintenance_ms": 10}
    assert "PRIVATE" not in job_case.db.events


def test_fixed_entry_ports_use_bound_scope_and_no_keys(monkeypatch):
    config = configuration()
    binding = config.entry.binding
    target = {
        "target_registry": binding.registry_id,
        "binding_version": binding.binding_version,
        "epoch": binding.epoch,
        "worker_token": binding.worker_token,
    }
    monkeypatch.setattr(managed, "scope_for", lambda *_: binding.scope)
    monkeypatch.setattr(managed, "private_for", forbidden)
    monkeypatch.setattr(module, "_market_client", forbidden)
    result = module.typed_entry_ports_for(binding.tenant_id, target, {})
    assert result.binding == binding
    assert result.job_target is module.typed_runtime_job
    assert result.sources == ("quant", "tv_bridge", "s3")
    assert result.job_args[0].entries_enabled is False
    assert result.job_args[0].entry.limit == 40
    assert result.job_args[0].entry.budget_ms == 20000
    assert result.job_args[0].source_batches == ()
    enabled = module.typed_entry_ports_for(
        binding.tenant_id,
        target,
        {"V2_CONTROLLER_ENABLE_ENTRIES": "true", "V2_TYPED_LEVERAGE": "5"},
    )
    assert enabled.job_args[0].entries_enabled is True
    assert enabled.job_args[0].selected_leverage == 5


@pytest.mark.parametrize(
    "values",
    [
        {"V2_ENVIRONMENT": "LIVE"},
        {"V2_CONTROLLER_ENABLE_ENTRIES": True},
        {"V2_TYPED_LEVERAGE": "8"},
        {"V2_TYPED_INSTANCE": "../module"},
    ],
)
def test_port_configuration_fails_before_scope_lookup(monkeypatch, values):
    monkeypatch.setattr(managed, "scope_for", forbidden)
    with pytest.raises(ValueError):
        module.typed_entry_ports_for(str(uuid4()), {}, values)


@pytest.mark.parametrize(
    "change",
    [
        {"entries_enabled": 1},
        {"selected_leverage": True},
        {"selected_leverage": 8},
        {"scan_limit": 0},
        {"scan_limit": 101},
        {"scan_limit": True},
        {"entry": {}},
    ],
)
def test_job_configuration_requires_exact_fixed_types(change):
    with pytest.raises(ValueError, match="TYPED_STRATEGY_JOB_CONFIG_REQUIRED"):
        replace(configuration(), **change)


SOURCE_BATCHES = (("quant", 20, 6000), ("tv_bridge", 16, 4000), ("s3", 64, 12000))


@pytest.mark.parametrize(
    "source,count,bound",
    [
        ("s3", 200, 400),
        ("s3", 400, 400),
        ("s3", 401, 400),
        ("quant", 200, 100),
        ("tv_bridge", 200, 100),
        ("s3", 100, 400),
    ],
)
def test_batch_diagnostic_source_count_bound(capsys, source, count, bound):
    result = {
        "status": "COMPLETED",
        "signals": {str(n): "DEFERRED" for n in range(count)},
        "metrics": {"processed": count},
        "diagnostics": {},
    }
    module._batch_diagnostic(result, source)
    row = json.loads(capsys.readouterr().out)
    assert row["processed"] == min(count, bound)
    assert row["metrics"].get("processed") == (count if count <= bound else None)
    assert row["truncated"] is (count > bound)


@pytest.mark.parametrize("prefix", ["QUANT", "TV", "ENTRY"])
def test_only_explicit_s3_batch_can_exceed_100(monkeypatch, prefix):
    with pytest.raises(ValueError, match="TYPED_ENTRY_BATCH_CONFIG_INVALID"):
        source_port_config(monkeypatch, {f"V2_TYPED_{prefix}_BATCH_LIMIT": "101"})


@pytest.mark.parametrize("bad", [True, 4, 21, 10.0, "10"])
def test_s3_history_share_requires_bounded_integer(bad):
    with pytest.raises(ValueError, match="TYPED_STRATEGY_JOB_CONFIG_REQUIRED"):
        replace(configuration(), s3_history_recovery_every=bad)


@pytest.mark.parametrize("limit", [200, 400])
def test_s3_capacity_keeps_generic_and_other_sources_unchanged(monkeypatch, limit):
    config = source_port_config(
        monkeypatch,
        {
            "V2_TYPED_S3_BATCH_LIMIT": str(limit),
            "V2_TYPED_S3_BATCH_BUDGET_MS": "25000",
            "V2_TYPED_S3_HISTORY_RECOVERY_EVERY": "10",
        },
    )
    assert config.entry.limit == 40
    assert config.quant_retry_every == 5
    assert config.s3_history_recovery_every == 10
    assert config.source_batches == (
        ("quant", 40, 20000),
        ("tv_bridge", 40, 20000),
        ("s3", limit, 25000),
    )


def source_port_config(monkeypatch, values):
    binding = configuration().entry.binding
    target = {
        "target_registry": binding.registry_id,
        "binding_version": binding.binding_version,
        "epoch": binding.epoch,
        "worker_token": binding.worker_token,
    }
    monkeypatch.setattr(managed, "scope_for", lambda *_: binding.scope)
    monkeypatch.setattr(managed, "private_for", forbidden)
    monkeypatch.setattr(module, "_market_client", forbidden)
    return module.typed_entry_ports_for(binding.tenant_id, target, values).job_args[0]


@pytest.mark.parametrize("value,expected", [(None, 1), ("1", 1), ("2", 2)])
def test_account_read_concurrency_is_bounded_opt_in(monkeypatch, value, expected):
    values = {} if value is None else {"V2_TYPED_ACCOUNT_READ_WORKERS": value}
    config = source_port_config(monkeypatch, values)
    assert config.account_read_workers == expected
    assert config.entries_enabled is False
    assert pickle.loads(pickle.dumps(config)) == config


@pytest.mark.parametrize("value", [True, 2, "0", "3", "２", "1.5", ""])
def test_account_read_concurrency_rejects_invalid_environment(monkeypatch, value):
    with pytest.raises(ValueError, match="TYPED_ENTRY_BATCH_CONFIG_INVALID"):
        source_port_config(monkeypatch, {"V2_TYPED_ACCOUNT_READ_WORKERS": value})


@pytest.mark.parametrize("value", [True, "2", 0, 3, 2.0, None])
def test_account_read_concurrency_requires_exact_bounded_config(value):
    with pytest.raises(ValueError, match="TYPED_STRATEGY_JOB_CONFIG_REQUIRED"):
        replace(configuration(), account_read_workers=value)


@pytest.mark.parametrize(
    "value,expected", [(None, False), ("false", False), ("true", True)]
)
def test_quant_market_retry_rank_requires_explicit_opt_in(monkeypatch, value, expected):
    values = {} if value is None else {"V2_TYPED_QUANT_MARKET_RETRY_RANK": value}
    config = source_port_config(monkeypatch, values)
    assert config.quant_market_retry_rank is expected
    assert config.quant_retry_every == 5
    assert config.s3_history_recovery_every == 5
    assert pickle.loads(pickle.dumps(config)) == config


@pytest.mark.parametrize("value", [True, 1, "TRUE", "1", "", None])
def test_quant_market_retry_rank_rejects_ambiguous_environment(monkeypatch, value):
    monkeypatch.setattr(managed, "scope_for", forbidden)
    with pytest.raises(
        ValueError, match="TYPED_STRATEGY_EXPLICIT_TESTNET_MODE_REQUIRED"
    ):
        module.typed_entry_ports_for(
            str(uuid4()), {}, {"V2_TYPED_QUANT_MARKET_RETRY_RANK": value}
        )


@pytest.mark.parametrize("value", [None, 0, 1, "true"])
def test_quant_market_retry_rank_config_requires_boolean(value):
    with pytest.raises(ValueError, match="TYPED_STRATEGY_JOB_CONFIG_REQUIRED"):
        replace(configuration(), quant_market_retry_rank=value)


@pytest.mark.parametrize(
    "value,expected",
    [
        ("HEAD_ORDERED", "HEAD_ORDERED"),
        ("MARKET_RETRY_RANK_UNAVAILABLE", "MARKET_RETRY_RANK_UNAVAILABLE"),
        ("untrusted detail", "UNKNOWN"),
    ],
)
def test_rank_diagnostic_exposes_only_fixed_flags(capsys, value, expected):
    module._batch_diagnostic(
        {
            "status": "COMPLETED",
            "signals": {},
            "diagnostics": {"market_retry_rank_status": value},
        },
        "quant",
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["queue_paths"] == {"market_retry_rank_status": expected}


def test_source_batch_configuration_is_complete_immutable_and_spawn_safe(monkeypatch):
    values = {
        "V2_TYPED_QUANT_BATCH_LIMIT": "20",
        "V2_TYPED_QUANT_BATCH_BUDGET_MS": "6000",
        "V2_TYPED_TV_BATCH_LIMIT": "16",
        "V2_TYPED_TV_BATCH_BUDGET_MS": "4000",
        "V2_TYPED_S3_BATCH_LIMIT": "64",
        "V2_TYPED_S3_BATCH_BUDGET_MS": "12000",
    }
    config = source_port_config(monkeypatch, values)
    assert config.source_batches == SOURCE_BATCHES
    assert config.entry.limit == 40
    assert config.entry.budget_ms == 20000
    assert config.scan_limit == 100
    values["V2_TYPED_QUANT_BATCH_LIMIT"] = "100"
    assert config.source_batches == SOURCE_BATCHES
    assert pickle.loads(pickle.dumps(config)) == config
    with pytest.raises(FrozenInstanceError):
        config.source_batches = ()
    with pytest.raises(TypeError):
        config.source_batches[0][1] = 100
    changed = replace(config, source_batches=tuple(reversed(SOURCE_BATCHES)))
    assert changed.source_batches == tuple(reversed(SOURCE_BATCHES))
    assert config.source_batches == SOURCE_BATCHES


def test_partial_source_batch_configuration_falls_back_field_by_field(monkeypatch):
    config = source_port_config(
        monkeypatch,
        {
            "V2_TYPED_ENTRY_BATCH_LIMIT": "43",
            "V2_TYPED_ENTRY_BATCH_BUDGET_MS": "17000",
            "V2_TYPED_QUANT_BATCH_LIMIT": "20",
            "V2_TYPED_TV_BATCH_BUDGET_MS": "4000",
        },
    )
    assert config.source_batches == (
        ("quant", 20, 17000),
        ("tv_bridge", 43, 4000),
        ("s3", 43, 17000),
    )
    assert (config.entry.limit, config.entry.budget_ms) == (43, 17000)


@pytest.mark.parametrize("prefix", ["QUANT", "TV", "S3"])
@pytest.mark.parametrize(
    "suffix,value",
    [
        ("LIMIT", "0"),
        ("LIMIT", "401"),
        ("LIMIT", "1.5"),
        ("LIMIT", True),
        ("BUDGET_MS", "99"),
        ("BUDGET_MS", "60001"),
        ("BUDGET_MS", "-1"),
        ("BUDGET_MS", "６０００"),
        ("BUDGET_MS", None),
        ("BUDGET_MS", 6000),
    ],
)
def test_source_batch_environment_rejected_before_scope_lookup(
    monkeypatch, prefix, suffix, value
):
    monkeypatch.setattr(managed, "scope_for", forbidden)
    with pytest.raises(ValueError, match="^TYPED_ENTRY_BATCH_CONFIG_INVALID$"):
        module.typed_entry_ports_for(
            str(uuid4()), {}, {f"V2_TYPED_{prefix}_BATCH_{suffix}": value}
        )


@pytest.mark.parametrize("prefix", ["QUANT", "TV", "S3"])
def test_source_batch_parent_budget_reserves_dispatch_headroom(monkeypatch, prefix):
    values = {
        "V2_ENTRY_WORK_MS": "60000",
        f"V2_TYPED_{prefix}_BATCH_BUDGET_MS": "55000",
    }
    config = source_port_config(monkeypatch, values)
    assert max(row[2] for row in config.source_batches) == 55000
    monkeypatch.setattr(managed, "scope_for", forbidden)
    values[f"V2_TYPED_{prefix}_BATCH_BUDGET_MS"] = "55001"
    with pytest.raises(ValueError, match="^TYPED_ENTRY_BATCH_CONFIG_INVALID$"):
        module.typed_entry_ports_for(str(uuid4()), {}, values)


@pytest.mark.parametrize(
    "source_batches",
    [
        [],
        list(SOURCE_BATCHES),
        (list(SOURCE_BATCHES[0]), *SOURCE_BATCHES[1:]),
        SOURCE_BATCHES[:2],
        (*SOURCE_BATCHES, SOURCE_BATCHES[0]),
        (SOURCE_BATCHES[0], SOURCE_BATCHES[0], SOURCE_BATCHES[2]),
        (("unknown", 20, 6000), *SOURCE_BATCHES[1:]),
        ((True, 20, 6000), *SOURCE_BATCHES[1:]),
        (("quant", True, 6000), *SOURCE_BATCHES[1:]),
        (("quant", 0, 6000), *SOURCE_BATCHES[1:]),
        (("quant", 101, 6000), *SOURCE_BATCHES[1:]),
        (*SOURCE_BATCHES[:2], ("s3", 401, 25000)),
        (("quant", 20.0, 6000), *SOURCE_BATCHES[1:]),
        (("quant", 20, 99), *SOURCE_BATCHES[1:]),
        (("quant", 20, 60001), *SOURCE_BATCHES[1:]),
        (("quant", 20, "6000"), *SOURCE_BATCHES[1:]),
        (("quant", 20, True), *SOURCE_BATCHES[1:]),
        (("quant", 20, 6000, "extra"), *SOURCE_BATCHES[1:]),
    ],
)
def test_source_batch_configuration_rejects_mutable_incomplete_or_invalid(
    source_batches,
):
    with pytest.raises(ValueError, match="^TYPED_STRATEGY_JOB_CONFIG_REQUIRED$"):
        replace(configuration(), source_batches=source_batches)


@pytest.mark.parametrize("source", ["quant", "tv_bridge", "s3"])
@pytest.mark.parametrize("configured", [False, True])
def test_runtime_source_batch_only_changes_consumption_bounds(
    job_case, monkeypatch, source, configured
):
    value = job_case
    value.config = replace(
        value.config,
        source_batches=SOURCE_BATCHES if configured else (),
        s3_history_recovery_every=10,
        quant_market_retry_rank=configured,
    )
    calls = {}

    def observe(name, original):
        def wrapped(*args, **kwargs):
            calls[name] = kwargs
            return original(*args, **kwargs)

        return wrapped

    for name in ("run_entry_work", "scan_catalog_cycle", "dispatch_prepared"):
        monkeypatch.setattr(module, name, observe(name, getattr(module, name)))
    monkeypatch.setattr(
        maintenance,
        "run_signal_maintenance",
        observe("maintenance", maintenance.run_signal_maintenance),
    )
    assert module.typed_runtime_job(value.stop, value.config, source) == "COMPLETED"
    work = calls["run_entry_work"]
    expected = (
        next(
            (limit, budget) for name, limit, budget in SOURCE_BATCHES if name == source
        )
        if configured
        else (value.config.entry.limit, value.config.entry.budget_ms)
    )
    assert (work["limit"], work["budget_ms"]) == expected
    assert work["source"] == source
    assert work["rank_market_retry"] is (configured and source == "quant")
    assert (
        work["history_recovery_every"] == value.config.s3_history_recovery_every
        if source == "s3"
        else work["history_recovery_every"] == 5
    )
    assert work["history_page_size"] == value.config.entry.history_page_size
    assert work["history_budget_ms"] == value.config.entry.history_budget_ms
    assert calls["dispatch_prepared"]["limit"] == 1
    assert "limit" not in calls["maintenance"]
    assert "budget_ms" not in calls["maintenance"]
    assert calls["maintenance"]["source"] == source
    if source == "quant":
        assert calls["scan_catalog_cycle"]["limit"] == 100
    else:
        assert "scan_catalog_cycle" not in calls
    assert value.db.events[-1] == "CLIENT_CLOSE"


def dispatch_case():
    config, db, stop = configuration(True), Database(), threading.Event()
    guard = Guard(config.entry.binding, db)
    seen = []

    def dispatch(order):
        assert not db.active, (
            "venue work must not occur in selector/checkpoint transaction"
        )
        seen.append(order)
        db.events.append(("DISPATCH", order))
        return "ACKNOWLEDGED"

    runtime = SimpleNamespace(
        scope=config.entry.binding.scope, execution=SimpleNamespace(dispatch=dispatch)
    )
    return SimpleNamespace(
        config=config, db=db, stop=stop, guard=guard, seen=seen, runtime=runtime
    )


def invoke_dispatch(value, **kwargs):
    return module.dispatch_prepared(
        value.db.connect,
        runtime=value.runtime,
        config=value.config,
        guard=value.guard,
        stop=value.stop,
        **kwargs,
    )


def test_dispatch_selects_only_scoped_typed_prepared_open_and_fences_checkpoint():
    value = dispatch_case()
    value.db.orders = ["c", "a", "b"]
    assert invoke_dispatch(value, limit=2) == {"a": "ACKNOWLEDGED", "b": "ACKNOWLEDGED"}
    query, params = next(
        item
        for item in value.db.statements
        if item[0].startswith("SELECT o.order_id::text FROM v2_orders")
    )
    assert "e.snapshot ? 'strategy_plan'" in query
    assert "o.leg='OPEN'" in query and "o.status='PREPARED'" in query
    assert "i.producer=%s" in query
    assert params == (
        *asdict(value.runtime.scope).values(),
        value.config.entry.producer,
        "",
        2,
    )
    assert value.db.events.count(("FENCE", "OPEN")) == 3
    for order in ("a", "b"):
        assert value.db.events.index(("CHECKPOINT", order)) < value.db.events.index(
            ("DISPATCH", order)
        )


def test_dispatch_cursor_survives_new_calls_and_wraps_failed_order():
    value = dispatch_case()
    value.db.orders = ["a", "b", "c"]

    def fail(order):
        value.seen.append(order)
        raise RuntimeError("never expose exception details or credentials")

    value.runtime.execution.dispatch = fail
    outcomes = [invoke_dispatch(value, limit=1) for _ in range(4)]
    assert value.seen == ["a", "b", "c", "a"]
    assert all(list(item.values()) == ["RECONCILIATION_REQUIRED"] for item in outcomes)
    assert "credentials" not in str(outcomes)


def test_dispatch_does_not_send_after_failed_checkpoint():
    value = dispatch_case()
    value.db.orders = ["a"]
    value.db.cursor_failure = ValueError("COMMIT_UNKNOWN")
    with pytest.raises(ValueError, match="COMMIT_UNKNOWN"):
        invoke_dispatch(value)
    assert value.seen == [] and value.db.cursor is None


def test_dispatch_fence_failure_and_stop_prevent_order_send():
    value = dispatch_case()
    value.db.orders = ["a"]
    value.guard.failure = ValueError("OLD_ROUTE")
    with pytest.raises(ValueError, match="OLD_ROUTE"):
        invoke_dispatch(value)
    assert value.seen == []
    value.guard.failure = None
    value.stop.set()
    with pytest.raises(ValueError, match="STRATEGY_ENTRY_STOPPED"):
        invoke_dispatch(value)
    assert value.seen == []


def test_dispatch_stop_after_first_send_leaves_remaining_unattempted():
    value = dispatch_case()
    value.db.orders = ["a", "b"]

    def dispatch(order):
        value.seen.append(order)
        value.stop.set()
        return "ACKNOWLEDGED"

    value.runtime.execution.dispatch = dispatch
    assert invoke_dispatch(value) == {"a": "ACKNOWLEDGED"}
    assert value.db.cursor == "a" and value.seen == ["a"]


@pytest.mark.parametrize("limit", [0, 11, True, "1"])
def test_dispatch_limit_invalid_before_db(limit):
    value = dispatch_case()
    with pytest.raises(ValueError, match="TYPED_DISPATCH_ENABLED_REQUIRED"):
        invoke_dispatch(value, limit=limit)
    assert value.db.events == []


def test_dispatch_scope_or_disabled_rejected_without_db():
    value = dispatch_case()
    value.config = replace(value.config, entries_enabled=False)
    with pytest.raises(ValueError, match="TYPED_DISPATCH_ENABLED_REQUIRED"):
        invoke_dispatch(value)
    value.config = replace(value.config, entries_enabled=True)
    value.runtime.scope = replace(value.runtime.scope, account_id="another-account")
    with pytest.raises(ValueError, match="TYPED_DISPATCH_SCOPE_MISMATCH"):
        invoke_dispatch(value)
    assert value.db.events == []


def test_actual_dispatcher_constructs_only_typed_guarded_opening_ports(monkeypatch):
    from v2_core.guarded_transport import GuardedSignedRequest
    from v2_core.strategy_opening import StrategyOpeningGate
    from v2_core.venue_readiness import GuardedOpeningSubmit

    value = dispatch_case()
    runtime = module._dispatch_runtime(
        value.db.connect,
        binding=value.config.entry.binding,
        guard=value.guard,
        private={"api_key": "qa-only", "api_secret": "qa-only-secret"},
        public=Public(),
        reader=object(),
        stop=value.stop,
        signed_connection_factory=forbidden,
        risk_reference=lambda _: {},
    )
    assert value.db.events == []
    submit = runtime.execution.submit
    assert type(submit) is GuardedOpeningSubmit
    assert submit.enabled is True and submit.reduce_only_enabled is False
    assert type(submit.validate_reference.__self__) is StrategyOpeningGate
    assert submit.validate_reduction.__self__ is submit.validate_reference.__self__
    venue = submit.submit.__self__
    assert type(venue.request) is GuardedSignedRequest
    assert venue.request.guard is value.guard
    assert venue.request.request.environment == "SANDBOX"
    assert runtime.scope == value.runtime.scope

    monkeypatch.setattr(StrategyOpeningGate, "terms", lambda *_: None)
    with pytest.raises(SubmissionNotSent, match="VENUE_READINESS_BLOCKED"):
        submit.plan({"order_id": "untyped"})
    value.stop.set()
    assert runtime.risk_check({"leg": "OPEN"}) is False
    assert runtime.risk_check({"leg": "CLOSE"}) is False
    assert value.db.events == []


def test_actual_signed_mutation_requires_guard_before_network():
    value = dispatch_case()
    runtime = module._dispatch_runtime(
        value.db.connect,
        binding=value.config.entry.binding,
        guard=value.guard,
        private={"api_key": "qa-only", "api_secret": "qa-only-secret"},
        public=Public(),
        reader=object(),
        stop=value.stop,
        signed_connection_factory=forbidden,
        risk_reference=lambda _: {},
    )
    request = runtime.execution.submit.submit.__self__.request
    value.guard.failure = ValueError("revoked route")
    with pytest.raises(SubmissionNotSent, match="EXECUTION_FENCED"):
        request("POST", "/fapi/v1/order", {"symbol": "BTCUSDT"})
    assert value.db.events == [("SIGNED_FENCE", "OPEN")]
