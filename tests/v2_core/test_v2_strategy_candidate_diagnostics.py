"""Pure per-job diagnostics: no DB, cache, network, orders or new permissions."""

import json
from dataclasses import replace
from threading import Event
from types import SimpleNamespace
from uuid import uuid4

import pytest
from test_v2_strategy_runtime_job import configuration
from test_v2_strategy_runtime_job import job_case as job_fixture

from services import v2_strategy_candidate_producer as producer_module
from services import v2_strategy_runtime_job as runtime
from services.v2_strategy_market_reader import ClosedMarketBars
from tests.v2_core.test_v2_strategy_sizing import sizing_scene

job_case = job_fixture
FIELDS = (
    "state_read_ms",
    "deployment_ms",
    "catalog_ms",
    "market_read_ms",
    "candidate_build_ms",
    "account_facts_ms",
    "account_facts_calls",
)


@pytest.fixture
def producer_case(monkeypatch):
    """Real prepare control flow with strictly local deterministic ports."""
    from contextlib import nullcontext

    config = configuration(True)
    ticks = iter(range(0, 1000000000, 1000000))
    monkeypatch.setattr(producer_module.time, "monotonic_ns", lambda: next(ticks))
    state = SimpleNamespace(
        receipt=None,
        candidate=None,
        environment="SANDBOX",
        now_ms=60001,
        snapshot={
            "symbol": "BTCUSDT",
            "signal": "TREND_UP_LONG",
            "observed_at": 60000,
            "expires_at_ms": 120000,
        },
    )
    selected = SimpleNamespace(
        config=config,
        identity=str(uuid4()),
        state=state,
        calls=[],
        failure_stage=None,
        failure=RuntimeError("private-original-error"),
        first_candidate=False,
        builds=0,
    )

    def record(stage, value):
        selected.calls.append(stage)
        if selected.failure_stage == stage:
            raise selected.failure
        return value

    conn = SimpleNamespace(execute=lambda *_args: None)
    connect = lambda: nullcontext(conn)
    frame = ClosedMarketBars(
        "BTCUSDT",
        "SANDBOX",
        60000,
        60001,
        json.dumps(
            [
                {
                    "t": 0,
                    "o": "100",
                    "h": "101",
                    "l": "99",
                    "c": "100",
                    "v": "10",
                    "tbv": "5",
                }
            ]
        ),
    )
    facts = replace(sizing_scene()[3], scope=config.entry.binding.scope)
    producer = producer_module.CandidateProducer(
        connect,
        binding=config.entry.binding,
        registry=config.entry.registry(),
        instance_id=config.entry.producer,
        source="s3",
        market_reader=SimpleNamespace(
            read_latest=lambda *_a, **_kw: record("market", frame)
        ),
        account_reader=lambda *_args: record("account", facts),
        execution_reader=lambda *_args: pytest.fail("no execution in diagnostic QA"),
        stop=Event(),
        guard=SimpleNamespace(
            _args=config.entry.binding.guard_args,
            require_transaction=lambda *_a, **_kw: None,
        ),
        store_factory=lambda *_args: SimpleNamespace(
            read=lambda *_a, **_kw: record("state", state)
        ),
    )
    producer.registry = SimpleNamespace(resolve_entry=lambda *_args: None)

    def snapshot_contract(target, max_age_ms):
        assert target == "BTCUSDT"
        assert max_age_ms == 60000
        return record("catalog", {"contract": {}, "observed_at_ms": 60000})

    producer.catalog = SimpleNamespace(snapshot_contract=snapshot_contract)
    deployment = SimpleNamespace(mode="ACTIVE")
    monkeypatch.setattr(
        producer_module,
        "StrategyDeployments",
        lambda *_a: SimpleNamespace(
            read=lambda *_args: record("deployment", deployment)
        ),
    )
    monkeypatch.setattr(
        producer_module,
        "_policies",
        lambda *_args: (
            SimpleNamespace(),
            SimpleNamespace(),
            {"catalog_max_age_ms": 60000},
        ),
    )
    monkeypatch.setattr(producer_module, "_rules", lambda *_args: {})

    def build(*_args, **_kwargs):
        selected.builds += 1
        return record(
            "build" if selected.builds == 1 else "build_again",
            SimpleNamespace(
                status="CANDIDATE"
                if selected.first_candidate and selected.builds == 1
                else "NO_SETUP",
                reason="STRUCTURE_UNCONFIRMED",
            ),
        )

    monkeypatch.setattr(producer_module, "build_candidate", build)
    selected.producer = producer
    return selected


def test_counters_start_empty_and_are_detached_fixed_fields(producer_case):
    producer = producer_case.producer
    before = producer.counters
    assert before == dict.fromkeys(FIELDS, 0)
    before["account_facts_calls"] = 999
    before["account_id"] = "never-export"
    assert producer.counters == dict.fromkeys(FIELDS, 0)


def test_no_setup_accounts_for_only_attempted_stage_work(producer_case):
    case = producer_case
    result = case.producer.prepare(case.identity)
    assert result == {
        "status": "DEFERRED",
        "signal_id": case.identity,
        "reason": "STRUCTURE_UNCONFIRMED",
        "observation": "NO_SETUP",
        "execution_authorized": False,
    }
    assert case.calls == ["state", "deployment", "catalog", "market", "state", "build"]
    assert case.producer.counters == {
        "state_read_ms": 2,
        "deployment_ms": 1,
        "catalog_ms": 1,
        "market_read_ms": 1,
        "candidate_build_ms": 1,
        "account_facts_ms": 0,
        "account_facts_calls": 0,
    }


def test_second_build_and_account_call_are_accumulated(producer_case):
    case = producer_case
    case.first_candidate = True
    result = case.producer.prepare(case.identity)
    assert result["observation"] == "NO_SETUP"
    assert case.calls[-3:] == ["account", "state", "build_again"]
    assert case.producer.counters == {
        "state_read_ms": 3,
        "deployment_ms": 1,
        "catalog_ms": 1,
        "market_read_ms": 1,
        "candidate_build_ms": 2,
        "account_facts_ms": 1,
        "account_facts_calls": 1,
    }


def test_multiple_signals_accumulate_inside_one_producer_job(producer_case):
    case = producer_case
    first = case.producer.prepare(case.identity)
    second = case.producer.prepare(str(uuid4()))
    assert first["observation"] == second["observation"] == "NO_SETUP"
    assert case.producer.counters == {
        "state_read_ms": 4,
        "deployment_ms": 2,
        "catalog_ms": 2,
        "market_read_ms": 2,
        "candidate_build_ms": 2,
        "account_facts_ms": 0,
        "account_facts_calls": 0,
    }


@pytest.mark.parametrize(
    "stage,key",
    [
        ("state", "state_read_ms"),
        ("deployment", "deployment_ms"),
        ("catalog", "catalog_ms"),
        ("market", "market_read_ms"),
        ("build", "candidate_build_ms"),
        ("account", "account_facts_ms"),
        ("build_again", "candidate_build_ms"),
    ],
)
def test_stage_exception_preserved_and_elapsed_work_included(producer_case, stage, key):
    case = producer_case
    case.first_candidate = True
    case.failure_stage = stage
    with pytest.raises(RuntimeError) as caught:
        case.producer.prepare(case.identity)
    assert caught.value is case.failure
    assert case.producer.counters[key] == (2 if stage == "build_again" else 1)
    assert case.producer.counters["account_facts_calls"] == int(
        stage in {"account", "build_again"}
    )


def test_existing_position_wait_still_counts_failed_account_work(producer_case):
    case = producer_case
    case.first_candidate = True
    case.failure_stage = "account"
    case.failure = ValueError("STRATEGY_FACTS_EXISTING_POSITION")
    result = case.producer.prepare(case.identity)
    assert result["observation"] == "POSITION_WAIT"
    assert result["execution_authorized"] is False
    assert case.producer.counters["account_facts_ms"] == 1
    assert case.producer.counters["account_facts_calls"] == 1
    assert case.producer.counters["candidate_build_ms"] == 1


def test_base_exception_from_business_port_is_never_swallowed(producer_case):
    case = producer_case
    case.first_candidate = True
    case.failure_stage = "account"
    case.failure = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt) as caught:
        case.producer.prepare(case.identity)
    assert caught.value is case.failure
    assert case.producer.counters["account_facts_ms"] == 1
    assert case.producer.counters["account_facts_calls"] == 1


@pytest.mark.parametrize("business_failure", [False, True])
@pytest.mark.parametrize(
    "diagnostic_failure", ["clock", "counter_read", "counter_write"]
)
def test_diagnostic_failures_cannot_replace_prepare_outcome(
    producer_case, monkeypatch, business_failure, diagnostic_failure
):
    case = producer_case
    case.first_candidate = True
    if business_failure:
        case.failure_stage = "account"

    def fail(*_args, **_kwargs):
        raise OSError("diagnostics unavailable")

    if diagnostic_failure == "clock":
        monkeypatch.setattr(producer_module.time, "monotonic_ns", fail)
    else:

        class Broken(dict):
            def __getitem__(self, key):
                return (
                    fail()
                    if diagnostic_failure == "counter_read"
                    else super().__getitem__(key)
                )

            def __setitem__(self, key, value):
                return (
                    fail()
                    if diagnostic_failure == "counter_write"
                    else super().__setitem__(key, value)
                )

        case.producer._diagnostic_values = Broken(case.producer._diagnostic_values)
    if business_failure:
        with pytest.raises(RuntimeError) as caught:
            case.producer.prepare(case.identity)
        assert caught.value is case.failure
    else:
        assert case.producer.prepare(case.identity)["observation"] == "NO_SETUP"
    assert case.calls.count("account") == 1


@pytest.mark.parametrize(
    "ticks", [(10, 9), (None, 10), (True, 10), (0, -1), (0, float("nan"))]
)
def test_non_monotonic_or_invalid_clock_drops_only_timing(
    producer_case, monkeypatch, ticks
):
    values = iter(ticks)
    monkeypatch.setattr(producer_module.time, "monotonic_ns", lambda: next(values))
    with producer_case.producer._measure("account_facts_ms", account_call=True):
        pass
    assert producer_case.producer.counters["account_facts_calls"] == 1
    assert producer_case.producer.counters["account_facts_ms"] == 0


def test_submillisecond_work_accumulates_before_rounding(producer_case, monkeypatch):
    ticks = iter((0, 600000, 700000, 1300000))
    monkeypatch.setattr(producer_module.time, "monotonic_ns", lambda: next(ticks))
    for _ in range(2):
        with producer_case.producer._measure("state_read_ms"):
            pass
    assert producer_case.producer.counters["state_read_ms"] == 1


def test_diagnostic_totals_saturate_and_cannot_export_unknown_keys(
    producer_case, monkeypatch
):
    producer = producer_case.producer
    producer._diagnostic_values.update(
        account_facts_ms=3600000 * 1000000,
        account_facts_calls=1000,
        account_id="not-for-logs",
    )
    ticks = iter((0, 999999999999999999999))
    monkeypatch.setattr(producer_module.time, "monotonic_ns", lambda: next(ticks))
    with producer._measure("account_facts_ms", account_call=True):
        pass
    assert producer.counters["account_facts_ms"] == 3600000
    assert producer.counters["account_facts_calls"] == 1000
    assert set(producer.counters) == set(FIELDS)


@pytest.mark.parametrize("source", ["s3", "quant", "tv_bridge"])
@pytest.mark.parametrize("failure", [False, True])
def test_runtime_finally_exports_only_fixed_producer_metrics(
    job_case, monkeypatch, capsys, source, failure
):
    values = dict.fromkeys(FIELDS, 3)
    job_case.producer = SimpleNamespace(
        counters={**values, "account_id": "never-export", "exception": "never-export"}
    )
    original = RuntimeError("private-business-error")
    if failure:

        def failed(*_a, **_kw):
            raise original

        monkeypatch.setattr(runtime, "run_entry_work", failed)
        with pytest.raises(RuntimeError) as caught:
            runtime.typed_runtime_job(job_case.stop, job_case.config, source)
        assert caught.value is original
    else:
        assert (
            runtime.typed_runtime_job(job_case.stop, job_case.config, source)
            == "COMPLETED"
        )
    output = capsys.readouterr().out
    assert "never-export" not in output and "private-business-error" not in output
    reports = [json.loads(row) for row in output.splitlines()]
    report = next(row for row in reports if row["component"] == "typed-entry-job")
    assert {key: report["metrics"][key] for key in FIELDS} == values
    assert report["status"] == ("FAILED" if failure else "COMPLETED")
    assert job_case.db.events[-1] == "CLIENT_CLOSE"


@pytest.mark.parametrize("failure", [False, True])
def test_runtime_counter_property_failure_preserves_original_outcome(
    job_case, monkeypatch, failure
):
    class BrokenCounters:
        @property
        def counters(self):
            raise OSError("diagnostics unavailable")

    job_case.producer = BrokenCounters()
    original = RuntimeError("business error")
    if failure:

        def failed(*_a, **_kw):
            raise original

        monkeypatch.setattr(runtime, "run_entry_work", failed)
        with pytest.raises(RuntimeError) as caught:
            runtime.typed_runtime_job(job_case.stop, job_case.config, "s3")
        assert caught.value is original
    else:
        assert (
            runtime.typed_runtime_job(job_case.stop, job_case.config, "s3")
            == "COMPLETED"
        )
        assert "DISPATCH" in job_case.db.events
    assert job_case.db.events[-1] == "CLIENT_CLOSE"


@pytest.mark.parametrize("invalid", [True, -1, 1.5, 1001, float("nan"), "private"])
def test_runtime_drops_non_integer_or_unbounded_account_call_count(capsys, invalid):
    runtime._job_diagnostic({"account_facts_calls": invalid}, "s3", "COMPLETED", None)
    assert "account_facts_calls" not in json.loads(capsys.readouterr().out)["metrics"]
