"""Prepared quote deadlines must not wait behind unrelated batch/UUID work.

Pure composition tests plus disposable PostgreSQL selectors; no exchange I/O.
"""

from contextlib import contextmanager
from dataclasses import asdict, replace
from types import SimpleNamespace
from uuid import uuid4

import pytest

from services import v2_strategy_runtime_job as runtime
from services.v2_execution_guard import create_execution_guard
from services.v2_strategy_entry_job import EntryJobSpec
from tests.v2_core import test_v2_strategy_deployment_execution as financial
from tests.v2_core.test_v2_strategy_entry_job import (
    ROOT,
    case,
    database,
    fenced,
    run,
)
from tests.v2_core.test_v2_strategy_entry_store import frozen as frozen_candidate
from tests.v2_core.test_v2_strategy_runtime_job import (
    Rows,
    dispatch_case,
    invoke_dispatch,
    job_case,
)
from v2_core.evidence import canonical, digest
from v2_core.orders import Orders
from v2_core.signals import Signals
from v2_core.strategy import StrategyScope
from v2_core.strategy_entry_store import StrategyEntryStore
from v2_core.strategy_entry_worker import TypedEntryWorker

__all__ = ["database", "fenced", "job_case"]


@pytest.mark.parametrize("source", ["quant", "tv_bridge", "s3"])
def test_typed_job_yields_and_passes_only_prepared_signal_hint(
    job_case, monkeypatch, source
):
    identity, unrelated = str(uuid4()), str(uuid4())
    seen = {}

    def consume(*_args, **kwargs):
        assert kwargs["stop_on_prepared"] is True
        return {
            "status": "BLOCKED",
            "signals": {unrelated: "DEFERRED", identity: "PREPARED"},
            "order_id": "untrusted-order-id-is-not-used",
        }

    def dispatch(*_args, **kwargs):
        seen.update(kwargs)
        return {"original-order": "ACKNOWLEDGED"}

    monkeypatch.setattr(runtime, "run_entry_work", consume)
    monkeypatch.setattr(runtime, "dispatch_prepared", dispatch)
    assert (
        runtime.typed_runtime_job(job_case.stop, job_case.config, source) == "BLOCKED"
    )
    assert seen["preferred_signals"] == (identity,)
    assert seen["limit"] == 1
    assert "order_id" not in seen
    assert job_case.db.events[-1] == "CLIENT_CLOSE"


@pytest.mark.parametrize(
    "hint",
    [None, [], "order-id", ("order-id",), (str(uuid4()), str(uuid4())), (True,), ({},)],
)
def test_preference_rejects_arbitrary_identity_before_database(hint):
    selected = dispatch_case()

    def forbidden():
        pytest.fail("invalid hint must fail before opening database")

    selected.db.connect = forbidden
    with pytest.raises(ValueError, match="^TYPED_DISPATCH_SIGNAL_HINT_INVALID$"):
        invoke_dispatch(selected, preferred_signals=hint)


def priority_selector(monkeypatch, selected, matching):
    original = selected.db.execute

    def execute(sql, params=()):
        if sql.startswith("SELECT o.order_id::text FROM v2_signal_receipts"):
            selected.db.statements.append((sql, params))
            return Rows((matching,) for _ in [1]) if matching else Rows()
        return original(sql, params)

    monkeypatch.setattr(selected.db, "execute", execute)


def test_new_preparation_precedes_expired_fair_cursor_head(monkeypatch):
    selected = dispatch_case()
    selected.db.orders = ["a-expired", "z-new"]
    identity = str(uuid4())
    priority_selector(monkeypatch, selected, "z-new")
    assert invoke_dispatch(selected, limit=1, preferred_signals=(identity,)) == {
        "z-new": "ACKNOWLEDGED"
    }
    assert selected.seen == ["z-new"]
    query, args = next(
        row
        for row in selected.db.statements
        if row[0].startswith("SELECT o.order_id::text FROM v2_signal_receipts")
    )
    scope = selected.config.entry.binding.scope
    assert args == (
        StrategyScope(
            **asdict(scope), producer=selected.config.entry.producer
        ).consumer,
        identity,
        *asdict(scope).values(),
        selected.config.entry.producer,
    )
    assert "r.outcome='INTENT'" in query
    assert "i.intent_id=r.intent_id" in query
    assert "i.signal_id=r.signal_id" in query
    assert "o.episode_id=i.intent_id" in query
    assert "i.producer=%s" in query
    assert "e.snapshot ? 'strategy_plan'" in query
    assert "o.leg='OPEN' AND o.status='PREPARED'" in query
    assert selected.db.cursor == "z-new"


def test_unmatched_hint_retains_bounded_fair_historical_path(monkeypatch):
    selected = dispatch_case()
    selected.db.orders = ["a", "b", "c"]
    priority_selector(monkeypatch, selected, None)
    identity = str(uuid4())
    for expected in ("a", "b", "c", "a"):
        assert invoke_dispatch(selected, limit=1, preferred_signals=(identity,)) == {
            expected: "ACKNOWLEDGED"
        }
    assert selected.seen == ["a", "b", "c", "a"]


@pytest.mark.parametrize("failure", ["stop", "fence", "commit"])
def test_priority_hint_cannot_bypass_stop_fence_or_checkpoint_failure(
    monkeypatch, failure
):
    selected = dispatch_case()
    selected.db.orders = ["new"]
    priority_selector(monkeypatch, selected, "new")
    if failure == "stop":
        selected.stop.set()
    elif failure == "fence":
        selected.guard.failure = ValueError("OLD_ROUTE")
    else:
        selected.db.cursor_failure = ValueError("COMMIT_UNKNOWN")
    with pytest.raises(ValueError):
        invoke_dispatch(selected, limit=1, preferred_signals=(str(uuid4()),))
    assert selected.seen == []


def test_priority_dispatch_ambiguous_result_never_retries_same_call(monkeypatch):
    selected = dispatch_case()
    selected.db.orders = ["new", "other"]
    priority_selector(monkeypatch, selected, "new")

    def ambiguous(order):
        selected.seen.append(order)
        raise OSError("ambiguous-submit-must-be-reconciled")

    selected.runtime.execution.dispatch = ambiguous
    assert invoke_dispatch(selected, limit=1, preferred_signals=(str(uuid4()),)) == {
        "new": "RECONCILIATION_REQUIRED"
    }
    assert selected.seen == ["new"]


def configured_from(selected, monkeypatch):
    spec = selected.deployment.spec
    monkeypatch.setattr(runtime, "SPEC", spec)
    entry = EntryJobSpec(
        selected.binding,
        selected.deployment.instance_id,
        (spec,),
        (spec.entry_handler,),
        (spec.exit_handler,),
        (spec.plan_schema,),
    )
    return runtime.StrategyJobConfig(entry, entries_enabled=True)


def test_real_typed_preparation_yields_after_verified_ack(fenced):
    selected = case(fenced)
    state = selected.worker._load(selected.identity)
    snapshot = {
        **state.snapshot,
        "expires_at_ms": state.snapshot["expires_at_ms"] + 1000,
    }
    later = Signals(fenced.admin).admit(
        source="tv_bridge",
        environment=selected.plan.scope.environment,
        request_key="qa-later-candidate",
        snapshot=snapshot,
    )
    selected.worker.store.freeze(
        replace(
            state.candidate,
            signal_id=later,
            signal_digest=digest(canonical(snapshot)),
            action="IGNORED",
            plan=None,
            features_json="{}",
            expires_at_ms=snapshot["expires_at_ms"],
        )
    )
    outcome = run(fenced, selected, limit=40, stop_on_prepared=True)
    assert outcome["signals"] == {selected.identity: "PREPARED"}
    assert outcome["diagnostics"]["stop_reason"] == "PREPARED_YIELD"
    with fenced.admin() as conn:
        assert conn.execute(
            "SELECT completed_at IS NOT NULL,lease_token IS NULL "
            "FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=%s",
            (selected.worker.scope.consumer, selected.identity),
        ).fetchone() == (True, True)
        assert conn.execute(
            "SELECT attempts FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=%s",
            (selected.worker.scope.consumer, later),
        ).fetchone() == (0,)
    assert run(fenced, selected, limit=40)["signals"] == {later: "IGNORED"}


def real_dispatch_case(fenced, monkeypatch):
    selected = case(fenced)
    assert run(fenced, selected, stop_on_prepared=True)["signals"] == {
        selected.identity: "PREPARED"
    }
    config = configured_from(selected, monkeypatch)
    seen = []
    execution = SimpleNamespace(
        scope=selected.plan.scope,
        execution=SimpleNamespace(
            dispatch=lambda order: seen.append(order) or "ACKNOWLEDGED"
        ),
    )
    with fenced.admin() as conn:
        conn.execute(
            (ROOT / "db/migrations/20261126_strategy_dispatch_cursors.sql").read_text()
        )
        order = conn.execute(
            "SELECT o.order_id::text,o.version FROM v2_signal_receipts r "
            "JOIN v2_orders o ON o.episode_id=r.intent_id "
            "WHERE r.consumer=%s AND r.signal_id=%s",
            (selected.worker.scope.consumer, selected.identity),
        ).fetchone()
    kwargs = {
        "runtime": execution,
        "config": config,
        "guard": create_execution_guard(fenced.admin, **selected.binding.guard_args),
        "stop": selected.stop,
        "limit": 1,
        "preferred_signals": (selected.identity,),
    }
    return SimpleNamespace(
        selected=selected, kwargs=kwargs, order=order, seen=seen, execution=execution
    )


def test_real_receipt_resolves_original_order_and_terminal_never_resubmits(
    fenced, monkeypatch
):
    value = real_dispatch_case(fenced, monkeypatch)
    assert runtime.dispatch_prepared(fenced.admin, **value.kwargs) == {
        value.order[0]: "ACKNOWLEDGED"
    }
    assert value.seen == [value.order[0]]
    assert Orders(fenced.admin).transition(
        value.order[0],
        expected_version=value.order[1],
        status="CANCELLED",
        evidence={"reason": "QA unsent terminal"},
    )
    assert runtime.dispatch_prepared(fenced.admin, **value.kwargs) == {}
    assert value.seen == [value.order[0]]


@pytest.mark.parametrize("foreign", ["account", "consumer"])
def test_real_foreign_hint_cannot_select_other_account_or_strategy(
    fenced, monkeypatch, foreign
):
    value = real_dispatch_case(fenced, monkeypatch)
    with monkeypatch.context() as changed:
        if foreign == "account":
            changed.setattr(
                financial,
                "SCOPE",
                replace(financial.SCOPE, account_id="foreign-qa-account"),
            )
        else:
            original_binding, original_material = financial.binding, financial.material
            changed.setattr(
                financial,
                "binding",
                lambda **kwargs: replace(
                    original_binding(**kwargs), instance_id="foreign-strategy"
                ),
            )
            changed.setattr(
                financial,
                "material",
                lambda **kwargs: original_material(
                    **kwargs, plan_changes={"symbol": "ETHUSDT"}
                ),
            )
        # The primary fixture already installed this schema. Build a second
        # independently admitted account/strategy without replaying its one-shot
        # migration; the foreign signal, frozen plan and order are all real PG.
        binding, plan, _, _ = financial.material()
        financial.publish(fenced.admin, binding)
        financial.risk(fenced.admin)
        candidate = frozen_candidate(fenced.admin, binding, plan)
        store = StrategyEntryStore(fenced.admin)
        store.freeze(candidate)
        identity = candidate.signal_id
        worker = TypedEntryWorker(
            fenced.admin,
            financial.REGISTRY,
            scope=StrategyScope(**asdict(plan.scope), producer=binding.instance_id),
            source=candidate.source,
            store=store,
            clock_ms=lambda: plan.decided_at_ms + 1,
        )
        foreign_result = worker.consume(identity, context={})
    assert foreign_result["status"] == "PREPARED"
    assert foreign_result["order_id"] != value.order[0]
    assert runtime.dispatch_prepared(
        fenced.admin, **{**value.kwargs, "preferred_signals": (identity,)}
    ) == {value.order[0]: "ACKNOWLEDGED"}
    assert value.seen == [value.order[0]]
    with fenced.admin() as conn:
        assert conn.execute(
            "SELECT status FROM v2_orders WHERE order_id=%s",
            (foreign_result["order_id"],),
        ).fetchone() == ("PREPARED",)


@pytest.mark.parametrize("state", ["SUBMITTING", "UNKNOWN"])
def test_real_ambiguous_order_is_not_selected_or_reposted(fenced, monkeypatch, state):
    value = real_dispatch_case(fenced, monkeypatch)

    class SimulatedProcessDeath(BaseException):
        pass

    submitted = []

    def fail_after_cas(order):
        submitted.append(order["order_id"])
        if state == "SUBMITTING":
            raise SimulatedProcessDeath()
        raise OSError("QA ambiguous response")

    executor = financial.executor(fenced.admin, submit=fail_after_cas)
    if state == "SUBMITTING":
        with pytest.raises(SimulatedProcessDeath):
            executor.dispatch(value.order[0])
    else:
        assert executor.dispatch(value.order[0]) == "UNKNOWN"
    assert submitted == [value.order[0]]
    with fenced.admin() as conn:
        assert conn.execute(
            "SELECT status FROM v2_orders WHERE order_id=%s", (value.order[0],)
        ).fetchone() == (state,)
    assert runtime.dispatch_prepared(fenced.admin, **value.kwargs) == {}
    assert value.seen == []
    assert submitted == [value.order[0]]


def test_real_stop_after_priority_selection_prevents_checkpoint_and_dispatch(
    fenced, monkeypatch
):
    value = real_dispatch_case(fenced, monkeypatch)
    selected = False

    class ObserveSelection:
        def __init__(self, conn):
            self.conn = conn

        def __getattr__(self, name):
            return getattr(self.conn, name)

        def execute(self, statement, *args, **kwargs):
            nonlocal selected
            result = self.conn.execute(statement, *args, **kwargs)
            if isinstance(statement, str) and statement.startswith(
                "SELECT o.order_id::text FROM v2_signal_receipts"
            ):
                selected = True
            return result

    @contextmanager
    def stop_after_commit():
        with fenced.admin() as conn:
            yield ObserveSelection(conn)
        if selected:
            value.selected.stop.set()

    assert runtime.dispatch_prepared(stop_after_commit, **value.kwargs) == {}
    assert selected is True
    assert value.seen == []
    with fenced.admin() as conn:
        assert conn.execute(
            "SELECT count(*) FROM v2_strategy_dispatch_cursors"
        ).fetchone() == (0,)
        assert conn.execute(
            "SELECT status FROM v2_orders WHERE order_id=%s", (value.order[0],)
        ).fetchone() == ("PREPARED",)
