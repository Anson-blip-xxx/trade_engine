"""Current-signal maintenance shortcut: pure routing, never entry authority."""

from dataclasses import replace
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from services.v2_strategy_candidate_producer import CandidateProducer
from services.v2_strategy_entry_job import _entry_state_before_candidate
from services.v2_strategy_signal_maintenance import (
    MaintainedEntryStore,
    SignalMaintenance,
)
from tests.v2_core.test_v2_settlement_execution_fence import database, fenced
from v2_core.evidence import canonical
from v2_core.strategy import StrategyScope
from v2_core.strategy_entry_worker import (
    EntryReceipt,
    EntrySignalState,
    TypedEntryWorker,
)

__all__ = ["database", "fenced"]
IDENTITY = "00000000-0000-0000-0000-000000000011"
OTHER_IDENTITY = "00000000-0000-0000-0000-000000000012"


def state(*, now=1100, source="s3", event="TREND_UP", **changes):
    snapshot = {
        "observed_at": 1000,
        "expires_at_ms": 2000,
        "symbol": "BTCUSDT",
        "signal": event,
        "features": {},
    }
    return EntrySignalState(
        **{
            "signal_id": IDENTITY,
            "source": source,
            "environment": "SANDBOX",
            "snapshot_json": canonical(snapshot),
            "now_ms": now,
            **changes,
        }
    )


@pytest.fixture
def scene():
    """Only owned read/maintenance ports are spies; no database or venue."""
    scope = StrategyScope("BINANCE", "qa-current", "SANDBOX", "FUTURES", "typed-qa")
    worker = object.__new__(TypedEntryWorker)
    worker.scope, worker.source = scope, "s3"
    worker._load = Mock(return_value=state())
    port = object.__new__(SignalMaintenance)
    port.scope, port.source, port.stop = scope, "s3", Event()
    port.store = MaintainedEntryStore(lambda: pytest.fail("must not connect"))
    port.maintain = Mock()
    return SimpleNamespace(worker=worker, port=port)


def before(scene, *, has_producer=True, maintenance=None):
    return _entry_state_before_candidate(
        scene.worker,
        scene.port if maintenance is None else maintenance,
        IDENTITY,
        has_producer=has_producer,
    )


@pytest.mark.parametrize("source", ["quant", "s3", "tv_bridge", "s2"])
@pytest.mark.parametrize("now", [1000, 1100, 1999])
def test_current_exact_scoped_worker_skips_only_empty_maintenance(scene, source, now):
    scene.worker.source = scene.port.source = source
    expected = state(now=now, source=source)
    scene.worker._load.return_value = expected
    assert before(scene) is expected
    scene.worker._load.assert_called_once_with(IDENTITY)
    scene.port.maintain.assert_not_called()


@pytest.mark.parametrize("now", [0, 999, 2000, 2001])
def test_future_and_expired_keep_original_maintenance_then_reload(scene, now):
    initial = state(now=now)
    reloaded = state(now=now + 1)
    scene.worker._load.side_effect = [initial, reloaded]
    assert before(scene) is reloaded
    assert scene.worker._load.call_count == 2
    scene.port.maintain.assert_called_once_with(IDENTITY)


def test_event_end_keeps_maintenance_even_when_current(scene):
    scene.worker._load.return_value = state(event="EVENT_END")
    before(scene)
    assert scene.worker._load.call_count == 2
    scene.port.maintain.assert_called_once_with(IDENTITY)


def test_no_candidate_producer_keeps_maintenance_only_protocol(scene):
    before(scene, has_producer=False)
    assert scene.worker._load.call_count == 2
    scene.port.maintain.assert_called_once_with(IDENTITY)


def test_generic_adapter_cannot_opt_itself_into_shortcut(scene):
    generic = SimpleNamespace(maintain=Mock(), inspect_current_entry=Mock())
    before(scene, maintenance=generic)
    generic.inspect_current_entry.assert_not_called()
    generic.maintain.assert_called_once_with(IDENTITY)
    assert scene.worker._load.call_count == 2


def test_subclass_maintenance_retains_original_injected_protocol(scene):
    class SpecializedMaintenance(SignalMaintenance):
        pass

    generic = object.__new__(SpecializedMaintenance)
    generic.maintain, generic.inspect_current_entry = Mock(), Mock()
    before(scene, maintenance=generic)
    generic.inspect_current_entry.assert_not_called()
    generic.maintain.assert_called_once_with(IDENTITY)
    assert scene.worker._load.call_count == 2


@pytest.mark.parametrize(
    "field,value", [("account_id", "other"), ("producer", "other")]
)
def test_inspection_declines_foreign_consumer_without_reading(scene, field, value):
    scene.worker.scope = replace(scene.worker.scope, **{field: value})
    assert scene.port.inspect_current_entry(scene.worker, IDENTITY) is None
    scene.worker._load.assert_not_called()


def test_inspection_declines_foreign_source_without_reading(scene):
    scene.worker.source = "quant"
    assert scene.port.inspect_current_entry(scene.worker, IDENTITY) is None
    scene.worker._load.assert_not_called()


def test_inspection_declines_duck_typed_worker_without_reading(scene):
    other = SimpleNamespace(
        scope=scene.worker.scope, source=scene.worker.source, _load=Mock()
    )
    assert scene.port.inspect_current_entry(other, IDENTITY) is None
    other._load.assert_not_called()


@pytest.mark.parametrize(
    "changed",
    [
        {"signal_id": OTHER_IDENTITY},
        {"source": "quant"},
        {"environment": "LIVE"},
    ],
)
def test_wrong_fresh_load_identity_is_not_a_skip_hint(scene, changed):
    scene.worker._load.return_value = state(**changed)
    with pytest.raises(ValueError, match="ENTRY_STATE_MISMATCH"):
        before(scene)
    scene.port.maintain.assert_not_called()


def test_unknown_state_type_is_rejected(scene):
    scene.worker._load.return_value = SimpleNamespace(**state().__dict__)
    with pytest.raises(ValueError, match="ENTRY_STATE_MISMATCH"):
        before(scene)


def test_stop_before_hint_does_not_read_or_maintain(scene):
    scene.port.stop.set()
    with pytest.raises(ValueError, match="MAINTENANCE_STOPPED"):
        before(scene)
    scene.worker._load.assert_not_called()
    scene.port.maintain.assert_not_called()


def test_stop_during_load_cannot_return_skip_hint(scene):
    def stopped(_):
        scene.port.stop.set()
        return state()

    scene.worker._load.side_effect = stopped
    with pytest.raises(ValueError, match="MAINTENANCE_STOPPED"):
        before(scene)
    scene.port.maintain.assert_not_called()


@pytest.mark.parametrize("result", [None, 0, 1, "false"])
def test_ambiguous_stop_port_fails_closed(scene, result):
    scene.port.stop = SimpleNamespace(is_set=lambda: result)
    with pytest.raises(ValueError, match="MAINTENANCE_STOPPED"):
        before(scene)
    scene.worker._load.assert_not_called()


def test_receipt_uses_existing_recovery_path_not_current_skip(scene):
    receipt = EntryReceipt("EXPIRED", "QA_RECEIPT", decision_id=OTHER_IDENTITY)
    current = state(receipt=receipt)
    scene.worker._load.return_value = current
    inspected, skip = scene.port.inspect_current_entry(scene.worker, IDENTITY)
    assert inspected is current and skip is False
    assert before(scene) is current
    scene.port.maintain.assert_not_called()


def test_frozen_candidate_uses_existing_recovery_path(scene):
    from tests.v2_core.test_v2_strategy_entry_worker import candidate_scene

    _, candidate, current = candidate_scene()
    scene.worker.scope = scene.port.scope = StrategyScope(
        candidate.binding.scope.exchange,
        candidate.binding.scope.account_id,
        candidate.binding.scope.environment,
        candidate.binding.scope.product,
        candidate.binding.instance_id,
    )
    scene.worker.source = scene.port.source = current.source
    scene.worker._load.return_value = current
    inspected, skip = scene.port.inspect_current_entry(scene.worker, current.signal_id)
    assert inspected is current and skip is False
    scene.port.maintain.assert_not_called()


@pytest.mark.parametrize("change", ["EXPIRED", "RECEIPT", "STOP"])
def test_real_producer_rechecks_after_fast_hint_and_cannot_open(scene, change):
    # Call the real producer's earliest recovery/expiry/stop checks; none of its
    # market/account/authorization ports even exist in this test.
    assert before(scene) is scene.worker._load.return_value
    producer = object.__new__(CandidateProducer)
    producer.stop = scene.port.stop
    latest = state()
    if change == "EXPIRED":
        latest = state(now=2000)
    elif change == "RECEIPT":
        latest = state(
            receipt=EntryReceipt("EXPIRED", "QA_RACE", decision_id=OTHER_IDENTITY)
        )
    else:
        producer.stop.set()
    producer._state = Mock(return_value=latest)
    result = producer.prepare(IDENTITY)
    assert result["execution_authorized"] is False
    assert result["status"] in {"DEFERRED", "RECOVERY_REQUIRED"}
    if change == "EXPIRED":
        assert result["reason"] == "STRATEGY_PRODUCER_SIGNAL_NOT_CURRENT"
        producer._state.assert_called_once_with(IDENTITY)
    elif change == "RECEIPT":
        assert result["receipt"] == "EXPIRED"
        producer._state.assert_called_once_with(IDENTITY)
    else:
        assert result["reason"] == "STRATEGY_PRODUCER_STOPPED"
        producer._state.assert_not_called()


def test_original_maintenance_failure_still_propagates(scene):
    scene.worker._load.return_value = state(event="EVENT_END")
    scene.port.maintain.side_effect = ValueError("QA_MAINTENANCE_FAILURE")
    with pytest.raises(ValueError, match="QA_MAINTENANCE_FAILURE"):
        before(scene)
    assert scene.worker._load.call_count == 1


def _real_case(fenced):
    from tests.v2_core.test_v2_strategy_candidate_builder import policy
    from tests.v2_core.test_v2_strategy_candidate_producer import (
        scene as producer_scene,
    )
    from tests.v2_core.test_v2_strategy_entry_job import ROOT

    selected = producer_scene(
        fenced,
        builder_policy=policy(min_volume_ratio="99999", max_structure_age_ms=1800000),
    )
    with fenced.admin() as conn:
        conn.execute(
            (
                ROOT / "db/migrations/20261126_strategy_maintenance_cursors.sql"
            ).read_text()
        )
    return selected


def _real_maintenance(connect, selected):
    return SignalMaintenance(
        connect,
        binding=selected.binding,
        producer=selected.deployment.instance_id,
        source=selected.producer.source,
        stop=selected.producer.stop,
        guard=selected.producer.guard,
    )


def _real_run(connect, selected, maintenance, clock_ms):
    from services.v2_strategy_entry_job import run_entry_work
    from tests.v2_core import test_v2_strategy_deployment_execution as financial

    return run_entry_work(
        connect,
        binding=selected.binding,
        registry=financial.REGISTRY,
        producer=selected.deployment.instance_id,
        source=selected.producer.source,
        stop=selected.producer.stop,
        clock_ms=clock_ms,
        candidate_producer=selected.producer,
        maintenance=maintenance,
        store_factory=MaintainedEntryStore,
        limit=1,
        budget_ms=5000,
    )


def test_real_pg_batch_saves_exactly_two_state_reads_and_empty_lock_transaction(
    fenced, monkeypatch
):
    from tests.v2_core.test_v2_strategy_candidate_producer import now
    from v2_core.strategy_entry_store import StrategyEntryStore

    selected = _real_case(fenced)
    port = _real_maintenance(fenced.admin, selected)
    calls = {"reads": 0, "maintenance": 0}
    original_read, original_maintain = StrategyEntryStore.read, port.maintain

    def counted_read(self, conn, **kwargs):
        if kwargs["signal_id"] == selected.identity:
            calls["reads"] += 1
        return original_read(self, conn, **kwargs)

    def counted_maintain(identity):
        calls["maintenance"] += 1
        return original_maintain(identity)

    monkeypatch.setattr(StrategyEntryStore, "read", counted_read)
    monkeypatch.setattr(port, "maintain", counted_maintain)
    # The injected generic protocol is the pre-change baseline. It must still
    # execute maintain + reload, even though it delegates to the same real port.
    baseline = _real_run(
        fenced.admin,
        selected,
        SimpleNamespace(maintain=port.maintain),
        lambda: now(fenced.admin),
    )
    assert baseline["signals"] == {selected.identity: "DEFERRED"}
    assert baseline["expected_waits"] == {selected.identity: "VOLUME_UNCONFIRMED"}
    baseline_reads = calls["reads"]
    assert calls["maintenance"] == 1
    with fenced.admin() as conn:
        conn.execute(
            "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()-interval '1 second' "
            "WHERE consumer=%s AND signal_id=%s",
            (port.scope.consumer, selected.identity),
        )
    calls.update(reads=0, maintenance=0)
    fast = _real_run(fenced.admin, selected, port, lambda: now(fenced.admin))
    assert fast["signals"] == baseline["signals"]
    assert fast["expected_waits"] == baseline["expected_waits"]
    assert calls["reads"] == baseline_reads - 2
    assert calls["maintenance"] == 0
    assert selected.calls == ["market", "market"]
    with fenced.admin() as conn:
        assert conn.execute("SELECT count(*) FROM v2_orders").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)


@pytest.mark.parametrize("race", ["EXPIRY", "RECEIPT"])
def test_real_pg_batch_rechecks_expiry_or_committed_receipt_after_fast_probe(
    fenced, monkeypatch, race
):
    from services.v2_strategy_entry_job import entry_transaction
    from tests.v2_core.test_v2_strategy_candidate_producer import now
    from tests.v2_core.test_v2_strategy_prepare import at_database_time

    selected = _real_case(fenced)
    tick = [now(fenced.admin)]

    def connect():
        return at_database_time(fenced.admin, tick[0])()

    producer = selected.producer
    producer.connect = connect
    producer.store = MaintainedEntryStore(connect)
    producer.store_factory = MaintainedEntryStore
    producer.write = entry_transaction(
        connect, binding=producer.binding, guard=producer.guard, stop=producer.stop
    )
    port = _real_maintenance(connect, selected)
    original_inspect = port.inspect_current_entry
    checks = []

    def raced_inspect(worker, identity):
        result = original_inspect(worker, identity)
        assert result is not None and result[1] is True
        checks.append("fast_probe")
        # The signal row is immutable. Only this QA connection's DB-clock
        # observation advances; production connections/clocks are never used.
        tick[0] = selected.snapshot["expires_at_ms"] + 1
        if race == "RECEIPT":
            other_connection = _real_maintenance(connect, selected)
            assert other_connection.maintain(identity)["status"] == "EXPIRED"
            checks.append("separate_connection_receipt_commit")
        return result

    monkeypatch.setattr(port, "inspect_current_entry", raced_inspect)
    monkeypatch.setattr(
        port, "maintain", Mock(side_effect=AssertionError("empty sweep"))
    )
    result = _real_run(connect, selected, port, lambda: tick[0])
    assert result["execution_authorized"] is False
    assert result["signals"] == {
        selected.identity: "EXPIRED" if race == "RECEIPT" else "DEFERRED"
    }
    assert checks[0] == "fast_probe"
    assert selected.calls == []
    port.maintain.assert_not_called()
    with fenced.admin() as conn:
        assert conn.execute("SELECT count(*) FROM v2_orders").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)
