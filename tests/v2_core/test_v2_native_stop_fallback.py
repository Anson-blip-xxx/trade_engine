"""Real PG journal and fake venue checks for stalled native-stop reductions."""

import json
from contextlib import contextmanager
from dataclasses import replace
from decimal import Decimal
from types import SimpleNamespace

import pytest
from test_v2_strategy_exit import setup as strategy_setup
from test_v2_strategy_protection import SCOPE

from services.v2_directional_exit import DirectionalExitStage
from tests.support.v2_admission import database as database_fixture
from v2_core.protection_supervisor import ProtectionAlertProjector
from v2_core.runner import ExchangeObservation
from v2_core.runtime_policy import PolicyStore
from v2_core.state import BusinessState

database = database_fixture


def case(database, *, side="BUY", filled=".005"):
    crossed = "89" if side == "BUY" else "111"
    _, plan, episode, opening, data, venue, stage = strategy_setup(
        database, side=side, filled=filled, mark=crossed
    )
    value = SimpleNamespace(
        connect=database,
        plan=plan,
        episode=episode,
        opening=opening,
        data=data,
        venue=venue,
        stage=stage,
        tick=stage.clock(),
        mark=crossed,
        crossed=crossed,
    )
    value.clock = lambda: value.tick
    value.observe = lambda symbol: {
        "symbol": symbol,
        "environment": "SANDBOX",
        "observed_at_ms": value.tick,
        "mark_price": value.mark,
        "exit_fee_rate": ".0004",
    }
    stage.clock = value.clock
    stage.observe = value.observe
    stage.audit.inventory.clock_ms = value.clock
    stage.runtime.clock_ms = value.clock
    assert (
        not PolicyStore(database, SCOPE).read().values["exit.symbol_isolation_enabled"]
    )
    return value


def saved(value):
    record = BusinessState(value.connect).read(value.stage._key(value.episode))
    assert record is not None
    return json.loads(record.payload_json)


def closes(value):
    return [
        order
        for order in value.data.trace(value.episode)["orders"]
        if order["leg"] == "CLOSE"
    ]


def cycle(value):
    result = value.stage.run_once()
    assert value.episode in result.get("exits", {}), result
    return result["exits"][value.episode]


def restart(value):
    previous = value.stage
    value.stage = DirectionalExitStage(
        value.connect,
        value.venue,
        runtime=previous.runtime,
        scope=SCOPE,
        observe=value.observe,
        clock_ms=value.clock,
        reference=lambda _: {},
        allow_writes=previous.allow_writes,
    )


def patch_policy(value, changes):
    store = PolicyStore(value.connect, SCOPE)
    return store.patch(
        changes,
        expected_version=store.read().version,
        reason="isolated QA native-stop fallback policy",
    )


def alerts(value):
    with value.connect() as conn:
        return conn.execute(
            "SELECT dedup_key,payload FROM v2_operational_outbox "
            "WHERE event_type='PROTECTION_RECOVERY' "
            "AND payload->>'status'='NATIVE_STOP_STALLED' ORDER BY created_at,event_id"
        ).fetchall()


def prime(value):
    assert cycle(value)["status"] == "WAIT_NATIVE_STOP"
    assert saved(value)["native_stop_boundary"]["status"] == "GRACE"
    assert saved(value)["native_stop_boundary"]["samples"] == 1
    assert not value.venue.order_writes
    value.tick += 30000


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_crossed_native_stop_survives_restart_and_closes_only_filled_residual(
    database, side
):
    value = case(database, side=side)
    prime(value)
    first = saved(value)["native_stop_boundary"]
    restart(value)
    result = cycle(value)
    assert result["status"] == "DISPATCHED", result
    assert result["reason"] == "NATIVE_STOP_TIMEOUT"
    assert result["outcome"] == "ACKNOWLEDGED"
    assert Decimal(result["quantity"]) == Decimal(".005")
    assert result["symbol_reduction"]["status"] == "SYMBOL_REDUCTION_READY"
    boundary = saved(value)["native_stop_boundary"]
    assert boundary["first_observed_ms"] == first["first_observed_ms"]
    assert boundary["samples"] == 2
    assert boundary["status"] == "OVERDUE"
    assert len(value.venue.order_writes) == 1
    wire = value.venue.order_writes[0]
    assert wire["reduceOnly"] == "true"
    assert wire["side"] == value.plan.exit_side
    assert Decimal(wire["quantity"]) == Decimal(".005")
    assert len(value.venue.writes) == 1
    assert all(parent["algoStatus"] == "NEW" for parent in value.venue.parents.values())
    close = closes(value)
    assert len(close) == 1
    assert close[0]["request_key"] == "exit:full:native-stop-timeout"
    assert close[0]["request_evidence"]["reason"] == "NATIVE_STOP_TIMEOUT"
    assert len(alerts(value)) == 1
    value.stage.run_once()
    restart(value)
    value.stage.run_once()
    assert len(value.venue.order_writes) == 1
    assert len(closes(value)) == 1


@pytest.mark.parametrize("trigger_at", ["risk_check", "market_recheck"])
def test_native_trigger_during_dispatch_fails_final_check_without_symbol_isolation(
    database, monkeypatch, trigger_at
):
    value = case(database)
    prime(value)
    checked, triggered = [], []
    original = value.stage._revalidate_reduction

    def record_check(*args, **kwargs):
        result = original(*args, **kwargs)
        checked.append(result)
        return result

    def trigger():
        for parent in value.venue.parents.values():
            parent["algoStatus"] = "TRIGGERING"
        triggered.append(True)

    if trigger_at == "risk_check":

        def risk_check(_):
            trigger()
            return True

        value.stage.runtime.risk_check = risk_check
    else:

        def observe(symbol):
            if not triggered and any(
                order["status"] == "SUBMITTING" for order in closes(value)
            ):
                trigger()
            return value.observe(symbol)

        value.stage.observe = observe
    monkeypatch.setattr(value.stage, "_revalidate_reduction", record_check)
    result = cycle(value)
    assert triggered and checked, result
    assert checked == [False]
    assert result["outcome"] == "REJECTED", result
    assert not value.venue.order_writes
    assert [order["status"] for order in closes(value)] == ["REJECTED"]


@pytest.mark.parametrize("recross_at", ["preflight", "final_check"])
def test_fresh_uncrossed_preflight_clears_timer_before_a_later_crossing(
    database, recross_at
):
    value = case(database)
    prime(value)
    recrossed = []

    def observe(symbol):
        ready = saved(value)["decision"]["reason"] == "NATIVE_STOP_TIMEOUT"
        if recross_at == "final_check":
            ready = ready and any(
                order["status"] == "SUBMITTING" for order in closes(value)
            )
        if ready and not recrossed:
            value.tick += 1
            value.mark = "100"
            recrossed.append(True)
        return value.observe(symbol)

    value.stage.observe = observe
    result = cycle(value)
    assert recrossed, result
    assert result["status"] == "BLOCKED", result
    assert not value.venue.order_writes
    assert saved(value)["native_stop_boundary"] is None
    value.stage.observe = value.observe
    value.mark = value.crossed
    value.tick += 1
    result = cycle(value)
    assert result["status"] == "WAIT_NATIVE_STOP", result
    boundary = saved(value)["native_stop_boundary"]
    assert boundary["first_observed_ms"] == value.tick
    assert boundary["samples"] == 1
    assert boundary["status"] == "GRACE"
    assert not value.venue.order_writes


def test_quote_older_than_durable_reset_cannot_restart_or_mature_the_timer(database):
    value = case(database)
    prime(value)
    recrossed = []

    def recross_before_dispatch(symbol):
        if (
            saved(value)["decision"]["reason"] == "NATIVE_STOP_TIMEOUT"
            and not recrossed
        ):
            value.tick += 1000
            value.mark = "100"
            recrossed.append(True)
        return value.observe(symbol)

    value.stage.observe = recross_before_dispatch
    assert cycle(value)["status"] == "BLOCKED"
    reset = saved(value)
    assert recrossed and reset["native_stop_boundary"] is None
    reset_at = reset["native_stop_reset_observation"]["observed_at_ms"]
    assert reset_at == value.tick
    checkpoint = value.stage.store.read(value.stage._key(value.episode))
    queued = alerts(value)
    value.mark = value.crossed
    older_quote = reset_at - 500
    value.stage.observe = lambda symbol: {
        **value.observe(symbol),
        "observed_at_ms": older_quote,
    }
    for _ in range(2):
        value.tick += 1
        assert 0 <= value.tick - older_quote < 10000
        result = cycle(value)
        assert result == {
            "status": "BLOCKED",
            "error_code": "NATIVE_STOP_BOUNDARY_OBSERVATION_REGRESSION",
        }
        assert saved(value) == reset
        assert value.stage.store.read(value.stage._key(value.episode)) == checkpoint
        assert not closes(value)
        assert not value.venue.order_writes
        assert alerts(value) == queued
    value.tick += 1
    value.stage.observe = value.observe
    assert cycle(value)["status"] == "WAIT_NATIVE_STOP"
    boundary = saved(value)["native_stop_boundary"]
    assert boundary["first_observed_ms"] == value.tick
    assert boundary["last_observed_ms"] == value.tick
    assert boundary["samples"] == 1
    assert boundary["status"] == "GRACE"
    assert not value.venue.order_writes


def test_scanner_recross_rejects_older_fresh_quote_before_restarting_grace(database):
    value = case(database)
    prime(value)
    value.tick += 1000
    value.mark = "100"
    assert cycle(value)["status"] == "WAIT"
    reset = saved(value)
    assert reset["native_stop_boundary"] is None
    reset_at = reset["observation"]["observed_at_ms"]
    assert reset_at == value.tick
    checkpoint = value.stage.store.read(value.stage._key(value.episode))
    queued = alerts(value)

    value.mark = value.crossed
    older_quote = reset_at - 500
    value.stage.observe = lambda symbol: {
        **value.observe(symbol),
        "observed_at_ms": older_quote,
    }
    for _ in range(2):
        value.tick += 1
        assert 0 <= value.tick - older_quote < 10000
        assert cycle(value) == {
            "status": "BLOCKED",
            "error_code": "NATIVE_STOP_BOUNDARY_OBSERVATION_REGRESSION",
        }
        assert saved(value) == reset
        assert value.stage.store.read(value.stage._key(value.episode)) == checkpoint
        assert not closes(value)
        assert not value.venue.order_writes
        assert alerts(value) == queued

    value.tick += 1
    value.stage.observe = value.observe
    assert cycle(value)["status"] == "WAIT_NATIVE_STOP"
    boundary = saved(value)["native_stop_boundary"]
    assert boundary["first_observed_ms"] == value.tick
    assert boundary["last_observed_ms"] == value.tick
    assert boundary["samples"] == 1
    assert boundary["status"] == "GRACE"
    assert not closes(value)
    assert not value.venue.order_writes


@pytest.mark.parametrize("disabled", ["writes", "emergency_policy"])
def test_disabled_fallback_keeps_native_stop_and_emits_diagnostic_only(
    database, disabled
):
    value = case(database)
    if disabled == "writes":
        value.stage.allow_writes = False
    else:
        patch_policy(value, {"protection.emergency_exit_enabled": False})
    prime(value)
    result = cycle(value)
    assert result["status"] == (
        "ACTION_DISABLED" if disabled == "writes" else "BLOCKED"
    )
    assert result["reason"] == (
        "NATIVE_STOP_TIMEOUT"
        if disabled == "writes"
        else "NATIVE_STOP_FALLBACK_DISABLED"
    )
    assert saved(value)["native_stop_boundary"]["status"] == "OVERDUE"
    assert not closes(value)
    assert not value.venue.order_writes
    assert len(value.venue.writes) == 1
    queued = alerts(value)
    assert len(queued) == 1
    assert queued[0][1]["fallback_enabled"] is False


def test_rejected_fallback_requires_a_new_quote_and_keeps_retry_identity(database):
    value = case(database)
    prime(value)
    original = value.stage.runtime.execution.submit
    submitted = []

    def reject(order):
        submitted.append(order["client_order_id"])
        return ExchangeObservation(
            order["client_order_id"],
            "REJECTED",
            evidence={"reason": "QA_CONFIRMED_REJECT"},
        )

    value.stage.runtime.execution.submit = reject
    assert cycle(value)["outcome"] == "REJECTED"
    assert cycle(value)["reason"] == "REJECTED_EXIT_AWAITING_FRESH_OBSERVATION"
    assert len(submitted) == 1
    assert not value.venue.order_writes
    value.stage.runtime.execution.submit = original
    value.tick += 1
    result = cycle(value)
    assert result["outcome"] == "ACKNOWLEDGED", result
    assert len(value.venue.order_writes) == 1
    assert value.venue.order_writes[0]["newClientOrderId"] != submitted[0]
    assert {order["request_key"] for order in closes(value)} == {
        "exit:full:native-stop-timeout",
        "exit:full:native-stop-timeout:retry:1",
    }
    value.stage.run_once()
    assert len(value.venue.order_writes) == 1


def test_unknown_fallback_is_recovered_without_a_new_order_after_restart(database):
    value = case(database)
    prime(value)
    submitted = []

    def ambiguous(order):
        submitted.append(order["client_order_id"])
        raise TimeoutError("fake venue lost the submission response")

    value.stage.runtime.execution.submit = ambiguous
    value.stage.runtime.execution.query = lambda _: None
    result = cycle(value)
    assert result["outcome"] == "UNKNOWN", result
    assert len(submitted) == 1
    for _ in range(2):
        value.tick += 30000
        restart(value)
        result = value.stage.run_once()
        assert result["reason"] == "CLOSE_RECOVERY_PENDING", result
    assert len(submitted) == 1
    assert len(closes(value)) == 1
    assert closes(value)[0]["status"] == "UNKNOWN"
    assert not value.venue.order_writes


def test_alerts_are_account_scoped_and_deduplicate_changing_quotes_per_interval(
    database,
):
    value = case(database)
    value.stage.allow_writes = False
    began = value.tick
    prime(value)
    assert cycle(value)["status"] == "ACTION_DISABLED"
    for offset in (30001, 60000, 120000, 180000, 240000, 299999):
        value.tick = began + offset
        value.mark = "88" if offset % 2 else "89"
        assert cycle(value)["status"] == "ACTION_DISABLED"
    assert len(alerts(value)) == 1
    value.tick = began + 300000
    assert cycle(value)["status"] == "ACTION_DISABLED"
    assert len(alerts(value)) == 2
    delivered = []

    def sink(*args):
        delivered.append(args)
        return True

    other = ProtectionAlertProjector(
        database, scope=replace(SCOPE, account_id="other-account"), sink=sink
    )
    assert other.run_scheduled_batch()["claimed"] == 0
    projector = ProtectionAlertProjector(database, scope=SCOPE, sink=sink)
    assert projector.run_scheduled_batch()["delivered"] == 2
    assert projector.run_scheduled_batch()["claimed"] == 0
    assert len(delivered) == 2
    assert not value.venue.order_writes


def test_alert_insert_failure_cannot_block_verified_reduce_only_dispatch(database):
    value = case(database)
    prime(value)
    failed_inserts = []

    class WithoutAlertInsert:
        def __init__(self, connection):
            self.connection = connection

        def __getattr__(self, name):
            return getattr(self.connection, name)

        def execute(self, query, *args, **kwargs):
            is_outbox = "INSERT INTO v2_operational_outbox" in str(query)
            if is_outbox and "'PROTECTION_RECOVERY'" in str(query):
                failed_inserts.append(True)
                raise RuntimeError("isolated QA outbox unavailable")
            return self.connection.execute(query, *args, **kwargs)

    @contextmanager
    def without_alert_insert():
        with database() as connection:
            yield WithoutAlertInsert(connection)

    value.stage.connect = without_alert_insert
    result = cycle(value)
    assert result["outcome"] == "ACKNOWLEDGED", result
    assert failed_inserts == [True]
    assert len(value.venue.order_writes) == 1
    assert value.venue.order_writes[0]["reduceOnly"] == "true"
    assert alerts(value) == []


def test_timer_policy_change_starts_new_grace_instead_of_reusing_old_elapsed(
    database,
):
    value = case(database)
    prime(value)
    prior = saved(value)["native_stop_boundary"]
    patch_policy(value, {"protection.native_stop_grace_ms": 60000})
    assert cycle(value)["status"] == "WAIT_NATIVE_STOP"
    reset = saved(value)["native_stop_boundary"]
    assert reset["binding_digest"] != prior["binding_digest"]
    assert reset["first_observed_ms"] == value.tick
    assert reset["samples"] == 1
    assert not value.venue.order_writes
    value.tick += 60000
    assert cycle(value)["outcome"] == "ACKNOWLEDGED"
    assert len(value.venue.order_writes) == 1
