"""Short, interruptible pre-CAS contention retries; never ambiguous POST retries."""

from dataclasses import replace
from types import SimpleNamespace

import pytest

from services import v2_strategy_runtime_job as module
from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_strategy_runtime_job import (
    Guard,
    dispatch_case,
    invoke_dispatch,
)
from tests.v2_core.test_v2_venue_readiness import SCOPE
from tests.v2_core.test_v2_venue_readiness import case as case_fixture
from v2_core.runtime import DataRuntime
from v2_core.session_lock import session_advisory_lock

database = database_fixture
case = case_fixture
__all__ = ["case", "database"]
BUSY = "DEFERRED_ACCOUNT_PROTOCOL_BUSY"


class ClockStop:
    def __init__(self, selected):
        self.now, self.stopped, self.waits = 0.0, False, []
        self.selected = selected
        self.on_wait = lambda: None

    def is_set(self):
        return self.stopped

    def set(self):
        self.stopped = True

    def wait(self, seconds):
        assert not self.selected.db.active, "never sleep inside business transaction"
        self.waits.append(seconds)
        self.now += seconds
        self.on_wait()
        return self.stopped


def setup(monkeypatch, *, budget=1000, interval=100):
    selected = dispatch_case()
    selected.config = replace(
        selected.config,
        dispatch_busy_budget_ms=budget,
        dispatch_busy_retry_ms=interval,
    )
    selected.db.orders = ["original"]
    clock = ClockStop(selected)
    selected.stop = clock
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: clock.now))
    return selected, clock


def sequence(selected, outcomes):
    outcomes = iter(outcomes)

    def dispatch(identity):
        assert not selected.db.active
        selected.seen.append(identity)
        result = next(outcomes)
        if isinstance(result, Exception):
            raise result
        return result

    selected.runtime.execution.dispatch = dispatch


def test_busy_retries_original_identity_without_new_batch_or_checkpoint(
    monkeypatch, capsys
):
    selected, clock = setup(monkeypatch)
    sequence(selected, [BUSY, BUSY, "ACKNOWLEDGED"])
    assert invoke_dispatch(selected, limit=1) == {"original": "ACKNOWLEDGED"}
    assert selected.seen == ["original"] * 3
    assert clock.waits == [0.1, 0.1]
    assert selected.db.events.count(("CHECKPOINT", "original")) == 1
    text = capsys.readouterr().out
    assert '"retry_count":2' in text and "original" not in text


@pytest.mark.parametrize(
    "outcome",
    [
        "UNKNOWN",
        "REJECTED",
        "DENIED",
        "RACE_LOST",
        "ACKNOWLEDGED",
        "FILLED",
        "RECONCILIATION_REQUIRED",
        RuntimeError("secret-detail"),
    ],
)
def test_only_exact_known_not_sent_busy_can_retry(monkeypatch, outcome):
    selected, clock = setup(monkeypatch)
    sequence(selected, [outcome])
    expected = "RECONCILIATION_REQUIRED" if isinstance(outcome, Exception) else outcome
    assert invoke_dispatch(selected) == {"original": expected}
    assert selected.seen == ["original"] and not clock.waits


@pytest.mark.parametrize("outcome", ["UNKNOWN", "REJECTED", RuntimeError("unknown")])
def test_uncertainty_after_busy_stops_without_third_attempt(monkeypatch, outcome):
    selected, clock = setup(monkeypatch)
    sequence(selected, [BUSY, outcome])
    expected = "RECONCILIATION_REQUIRED" if isinstance(outcome, Exception) else outcome
    assert invoke_dispatch(selected) == {"original": expected}
    assert selected.seen == ["original"] * 2 and clock.waits == [0.1]


def test_one_wall_budget_not_per_selected_order(monkeypatch):
    selected, clock = setup(monkeypatch, budget=250)
    selected.db.orders = ["original", "second"]
    sequence(selected, [BUSY] * 5)
    assert invoke_dispatch(selected, limit=2) == {"original": BUSY, "second": BUSY}
    assert selected.seen == ["original"] * 3 + ["second"]
    assert clock.now == pytest.approx(0.25)


def test_disabled_retry_preserves_original_single_attempt(monkeypatch):
    selected, clock = setup(monkeypatch, budget=0)
    sequence(selected, [BUSY])
    assert invoke_dispatch(selected) == {"original": BUSY}
    assert selected.seen == ["original"] and not clock.waits


@pytest.mark.parametrize("change", ["stop", "fence"])
def test_stop_or_ownership_change_during_wait_prevents_next_attempt(
    monkeypatch, change
):
    selected, clock = setup(monkeypatch)
    sequence(selected, [BUSY])

    def changed():
        if change == "stop":
            clock.set()
        else:
            selected.guard.failure = ValueError("OLD_ROUTE")

    clock.on_wait = changed
    expected = BUSY if change == "stop" else "RECONCILIATION_REQUIRED"
    assert invoke_dispatch(selected) == {"original": expected}
    assert selected.seen == ["original"]


@pytest.mark.parametrize(
    "change",
    [
        {"dispatch_busy_budget_ms": -1},
        {"dispatch_busy_budget_ms": 5001},
        {"dispatch_busy_budget_ms": True},
        {"dispatch_busy_retry_ms": 49},
        {"dispatch_busy_retry_ms": 501},
        {"dispatch_busy_retry_ms": True},
    ],
)
def test_retry_configuration_is_strictly_bounded(change):
    with pytest.raises(ValueError, match="TYPED_STRATEGY_JOB_CONFIG_REQUIRED"):
        replace(dispatch_case().config, **change)


@pytest.mark.parametrize("ending", ["released", "expired", "ambiguous"])
def test_pg_real_account_lock_and_runner_are_rechecked_on_short_retry(
    database, case, monkeypatch, ending
):
    _, identity, _, gate, runner, sent = case
    selected, clock = setup(monkeypatch)
    selected.config = replace(
        selected.config,
        entry=replace(
            selected.config.entry,
            binding=replace(selected.config.entry.binding, scope=SCOPE),
        ),
    )
    selected.guard = Guard(selected.config.entry.binding, selected.db)
    selected.runtime = SimpleNamespace(scope=SCOPE, execution=runner)
    selected.db.orders = [identity]
    now = [1000]
    risk = DataRuntime(
        database,
        scope=SCOPE,
        submit=gate,
        query=lambda _: None,
        risk_check=lambda _: True,
        clock_ms=lambda: now[0],
    )
    runner.risk_check = risk._risk
    held = session_advisory_lock(database, "testnet-protocol-account:" + SCOPE.key)
    assert held.__enter__()
    released = False

    def release():
        nonlocal released
        assert not sent
        assert runner.snapshot(identity)["status"] == "PREPARED"
        assert runner.snapshot(identity)["version"] == 1
        held.__exit__(None, None, None)
        released = True
        if ending == "expired":
            now[0] = 11000  # Same immutable deadline; no new preparation.

    clock.on_wait = release
    if ending == "ambiguous":

        def uncertain(order):
            sent.append(order)
            raise TimeoutError("unknown delivery")

        gate.submit = uncertain
    try:
        outcome = invoke_dispatch(selected, limit=1)
    finally:
        if not released:
            held.__exit__(None, None, None)
    expected = {
        "released": "ACKNOWLEDGED",
        "expired": "DENIED",
        "ambiguous": "UNKNOWN",
    }[ending]
    assert outcome == {identity: expected}
    assert clock.waits == [0.1]
    assert len(sent) == (0 if ending == "expired" else 1)
    with database() as conn:
        states = [
            row[0]
            for row in conn.execute(
                "SELECT status FROM v2_order_events WHERE order_id=%s ORDER BY version",
                (identity,),
            ).fetchall()
        ]
    assert (
        states
        == {
            "released": ["PREPARED", "SUBMITTING", "ACKNOWLEDGED"],
            "expired": ["PREPARED", "CANCELLED"],
            "ambiguous": ["PREPARED", "SUBMITTING", "UNKNOWN"],
        }[ending]
    )
