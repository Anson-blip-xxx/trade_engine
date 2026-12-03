"""Bounded in-batch rediscovery, with pure cadence and isolated PG tests."""

from contextlib import nullcontext
from types import SimpleNamespace
from uuid import UUID

import pytest

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_typed_hot_capacity import queue, seed, tasks, worker
from v2_core.scheduling import StrategyScheduler

database = database_fixture


def pure_queue(monkeypatch, *, bounded=True, step=6, outcome="DEFERRED"):
    """Exercise the actual scheduler loop, without opening a DB connection."""
    import v2_core.scheduling as module

    clock, discoveries, pages, claims, consumed = [0.0], [], [], [], []

    class Connection:
        def execute(self, query, parameters=None):
            if "WITH bounded_tasks" in query or "WITH  due AS" in query:
                identity = str(UUID(int=len(claims) + 1))
                claims.append(identity)
                return SimpleNamespace(fetchone=lambda: (identity, 1, None))
            return SimpleNamespace(fetchone=lambda: None)

        def transaction(self):
            return nullcontext()

    conn = Connection()

    def consume(identity, **_):
        consumed.append(identity)
        clock[0] += step
        return {"status": outcome, "execution_authorized": False}

    value = SimpleNamespace(
        _connect=lambda: nullcontext(conn),
        scope=SimpleNamespace(consumer="qa", environment="SANDBOX"),
        source="tv_bridge",
        runtime=SimpleNamespace(_now=lambda: 3),
        _read=lambda *_: (
            {"signal": "TREND_UP", "observed_at": 1, "expires_at_ms": 999999},
            None,
            None,
        ),
        consume=consume,
    )
    scheduler = StrategyScheduler(
        value, context_provider=lambda _: {}, monotonic=lambda: clock[0]
    )
    scheduler.bounded_claims = bounded
    monkeypatch.setattr(module, "queue_mode", lambda _: ("CANONICAL", "QA"))
    monkeypatch.setattr(scheduler, "_insert_discovered", lambda *_, **__: None)

    def discover(*_, **__):
        discoveries.append(clock[0])
        return 100

    def page(*_, **__):
        pages.append(clock[0])
        ids = [UUID(int=n) for n in range(1, 101)]
        return {
            "signal_ids": ids,
            "live_ids": ids,
            "live_head_ids": ids,
            "live_rotating_ids": ids,
            "history_ids": [],
            "prefer_history": False,
            "live_positions": {},
            "live_checkpoint": (None, None),
            "live_tail": (None, None),
            "live_scanned": 100,
            "history_scanned": 0,
        }

    monkeypatch.setattr(scheduler, "_discover_hot", discover)
    monkeypatch.setattr(module, "bounded_claim_page", page)
    return scheduler, clock, discoveries, pages, claims, consumed


def test_pure_refresh_caps_total_discovery_and_claim_windows(monkeypatch):
    scheduler, _, discoveries, pages, claims, consumed = pure_queue(monkeypatch)
    result = scheduler.run_once(12, hot_only=True)
    assert discoveries == [0, 6, 12, 18]
    assert len(pages) == 4
    assert len(result) == len(claims) == len(set(consumed)) == 12
    assert scheduler.last_run_diagnostics["hot_discovery_rounds"] == 4


def test_pure_five_second_boundary_not_per_attempt(monkeypatch):
    scheduler, _, discoveries, pages, _, _ = pure_queue(monkeypatch, step=1)
    scheduler.run_once(12, hot_only=True)
    assert discoveries == [0, 5, 10]
    assert len(pages) == 3


@pytest.mark.parametrize("reason", ["stop", "deadline", "prepared"])
def test_pure_stop_deadline_and_prepared_yield_before_extra_discovery(
    monkeypatch, reason
):
    scheduler, clock, discoveries, pages, claims, _ = pure_queue(
        monkeypatch, outcome="PREPARED" if reason == "prepared" else "DEFERRED"
    )
    scheduler.run_once(
        12,
        hot_only=True,
        budget_ms=5000 if reason == "deadline" else None,
        stop_requested=(lambda: clock[0] >= 6) if reason == "stop" else None,
        stop_on_prepared=True,
    )
    assert discoveries == [0]
    assert len(pages) == len(claims) == 1


@pytest.mark.parametrize("reason", ["stop", "deadline"])
def test_pure_refresh_io_stop_or_deadline_does_not_claim_again(monkeypatch, reason):
    scheduler, clock, discoveries, _pages, claims, _ = pure_queue(monkeypatch)
    original, stopped = scheduler._discover_hot, [False]

    def slow(*args, **kwargs):
        count = original(*args, **kwargs)
        if len(discoveries) == 2:
            clock[0] = 20
            stopped[0] = True
        return count

    monkeypatch.setattr(scheduler, "_discover_hot", slow)
    scheduler.run_once(
        12,
        hot_only=True,
        budget_ms=15000 if reason == "deadline" else None,
        stop_requested=lambda: reason == "stop" and stopped[0],
    )
    assert len(discoveries) == 2
    assert len(claims) == 1
    assert scheduler.last_run_diagnostics["stop_reason"] == (
        "STOP_REQUESTED" if reason == "stop" else "BUDGET_EXHAUSTED"
    )


def test_pure_refresh_failure_keeps_prior_window_and_spends_attempt_budget(monkeypatch):
    scheduler, _, discoveries, pages, claims, _ = pure_queue(monkeypatch)
    original = scheduler._discover_hot

    def fail(*args, **kwargs):
        result = original(*args, **kwargs)
        if len(discoveries) > 1:
            raise ValueError("QA_REFRESH_FAILURE")
        return result

    monkeypatch.setattr(scheduler, "_discover_hot", fail)
    assert len(scheduler.run_once(12, hot_only=True)) == 12
    assert len(discoveries) == 4 and len(pages) == 1 and len(claims) == 12
    assert (
        scheduler.last_run_diagnostics["failures"]
        == [
            {
                "stage": "HOT_DISCOVERY",
                "error_code": "QA_REFRESH_FAILURE",
                "outcome": "RETAINED_PRIOR_WINDOW",
            }
        ]
        * 3
    )


def test_pure_legacy_never_uses_periodic_hot_helpers(monkeypatch):
    scheduler, _, discoveries, pages, claims, _ = pure_queue(monkeypatch, bounded=False)
    scheduler.run_once(12, hot_only=True)
    assert not discoveries and not pages and len(claims) == 12


def test_pg_late_input_rank_113_is_discovered_and_attempted_in_same_batch(database):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 112, expires=30003)
        seed(conn, 28, offset=113, expires=30003)
        tasks(conn, value.scope.consumer)
        conn.execute("UPDATE v2_strategy_tasks SET attempts=8")
    scheduler, clock, seen = queue(value), [0.0], []
    scheduler.monotonic = lambda: clock[0]
    value.runtime._now = lambda: 3 + int(clock[0] * 1000)
    late = str(UUID(int=113))

    def consume(identity, **_):
        if not seen:
            with database() as conn:
                assert seed(conn, 1, offset=112, expires=30003) == {late}
                assert conn.execute(
                    "SELECT count(*) FROM v2_strategy_tasks WHERE signal_id=%s", (late,)
                ).fetchone() == (0,)
        seen.append(identity)
        clock[0] += 0.3
        return {"status": "DEFERRED", "reason": "QA_WAIT"}

    value.consume = consume
    result = scheduler.run_once(40, hot_only=True, budget_ms=25000)
    assert late in result and seen.count(late) == 1
    assert clock[0] < 30
    assert 2 <= scheduler.last_run_diagnostics["hot_discovery_rounds"] <= 4
    with database() as conn:
        assert conn.execute(
            "SELECT attempts,lease_token FROM v2_strategy_tasks WHERE signal_id=%s",
            (late,),
        ).fetchone() == (1, None)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)


def test_pg_failed_refresh_rolls_back_insert_and_cursor_but_keeps_claims(
    database, monkeypatch
):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 140)
    scheduler, clock, seen = queue(value), [0.0], []
    scheduler.monotonic = lambda: clock[0]

    def consume(identity, **_):
        seen.append(identity)
        clock[0] += 6
        return {"status": "DEFERRED", "reason": "QA_WAIT"}

    value.consume = consume
    original, calls = scheduler._discover_hot, [0]

    def fail_after_insert(*args, **kwargs):
        scanned = original(*args, **kwargs)
        calls[0] += 1
        if calls[0] > 1:
            raise ValueError("QA_AFTER_INSERT")
        return scanned

    monkeypatch.setattr(scheduler, "_discover_hot", fail_after_insert)
    assert len(scheduler.run_once(8, hot_only=True)) == 8
    assert calls[0] == 4 and len(set(seen)) == 8
    with database() as conn:
        assert conn.execute("SELECT count(*) FROM v2_strategy_tasks").fetchone() == (
            100,
        )
        assert conn.execute(
            "SELECT discovery_signal_id::text FROM v2_strategy_claim_cursors"
        ).fetchone() == (str(UUID(int=100)),)
        assert conn.execute(
            "SELECT count(*) FROM v2_strategy_tasks WHERE lease_token IS NOT NULL"
        ).fetchone() == (0,)


def test_pg_refresh_preserves_historical_share(database):
    value = worker(database, deferred=True)
    with database() as conn:
        current = seed(conn, 140)
        old = seed(conn, 200, offset=1000, expires=2)
        tasks(conn, value.scope.consumer)
    scheduler, clock = queue(value), [0.0]
    scheduler.monotonic = lambda: clock[0]

    def consume(identity, **_):
        clock[0] += 1.1
        return {"status": "DEFERRED", "reason": "QA_WAIT"}

    value.consume = consume
    result = scheduler.run_once(20, hot_only=True)
    assert set(result) & current and set(result) & old
    assert 1 < scheduler.last_run_diagnostics["hot_discovery_rounds"] <= 4
