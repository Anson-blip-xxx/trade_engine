"""Measured fresh capacity retains an explicit, bounded historical share."""

from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_typed_hot_capacity import seed, tasks, worker
from tests.v2_core.test_v2_typed_hot_refresh import pure_queue
from v2_core.scheduling import StrategyScheduler

database = database_fixture


def scheduler(value, every):
    result = StrategyScheduler(
        value,
        context_provider=lambda _: {},
        history_recovery_every=every,
    )
    result.bounded_claims = True
    result.live_task_hints = True
    return result


@pytest.mark.parametrize("every", [None, True, "10", 10.0, 0, 4, 21])
def test_pure_invalid_history_share_rejected_without_io(every):
    with pytest.raises(ValueError, match="BOUNDED_HISTORY_RECOVERY_SHARE_REQUIRED"):
        StrategyScheduler(
            SimpleNamespace(_connect=lambda: pytest.fail("no database IO")),
            context_provider=lambda _: {},
            history_recovery_every=every,
        )


def test_pure_default_preserves_original_five_attempt_share():
    value = StrategyScheduler(
        SimpleNamespace(_connect=lambda: None), context_provider=lambda _: {}
    )
    assert value.history_recovery_every == 5


@pytest.mark.parametrize("guard", ["stop", "budget", "prepared", "windows"])
def test_pure_history_configuration_does_not_expand_control_bounds(monkeypatch, guard):
    selected, clock, discoveries, pages, claims, _ = pure_queue(
        monkeypatch, outcome="PREPARED" if guard == "prepared" else "DEFERRED"
    )
    selected.history_recovery_every = 10
    selected.run_once(
        12,
        hot_only=True,
        budget_ms=5000 if guard == "budget" else None,
        stop_requested=lambda: guard == "stop" and clock[0] >= 6,
        stop_on_prepared=True,
    )
    assert len(discoveries) <= 4 and len(pages) <= 4
    assert len(claims) == (12 if guard == "windows" else 1)


@pytest.mark.parametrize("every", [5, 10, 20])
def test_pg_history_share_is_exact_with_fresh_backlog(database, every):
    value = worker(database, deferred=True)
    with database() as conn:
        old = seed(conn, 80, expires=2)
        fresh = seed(conn, 260, offset=1000)
        tasks(conn, value.scope.consumer)
    selected = scheduler(value, every)
    result = list(selected.run_once(20, hot_only=True))
    assert [n for n, identity in enumerate(result) if identity in old] == list(
        range(every - 1, 20, every)
    )
    assert sum(identity in fresh for identity in result) == 20 - 20 // every
    assert len(result) == len(set(result)) == 20
    with database() as conn:
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM v2_signal_receipts").fetchone() == (
            0,
        )
        assert conn.execute(
            "SELECT count(lease_token),max(attempts) FROM v2_strategy_tasks"
        ).fetchone() == (0, 1)


def test_pg_two_hundred_attempts_keep_original_identities_and_history(database):
    value = worker(database, deferred=True)
    with database() as conn:
        old = seed(conn, 500, expires=2)
        fresh = seed(conn, 400, offset=1000)
        tasks(conn, value.scope.consumer)
    clock = [0.0]
    consume = value.consume

    def measured_attempt(identity, **kwargs):
        clock[0] += 0.1
        return consume(identity, **kwargs)

    value.consume = measured_attempt
    selected = scheduler(value, 10)
    selected.monotonic = lambda: clock[0]
    # Keep eligible history in every physical page and a deterministic refresh
    # cadence. A mixed/empty history page is not a guaranteed global quota.
    result = selected.run_once(200, hot_only=True, budget_ms=25000)
    assert len(result) == 200
    assert len(set(result) & fresh) == 180
    assert len(set(result) & old) == 20
    with database() as conn:
        assert conn.execute(
            "SELECT max(attempts),count(lease_token) FROM v2_strategy_tasks"
        ).fetchone() == (1, 0)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)


@pytest.mark.parametrize("blocked", ["lease", "future_due"])
def test_pg_reserved_share_never_overrides_canonical_eligibility(database, blocked):
    value = worker(database, deferred=True)
    with database() as conn:
        old = seed(conn, 80, expires=2)
        fresh = seed(conn, 260, offset=1000)
        tasks(conn, value.scope.consumer)
        if blocked == "lease":
            conn.execute(
                "UPDATE v2_strategy_tasks SET lease_token=%s,"
                "lease_until=clock_timestamp()+interval '1 hour' "
                "WHERE signal_id=ANY(%s::uuid[])",
                (str(uuid4()), sorted(old)),
            )
        else:
            conn.execute(
                "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()+interval '1 hour' "
                "WHERE signal_id=ANY(%s::uuid[])",
                (sorted(old),),
            )
    result = scheduler(value, 10).run_once(20, hot_only=True)
    assert len(result) == 20 and set(result) <= fresh
    with database() as conn:
        assert conn.execute(
            "SELECT max(attempts) FROM v2_strategy_tasks WHERE signal_id=ANY(%s::uuid[])",
            (sorted(old),),
        ).fetchone() == (0,)


def test_pg_short_disposable_jobs_still_revisit_history(database):
    value = worker(database, deferred=True)
    with database() as conn:
        fresh = seed(conn, 100)
        old = seed(conn, 200, offset=100000, expires=2)
        tasks(conn, value.scope.consumer)
    clock, calls = [0.0], []

    def deferred(identity, **_):
        calls.append(identity)
        clock[0] += 0.6
        return {"status": "DEFERRED", "reason": "QA_WAIT"}

    value.consume = deferred
    for _ in range(4):
        selected = scheduler(value, 10)
        selected.monotonic = lambda: clock[0]
        assert len(selected.run_once(40, hot_only=True, budget_ms=1000)) == 2
    assert set(calls) & old and set(calls) & fresh


def test_pg_quant_retry_reservation_is_independent_of_history_configuration(database):
    value = worker(database, deferred=True)
    with database() as conn:
        retries = seed(conn, 20)
        old = seed(conn, 80, offset=100000, expires=2)
        seed(conn, 260, offset=1000)
        tasks(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,error_code='CANDLE_ARCHIVE_STALE' "
            "WHERE signal_id=ANY(%s::uuid[])",
            (sorted(retries),),
        )
        # Put old recovery keys into the bounded history page without changing
        # the live hint first/retry sets.
        conn.execute(
            "INSERT INTO v2_strategy_claim_cursors(consumer,source,environment,ready_signal_id) "
            "VALUES(%s,'tv_bridge','SANDBOX',%s)",
            (value.scope.consumer, str(UUID(int=100000))),
        )
    selected = scheduler(value, 10)
    selected.market_retry_every = 3
    result = list(selected.run_once(20, hot_only=True))
    assert [n for n, identity in enumerate(result) if identity in old] == [9, 19]
    assert [n for n, identity in enumerate(result) if identity in retries] == [
        2,
        5,
        8,
        11,
        14,
        17,
    ]
