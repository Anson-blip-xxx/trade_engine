"""Explicit typed market retry capacity, without new leases or permissions."""

from uuid import UUID

import pytest

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_typed_hot_capacity import queue, seed, tasks, worker
from v2_core.scheduling import StrategyScheduler

database = database_fixture


def seeded(connect, *, error="CANDLE_ARCHIVE_STALE", expired=False, fresh=80):
    value = worker(connect, deferred=True)
    with connect() as conn:
        seed(conn, 20, expires=2 if expired else 100000)
        seed(conn, fresh, offset=20)
        tasks(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,error_code=%s "
            "WHERE signal_id<=%s::uuid",
            (error, str(UUID(int=20))),
        )
    scheduler = queue(value)
    scheduler.market_retry_every = 5
    return scheduler


@pytest.mark.parametrize("value", [True, None, "5", -1, 1, 2, 21, 5.0])
def test_invalid_retry_share_rejected_before_io(value):
    from types import SimpleNamespace

    with pytest.raises(ValueError, match="BOUNDED_MARKET_RETRY_SHARE_REQUIRED"):
        StrategyScheduler(
            SimpleNamespace(_connect=lambda: None),
            context_provider=lambda _: {},
            market_retry_every=value,
        )


@pytest.mark.parametrize("error", ["CANDLE_ARCHIVE_STALE", "CANDLE_HISTORY_INCOMPLETE"])
def test_due_market_retry_gets_four_slots_with_first_attempt_backlog(database, error):
    scheduler = seeded(database, error=error)
    result = list(scheduler.run_once(20, hot_only=True))
    retries = [i for i, identity in enumerate(result) if UUID(identity).int <= 20]
    assert retries == [2, 7, 12, 17]
    assert len(result) == len(set(result)) == 20
    with database() as conn:
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)


@pytest.mark.parametrize("blocked", ["future_due", "leased", "other_error", "disabled"])
def test_market_retry_share_preserves_canonical_eligibility(database, blocked):
    scheduler = seeded(
        database,
        error="ACCOUNT_RISK_CAPACITY_UNAVAILABLE"
        if blocked == "other_error"
        else "CANDLE_ARCHIVE_STALE",
    )
    with database() as conn:
        if blocked == "future_due":
            conn.execute(
                "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()+interval '1 hour' WHERE attempts>0"
            )
        elif blocked == "leased":
            conn.execute(
                "UPDATE v2_strategy_tasks SET lease_token='aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',"
                "lease_until=clock_timestamp()+interval '1 hour' WHERE attempts>0"
            )
    if blocked == "disabled":
        scheduler.market_retry_every = 0
    result = scheduler.run_once(20, hot_only=True)
    assert len(result) == 20 and all(UUID(identity).int > 20 for identity in result)


def test_reserved_market_retry_does_not_consume_history_turn(database):
    scheduler = seeded(database, fresh=40)
    with database() as conn:
        seed(conn, 20, offset=100000, expires=2)
        tasks(conn, scheduler.worker.scope.consumer)
    result = list(scheduler.run_once(20, hot_only=True))
    assert [i for i, identity in enumerate(result) if UUID(identity).int > 100000] == [
        4,
        9,
        14,
        19,
    ]
    assert [i for i, identity in enumerate(result) if UUID(identity).int <= 20] == [
        2,
        7,
        12,
        17,
    ]


def test_expired_market_errors_use_history_not_live_retry_share(database):
    scheduler = seeded(database, expired=True)
    result = list(scheduler.run_once(20, hot_only=True))
    assert [i for i, identity in enumerate(result) if UUID(identity).int <= 20] == [
        4,
        9,
        14,
        19,
    ]
