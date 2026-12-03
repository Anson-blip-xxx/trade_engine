"""Canonical live hints must survive moving seek windows, without authority.

All PostgreSQL fixtures are isolated and use the actual scheduler/lease/ACK
path, not an exchange.  Priority events deliberately stay empty, as in the
typed runtime whose late first attempts exposed this regression.
"""

from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_typed_hot_capacity import (
    queue,
    seed,
    set_cursors,
    tasks,
    worker,
)
from tests.v2_core.test_v2_typed_hot_refresh import pure_queue
from v2_core.scheduling import StrategyScheduler

database = database_fixture


def identity(number):
    return str(UUID(int=number))


def scheduler(value):
    result = queue(value)
    result.live_task_hints = True
    assert result.priority_events == ()
    assert result.actionable_events is None
    return result


def assert_hints_ready(conn, value):
    # This suite must exercise the indexed live path, not pass accidentally
    # through legacy cursor fallback when its schema/trigger is unavailable.
    from v2_core.live_task_hints import live_task_hints_page

    hints = live_task_hints_page(
        conn,
        consumer=value.scope.consumer,
        source=value.source,
        environment=value.scope.environment,
        now=value.runtime._now(),
    )
    assert hints["status"] == "READY"
    assert len(hints["first_ids"]) <= 100
    assert len(hints["market_retry_ids"]) <= 100
    return hints


def seed_busy_window(conn, value, *, expires=60003):
    # Leave 140..150 absent until after the persisted cursor has passed them.
    seed(conn, 139, expires=expires)
    seed(conn, 110, offset=150, expires=expires)
    tasks(conn, value.scope.consumer)
    conn.execute(
        "UPDATE v2_strategy_tasks SET attempts=8,"
        "error_code='TYPED_WAIT_NO_SETUP_STRUCTURE_UNCONFIRMED'"
    )
    set_cursors(conn, value.scope.consumer, identity=250, expiry=expires)


def assert_no_order_authority(conn):
    assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)
    assert conn.execute("SELECT count(*) FROM v2_signal_receipts").fetchone() == (0,)


def test_pure_real_typed_default_has_no_event_priority():
    value = StrategyScheduler(
        SimpleNamespace(_connect=lambda: None), context_provider=lambda _: {}
    )
    assert value.priority_events == () and value.actionable_events is None


@pytest.mark.parametrize("guard", ["stop", "budget", "prepared", "window_cap"])
def test_pure_live_integration_preserves_original_control_bounds(monkeypatch, guard):
    value, clock, discoveries, pages, claims, _ = pure_queue(
        monkeypatch, outcome="PREPARED" if guard == "prepared" else "DEFERRED"
    )
    assert value.priority_events == ()
    value.run_once(
        12,
        hot_only=True,
        budget_ms=5000 if guard == "budget" else None,
        stop_requested=lambda: guard == "stop" and clock[0] >= 6,
        stop_on_prepared=True,
    )
    assert len(discoveries) <= 4 and len(pages) <= 4
    assert len(claims) == (12 if guard == "window_cap" else 1)


def test_pg_new_canonical_tasks_behind_cursor_outside_head_are_claimed(database):
    value = worker(database, deferred=True)
    with database() as conn:
        seed_busy_window(conn, value)
        late = seed(conn, 11, offset=139, expires=60003)
        tasks(conn, value.scope.consumer)
        hints = assert_hints_ready(conn, value)
        assert late <= {str(item) for item in hints["first_ids"]}
        assert all(UUID(item).int > 100 for item in late)
    result = scheduler(value).run_once(20, hot_only=True)
    assert late <= result.keys()
    with database() as conn:
        assert conn.execute(
            "SELECT count(*),min(attempts),max(attempts),count(lease_token) "
            "FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=ANY(%s::uuid[])",
            (value.scope.consumer, sorted(late)),
        ).fetchone() == (11, 1, 1, 0)
        assert_no_order_authority(conn)


def test_pg_continuous_late_tasks_survive_five_second_window_replacement(
    database, monkeypatch
):
    import v2_core.scheduling as module

    value = worker(database, deferred=True)
    with database() as conn:
        seed_busy_window(conn, value)
        assert_hints_ready(conn, value)
    clock, consumed, inserted, windows = [0.0], [], {}, []
    original_page = module.bounded_claim_page

    def record_page(*args, **kwargs):
        result = original_page(*args, **kwargs)
        windows.append(clock[0])
        return result

    def consume(selected, **_):
        # Three committed arrivals appear behind an already advanced cursor
        # while the first 100 physical inputs remain busy NO_SETUP retries.
        if len(consumed) in {0, 10, 20}:
            number = {0: 140, 10: 145, 20: 150}[len(consumed)]
            with database() as conn:
                new = seed(conn, 1, offset=number - 1, expires=60003)
                tasks(conn, value.scope.consumer)
                assert new <= {
                    str(item) for item in assert_hints_ready(conn, value)["first_ids"]
                }
            inserted[identity(number)] = clock[0]
        consumed.append((selected, clock[0]))
        clock[0] += 0.4
        return {"status": "DEFERRED", "reason": "QA_NO_SETUP"}

    value.consume = consume
    value.runtime._now = lambda: 3 + int(clock[0] * 1000)
    selected = scheduler(value)
    selected.monotonic = lambda: clock[0]
    monkeypatch.setattr(module, "bounded_claim_page", record_page)
    result = selected.run_once(60, hot_only=True, budget_ms=35000)
    assert len(inserted) == 3
    assert set(inserted) <= result.keys()
    assert all(sum(i == target for i, _ in consumed) == 1 for target in inserted)
    assert all(at < 60 for target, at in consumed if target in inserted)
    assert 2 <= len(windows) <= 4
    assert 2 <= selected.last_run_diagnostics["hot_discovery_rounds"] <= 4
    with database() as conn:
        assert conn.execute(
            "SELECT count(*),min(attempts),max(attempts) FROM v2_strategy_tasks "
            "WHERE consumer=%s AND signal_id=ANY(%s::uuid[])",
            (value.scope.consumer, sorted(inserted)),
        ).fetchone() == (3, 1, 1)
        assert_no_order_authority(conn)


def test_pg_first_attempts_survive_many_disposable_short_jobs(database):
    value = worker(database, deferred=True)
    with database() as conn:
        current = seed(conn, 260, expires=60003)
        tasks(conn, value.scope.consumer)
        set_cursors(conn, value.scope.consumer, identity=250, expiry=60003)
        assert_hints_ready(conn, value)
    first_seen = set()
    for _ in range(20):
        # No in-memory pending set survives this production-style job restart.
        selected = scheduler(value)
        first_seen.update(selected.run_once(20, hot_only=True))
        if current <= first_seen:
            break
    assert current <= first_seen
    with database() as conn:
        assert conn.execute(
            "SELECT count(*) FILTER(WHERE attempts>0),"
            "count(*) FILTER(WHERE attempts=0) FROM v2_strategy_tasks WHERE consumer=%s",
            (value.scope.consumer,),
        ).fetchone() == (260, 0)
        assert_no_order_authority(conn)


@pytest.mark.parametrize("error", ["CANDLE_ARCHIVE_STALE", "CANDLE_HISTORY_INCOMPLETE"])
@pytest.mark.parametrize(
    "batch,cadence,retry_turns,history_turns",
    [
        (20, 5, [2, 7, 12, 17], [4, 9, 14, 19]),
        (
            40,
            3,
            [2, 5, 8, 11, 17, 20, 23, 26, 32, 35, 38],
            [4, 9, 14, 19, 24, 29, 34, 39],
        ),
    ],
)
def test_pg_recovered_market_retries_keep_share_above_one_hundred_firsts(
    database, error, batch, cadence, retry_turns, history_turns
):
    value = worker(database, deferred=True)
    with database() as conn:
        old = seed(conn, 20, expires=2)
        fresh = seed(conn, 260, offset=1000, expires=60003)
        retries = seed(conn, 40, offset=2000, expires=60003)
        tasks(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,error_code=%s "
            "WHERE consumer=%s AND signal_id=ANY(%s::uuid[])",
            (error, value.scope.consumer, sorted(retries)),
        )
        set_cursors(conn, value.scope.consumer, identity=2040, expiry=60003)
        hints = assert_hints_ready(conn, value)
        assert len(hints["first_ids"]) == 100
        assert {str(item) for item in hints["market_retry_ids"]} == retries
    seen_recovered = []

    def recovered_market(selected, **_):
        # The refreshed market is now usable: the model evaluates NO_SETUP.
        # The original claim/ACK must clear its stale code without authorizing.
        if selected in retries:
            seen_recovered.append(selected)
        return {"status": "DEFERRED", "reason": "QA_MARKET_AVAILABLE"}

    value.consume = recovered_market
    selected = scheduler(value)
    selected.market_retry_every = cadence
    result = list(selected.run_once(batch, hot_only=True))
    assert [n for n, item in enumerate(result) if item in retries] == retry_turns
    assert [n for n, item in enumerate(result) if item in old] == history_turns
    assert sum(item in fresh for item in result) == batch - len(retry_turns) - len(
        history_turns
    )
    assert len(seen_recovered) == len(set(seen_recovered)) == len(retry_turns)
    with database() as conn:
        assert conn.execute(
            "SELECT min(attempts),max(attempts),count(error_code),count(lease_token) "
            "FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=ANY(%s::uuid[])",
            (value.scope.consumer, seen_recovered),
        ).fetchone() == (2, 2, 0, 0)
        assert_no_order_authority(conn)


@pytest.mark.parametrize("blocked", ["leased", "future_due"])
def test_pg_more_than_a_page_of_unclaimable_firsts_preserves_fallback(
    database, blocked
):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 280, expires=60003)
        tasks(conn, value.scope.consumer)
        if blocked == "leased":
            conn.execute(
                "UPDATE v2_strategy_tasks SET lease_token=%s,"
                "lease_until=clock_timestamp()+interval '1 hour' "
                "WHERE signal_id<=%s::uuid",
                (str(uuid4()), identity(150)),
            )
        else:
            conn.execute(
                "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()+interval '1 hour' "
                "WHERE signal_id<=%s::uuid",
                (identity(150),),
            )
        assert_hints_ready(conn, value)
    result = scheduler(value).run_once(30, hot_only=True)
    assert len(result) == 30 and all(UUID(item).int > 150 for item in result)
    with database() as conn:
        assert conn.execute(
            "SELECT sum(attempts) FROM v2_strategy_tasks WHERE signal_id<=%s::uuid",
            (identity(150),),
        ).fetchone() == (0,)
        assert_no_order_authority(conn)


@pytest.mark.parametrize("blocked", ["leased", "future_due"])
def test_pg_market_retry_hints_do_not_override_canonical_due_or_lease(
    database, blocked
):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 180, expires=60003)
        retry = seed(conn, 1, offset=1000, expires=60003).pop()
        tasks(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,error_code='CANDLE_ARCHIVE_STALE' "
            "WHERE signal_id=%s",
            (retry,),
        )
        if blocked == "leased":
            conn.execute(
                "UPDATE v2_strategy_tasks SET lease_token=%s,"
                "lease_until=clock_timestamp()+interval '1 hour' WHERE signal_id=%s",
                (str(uuid4()), retry),
            )
        else:
            conn.execute(
                "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()+interval '1 hour' "
                "WHERE signal_id=%s",
                (retry,),
            )
        assert_hints_ready(conn, value)
    selected = scheduler(value)
    selected.market_retry_every = 5
    result = selected.run_once(20, hot_only=True)
    assert retry not in result and len(result) == 20
    with database() as conn:
        assert conn.execute(
            "SELECT attempts,error_code FROM v2_strategy_tasks WHERE signal_id=%s",
            (retry,),
        ).fetchone() == (1, "CANDLE_ARCHIVE_STALE")
        assert_no_order_authority(conn)


def test_pg_future_inputs_and_expired_retries_gain_no_execution_permission(database):
    value = worker(database)
    with database() as conn:
        future = seed(conn, 1, observed=20000, expires=60003).pop()
        expired = seed(conn, 1, offset=1000, observed=1, expires=2).pop()
        tasks(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,error_code='CANDLE_ARCHIVE_STALE' "
            "WHERE signal_id=%s",
            (expired,),
        )
        hints = assert_hints_ready(conn, value)
        assert expired not in {str(item) for item in hints["market_retry_ids"]}
        assert expired not in {str(item) for item in hints["first_ids"]}
    selected = scheduler(value)
    selected.market_retry_every = 5
    result = selected.run_once(20, hot_only=True)
    assert result[future] == "DEFERRED"
    assert "PREPARED" not in result.values()
    with database() as conn:
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)
        assert conn.execute(
            "SELECT count(*) FROM v2_signal_receipts WHERE signal_id=%s", (future,)
        ).fetchone() == (0,)


@pytest.mark.parametrize("guard", ["stop", "prepared", "budget"])
def test_pg_live_hint_visibility_never_overrides_yield_controls(database, guard):
    value = worker(database, deferred=True)
    with database() as conn:
        seed_busy_window(conn, value)
        late = seed(conn, 3, offset=139, expires=60003)
        tasks(conn, value.scope.consumer)
        assert_hints_ready(conn, value)
    clock, calls = [0.0], []

    def consume(selected, **_):
        calls.append(selected)
        clock[0] += 1
        return {"status": "PREPARED" if guard == "prepared" else "DEFERRED"}

    value.consume = consume
    selected = scheduler(value)
    selected.monotonic = lambda: clock[0]
    result = selected.run_once(
        20,
        hot_only=True,
        stop_requested=lambda: guard == "stop",
        budget_ms=500 if guard == "budget" else None,
        stop_on_prepared=True,
    )
    assert len(result) == len(calls) == (0 if guard == "stop" else 1)
    assert set(calls) <= late
    with database() as conn:
        assert conn.execute(
            "SELECT sum(attempts) FROM v2_strategy_tasks "
            "WHERE consumer=%s AND signal_id=ANY(%s::uuid[])",
            (value.scope.consumer, sorted(late)),
        ).fetchone() == ((0 if guard == "stop" else 1),)
        assert_no_order_authority(conn)
