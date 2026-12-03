"""A bounded live page cannot promote expired heads over current first work."""

from uuid import UUID, uuid4

import pytest

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_history_recovery_share import scheduler
from tests.v2_core.test_v2_strategy_signal_window import lookup_decisions
from tests.v2_core.test_v2_typed_hot_capacity import seed, tasks, worker
from tests.v2_core.test_v2_typed_hot_refresh import pure_queue

database = database_fixture

_FIRST_CURRENT = (
    "CASE WHEN t.signal_id=ANY(%s::uuid[]) AND t.attempts=0 "
    "AND (s.snapshot->>'observed_at')::bigint<=%s "
    "AND (s.snapshot->>'expires_at_ms')::bigint>%s THEN 0 ELSE 1 END,"
)


@pytest.mark.parametrize("bounded", [True, False])
def test_pure_current_first_is_only_normal_bounded_turn(monkeypatch, bounded):
    selected, *_ = pure_queue(monkeypatch, bounded=bounded, step=0)
    selected.history_recovery_every = 10
    queries = []
    with selected._connect() as conn:
        execute = conn.execute

        def record(query, parameters=None):
            if "UPDATE v2_strategy_tasks t SET attempts" in query:
                queries.append(query)
            return execute(query, parameters)

        monkeypatch.setattr(conn, "execute", record)
    selected.run_once(10, hot_only=True)
    assert len(queries) == 10
    assert [_FIRST_CURRENT in query for query in queries] == (
        [True] * 9 + [False] if bounded else [False] * 10
    )
    for query in queries:
        # Current membership changes rank only, never canonical eligibility,
        # row ownership, skip-locked claiming or the original expiry payload.
        assert "t.next_attempt_at<=clock_timestamp()" in query
        assert "t.lease_until<clock_timestamp()" in query
        assert "FOR UPDATE OF t SKIP LOCKED" in query
        assert "SET attempts=attempts+1" in query
        assert "SET snapshot" not in query


def crossing_page(
    database, monkeypatch, *, refresh_failure=False, future_observed=False
):
    value = worker(database, deferred=True)
    wall, monotonic = [3], [0.0]
    value.runtime._now = lambda: wall[0]
    with database() as conn:
        old = seed(conn, 100, expires=5003)
        fresh = seed(conn, 260, offset=1000, observed=90000 if future_observed else 1)
        tasks(conn, value.scope.consumer)
        # The 100-row head/rotating pages remain all low UUIDs. Indexed-first
        # also supplies high UUIDs because the first 80 head rows were tried.
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,"
            "next_attempt_at=clock_timestamp()+interval '1 hour' "
            "WHERE signal_id<=%s::uuid",
            (str(UUID(int=80)),),
        )
    calls = []

    def consume(identity, **_):
        calls.append(identity)
        wall[0] = 5003  # Exact original expiry is already not current.
        monotonic[0] = 6.0 if refresh_failure else 0.1
        return {"status": "DEFERRED", "reason": "QA_WAIT"}

    value.consume = consume
    selected = scheduler(value, 10)
    selected.monotonic = lambda: monotonic[0]
    if refresh_failure:
        original = selected._discover_hot
        discoveries = []

        def fail_refresh(*args, **kwargs):
            discoveries.append(True)
            if len(discoveries) > 1:
                raise ValueError("QA_REFRESH_FAILED")
            return original(*args, **kwargs)

        monkeypatch.setattr(selected, "_discover_hot", fail_refresh)
    return selected, value, old, fresh, calls


@pytest.mark.parametrize("refresh_failure", [False, True])
def test_pg_expired_head_cannot_hide_current_high_uuid_hint(
    database, monkeypatch, refresh_failure
):
    selected, value, old, fresh, calls = crossing_page(
        database, monkeypatch, refresh_failure=refresh_failure
    )
    result = selected.run_once(4, hot_only=True)
    assert calls[0] == str(UUID(int=81))
    assert set(calls[1:]) <= fresh and not set(calls[1:]) & old
    assert len(result) == len(set(calls)) == 4
    if refresh_failure:
        assert selected.last_run_diagnostics["failures"][0]["stage"] == "HOT_DISCOVERY"
    with database() as conn:
        assert conn.execute(
            "SELECT attempts FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=%s",
            (value.scope.consumer, str(UUID(int=82))),
        ).fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM v2_signal_receipts").fetchone() == (
            0,
        )
        assert conn.execute(
            "SELECT DISTINCT snapshot->>'expires_at_ms' FROM v2_inbound_signals "
            "WHERE signal_id=ANY(%s::uuid[])",
            (sorted(old),),
        ).fetchall() == [("5003",)]


def test_pg_expired_history_keeps_reserved_progress(database, monkeypatch):
    selected, _, old, fresh, calls = crossing_page(database, monkeypatch)
    selected.run_once(10, hot_only=True)
    assert len(calls) == 10 and len(set(calls)) == 10
    assert calls[0] in old and set(calls[1:9]) <= fresh
    assert calls[9] == str(UUID(int=82))


def test_pg_historical_decision_keeps_its_reserved_recovery_turn(database):
    value = worker(database, deferred=True)
    with database() as conn:
        old = seed(conn, 80, expires=2)
        fresh = seed(conn, 260, offset=1000)
        tasks(conn, value.scope.consumer)
        lookup_decisions(conn, value.scope.consumer, [str(UUID(int=1))])
    result = list(scheduler(value, 10).run_once(20, hot_only=True))
    assert [index for index, identity in enumerate(result) if identity in old] == [
        9,
        19,
    ]
    assert result[9] == str(UUID(int=1))
    assert sum(identity in fresh for identity in result) == 18


@pytest.mark.parametrize("blocked", ["lease", "future_due", "future_observed"])
def test_pg_current_priority_cannot_bypass_canonical_restrictions(
    database, monkeypatch, blocked
):
    selected, _, old, fresh, calls = crossing_page(
        database, monkeypatch, future_observed=blocked == "future_observed"
    )
    with database() as conn:
        if blocked == "lease":
            conn.execute(
                "UPDATE v2_strategy_tasks SET lease_token=%s,"
                "lease_until=clock_timestamp()+interval '1 hour' "
                "WHERE signal_id=ANY(%s::uuid[])",
                (str(uuid4()), sorted(fresh)),
            )
        elif blocked == "future_due":
            conn.execute(
                "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()+interval '1 hour' "
                "WHERE signal_id=ANY(%s::uuid[])",
                (sorted(fresh),),
            )
    selected.run_once(4, hot_only=True)
    assert len(calls) == 4 and set(calls) <= old
