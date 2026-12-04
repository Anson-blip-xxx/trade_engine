"""Current first attempts use their original deadline before discovery lane.

High-UUID first-attempt hints can sit outside both bounded raw live windows.
Their shorter original TTL must not lose to newer rotating/head members. This
is only an ordering rule inside the existing bounded canonical claim.
"""

from uuid import UUID, uuid4

import pytest

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_history_recovery_share import scheduler
from tests.v2_core.test_v2_typed_hot_capacity import seed, tasks, worker

database = database_fixture


def deadline_queue(database, *, count=10, observed=1, equal_expiry=False, source="s3"):
    value = worker(database, deferred=True)
    value.source = source
    deadline = 90003 if equal_expiry else 30003
    with database() as conn:
        prefix = seed(conn, 190, expires=deadline, source=source)
        urgent = seed(
            conn, count, offset=190, observed=observed, expires=deadline, source=source
        )
        later = seed(conn, 200, offset=1000, expires=90003, source=source)
        # Five disposable jobs each inspect a distinct physical history page.
        # Keep a sixth available: an exhausted page has no guaranteed share.
        history = seed(conn, 600, offset=10000, expires=2, source=source)
        tasks(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1 WHERE signal_id=ANY(%s::uuid[])",
            (sorted(prefix),),
        )
        # The head is already-attempted low UUIDs, rotation points at the
        # later-expiry cohort, and only the fresh first-attempt index supplies
        # the urgent high UUIDs. This mirrors the missed S3 cohort topology.
        conn.execute(
            "INSERT INTO v2_strategy_claim_cursors "
            "(consumer,source,environment,live_expiry_ms,live_signal_id,"
            "ready_signal_id,prefer_history) VALUES(%s,%s,'SANDBOX',%s,%s,%s,false)",
            (
                value.scope.consumer,
                value.source,
                deadline,
                str(UUID(int=190 + count)),
                str(UUID(int=10000)),
            ),
        )
    return scheduler(value, 10), value, urgent, later, history


@pytest.mark.parametrize("source", ["s3", "quant", "tv_bridge"])
def test_pg_earlier_deadline_hint_beats_newer_rotating_first_attempt(database, source):
    selected, value, urgent, later, _ = deadline_queue(database, source=source)
    result = selected.run_once(8, hot_only=True)
    assert len(result) == 8 and set(result) <= urgent
    assert not set(result) & later
    with database() as conn:
        assert conn.execute(
            "SELECT count(*) FROM v2_strategy_tasks WHERE consumer=%s "
            "AND signal_id=ANY(%s::uuid[]) AND attempts=1",
            (value.scope.consumer, sorted(urgent)),
        ).fetchone() == (8,)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM v2_signal_receipts").fetchone() == (
            0,
        )
        assert conn.execute(
            "SELECT DISTINCT snapshot->>'expires_at_ms' FROM v2_inbound_signals "
            "WHERE signal_id=ANY(%s::uuid[])",
            (sorted(urgent),),
        ).fetchall() == [("30003",)]


def test_pg_continuous_later_arrivals_do_not_starve_short_ttl_holes(database):
    selected, value, urgent, later, history = deadline_queue(database, count=40)
    clock, seen, batches = [0.0], [], []
    value.runtime._now = lambda: 3 + int(clock[0] * 1000)

    def consume(identity, **_):
        if identity in later:
            assert urgent <= set(seen)
        seen.append(identity)
        clock[0] += 0.3
        return {"status": "DEFERRED", "reason": "QA_WAIT"}

    value.consume = consume
    for batch in range(5):
        with database() as conn:
            later |= seed(
                conn,
                20,
                offset=2000 + batch * 20,
                expires=90003 + batch,
                source=value.source,
            )
            tasks(conn, value.scope.consumer)
        # Runtime jobs are disposable, so fairness must survive reconstruction.
        selected = scheduler(value, 10)
        selected.monotonic = lambda: clock[0]
        results = list(selected.run_once(10, hot_only=True, budget_ms=25000))
        batches.append(results)
    assert urgent <= set(seen)
    assert clock[0] < 30  # All urgent attempts retain their unchanged deadline.
    assert all(batch[-1] in history for batch in batches)
    assert set(seen) & later and set(seen) & history
    assert len(seen) == len(set(seen)) == 50
    with database() as conn:
        assert conn.execute(
            "SELECT count(lease_token) FROM v2_strategy_tasks"
        ).fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)


def test_pg_equal_deadlines_keep_rotating_lane_fairness(database):
    selected, _, urgent, later, _ = deadline_queue(database, equal_expiry=True)
    result = list(selected.run_once(8, hot_only=True))
    assert len(result) == len(set(result)) == 8
    assert set(result) & urgent and set(result) & later


def test_pg_short_deadline_first_attempts_keep_later_deadline_market_retry_share(
    database,
):
    selected, _, urgent, later, history = deadline_queue(
        database, count=40, source="quant"
    )
    retries = set(sorted(later)[:20])
    with database() as conn:
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,error_code='CANDLE_ARCHIVE_STALE' "
            "WHERE signal_id=ANY(%s::uuid[])",
            (sorted(retries),),
        )
    selected.market_retry_every = 3
    result = list(selected.run_once(20, hot_only=True))
    assert [index for index, identity in enumerate(result) if identity in retries] == [
        2,
        5,
        8,
        11,
        14,
        17,
    ]
    assert [index for index, identity in enumerate(result) if identity in history] == [
        9,
        19,
    ]
    assert len(set(result) & urgent) == 12


@pytest.mark.parametrize(
    "blocked", ["lease", "future_due", "future_observed", "expired"]
)
def test_pg_deadline_preference_does_not_override_eligibility(database, blocked):
    selected, value, urgent, later, _ = deadline_queue(
        database, observed=10000 if blocked == "future_observed" else 1
    )
    if blocked == "expired":
        value.runtime._now = lambda: 30003
    with database() as conn:
        if blocked == "lease":
            conn.execute(
                "UPDATE v2_strategy_tasks SET lease_token=%s,"
                "lease_until=clock_timestamp()+interval '1 hour' "
                "WHERE signal_id=ANY(%s::uuid[])",
                (str(uuid4()), sorted(urgent)),
            )
        elif blocked == "future_due":
            conn.execute(
                "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()+interval '1 hour' "
                "WHERE signal_id=ANY(%s::uuid[])",
                (sorted(urgent),),
            )
    result = selected.run_once(8, hot_only=True)
    assert len(result) == 8 and set(result) <= later
    with database() as conn:
        assert conn.execute(
            "SELECT max(attempts) FROM v2_strategy_tasks WHERE signal_id=ANY(%s::uuid[])",
            (sorted(urgent),),
        ).fetchone() == (0,)
