"""Priority order is not seek progress; canonical first-attempt gaps survive."""

from contextlib import contextmanager
from uuid import UUID, uuid4

import pytest

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_strategy_receipt_lookup import _nodes
from tests.v2_core.test_v2_typed_hot_capacity import (
    queue,
    seed,
    set_cursors,
    tasks,
    worker,
)
from v2_core.ready_queue import (
    _LIVE_ATTEMPTED_SQL,
    bounded_claim_page,
    checkpoint_claim_live,
    claim_live_progress,
)

database = database_fixture


def identity(number):
    return str(UUID(int=number))


def page(*, done=(), attached=True):
    ids = [UUID(int=n) for n in range(101, 106)]
    return {
        "live_rotating_ids": ids,
        "live_positions": {str(value): (60003, value) for value in ids},
        "live_contiguous_done": {identity(n) for n in done},
        "live_progress_attached": attached,
        "live_checkpoint": (60003, UUID(int=100)),
        "live_tail": (60003, UUID(int=105)),
    }


def test_pure_high_priority_claim_does_not_certify_middle_first_attempts():
    selected = page(done=(101, 102))
    assert claim_live_progress(selected, signal_id=identity(105)) == (
        60003,
        UUID(int=102),
    )
    selected["live_checkpoint"] = (60003, UUID(int=102))
    assert claim_live_progress(selected, signal_id=identity(104)) is None
    assert claim_live_progress(selected, signal_id=identity(103)) == (
        60003,
        UUID(int=105),
    )


def test_pure_no_due_window_or_absent_metadata_is_not_progress_proof():
    assert claim_live_progress(page()) is None
    assert claim_live_progress({}) is None
    selected = page(done=(101, 103, 104, 105))
    selected["live_checkpoint"] = (60003, UUID(int=101))
    assert claim_live_progress(selected) is None
    assert claim_live_progress(selected, signal_id=identity(1)) is None


def test_pure_detached_window_never_advances_persistent_progress():
    selected = page(done=(101, 102, 103, 104), attached=False)
    assert claim_live_progress(selected, signal_id=identity(105)) is None
    assert claim_live_progress(selected) is None
    assert identity(105) in selected["live_contiguous_done"]
    assert selected["live_checkpoint"] == (60003, UUID(int=100))


def test_pure_only_fully_attempted_exhausted_tail_can_wrap():
    selected = page(done=range(101, 106))
    selected["live_tail"] = (None, None)
    assert claim_live_progress(selected) == (None, None)
    selected["live_contiguous_done"].remove(identity(103))
    assert claim_live_progress(selected) == (60003, UUID(int=102))


@pytest.mark.parametrize("selected_id", [1, 105])
def test_pure_proven_finite_tail_wraps_even_with_a_successful_claim(selected_id):
    selected = page(done=range(101, 106))
    selected["live_tail"] = (None, None)
    assert claim_live_progress(selected, signal_id=identity(selected_id)) == (
        None,
        None,
    )
    selected["live_contiguous_done"].remove(identity(103))
    result = claim_live_progress(selected, signal_id=identity(selected_id))
    assert result is None if selected_id == 1 else result == (60003, UUID(int=102))


def test_pure_empty_tail_wraps_while_head_is_busy_but_detached_tail_cannot():
    selected = page()
    selected.update(live_rotating_ids=[], live_positions={}, live_tail=(None, None))
    assert claim_live_progress(selected, signal_id=identity(1)) == (None, None)
    selected["live_progress_attached"] = False
    assert claim_live_progress(selected, signal_id=identity(1)) is None


@pytest.mark.parametrize(
    "scan",
    [
        [],
        (1,),
        (1, None),
        (None, UUID(int=1)),
        (True, UUID(int=1)),
        (1.0, UUID(int=1)),
        (-1, UUID(int=1)),
        (1, "bad"),
    ],
)
def test_pure_invalid_local_seek_rejected_before_database_access(scan):
    with pytest.raises(ValueError, match="BOUNDED_CLAIM_PAGE_REQUIRED"):
        bounded_claim_page(
            object(),
            consumer="qa",
            source="tv_bridge",
            environment="SANDBOX",
            now=3,
            mode="CANONICAL",
            advance_live=False,
            live_scan_after=scan,
        )


def arguments(value, **changes):
    return {
        "consumer": value.scope.consumer,
        "source": "tv_bridge",
        "environment": "SANDBOX",
        "now": value.runtime._now(),
        "mode": "CANONICAL",
        "advance_live": False,
        **changes,
    }


def cursor(conn):
    return conn.execute(
        "SELECT live_signal_id::text FROM v2_strategy_claim_cursors"
    ).fetchone()[0]


def priority_cohort(conn, value, *, count=200, expires=60003):
    conn.execute(
        "INSERT INTO v2_inbound_signals(signal_id,source,environment,request_key,snapshot) "
        "SELECT lpad(to_hex(n),32,'0')::uuid,'tv_bridge','SANDBOX','priority-'||n,"
        "jsonb_build_object('observed_at',1,'expires_at_ms',%s,'symbol','ETHUSDT',"
        "'signal',CASE WHEN n>=130 THEN 'PRIORITY' ELSE 'TREND_UP' END,"
        "'features','{}'::jsonb) FROM generate_series(1,%s) n",
        (expires, count),
    )
    tasks(conn, value.scope.consumer)
    conn.execute(
        "UPDATE v2_strategy_tasks SET attempts=8 WHERE signal_id<=%s::uuid",
        (identity(100),),
    )
    set_cursors(conn, value.scope.consumer, identity=100, expiry=expires)


def test_pg_priority_jump_refresh_preserves_unattempted_middle_outside_head(
    database, monkeypatch
):
    import v2_core.scheduling as module

    value = worker(database, deferred=True)
    with database() as conn:
        priority_cohort(conn, value, count=170)
    scheduler, clock, seen, windows = queue(value), [0.0], [], []
    scheduler.priority_events = ("PRIORITY",)
    scheduler.monotonic = lambda: clock[0]
    value.runtime._now = lambda: 3 + int(clock[0] * 1000)
    original = module.bounded_claim_page

    def record(*args, **kwargs):
        result = original(*args, **kwargs)
        windows.append(
            {
                "checkpoint": result["live_checkpoint"],
                "rotating": set(result["live_positions"]),
                "done": set(result["live_contiguous_done"]),
            }
        )
        return result

    def consume(selected, **_):
        seen.append(selected)
        clock[0] += 0.3
        return {"status": "DEFERRED", "reason": "QA_WAIT"}

    monkeypatch.setattr(module, "bounded_claim_page", record)
    value.consume = consume
    result = scheduler.run_once(100, hot_only=True, budget_ms=25000)
    assert seen[0] == identity(130)
    assert 2 <= len(windows) <= 4
    # The 5s refresh cannot seek past 101..129 because 130+ were preferred.
    assert windows[1]["checkpoint"] == (60003, UUID(int=100))
    assert {identity(n) for n in range(101, 130)} <= windows[1]["rotating"]
    assert {identity(n) for n in range(101, 171)} <= result.keys()
    assert clock[0] < 60
    with database() as conn:
        assert conn.execute(
            "SELECT count(*),max(attempts) FROM v2_strategy_tasks "
            "WHERE signal_id>%s::uuid",
            (identity(100),),
        ).fetchone() == (70, 1)


def test_pg_many_short_priority_batches_never_checkpoint_past_first_attempt_gap(
    database,
):
    value = worker(database, deferred=True)
    with database() as conn:
        priority_cohort(conn, value, count=140)
    seen = set()
    for _ in range(9):
        scheduler = queue(value)
        scheduler.priority_events = ("PRIORITY",)
        result = scheduler.run_once(5, hot_only=True)
        seen.update(result)
        with database() as conn:
            first_gap = conn.execute(
                "SELECT signal_id::text FROM v2_strategy_tasks WHERE attempts=0 "
                "ORDER BY signal_id LIMIT 1"
            ).fetchone()
            if first_gap is not None:
                assert UUID(cursor(conn)).int < UUID(first_gap[0]).int
    assert {identity(n) for n in range(101, 141)} <= seen


@pytest.mark.parametrize("blocked", ["leased", "future_due", "row_locked"])
def test_pg_unclaimable_first_attempts_allow_local_seek_but_never_durable_skip(
    database, blocked
):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 240)
        tasks(conn, value.scope.consumer)
        if blocked == "leased":
            conn.execute(
                "UPDATE v2_strategy_tasks SET lease_token=%s,"
                "lease_until=clock_timestamp()+interval '1 hour' WHERE signal_id<=%s::uuid",
                (str(uuid4()), identity(100)),
            )
        elif blocked == "future_due":
            conn.execute(
                "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()+interval '1 hour' "
                "WHERE signal_id<=%s::uuid",
                (identity(100),),
            )
    with database() as locker:
        if blocked == "row_locked":
            locker.execute(
                "SELECT signal_id FROM v2_strategy_tasks WHERE signal_id<=%s::uuid FOR UPDATE",
                (identity(100),),
            ).fetchall()
        result = queue(value).run_once(40, hot_only=True)
        assert len(result) == 40 and all(UUID(i).int > 100 for i in result)
        with database() as conn:
            assert cursor(conn) is None
            assert conn.execute(
                "SELECT max(attempts) FROM v2_strategy_tasks WHERE signal_id<=%s::uuid",
                (identity(100),),
            ).fetchone() == (0,)
    with database() as conn:
        conn.execute(
            "UPDATE v2_strategy_tasks SET lease_token=NULL,lease_until=NULL,"
            "next_attempt_at=clock_timestamp() WHERE signal_id<=%s::uuid",
            (identity(100),),
        )
    assert set(queue(value).run_once(20, hot_only=True)) == {
        identity(n) for n in range(1, 21)
    }


def test_pg_missing_and_foreign_task_are_holes_until_real_committed_attempt(database):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 4)
        conn.execute(
            "INSERT INTO v2_strategy_tasks(consumer,signal_id,attempts) "
            "SELECT %s,signal_id,1 FROM v2_inbound_signals WHERE signal_id<>%s::uuid",
            (value.scope.consumer, identity(2)),
        )
        conn.execute(
            "INSERT INTO v2_strategy_tasks(consumer,signal_id,attempts) VALUES(%s,%s,9)",
            (value.scope.consumer + "-foreign", identity(2)),
        )
        original = bounded_claim_page(conn, **arguments(value))
        assert original["live_contiguous_done"] == {identity(n) for n in (1, 3, 4)}
        assert claim_live_progress(original) == (100000, UUID(int=1))
        checkpoint_claim_live(
            conn,
            consumer=value.scope.consumer,
            source="tv_bridge",
            environment="SANDBOX",
            cursor=(100000, UUID(int=1)),
        )
    with database() as late:
        late.execute(
            "INSERT INTO v2_strategy_tasks(consumer,signal_id) VALUES(%s,%s)",
            (value.scope.consumer, identity(2)),
        )
        with database() as other:
            unseen = bounded_claim_page(other, **arguments(value))
            assert identity(2) not in unseen["live_contiguous_done"]
            assert claim_live_progress(unseen) is None
    with database() as conn:
        refreshed = bounded_claim_page(conn, **arguments(value))
        assert identity(2) not in refreshed["live_contiguous_done"]
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1 WHERE consumer=%s AND signal_id=%s",
            (value.scope.consumer, identity(2)),
        )
        assert refreshed["live_tail"] == (None, None)
        assert refreshed["live_rotating_ids"] == [UUID(int=n) for n in (2, 3, 4)]
        assert claim_live_progress(refreshed, signal_id=identity(2)) == (None, None)
        assert refreshed["live_contiguous_done"] == {identity(n) for n in (2, 3, 4)}


def test_pg_claim_and_contiguous_checkpoint_roll_back_together(database):
    @contextmanager
    def failed_commit():
        with database() as conn:

            class Connection:
                def execute(self, query, *args, **kwargs):
                    result = conn.execute(query, *args, **kwargs)
                    if (
                        isinstance(query, str)
                        and query.startswith(
                            "UPDATE v2_strategy_claim_cursors SET live_expiry_ms="
                        )
                        and "ready_signal_id" not in query
                    ):
                        raise ValueError("QA_AFTER_CURSOR_WRITE")
                    return result

                def __getattr__(self, name):
                    return getattr(conn, name)

            yield Connection()

    value = worker(failed_commit, deferred=True)
    consumed = []

    def unexpected_consume(selected, **_):
        consumed.append(selected)
        return {"status": "DEFERRED"}

    value.consume = unexpected_consume
    with database() as conn:
        seed(conn, 3)
        tasks(conn, value.scope.consumer)
    with pytest.raises(ValueError, match="QA_AFTER_CURSOR_WRITE"):
        queue(value).run_once(1, hot_only=True)
    assert consumed == []  # Rollback exits this run; no poisoned local page reuse.
    with database() as conn:
        assert cursor(conn) is None
        assert conn.execute(
            "SELECT sum(attempts),count(lease_token) FROM v2_strategy_tasks"
        ).fetchone() == (0, 0)
    assert queue(worker(database, deferred=True)).run_once(1, hot_only=True) == {
        identity(1): "DEFERRED"
    }


def test_pg_bounded_progress_probe_uses_exact_scoped_pk_with_stale_history(database):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 20000)
        tasks(conn, value.scope.consumer + "-old")
        conn.execute("ANALYZE v2_strategy_tasks")
        conn.execute(
            "INSERT INTO v2_strategy_tasks(consumer,signal_id,attempts) "
            "SELECT %s,signal_id,1 FROM v2_inbound_signals WHERE signal_id>%s::uuid",
            (value.scope.consumer, identity(1)),
        )
        targets = [UUID(int=1), UUID(int=20000), UUID(int=20001)]
        assert conn.execute(
            _LIVE_ATTEMPTED_SQL, (targets, value.scope.consumer)
        ).fetchall() == [(identity(20000),)]
        plan = conn.execute(
            "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) " + _LIVE_ATTEMPTED_SQL,
            (targets, value.scope.consumer),
        ).fetchone()[0]
        probes = [
            node
            for node in _nodes(plan)
            if node.get("Relation Name") == "v2_strategy_tasks"
        ]
        assert len(probes) == 1
        assert probes[0].get("Index Name") == "v2_strategy_tasks_pkey"
        assert probes[0]["Actual Loops"] == len(targets)
        assert probes[0]["Actual Rows"] <= 1
        assert probes[0].get("Shared Hit Blocks", 0) < 64


def test_pg_late_commit_outside_head_revisited_with_spare_bounded_capacity(database):
    value = worker(database, deferred=True)
    late = identity(150)
    with database() as conn:
        seed(conn, 149)
        seed(conn, 250, offset=150)
        tasks(conn, value.scope.consumer)
        conn.execute("UPDATE v2_strategy_tasks SET attempts=8")
        set_cursors(conn, value.scope.consumer, identity=200, expiry=100000)
    with database() as writer:
        seed(writer, 1, offset=149)
        # Its UUID lies behind both cursors, beyond the first 100 live rows;
        # it was absent from the earlier snapshots, not a known attempt=0 gap.
        with database() as conn:
            prior = bounded_claim_page(conn, **arguments(value))
            assert late not in prior["live_positions"]
    seen = set()
    for batch in range(12):
        with database() as conn:
            seed(conn, 5, offset=1000 + batch * 5, expires=110000)
            # Fixture retries remain due, so success must come from bounded
            # discovery/rotation and first-attempt fairness, not an empty queue.
            conn.execute(
                "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()"
            )
        seen.update(queue(value).run_once(40, hot_only=True))
        if late in seen:
            break
    assert late in seen
    with database() as conn:
        assert conn.execute(
            "SELECT attempts FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=%s",
            (value.scope.consumer, late),
        ).fetchone() == (1,)


def test_pg_empty_tail_and_busy_head_wrap_to_recover_old_middle_gap(database):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 200)
        tasks(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=CASE WHEN signal_id=%s::uuid THEN 0 ELSE 8 END",
            (identity(150),),
        )
        # Also exercises recovery from an already-overadvanced pre-fix cursor.
        set_cursors(conn, value.scope.consumer, identity=200, expiry=100000)
    first = queue(value).run_once(1, hot_only=True)
    assert len(first) == 1 and all(UUID(i).int <= 100 for i in first)
    with database() as conn:
        assert cursor(conn) is None
    seen = set()
    for _ in range(3):
        with database() as conn:
            conn.execute(
                "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()"
            )
        seen.update(queue(value).run_once(5, hot_only=True))
    assert identity(150) in seen
