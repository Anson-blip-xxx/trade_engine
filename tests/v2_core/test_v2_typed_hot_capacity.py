"""Typed-only live coverage: bounded discovery is not an execution batch limit.

These fixtures use an isolated PostgreSQL schema and no venue connection. We
measure unique first attempts, not expired receipts or advancing metadata.
"""

from contextlib import contextmanager
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from psycopg import sql

from tests.support.v2_admission import database as database_fixture
from tests.support.v2_admission import strategy_worker
from v2_core.ready_queue import bounded_claim_page, bounded_discovery_page
from v2_core.scheduling import StrategyScheduler
from v2_core.strategy import StrategyDecision

database = database_fixture
ROOT = Path(__file__).resolve().parents[2]


def seed(conn, count, *, offset=0, observed=1, expires=100000, source="tv_bridge"):
    rows = conn.execute(
        """INSERT INTO v2_inbound_signals
        (signal_id,source,environment,request_key,snapshot,received_at)
        SELECT lpad(to_hex(n),32,'0')::uuid,%s,'SANDBOX','capacity-'||n::text,
          jsonb_build_object('observed_at',%s,'expires_at_ms',%s,
            'symbol','ETHUSDT','signal','TREND_UP','features','{}'::jsonb),
          clock_timestamp()+n*interval '1 microsecond'
        FROM generate_series(%s::int,%s::int) n RETURNING signal_id::text""",
        (source, observed, expires, offset + 1, offset + count),
    ).fetchall()
    return {row[0] for row in rows}


def worker(connect, *, deferred=False):
    value = strategy_worker(
        connect, decide=lambda *_: StrategyDecision("IGNORED", "QA_CAPACITY")
    )[0]
    if deferred:
        # No fabricated receipt. The real scheduler must leave this pending,
        # then still cover never-attempted peers before revisiting it.
        value.consume = lambda identity, **_: {
            "status": "DEFERRED",
            "reason": "QA_NO_SETUP",
            "signal_id": identity,
        }
    return value


def queue(value):
    scheduler = StrategyScheduler(value, context_provider=lambda _: {})
    scheduler.bounded_claims = True
    return scheduler


def tasks(conn, consumer):
    conn.execute(
        "INSERT INTO v2_strategy_tasks(consumer,signal_id) "
        "SELECT %s,signal_id FROM v2_inbound_signals ON CONFLICT DO NOTHING",
        (consumer,),
    )


def test_hot_discovery_528_tail_has_independent_100_row_pages(database):
    value = worker(database)
    with database() as conn:
        identities = seed(conn, 528)
    for run in range(6):
        scheduler = queue(value)  # every production batch is disposable
        assert scheduler.run_once(1, hot_only=True, discover_only=True) == {}
        assert scheduler.last_run_diagnostics["hot_discovery_scanned"] <= 200
        with database() as conn:
            rows = conn.execute(
                "SELECT signal_id::text,attempts FROM v2_strategy_tasks WHERE consumer=%s",
                (value.scope.consumer,),
            ).fetchall()
        assert len(rows) == min((run + 1) * 100, 528)
        assert all(attempts == 0 for _, attempts in rows)
    assert {identity for identity, _ in rows} == identities
    assert str(UUID(int=528)) in identities


def test_live_claim_40_reuses_page_and_next_job_resumes_after_actual_claim(database):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 150)
    first = queue(value).run_once(40, hot_only=True)
    assert set(first) == {str(UUID(int=n)) for n in range(1, 41)}
    with database() as conn:
        assert conn.execute(
            "SELECT live_signal_id::text FROM v2_strategy_claim_cursors"
        ).fetchone() == (str(UUID(int=40)),)
    second = queue(value).run_once(40, hot_only=True)
    assert set(second) == {str(UUID(int=n)) for n in range(41, 81)}
    with database() as conn:
        assert conn.execute(
            "SELECT count(*) FILTER(WHERE attempts>0),max(attempts),"
            "count(*) FILTER(WHERE completed_at IS NOT NULL) FROM v2_strategy_tasks"
        ).fetchone() == (80, 1, 0)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)


def test_first_attempts_win_over_due_failed_retries_in_live_window(database):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 100)
        tasks(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=8,error_code='CANDLE_ARCHIVE_STALE' "
            "WHERE signal_id<=%s::uuid",
            (str(UUID(int=20)),),
        )
    result = queue(value).run_once(40, hot_only=True)
    assert set(result) == {str(UUID(int=n)) for n in range(21, 61)}


def test_live_checkpoint_order_is_independent_of_task_arrival_time(database):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 150)
        tasks(conn, value.scope.consumer)
        # Deliberately reverse task creation order relative to the UUID seek.
        conn.execute(
            "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()-"
            "(('x'||right(replace(signal_id::text,'-',''),8))::bit(32)::int)*interval '1 second'"
        )
    assert set(queue(value).run_once(40, hot_only=True)) == {
        str(UUID(int=n)) for n in range(1, 41)
    }
    assert set(queue(value).run_once(40, hot_only=True)) == {
        str(UUID(int=n)) for n in range(41, 81)
    }


def test_history_retains_share_when_each_batch_budget_stops_before_five(database):
    value = worker(database, deferred=True)
    with database() as conn:
        current = seed(conn, 100)
        old = seed(conn, 200, offset=100000, expires=2)
        tasks(conn, value.scope.consumer)
    clock, calls = [0.0], []

    def deferred(identity, **_):
        calls.append(identity)
        clock[0] += 0.6
        return {"status": "DEFERRED", "reason": "QA_WAIT"}

    value.consume = deferred
    for _ in range(4):
        scheduler = queue(value)
        scheduler.monotonic = lambda: clock[0]
        result = scheduler.run_once(40, hot_only=True, budget_ms=1000)
        assert len(result) == 2
    assert set(calls) & old
    assert set(calls) & current


def test_528_first_attempt_coverage_survives_large_history_and_retries(database):
    value = worker(database, deferred=True)
    with database() as conn:
        current = seed(conn, 528)
        old = seed(conn, 20000, offset=100000, expires=2)
        tasks(conn, value.scope.consumer)
        conn.execute(
            (ROOT / "db/migrations/20261127_strategy_history_seek.sql").read_text()
        )
        for relation in (
            "v2_inbound_signals",
            "v2_strategy_tasks",
            "v2_strategy_ready",
        ):
            conn.execute(sql.SQL("ANALYZE {}").format(sql.Identifier(relation)))
    seen, recovered = set(), set()
    for _ in range(20):
        result = queue(value).run_once(40, hot_only=True)
        seen.update(set(result) & current)
        recovered.update(set(result) & old)
        # Force retries due in the isolated fixture; they still must not starve
        # a later first attempt. No clocks or leases are relaxed in production.
        with database() as conn:
            conn.execute(
                "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()"
            )
        if seen == current and recovered:
            break
    assert seen == current
    assert recovered, "historical recovery retains its reserved share"
    with database() as conn:
        assert conn.execute("SELECT count(*) FROM v2_signal_receipts").fetchone() == (
            0,
        )


def test_unclaimable_first_page_does_not_hide_later_live_tasks(database):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 240)
        tasks(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET lease_token=%s,lease_until=clock_timestamp()+interval '1 hour' "
            "WHERE signal_id<=%s::uuid",
            (str(uuid4()), str(UUID(int=100))),
        )
    result = queue(value).run_once(40, hot_only=True)
    assert len(result) == 40
    assert all(UUID(identity).int > 100 for identity in result)
    with database() as conn:
        assert conn.execute(
            "SELECT count(*),sum(attempts) FROM v2_strategy_tasks WHERE signal_id<=%s::uuid",
            (str(UUID(int=100)),),
        ).fetchone() == (100, 0)


def test_empty_or_locked_windows_have_hard_read_bound(database, monkeypatch):
    import v2_core.scheduling as module

    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 1000)
        tasks(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET lease_token=%s,lease_until=clock_timestamp()+interval '1 hour'",
            (str(uuid4()),),
        )
    original, calls = module.bounded_claim_page, []

    def counted(*args, **kwargs):
        page = original(*args, **kwargs)
        calls.append(page)
        return page

    monkeypatch.setattr(module, "bounded_claim_page", counted)
    assert queue(value).run_once(40, hot_only=True) == {}
    assert len(calls) == 4
    assert all(
        page["live_scanned"] <= 200
        and page["live_head_scanned"] <= 100
        and page["live_rotating_scanned"] <= 100
        and page["history_scanned"] <= 100
        for page in calls
    )


def test_future_input_cannot_create_intent_or_receipt(database):
    value = worker(database)
    with database() as conn:
        seed(conn, 1, observed=20, expires=30)
    result = queue(value).run_once(40, hot_only=True)
    assert result == {str(UUID(int=1)): "DEFERRED"}
    with database() as conn:
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM v2_signal_receipts").fetchone() == (
            0,
        )
        assert conn.execute(
            "SELECT completed_at,lease_token FROM v2_strategy_tasks"
        ).fetchone() == (None, None)


def test_hot_discovery_real_statement_is_bounded_before_large_task_probes(database):
    statements, input_reads = [], []

    @contextmanager
    def recorded():
        with database() as conn:

            class Connection:
                def execute(self, query, *args, **kwargs):
                    if (
                        isinstance(query, str)
                        and "WITH undiscovered AS MATERIALIZED" in query
                    ):
                        statements.append((query, args[0]))
                    if isinstance(query, str) and query.startswith(
                        "SELECT signal_id,((snapshot->>'expires_at_ms')"
                    ):
                        input_reads.append((query, args[0]))
                    return conn.execute(query, *args, **kwargs)

                def __getattr__(self, name):
                    return getattr(conn, name)

            yield Connection()

    value = worker(recorded, deferred=True)
    with database() as conn:
        seed(conn, 20000, offset=100000, expires=2)
        tasks(conn, value.scope.consumer)
        seed(conn, 528)
        conn.execute(
            (ROOT / "db/migrations/20261127_strategy_history_seek.sql").read_text()
        )
        for relation in (
            "v2_inbound_signals",
            "v2_strategy_tasks",
            "v2_strategy_ready",
        ):
            conn.execute(sql.SQL("ANALYZE {}").format(sql.Identifier(relation)))
    assert queue(value).run_once(1, hot_only=True, discover_only=True) == {}
    assert queue(value).run_once(1, hot_only=True, discover_only=True) == {}
    assert len(statements) == 2
    assert len(statements[0][1][0]) == 100
    query, parameters = statements[1]
    assert len(parameters[0]) == 200
    assert parameters[-1] == 200

    def nodes(node):
        yield node
        for child in node.get("Plans", []):
            yield from nodes(child)

    with database() as conn:
        plan = conn.execute("EXPLAIN (FORMAT JSON) " + query, parameters).fetchone()[0][
            0
        ]
        scans = [
            node
            for node in nodes(plan["Plan"])
            if node.get("Relation Name") == "v2_strategy_tasks"
            and node["Node Type"] != "ModifyTable"
        ]
        assert scans
        assert all(
            node.get("Index Name") == "v2_strategy_tasks_pkey"
            and "signal_id" in node.get("Index Cond", "")
            for node in scans
        )
        assert not any(
            node.get("Node Type") == "Seq Scan"
            and node.get("Relation Name") in {"v2_strategy_tasks", "v2_inbound_signals"}
            for node in nodes(plan["Plan"])
        )
        # The second call reads rotation then head. Explain the actual head
        # statement too: its LIMIT must precede all historical task probes.
        head_query, head_parameters = input_reads[-1]
        assert ">(%s,%s::uuid)" not in head_query
        head_plan = conn.execute(
            "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) " + head_query, head_parameters
        ).fetchone()[0][0]["Plan"]
        assert head_plan["Node Type"] == "Limit"
        assert head_plan["Actual Rows"] <= 100
        assert not any(node["Node Type"] == "Seq Scan" for node in nodes(head_plan))
        assert any(
            node.get("Index Name") == "v2_signals_typed_history_seek"
            for node in nodes(head_plan)
        )


def test_discovery_checkpoint_rolls_back_and_revisits_late_input(database):
    value = worker(database)
    kwargs = {
        "consumer": value.scope.consumer,
        "source": "tv_bridge",
        "environment": "SANDBOX",
        "now": 3,
        "size": 1,
    }
    with database() as conn:
        seed(conn, 2, offset=10)
    with database() as conn:
        page = bounded_discovery_page(conn, **kwargs)
        conn.rollback()
    with database() as conn:
        assert bounded_discovery_page(conn, **kwargs) == page
        # A lower identity arriving behind the cursor remains discoverable.
        late = seed(conn, 1)
    seen = set()
    for _ in range(4):
        with database() as conn:
            seen.update(
                str(identity) for identity in bounded_discovery_page(conn, **kwargs)
            )
    assert late <= seen
    with database() as conn:
        assert bounded_discovery_page(conn, **{**kwargs, "source": "s3"}) == []
        assert bounded_discovery_page(conn, **{**kwargs, "environment": "LIVE"}) == []


def set_cursors(conn, consumer, *, identity=200, expiry=50003):
    conn.execute(
        "INSERT INTO v2_strategy_claim_cursors(consumer,source,environment,"
        "live_expiry_ms,live_signal_id,discovery_expiry_ms,discovery_signal_id) "
        "VALUES(%s,'tv_bridge','SANDBOX',%s,%s,%s,%s)",
        (consumer, expiry, str(UUID(int=identity)), expiry, str(UUID(int=identity))),
    )


def test_head_and_rotation_are_both_inserted_without_truncating_cursor_page(database):
    value = worker(database, deferred=True)
    with database() as conn:
        identities = seed(conn, 200, offset=100, expires=50003)
        set_cursors(conn, value.scope.consumer)
    scheduler = queue(value)
    assert scheduler.run_once(1, hot_only=True, discover_only=True) == {}
    assert scheduler.last_run_diagnostics["hot_discovery_scanned"] == 200
    with database() as conn:
        assert {
            row[0]
            for row in conn.execute(
                "SELECT signal_id::text FROM v2_strategy_tasks"
            ).fetchall()
        } == identities
        assert conn.execute(
            "SELECT discovery_signal_id::text FROM v2_strategy_claim_cursors"
        ).fetchone() == (str(UUID(int=300)),)


def test_union_insert_failure_rolls_back_discovery_checkpoint_and_all_tasks(database):
    @contextmanager
    def failing_connection():
        with database() as conn:

            class Connection:
                def execute(self, query, *args, **kwargs):
                    result = conn.execute(query, *args, **kwargs)
                    if (
                        isinstance(query, str)
                        and "WITH undiscovered AS MATERIALIZED" in query
                    ):
                        raise ValueError("QA_INSERT_COMMIT_FAILURE")
                    return result

                def __getattr__(self, name):
                    return getattr(conn, name)

            yield Connection()

    value = worker(failing_connection, deferred=True)
    with database() as conn:
        seed(conn, 200, offset=100, expires=50003)
        set_cursors(conn, value.scope.consumer)
    with pytest.raises(ValueError, match="QA_INSERT_COMMIT_FAILURE"):
        queue(value).run_once(1, hot_only=True, discover_only=True)
    with database() as conn:
        assert conn.execute("SELECT count(*) FROM v2_strategy_tasks").fetchone() == (0,)
        assert conn.execute(
            "SELECT discovery_signal_id::text FROM v2_strategy_claim_cursors"
        ).fetchone() == (str(UUID(int=200)),)
    queue(worker(database, deferred=True)).run_once(
        1, hot_only=True, discover_only=True
    )
    with database() as conn:
        assert conn.execute("SELECT count(*) FROM v2_strategy_tasks").fetchone() == (
            200,
        )


def test_committed_late_head_is_discovered_and_claimed_next_batch_not_after_wrap(
    database,
):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 300, offset=100, expires=50003)
        tasks(conn, value.scope.consumer)
        # Most of the head is already complete, while rotating tasks are retries.
        conn.execute(
            "UPDATE v2_strategy_tasks SET completed_at=clock_timestamp() "
            "WHERE signal_id<=%s::uuid",
            (str(UUID(int=199)),),
        )
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=8,error_code='QA_RETRY' "
            "WHERE completed_at IS NULL"
        )
        set_cursors(conn, value.scope.consumer)
    # The input commits behind an already-advanced discovery cursor. Separate
    # connections exercise real visibility, not a sequential in-memory model.
    with database() as delayed:
        late = seed(delayed, 1, expires=50003)
        with database() as conn:
            before_commit = bounded_discovery_page(
                conn,
                consumer=value.scope.consumer,
                source="tv_bridge",
                environment="SANDBOX",
                now=3,
            )
            assert not late & {str(identity) for identity in before_commit}
    assert 50003 - value.runtime._now() == 50000
    result = queue(value).run_once(1, hot_only=True)
    assert set(result) == late
    with database() as conn:
        assert conn.execute(
            "SELECT attempts,completed_at,lease_token FROM v2_strategy_tasks "
            "WHERE signal_id=%s",
            (next(iter(late)),),
        ).fetchone() == (1, None, None)
        # Head recovery does not rewind or jump the original live checkpoint.
        assert conn.execute(
            "SELECT live_signal_id::text FROM v2_strategy_claim_cursors"
        ).fetchone() == (str(UUID(int=200)),)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)


def test_head_revisit_keeps_rotation_and_history_bounded_and_rollback_safe(database):
    value = worker(database, deferred=True)
    with database() as conn:
        seed(conn, 300, offset=100, expires=50003)
        late = seed(conn, 1, expires=50003)
        old = seed(conn, 2, offset=1000, expires=2)
        tasks(conn, value.scope.consumer)
        set_cursors(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_claim_cursors SET ready_signal_id=%s",
            (str(UUID(int=1000)),),
        )
    kwargs = {
        "consumer": value.scope.consumer,
        "source": "tv_bridge",
        "environment": "SANDBOX",
        "now": 3,
        "mode": "READY",
        "size": 100,
        "advance_live": False,
    }
    with database() as conn:
        page = bounded_claim_page(conn, **kwargs)
        conn.rollback()
    with database() as conn:
        assert bounded_claim_page(conn, **kwargs) == page
        assert conn.execute(
            "SELECT live_signal_id::text FROM v2_strategy_claim_cursors"
        ).fetchone() == (str(UUID(int=200)),)
    assert late <= {str(identity) for identity in page["live_head_ids"]}
    assert not late & page["live_positions"].keys()
    assert {str(identity) for identity in page["history_ids"]} == old
    assert {str(identity) for identity in page["live_rotating_ids"]} == {
        str(UUID(int=n)) for n in range(201, 301)
    }
    assert len(page["signal_ids"]) == 202
    assert page["live_tail"] == (50003, UUID(int=300))


def test_rotating_tail_progresses_with_continuously_new_head_first_attempts(database):
    value = worker(database, deferred=True)
    with database() as conn:
        current = seed(conn, 300, offset=100, expires=50003)
        tasks(conn, value.scope.consumer)
        set_cursors(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET completed_at=clock_timestamp() "
            "WHERE signal_id<=%s::uuid",
            (str(UUID(int=200)),),
        )
    tail_seen, head_seen = set(), set()
    for run in range(6):
        with database() as conn:
            fresh = seed(conn, 5, offset=run * 5, expires=50003)
        result = queue(value).run_once(10, hot_only=True)
        tail_seen.update(set(result) & current)
        head_seen.update(set(result) & fresh)
    assert len(tail_seen) >= 20
    assert len(head_seen) >= 20
    assert all(UUID(identity).int > 200 for identity in tail_seen)


@pytest.mark.parametrize("claim", [False, True])
def test_pure_head_union_retains_only_rotating_cursor_and_physical_bounds(claim):
    class Connection:
        calls = None

        def __init__(self):
            self.calls = []
            self.rows = []

        def execute(self, query, parameters):
            self.calls.append((query, parameters))
            if "FROM v2_inbound_signals" in query:
                start = 201 if ">(%s,%s::uuid)" in query else 1
                self.rows = [(UUID(int=start + i), 50003) for i in range(2)]
            elif "FROM v2_strategy_ready" in query:
                self.rows = [(UUID(int=1001),)]
            return self

        def fetchone(self):
            return (
                (50003, UUID(int=200), None, False) if claim else (50003, UUID(int=200))
            )

        def fetchall(self):
            return self.rows

    conn = Connection()
    kwargs = {
        "consumer": "qa",
        "source": "s3",
        "environment": "SANDBOX",
        "now": 3,
        "size": 2,
    }
    if claim:
        page = bounded_claim_page(conn, **kwargs, mode="READY", advance_live=False)
        assert page["live_positions"] == {
            str(UUID(int=i)): (50003, UUID(int=i)) for i in (201, 202)
        }
        assert page["live_tail"] == (50003, UUID(int=202))
        assert page["live_checkpoint"] == (50003, UUID(int=200))
        assert set(page["live_ids"]) == {UUID(int=i) for i in (1, 2, 201, 202)}
        assert page["history_ids"] == [UUID(int=1001)]
        assert conn.calls[-1][1][:2] == (50003, UUID(int=200))
    else:
        assert set(bounded_discovery_page(conn, **kwargs)) == {
            UUID(int=i) for i in (1, 2, 201, 202)
        }
        assert conn.calls[-1][1][:2] == (50003, UUID(int=202))
    live_queries = [call for call in conn.calls if "FROM v2_inbound_signals" in call[0]]
    assert len(live_queries) == 2
    assert all(
        query.endswith("LIMIT %s") and args[-1] == 2 for query, args in live_queries
    )


def test_legacy_hot_discovery_retains_original_execution_limit(database):
    value = worker(database)
    with database() as conn:
        seed(conn, 120)
    legacy = StrategyScheduler(value, context_provider=lambda _: {})
    assert legacy.run_once(1, hot_only=True, discover_only=True) == {}
    with database() as conn:
        assert conn.execute("SELECT count(*) FROM v2_strategy_tasks").fetchone() == (1,)
        assert conn.execute(
            "SELECT count(*) FROM v2_strategy_claim_cursors"
        ).fetchone() == (0,)


def test_discovery_migration_is_additive_to_existing_claim_cursor(database):
    with database() as conn:
        conn.execute(
            "ALTER TABLE v2_strategy_claim_cursors DROP COLUMN discovery_expiry_ms, DROP COLUMN discovery_signal_id"
        )
        conn.execute(
            "INSERT INTO v2_strategy_claim_cursors(consumer,source,environment,live_expiry_ms,live_signal_id) VALUES('qa','s3','SANDBOX',100,%s)",
            (str(UUID(int=2)),),
        )
        conn.execute(
            (
                ROOT / "db/migrations/20261201_strategy_hot_discovery_cursor.sql"
            ).read_text()
        )
        assert conn.execute(
            "SELECT live_expiry_ms,live_signal_id::text,discovery_expiry_ms,discovery_signal_id FROM v2_strategy_claim_cursors"
        ).fetchone() == (100, str(UUID(int=2)), None, None)


@pytest.mark.parametrize(
    "size,now", [(0, 3), (201, 3), (True, 3), (100, -1), (100, True)]
)
def test_invalid_discovery_bounds_are_rejected_before_sql(size, now):
    class NoSQL:
        def execute(self, *_):
            pytest.fail("invalid bounds must not touch a database")

    with pytest.raises(ValueError, match="BOUNDED_DISCOVERY_PAGE_REQUIRED"):
        bounded_discovery_page(
            NoSQL(),
            consumer="qa",
            source="s3",
            environment="SANDBOX",
            now=now,
            size=size,
        )
