"""Fresh pending task sets cannot be skipped by an expiry/UUID high-water mark."""

import json
import re
from contextlib import contextmanager
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from psycopg.errors import UndefinedColumn

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_strategy_receipt_lookup import _nodes
from tests.v2_core.test_v2_typed_hot_capacity import seed, tasks
from v2_core.live_task_hints import (
    _CAPABILITIES_SQL,
    _FIRST,
    _FIRST_PREDICATE,
    _KEYS,
    _RETRY,
    _RETRY_PREDICATE,
    FIRST_SQL,
    MARKET_RETRY_SQL,
    _status,
    live_task_hints_page,
)

database = database_fixture
ROOT = Path(__file__).resolve().parents[2]
CONSUMER = "QA-live-hints-tenant-a"


def arguments(**changes):
    return {
        "consumer": CONSUMER,
        "source": "tv_bridge",
        "environment": "SANDBOX",
        "now": 3,
        **changes,
    }


def metadata(*, retry=False):
    keys = _KEYS + (["next_attempt_at"] if retry else []) + ["signal_id"]
    return {
        "name": _RETRY if retry else _FIRST,
        "valid": True,
        "btree": True,
        "unique": False,
        "plain": True,
        "default_ops": True,
        "default_collations": True,
        "key_count": len(keys),
        "all_count": len(keys),
        "keys": keys,
        "options": [0] * len(keys),
        "predicate": _RETRY_PREDICATE if retry else _FIRST_PREDICATE,
    }


class Stub:
    def __init__(self, *, capabilities=None, fail=False):
        self.capabilities = capabilities or (
            True,
            True,
            [metadata(), metadata(retry=True)],
        )
        self.fail = fail
        self.calls = []
        self.rollbacks = 0

    @contextmanager
    def transaction(self):
        try:
            yield
        except Exception:
            self.rollbacks += 1
            raise

    def execute(self, query, args):
        self.calls.append((query, args))
        if self.fail:
            raise UndefinedColumn("simulated schema race")
        return self

    def fetchone(self):
        return self.capabilities

    def fetchall(self):
        return [(UUID(int=1 if self.calls[-1][0] == FIRST_SQL else 2),)]


def test_pure_fresh_bounded_queries_have_no_cursor_due_lease_or_join_filter():
    conn = Stub()
    assert live_task_hints_page(conn, **arguments(size=31)) == {
        "first_ids": [UUID(int=1)],
        "market_retry_ids": [UUID(int=2)],
        "status": "READY",
    }
    assert len(conn.calls) == 3
    for query, args in conn.calls[1:]:
        assert args == (
            CONSUMER,
            "tv_bridge",
            "SANDBOX",
            3,
            31,
            CONSUMER,
            "tv_bridge",
            "SANDBOX",
        )
        assert query.count("LIMIT %s)") == 1
        assert "WITH page AS MATERIALIZED" in query
        assert query.index("LIMIT %s)") < query.index("WHERE consumer=%s")
        assert not any(
            word in query for word in ("JOIN", "lease_until", "cursor", "OFFSET")
        )
        assert "next_attempt_at<" not in query and "next_attempt_at>" not in query
    assert (
        "ORDER BY consumer,queue_source,queue_environment,queue_expiry_ms,next_attempt_at,signal_id"
        in MARKET_RETRY_SQL
    )
    assert FIRST_SQL.endswith("ORDER BY queue_expiry_ms,signal_id")
    assert MARKET_RETRY_SQL.endswith(
        "ORDER BY queue_expiry_ms,next_attempt_at,signal_id"
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"size": 0},
        {"size": 101},
        {"size": True},
        {"now": -1},
        {"now": True},
        {"now": 2**63},
        {"consumer": ""},
        {"source": None},
    ],
)
def test_pure_bad_bounds_do_not_touch_database(changes):
    conn = Stub()
    with pytest.raises(ValueError, match="LIVE_TASK_HINTS_BOUNDS_REQUIRED"):
        live_task_hints_page(conn, **arguments(**changes))
    assert conn.calls == []


@pytest.mark.parametrize(
    "column,value",
    [
        ("valid", False),
        ("btree", False),
        ("unique", True),
        ("plain", False),
        ("default_ops", False),
        ("default_collations", False),
        ("key_count", 4),
        ("all_count", 6),
        ("keys", list(reversed(_KEYS + ["signal_id"]))),
        ("options", [0, 0, 0, 1, 0]),
        ("predicate", "completed_at IS NULL"),
    ],
)
def test_pure_wrong_or_unready_index_is_not_empty_healthy_queue(column, value):
    first = metadata()
    first[column] = value
    conn = Stub(capabilities=(True, True, [first, metadata(retry=True)]))
    result = live_task_hints_page(conn, **arguments())
    assert result == {
        "first_ids": [],
        "market_retry_ids": [],
        "status": "LIVE_TASK_HINTS_INDEX_INVALID",
    }
    assert len(conn.calls) == 1


@pytest.mark.parametrize(
    "capabilities,expected",
    [
        (None, "SCHEMA_UNAVAILABLE"),
        ((False, True, []), "SCHEMA_UNAVAILABLE"),
        ((True, False, []), "TRIGGER_INVALID"),
        ((True, True, []), "INDEX_INVALID"),
    ],
)
def test_pure_explicit_capability_failure_status(capabilities, expected):
    assert _status(capabilities) == "LIVE_TASK_HINTS_" + expected


def test_pure_postgres_failure_rolls_back_savepoint_for_existing_fallback():
    conn = Stub(fail=True)
    assert (
        live_task_hints_page(conn, **arguments())["status"]
        == "LIVE_TASK_HINTS_QUERY_UNAVAILABLE"
    )
    assert conn.rollbacks == 1


def test_pure_schema_and_online_index_definitions_match_without_history_backfill():
    base = (ROOT / "db/postgres_v2_core_schema.sql").read_text()
    ddl = (ROOT / "db/migrations/20261203_strategy_live_task_hints.sql").read_text()
    indexes = (
        ROOT / "db/migrations/20261203_strategy_live_task_hint_indexes.sql"
    ).read_text()
    online = (
        ROOT / "deploy/v2-testnet/strategy-live-task-hint-indexes.sql"
    ).read_text()
    trigger = ddl[ddl.index("ALTER TABLE") :]
    assert trigger.strip() in base
    pattern = r"CREATE INDEX(?: CONCURRENTLY)? IF NOT EXISTS.*?;"
    expected = re.findall(pattern, indexes, re.DOTALL)
    actual = re.findall(pattern, online, re.DOTALL)
    assert len(expected) == len(actual) == 2
    for offline, production in zip(expected, actual, strict=True):
        assert offline in base
        assert offline == production.replace(" CONCURRENTLY", "").replace(
            "trade_v2.", ""
        )
    assert "UPDATE v2_strategy_tasks" not in ddl
    assert "CREATE INDEX" not in "\n".join(
        line for line in ddl.splitlines() if not line.startswith("--")
    )
    assert "SECURITY DEFINER" not in ddl
    assert online.index("current_database()<>'trade_v2_testnet'") < online.index(
        "CREATE INDEX CONCURRENTLY"
    )


def test_pg_trigger_owns_hints_and_rehydrates_old_null_metadata(database):
    with database() as conn:
        seed(conn, 2)
        conn.execute(
            "INSERT INTO v2_strategy_tasks(consumer,signal_id,queue_source,queue_environment,queue_expiry_ms) "
            "SELECT %s,signal_id,'forged','LIVE',999 FROM v2_inbound_signals",
            (CONSUMER,),
        )
        assert conn.execute(
            "SELECT DISTINCT queue_source,queue_environment,queue_expiry_ms FROM v2_strategy_tasks"
        ).fetchall() == [("tv_bridge", "SANDBOX", 100000)]
        conn.execute(
            "UPDATE v2_strategy_tasks SET queue_source='forged',queue_expiry_ms=999"
        )
        result = live_task_hints_page(conn, **arguments())
        capabilities = conn.execute(_CAPABILITIES_SQL, ([_FIRST, _RETRY],)).fetchone()
        assert result["status"] == "READY", (result, capabilities)
        assert result["first_ids"] == [
            UUID(int=1),
            UUID(int=2),
        ], (result, capabilities)
        conn.execute(
            "ALTER TABLE v2_strategy_tasks DISABLE TRIGGER v2_strategy_live_hint_sync"
        )
        conn.execute(
            "UPDATE v2_strategy_tasks SET queue_source=NULL,queue_environment=NULL,queue_expiry_ms=NULL"
        )
        conn.execute(
            "ALTER TABLE v2_strategy_tasks ENABLE ALWAYS TRIGGER v2_strategy_live_hint_sync"
        )
        assert live_task_hints_page(conn, **arguments())["first_ids"] == []
        conn.execute(
            "UPDATE v2_strategy_tasks SET error_code='QA_BACKFILL' WHERE signal_id=%s",
            (UUID(int=2),),
        )
        assert live_task_hints_page(conn, **arguments())["first_ids"] == [UUID(int=2)]
        assert conn.execute(
            "SELECT count(*) FROM v2_strategy_tasks WHERE queue_expiry_ms IS NULL"
        ).fetchone() == (1,)


def test_pg_scope_expiry_and_first_retry_membership_are_fresh(database):
    with database() as conn:
        seed(conn, 6)
        seed(conn, 2, offset=100, source="s3")
        seed(conn, 2, offset=200, expires=2)
        tasks(conn, CONSUMER)
        tasks(conn, "foreign-consumer")
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,error_code='CANDLE_ARCHIVE_STALE' WHERE consumer=%s AND signal_id=%s",
            (CONSUMER, UUID(int=2)),
        )
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,error_code='QA_OTHER' WHERE consumer=%s AND signal_id=%s",
            (CONSUMER, UUID(int=3)),
        )
        conn.execute(
            "UPDATE v2_strategy_tasks SET completed_at=clock_timestamp() WHERE consumer=%s AND signal_id=%s",
            (CONSUMER, UUID(int=4)),
        )
        result = live_task_hints_page(conn, **arguments())
        assert result == {
            "status": "READY",
            "first_ids": [UUID(int=n) for n in (1, 5, 6)],
            "market_retry_ids": [UUID(int=2)],
        }
        assert (
            live_task_hints_page(conn, **arguments(environment="LIVE"))["first_ids"]
            == []
        )
        assert (
            len(
                live_task_hints_page(conn, **arguments(consumer="foreign-consumer"))[
                    "first_ids"
                ]
            )
            == 6
        )
        with pytest.raises(RuntimeError, match="rollback"), conn.transaction():
            conn.execute(
                "UPDATE v2_strategy_tasks SET attempts=1,error_code='CANDLE_HISTORY_INCOMPLETE' WHERE consumer=%s AND signal_id=%s",
                (CONSUMER, UUID(int=1)),
            )
            assert (
                UUID(int=1)
                not in live_task_hints_page(conn, **arguments())["first_ids"]
            )
            raise RuntimeError("rollback")
        assert live_task_hints_page(conn, **arguments()) == result


def test_pg_late_commit_behind_arbitrary_cursor_returns_in_next_pending_set(database):
    with database() as conn:
        seed(conn, 140)
        seed(conn, 180, offset=160)
        tasks(conn, CONSUMER)
        conn.execute("UPDATE v2_strategy_tasks SET attempts=20,error_code='NO_SETUP'")
        conn.execute(
            "INSERT INTO v2_strategy_claim_cursors(consumer,source,environment,live_expiry_ms,live_signal_id) VALUES(%s,'tv_bridge','SANDBOX',100000,%s)",
            (CONSUMER, UUID(int=300)),
        )
    with database() as late:
        seed(late, 1, offset=149)
        tasks(late, CONSUMER)
        with database() as reader:
            assert live_task_hints_page(reader, **arguments())["first_ids"] == []
    with database() as conn:
        assert live_task_hints_page(conn, **arguments())["first_ids"] == [UUID(int=150)]
        assert conn.execute(
            "SELECT live_signal_id FROM v2_strategy_claim_cursors"
        ).fetchone() == (UUID(int=300),)
        # Continually appended peers do not hide the committed missing member.
        seed(conn, 200, offset=400)
        tasks(conn, CONSUMER)
        assert live_task_hints_page(conn, **arguments())["first_ids"][0] == UUID(
            int=150
        )


def test_pg_due_and_lease_are_only_hints_never_claim_authorization(database):
    with database() as conn:
        seed(conn, 2)
        tasks(conn, CONSUMER)
        conn.execute(
            "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()+interval '1 hour',lease_token=%s,lease_until=clock_timestamp()+interval '1 hour'",
            (uuid4(),),
        )
        assert live_task_hints_page(conn, **arguments())["first_ids"] == [
            UUID(int=1),
            UUID(int=2),
        ]
        assert conn.execute(
            "SELECT attempts,lease_token IS NOT NULL FROM v2_strategy_tasks ORDER BY signal_id"
        ).fetchall() == [(0, True), (0, True)]


def test_pg_retry_same_expiry_rotates_by_updated_next_attempt(database):
    with database() as conn:
        seed(conn, 3)
        tasks(conn, CONSUMER)
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,error_code='CANDLE_HISTORY_INCOMPLETE',next_attempt_at='2000-01-01'"
        )
        assert live_task_hints_page(conn, **arguments())["market_retry_ids"] == [
            UUID(int=n) for n in (1, 2, 3)
        ]
        conn.execute(
            "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp() WHERE signal_id=%s",
            (UUID(int=1),),
        )
        assert live_task_hints_page(conn, **arguments())["market_retry_ids"] == [
            UUID(int=n) for n in (2, 3, 1)
        ]


@pytest.mark.parametrize(
    "fault,status",
    [
        ("DROP INDEX v2_strategy_tasks_live_first", "INDEX_INVALID"),
        (
            (
                "DROP INDEX v2_strategy_tasks_live_first; CREATE INDEX v2_strategy_tasks_live_first "
                "ON v2_strategy_tasks(consumer,queue_source,queue_environment,queue_expiry_ms,signal_id) "
                "WHERE completed_at IS NULL"
            ),
            "INDEX_INVALID",
        ),
        (
            "ALTER TABLE v2_strategy_tasks DROP COLUMN queue_source CASCADE",
            "SCHEMA_UNAVAILABLE",
        ),
        (
            "ALTER TABLE v2_strategy_tasks DISABLE TRIGGER v2_strategy_live_hint_sync",
            "TRIGGER_INVALID",
        ),
        (
            "ALTER FUNCTION v2_strategy_live_hint_sync_row() SECURITY DEFINER",
            "TRIGGER_INVALID",
        ),
        (
            "UPDATE pg_index SET indisvalid=false WHERE indexrelid='v2_strategy_tasks_live_first'::regclass",
            "INDEX_INVALID",
        ),
    ],
)
def test_pg_invalid_capability_preserves_canonical_fallback_transaction(
    database, fault, status
):
    with database() as conn:
        seed(conn, 2)
        tasks(conn, CONSUMER)
        conn.execute(fault)
        assert (
            live_task_hints_page(conn, **arguments())["status"]
            == "LIVE_TASK_HINTS_" + status
        )
        assert conn.execute(
            "SELECT count(*) FROM v2_strategy_tasks WHERE attempts=0"
        ).fetchone() == (2,)


def test_pg_query_failure_is_rolled_back_before_original_task_query(database):
    with database() as conn:
        seed(conn, 2)
        tasks(conn, CONSUMER)

        # Force the real SELECT to fail AFTER successful catalog validation.
        class MissingColumnConnection:
            def transaction(self):
                return conn.transaction()

            def execute(self, query, args):
                return conn.execute(
                    "SELECT qa_missing_column" if query == FIRST_SQL else query,
                    args if query != FIRST_SQL else None,
                )

        assert (
            live_task_hints_page(MissingColumnConnection(), **arguments())["status"]
            == "LIVE_TASK_HINTS_QUERY_UNAVAILABLE"
        )
        assert conn.execute("SELECT count(*) FROM v2_strategy_tasks").fetchone() == (2,)


def test_pg_migrations_repeat_without_backfilling_or_deleting_history(database):
    ddl = (ROOT / "db/migrations/20261203_strategy_live_task_hints.sql").read_text()
    indexes = (
        ROOT / "db/migrations/20261203_strategy_live_task_hint_indexes.sql"
    ).read_text()
    with database() as conn:
        seed(conn, 2)
        tasks(conn, CONSUMER)
        conn.execute(
            "ALTER TABLE v2_strategy_tasks DISABLE TRIGGER v2_strategy_live_hint_sync"
        )
        conn.execute(
            "UPDATE v2_strategy_tasks SET queue_source=NULL,queue_environment=NULL,queue_expiry_ms=NULL"
        )
        for _ in range(2):
            conn.execute(ddl)
            conn.execute(indexes)
        assert conn.execute(
            "SELECT count(*) FROM v2_strategy_tasks WHERE queue_expiry_ms IS NULL"
        ).fetchone() == (2,)
        assert live_task_hints_page(conn, **arguments())["status"] == "READY"


@pytest.mark.parametrize("retry", [False, True])
def test_pg_cold_statistics_never_scan_old_tasks_or_receipts(database, retry):
    with database() as conn:
        conn.execute("ALTER TABLE v2_strategy_tasks SET (autovacuum_enabled=false)")
        seed(conn, 1)
        tasks(conn, CONSUMER)
        conn.execute("ANALYZE v2_strategy_tasks")
        # Large unrelated historical population deliberately arrives after stats.
        seed(conn, 20000, offset=10000, expires=2)
        tasks(conn, CONSUMER)
        conn.execute(
            "ALTER TABLE v2_strategy_tasks DISABLE TRIGGER v2_strategy_live_hint_sync"
        )
        conn.execute(
            "UPDATE v2_strategy_tasks SET queue_source=NULL,queue_environment=NULL,queue_expiry_ms=NULL WHERE signal_id>%s AND signal_id<=%s",
            (UUID(int=10000), UUID(int=20000)),
        )
        conn.execute(
            "ALTER TABLE v2_strategy_tasks ENABLE ALWAYS TRIGGER v2_strategy_live_hint_sync"
        )
        seed(conn, 150, offset=200)
        tasks(conn, CONSUMER)
        if retry:
            conn.execute(
                "UPDATE v2_strategy_tasks SET attempts=1,error_code='CANDLE_ARCHIVE_STALE',next_attempt_at='2000-01-01' WHERE queue_expiry_ms>3"
            )
        query = MARKET_RETRY_SQL if retry else FIRST_SQL
        plan = conn.execute(
            "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) " + query,
            (
                CONSUMER,
                "tv_bridge",
                "SANDBOX",
                3,
                100,
                CONSUMER,
                "tv_bridge",
                "SANDBOX",
            ),
        ).fetchone()[0][0]["Plan"]
        nodes = list(_nodes(plan))
        detail = json.dumps(plan)
        assert plan["Actual Rows"] == 100, detail
        # The bounded inner page MUST seek the intended index directly. An
        # outer sort is intentional to guarantee the API's priority order, but
        # it sees at most the already materialized 100 rows, never task history.
        physical_pages = [node for node in nodes if node["Node Type"] == "Limit"]
        assert len(physical_pages) == 1, detail
        physical = physical_pages[0]
        assert len(physical["Plans"]) == 1, detail
        index = physical["Plans"][0]
        assert index["Node Type"] in {"Index Scan", "Index Only Scan"}, detail
        assert index.get("Index Name") == (_RETRY if retry else _FIRST), detail
        assert not any(node["Node Type"] == "Seq Scan" for node in nodes), detail
        assert all(
            node["Actual Rows"] <= 100 for node in nodes if node["Node Type"] == "Sort"
        ), detail
        assert max(node.get("Actual Rows", 0) for node in nodes) <= 100, detail
        assert (
            plan.get("Shared Hit Blocks", 0) + plan.get("Shared Read Blocks", 0) < 500
        ), detail


@pytest.mark.parametrize("retry", [False, True])
def test_pg_bounded_successor_is_not_foreign_scope_or_expiry_membership(
    database, retry
):
    lane = "market_retry_ids" if retry else "first_ids"
    with database() as conn:
        seed(conn, 1, expires=3)  # Exactly expired, not current.
        seed(conn, 1, offset=1, expires=2)
        seed(conn, 1, offset=2, expires=4)
        seed(conn, 120, offset=100, source="zz_other_source")
        tasks(conn, CONSUMER)
        tasks(conn, "ZZ-foreign-consumer")
        if retry:
            conn.execute(
                "UPDATE v2_strategy_tasks SET attempts=1,error_code='CANDLE_ARCHIVE_STALE'"
            )
        assert live_task_hints_page(conn, **arguments(size=100))[lane] == [UUID(int=3)]
        for changes in (
            {"consumer": CONSUMER + "0"},
            {"source": "tt_missing_source"},
            {"environment": "LIVE"},
            {"now": 4},
        ):
            result = live_task_hints_page(conn, **arguments(**changes))
            assert result["status"] == "READY"
            assert result[lane] == [], result


def test_pg_real_capabilities_match_catalog_format(database):
    with database() as conn:
        row = conn.execute(_CAPABILITIES_SQL, ([_FIRST, _RETRY],)).fetchone()
        assert _status(row) == "READY", row
