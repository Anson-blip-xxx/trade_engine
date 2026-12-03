"""Arrival discovery is an optional bounded hint, never a new authority.

Only the isolated PostgreSQL fixture may run SQL here. The timestamp index is
not a commit-order guarantee: raw rotation and canonical tasks remain required.
"""

from contextlib import contextmanager
from types import SimpleNamespace
from uuid import UUID

import pytest
from psycopg.errors import UndefinedColumn

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_strategy_receipt_lookup import _nodes
from tests.v2_core.test_v2_typed_hot_capacity import queue, seed, set_cursors, worker
from v2_core.ready_queue import _recent_discovery, bounded_discovery_page

database = database_fixture


def arguments(**changes):
    return {
        "consumer": "QA-recent-discovery",
        "source": "tv_bridge",
        "environment": "SANDBOX",
        "now": 3,
        **changes,
    }


class Stub:
    def __init__(self, *, indexed=True, fail=False):
        self.indexed = indexed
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

    def execute(self, query, args=None):
        self.calls.append((query, args))
        if self.fail:
            raise UndefinedColumn("isolated schema change")
        return SimpleNamespace(
            fetchone=lambda: (self.indexed,), fetchall=lambda: [(UUID(int=1),)]
        )


def test_pure_recent_physical_limit_precedes_ttl_filter():
    conn = Stub()
    rows, status = _recent_discovery(
        conn, source="tv_bridge", environment="SANDBOX", now=3, size=100
    )
    assert rows == [(UUID(int=1),)] and status == "BOUNDED_ARRIVAL_HEAD"
    assert len(conn.calls) == 2
    query, params = conn.calls[1]
    assert "WITH recent AS MATERIALIZED" in query
    assert query.index("LIMIT %s)") < query.index("expires_at_ms")
    compact = "".join(query.split())
    assert "WHERE(environment,source)>=(%s,%s)" in compact
    assert "ORDERBYenvironment,source,received_atDESCLIMIT%s" in compact
    assert "FROMrecentWHEREenvironment=%sANDsource=%sAND" in compact
    assert params == ("SANDBOX", "tv_bridge", 100, "SANDBOX", "tv_bridge", 3)


@pytest.mark.parametrize("fail", [False, True])
def test_pure_recent_unavailability_is_explicit_and_not_empty_healthy(fail):
    conn = Stub(indexed=False, fail=fail)
    assert _recent_discovery(
        conn, source="tv_bridge", environment="SANDBOX", now=3, size=100
    ) == (
        [],
        "FALLBACK_RECENT_READ_UNAVAILABLE"
        if fail
        else "FALLBACK_RECENT_INDEX_UNAVAILABLE",
    )
    assert len(conn.calls) == 1
    assert conn.rollbacks == int(fail)


@pytest.mark.parametrize(
    "changes",
    [{"include_recent": 1}, {"include_recent": "yes"}, {"diagnostics": []}],
)
def test_pure_recent_configuration_must_be_explicit(changes):
    conn = Stub()
    with pytest.raises(ValueError, match="BOUNDED_DISCOVERY_PAGE_REQUIRED"):
        bounded_discovery_page(conn, **arguments(**changes))
    assert conn.calls == []


def seed_late_arrival(conn, consumer):
    # The missing identity lies behind both seek cursors and beyond head100.
    seed(conn, 139, expires=60003)
    seed(conn, 350, offset=150, expires=60003)
    set_cursors(conn, consumer, identity=350, expiry=60003)
    return seed(conn, 1, offset=139, expires=60003).pop()


def test_pg_recent_arrival_behind_cursor_outside_head_joins_full_page(database):
    with database() as conn:
        late = seed_late_arrival(conn, arguments()["consumer"])
        diagnostics = {}
        rows = bounded_discovery_page(
            conn, **arguments(include_recent=True, diagnostics=diagnostics)
        )
        assert late in {str(item) for item in rows}
        assert 200 < len(rows) <= 300
        assert len(rows) == len(set(rows))
        assert diagnostics == {
            "recent_discovery_status": "BOUNDED_ARRIVAL_HEAD",
            "recent_discovered": 100,
        }
        # Neither the smaller UUID nor arrival ordering may move the rotation.
        assert conn.execute(
            "SELECT discovery_expiry_ms,discovery_signal_id::text,"
            "live_signal_id::text FROM v2_strategy_claim_cursors"
        ).fetchone() == (60003, str(UUID(int=450)), str(UUID(int=350)))
        assert conn.execute("SELECT count(*) FROM v2_strategy_tasks").fetchone() == (0,)


def test_pg_recent_expired_physical_head_does_not_scan_back_for_valid_rows(database):
    with database() as conn:
        valid = seed(conn, 1, expires=60003).pop()
        seed(conn, 100, offset=1000, expires=2)
        rows, status = _recent_discovery(
            conn, source="tv_bridge", environment="SANDBOX", now=3, size=100
        )
        assert rows == [] and status == "BOUNDED_ARRIVAL_HEAD"
        diagnostics = {}
        fallback = bounded_discovery_page(
            conn, **arguments(include_recent=True, diagnostics=diagnostics)
        )
        assert valid in {str(item) for item in fallback}
        assert diagnostics["recent_discovered"] == 0


def test_pg_recent_head_is_scoped_before_physical_limit(database):
    with database() as conn:
        valid = seed(conn, 1, expires=60003).pop()
        seed(conn, 120, offset=1000, expires=60003, source="other-source")
        conn.execute(
            "INSERT INTO v2_inbound_signals "
            "(signal_id,source,environment,request_key,snapshot) "
            "SELECT lpad(to_hex(n),32,'0')::uuid,'tv_bridge','LIVE','other-env-'||n,"
            "jsonb_build_object('observed_at',1,'expires_at_ms',60003) "
            "FROM generate_series(2001,2120) n"
        )
        rows, status = _recent_discovery(
            conn, source="tv_bridge", environment="SANDBOX", now=3, size=100
        )
        assert status == "BOUNDED_ARRIVAL_HEAD"
        assert [str(row[0]) for row in rows] == [valid]


@pytest.mark.parametrize("target_exists", [False, True])
def test_pg_recent_scope_successors_are_never_membership(target_exists, database):
    with database() as conn:
        valid = seed(conn, 1, expires=60003) if target_exists else set()
        # Both lower and higher lexicographic sources surround the exact key.
        # When the scope has <100 rows the physical seek includes successors;
        # the outer equality must reject those, including an absent scope.
        seed(conn, 120, offset=1000, expires=60003, source="aa-before")
        seed(conn, 120, offset=2000, expires=60003, source="zz-after")
        conn.execute(
            "INSERT INTO v2_inbound_signals "
            "(signal_id,source,environment,request_key,snapshot) "
            "SELECT lpad(to_hex(n),32,'0')::uuid,'tv_bridge',"
            "CASE WHEN n<4000 THEN 'AA-before' ELSE 'ZZ-after' END,'scope-'||n,"
            "jsonb_build_object('observed_at',1,'expires_at_ms',60003) "
            "FROM generate_series(3001,4120) n"
        )
        rows, status = _recent_discovery(
            conn, source="tv_bridge", environment="SANDBOX", now=3, size=100
        )
        assert status == "BOUNDED_ARRIVAL_HEAD"
        assert {str(row[0]) for row in rows} == valid


def test_pg_recent_cold_statistics_use_bounded_arrival_index(database):
    from v2_core.ready_queue import RECENT_DISCOVERY_SQL

    with database() as conn:
        # Only this isolated QA table: retain the deliberately misleading
        # one-row statistics after substantial expired history arrives.
        conn.execute("ALTER TABLE v2_inbound_signals SET (autovacuum_enabled=false)")
        seed(conn, 1, expires=2)
        conn.execute("ANALYZE v2_inbound_signals")
        seed(conn, 20000, offset=10000, expires=2)
        latest = seed(conn, 150, offset=40000, expires=60003)
        args = ("SANDBOX", "tv_bridge", 100, "SANDBOX", "tv_bridge", 3)
        rows = conn.execute(RECENT_DISCOVERY_SQL, args).fetchall()
        assert len(rows) == 100
        assert {str(row[0]) for row in rows} <= latest
        plan = conn.execute(
            "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) " + RECENT_DISCOVERY_SQL, args
        ).fetchone()[0][0]["Plan"]
        nodes = [node for node in _nodes(plan) if "Node Type" in node]
        assert plan["Actual Rows"] == 100, plan
        scans = [
            node for node in nodes if node.get("Relation Name") == "v2_inbound_signals"
        ]
        assert len(scans) == 1, plan
        assert scans[0].get("Index Name") == "v2_market_signal_demand", plan
        assert scans[0]["Actual Rows"] == 100, plan
        assert scans[0]["Actual Loops"] == 1, plan
        assert any(
            node["Node Type"] == "Limit" and node["Actual Rows"] == 100
            for node in nodes
        ), plan
        assert not any(
            node["Node Type"] in {"Sort", "Incremental Sort", "Seq Scan"}
            for node in nodes
        ), plan
        assert max(node.get("Actual Rows", 0) for node in nodes) <= 100, plan
        assert (
            plan.get("Shared Hit Blocks", 0) + plan.get("Shared Read Blocks", 0) < 500
        ), plan


@pytest.mark.parametrize(
    "index_kind", ["missing", "ascending", "wrong_keys", "partial"]
)
def test_pg_recent_bad_index_keeps_raw_rotation_with_explicit_fallback(
    database, index_kind
):
    definitions = {
        "ascending": "(environment,source,received_at ASC)",
        "wrong_keys": "(source,environment,received_at DESC)",
        "partial": "(environment,source,received_at DESC) WHERE source='tv_bridge'",
    }
    with database() as conn:
        late = seed_late_arrival(conn, arguments()["consumer"])
        conn.execute("DROP INDEX v2_market_signal_demand")
        if index_kind != "missing":
            conn.execute(
                "CREATE INDEX v2_market_signal_demand ON v2_inbound_signals "
                + definitions[index_kind]
            )
        diagnostics = {}
        rows = bounded_discovery_page(
            conn, **arguments(include_recent=True, diagnostics=diagnostics)
        )
        assert len(rows) == 200
        assert late not in {str(item) for item in rows}
        assert diagnostics == {
            "recent_discovery_status": "FALLBACK_RECENT_INDEX_UNAVAILABLE",
            "recent_discovered": 0,
        }
        assert conn.execute("SELECT 1").fetchone() == (1,)


def test_pg_recent_default_off_does_not_change_legacy_window(database):
    with database() as conn:
        late = seed_late_arrival(conn, arguments()["consumer"])
        diagnostics = {}
        rows = bounded_discovery_page(conn, **arguments(diagnostics=diagnostics))
        assert len(rows) == 200
        assert late not in {str(item) for item in rows}
        assert diagnostics == {
            "recent_discovery_status": "DISABLED",
            "recent_discovered": 0,
        }


def test_pg_recent_union_insertion_and_rotation_share_atomic_rollback(database):
    value = worker(database, deferred=True)
    selected = queue(value)
    selected.live_task_hints = True
    assert selected.priority_events == ()
    with database() as conn:
        late = seed_late_arrival(conn, value.scope.consumer)
    with pytest.raises(RuntimeError, match="QA rollback"), database() as conn:
        assert 200 < selected._discover_hot(conn, now=3) <= 300
        raise RuntimeError("QA rollback")
    with database() as conn:
        assert conn.execute("SELECT count(*) FROM v2_strategy_tasks").fetchone() == (0,)
        assert conn.execute(
            "SELECT discovery_signal_id::text FROM v2_strategy_claim_cursors"
        ).fetchone() == (str(UUID(int=350)),)
        assert 200 < selected._discover_hot(conn, now=3) <= 300
    with database() as conn:
        rows = conn.execute(
            "SELECT signal_id::text,attempts FROM v2_strategy_tasks"
        ).fetchall()
        assert late in {row[0] for row in rows}
        assert 200 < len(rows) <= 300 and all(row[1] == 0 for row in rows)
        assert conn.execute(
            "SELECT discovery_signal_id::text FROM v2_strategy_claim_cursors"
        ).fetchone() == (str(UUID(int=450)),)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)
