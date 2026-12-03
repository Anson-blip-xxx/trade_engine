"""Opt-in head ranking changes order, never retry membership or authority."""

from contextlib import contextmanager
from uuid import UUID, uuid4

import pytest
from psycopg.errors import QueryCanceled, UndefinedTable

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_live_task_hint_integration import (
    assert_no_order_authority,
    scheduler,
)
from tests.v2_core.test_v2_strategy_receipt_lookup import _nodes
from tests.v2_core.test_v2_typed_hot_capacity import tasks, worker
from v2_core.live_task_hints import live_task_hints_page
from v2_core.market_retry_rank import HEAD_RANK_SQL, rank_market_retries

database = database_fixture
CONSUMER = "QA-market-retry-rank"


def identities(*numbers):
    return [UUID(int=number) for number in numbers]


def rank(conn, values, **changes):
    return rank_market_retries(
        conn,
        values,
        **{"source": "quant", "environment": "SANDBOX", "now": 1000, **changes},
    )


class Stub:
    def __init__(self, rows=(), *, fail=None, previous=(0, 0)):
        self.rows, self.fail, self.previous = rows, fail, previous
        self.calls, self.rollbacks = [], 0

    @contextmanager
    def transaction(self):
        try:
            yield
        except Exception:
            self.rollbacks += 1
            raise

    def execute(self, query, args=None):
        self.calls.append((query, args))
        if query == HEAD_RANK_SQL and self.fail:
            raise self.fail("simulated unavailable rank read")
        return self

    def fetchone(self):
        return self.previous

    def fetchall(self):
        return self.rows


@pytest.mark.parametrize(
    "values,changes",
    [
        ((), {}),
        (identities(*range(101)), {}),
        (identities(1, 1), {}),
        (["bad"], {}),
        ([True], {}),
        (identities(1), {"now": True}),
        (identities(1), {"now": -1}),
        (identities(1), {"now": 2**63}),
    ],
)
def test_pure_invalid_bounds_never_read(values, changes):
    conn = Stub()
    with pytest.raises(ValueError, match="MARKET_RETRY_RANK_BOUNDS_REQUIRED"):
        rank(conn, values, **changes)
    assert conn.calls == []


@pytest.mark.parametrize(
    "changes", [{"source": "s3"}, {"source": "tv_bridge"}, {"environment": "LIVE"}]
)
def test_pure_other_sources_and_environments_do_not_read(changes):
    conn = Stub()
    assert rank(conn, identities(1), **changes) == (identities(1), "DISABLED")
    assert conn.calls == []


def test_pure_empty_does_not_read():
    conn = Stub()
    assert rank(conn, []) == ([], "EMPTY")
    assert conn.calls == []


@pytest.mark.parametrize("previous,limits", [((0, 0), (100, 50)), ((20, 10), (20, 10))])
def test_pure_stable_order_preserves_identity_type_membership_and_timeouts(
    previous, limits
):
    original = [str(value) for value in identities(9, 5, 3, 1)]
    conn = Stub(
        list(zip(identities(9, 5, 3, 1), (None, 700, 700, 10))), previous=previous
    )
    result, status = rank(conn, original)
    assert result == [original[1], original[2], original[3], original[0]]
    assert original == [str(value) for value in identities(9, 5, 3, 1)]
    assert status == "HEAD_ORDERED"
    assert conn.calls[1][1] == tuple(f"{value}ms" for value in limits)
    assert conn.calls[-1][1] == tuple(f"{value}ms" for value in previous)
    assert conn.calls[2][1] == (identities(9, 5, 3, 1), 1000)
    assert "LIMIT 100" in HEAD_RANK_SQL
    assert "signal_id=p.signal_id LIMIT 1 OFFSET 0" in HEAD_RANK_SQL
    assert "environment='SANDBOX' AND symbol=s.symbol" in HEAD_RANK_SQL
    assert "expires_at" not in HEAD_RANK_SQL and "90" not in HEAD_RANK_SQL


@pytest.mark.parametrize("failure", [UndefinedTable, QueryCanceled])
def test_pure_query_failure_returns_complete_original_page(failure):
    conn = Stub(fail=failure)
    assert rank(conn, identities(2, 1)) == (
        identities(2, 1),
        "MARKET_RETRY_RANK_UNAVAILABLE",
    )
    assert conn.rollbacks == 1


@pytest.mark.parametrize(
    "rows",
    [
        [],
        [(UUID(int=1), 1001)],
        [(UUID(int=1), True)],
        [(UUID(int=2), 1)],
        [(UUID(int=1), 1), (UUID(int=1), 2)],
    ],
)
def test_pure_invalid_result_cannot_inject_drop_duplicate_or_authorize(rows):
    conn = Stub(rows)
    assert rank(conn, identities(1)) == (identities(1), "MARKET_RETRY_RANK_UNAVAILABLE")
    assert conn.rollbacks == 1


def head_table(conn):
    # Exact relevant columns/PK from the shared-market migration. No venue,
    # Redis, archive, market policy, credential or service database is used.
    conn.execute(
        "CREATE TABLE v2_market_symbol_heads (environment text NOT NULL,symbol text NOT NULL,"
        "observed_at_ms bigint NOT NULL DEFAULT 0,status text NOT NULL,"
        "PRIMARY KEY(environment,symbol))"
    )


def signals(
    conn, count, *, offset=0, expires=100000, source="quant", environment="SANDBOX"
):
    rows = conn.execute(
        """INSERT INTO v2_inbound_signals
        (signal_id,source,environment,request_key,snapshot,received_at)
        SELECT lpad(to_hex(n),32,'0')::uuid,%s,%s,'rank-'||n::text,
          jsonb_build_object('observed_at',1,'expires_at_ms',%s,
            'symbol','QA-'||(lpad(to_hex(n),32,'0')::uuid)::text,
            'signal','TREND_UP','features','{}'::jsonb),
          clock_timestamp()+n*interval '1 microsecond'
        FROM generate_series(%s::int,%s::int) n RETURNING signal_id::text""",
        (source, environment, expires, offset + 1, offset + count),
    ).fetchall()
    return {row[0] for row in rows}


def head(conn, number, observed, *, status="CURRENT", environment="SANDBOX"):
    conn.execute(
        "INSERT INTO v2_market_symbol_heads(environment,symbol,observed_at_ms,status) "
        "VALUES(%s,%s,%s,%s)",
        (environment, "QA-" + str(UUID(int=number)), observed, status),
    )


def retries(conn, consumer=CONSUMER, selected=None):
    tasks(conn, consumer)
    conn.execute(
        "UPDATE v2_strategy_tasks SET attempts=1,error_code='CANDLE_ARCHIVE_STALE',"
        "next_attempt_at='2000-01-01T00:00:00Z' WHERE consumer=%s "
        + ("AND signal_id=ANY(%s::uuid[])" if selected is not None else ""),
        (consumer, sorted(selected)) if selected is not None else (consumer,),
    )


def hints(conn, **changes):
    return live_task_hints_page(
        conn,
        **{
            "consumer": CONSUMER,
            "source": "quant",
            "environment": "SANDBOX",
            "now": 1000,
            **changes,
        },
    )


def test_pg_rank_only_reorders_original_physical_hundred_oldest_due(database):
    with database() as conn:
        head_table(conn)
        signals(conn, 101)
        retries(conn)
        for number in range(1, 102):
            head(conn, number, 10 if number < 100 else 900 + number - 100)
        original = hints(conn)
        ranked = hints(conn, rank_market_retry=True)
        assert original["market_retry_ids"] == identities(*range(1, 101))
        assert ranked["market_retry_ids"] == identities(100, *range(1, 100))
        assert UUID(int=101) not in ranked["market_retry_ids"]
        assert ranked["first_ids"] == original["first_ids"] == []
        assert ranked["status"] == original["status"] == "READY"
        assert ranked["market_retry_rank_status"] == "HEAD_ORDERED"
        assert "market_retry_rank_status" not in original
        assert conn.execute(
            "SELECT min(attempts),max(attempts),count(lease_token) FROM v2_strategy_tasks"
        ).fetchone() == (1, 1, 0)


def test_pg_equal_heads_preserve_due_order_not_uuid_order(database):
    with database() as conn:
        head_table(conn)
        signals(conn, 3)
        retries(conn)
        for number in (1, 2, 3):
            head(conn, number, 500)
        conn.execute(
            "UPDATE v2_strategy_tasks SET next_attempt_at=next_attempt_at-interval '1 second' WHERE signal_id=%s",
            (UUID(int=3),),
        )
        original = hints(conn)["market_retry_ids"]
        assert original == identities(3, 1, 2)
        assert hints(conn, rank_market_retry=True)["market_retry_ids"] == original


def test_pg_missing_future_noncurrent_foreign_heads_cannot_win(database):
    with database() as conn:
        head_table(conn)
        signals(conn, 5)
        signals(conn, 1, offset=5, source="s3")
        signals(conn, 1, offset=6, environment="LIVE")
        signals(conn, 1, offset=7)
        for number, observed, status in (
            (1, 100, "CURRENT"),
            (2, 500, "CURRENT"),
            (3, 1001, "CURRENT"),
            (4, 999, "STALE"),
            (6, 999, "CURRENT"),
            (7, 999, "CURRENT"),
            (8, -1, "CURRENT"),
        ):
            head(conn, number, observed, status=status)
        head(conn, 5, 1000, environment="LIVE")
        original = identities(5, 3, 4, 6, 7, 8, 2, 1, 999)
        result, status = rank(conn, original)
        assert result == identities(2, 1, 5, 3, 4, 6, 7, 8, 999)
        assert status == "HEAD_ORDERED"
        assert set(result) == set(original)


@pytest.mark.parametrize("unavailable", ["table", "column", "read_timeout"])
def test_pg_failed_read_preserves_hints_outer_transaction_and_settings(
    database, unavailable
):
    with database() as conn:
        signals(conn, 2)
        retries(conn, selected={str(UUID(int=1))})
        if unavailable == "column":
            head_table(conn)
            conn.execute("ALTER TABLE v2_market_symbol_heads DROP COLUMN status")
        elif unavailable == "read_timeout":
            # An unexpectedly slow relation must be contained by the hint's
            # statement timeout, not abort or stall the caller's transaction.
            conn.execute(
                "CREATE VIEW v2_market_symbol_heads AS SELECT 'SANDBOX'::text AS environment,"
                "'QA-00000000-0000-0000-0000-000000000001'::text AS symbol,"
                "500::bigint AS observed_at_ms,'CURRENT'::text AS status FROM pg_sleep(1)"
            )
        conn.execute("SET LOCAL statement_timeout='1234ms'")
        conn.execute("SET LOCAL lock_timeout='4321ms'")
        original = hints(conn)
        result = hints(conn, rank_market_retry=True)
        assert result == {
            **original,
            "market_retry_rank_status": "MARKET_RETRY_RANK_UNAVAILABLE",
        }
        assert conn.execute("SELECT count(*) FROM v2_inbound_signals").fetchone() == (
            2,
        )
        assert conn.execute("SHOW statement_timeout").fetchone() == ("1234ms",)
        assert conn.execute("SHOW lock_timeout").fetchone() == ("4321ms",)


def test_pg_head_lock_timeout_preserves_oldest_due_page_and_outer_transaction(database):
    with database() as conn:
        head_table(conn)
        signals(conn, 2)
        retries(conn)
    with database() as locker, database() as conn:
        locker.execute("LOCK TABLE v2_market_symbol_heads IN ACCESS EXCLUSIVE MODE")
        conn.execute("SET LOCAL statement_timeout='1234ms'")
        conn.execute("SET LOCAL lock_timeout='4321ms'")
        original = hints(conn)
        result = hints(conn, rank_market_retry=True)
        assert result == {
            **original,
            "market_retry_rank_status": "MARKET_RETRY_RANK_UNAVAILABLE",
        }
        assert conn.execute("SELECT 1").fetchone() == (1,)
        assert conn.execute("SHOW statement_timeout").fetchone() == ("1234ms",)
        assert conn.execute("SHOW lock_timeout").fetchone() == ("4321ms",)


def test_pg_query_plan_uses_at_most_hundred_primary_key_probes(database):
    with database() as conn:
        head_table(conn)
        signals(conn, 10000)
        conn.execute(
            "INSERT INTO v2_market_symbol_heads SELECT 'SANDBOX',snapshot->>'symbol',500,'CURRENT' FROM v2_inbound_signals"
        )
        conn.execute("ANALYZE v2_inbound_signals")
        conn.execute("ANALYZE v2_market_symbol_heads")
        plan = conn.execute(
            "EXPLAIN (ANALYZE,FORMAT JSON) " + HEAD_RANK_SQL,
            (identities(*range(1, 101)), 1000),
        ).fetchone()[0][0]["Plan"]
        probes = [
            node
            for node in _nodes(plan)
            if node.get("Relation Name")
            in {"v2_inbound_signals", "v2_market_symbol_heads"}
        ]
        assert len(probes) == 2, plan
        for node in probes:
            assert node["Node Type"] == "Index Scan", node
            assert node["Index Name"].endswith("_pkey"), node
            assert node["Actual Rows"] <= 1 and node["Actual Loops"] <= 100, node
        assert plan["Actual Rows"] == 100


@pytest.mark.parametrize("enabled", [False, True])
def test_pg_quant_ranking_keeps_original_first_attempt_and_history_shares(
    database, enabled
):
    value = worker(database, deferred=True)
    value.source = "quant"
    value.runtime._now = lambda: 1000
    with database() as conn:
        head_table(conn)
        old = signals(conn, 20, expires=2)
        fresh = signals(conn, 260, offset=1000)
        pending = signals(conn, 40, offset=2000)
        retries(conn, value.scope.consumer, pending)
        for number in range(2001, 2041):
            head(conn, number, number - 2000)
    selected = scheduler(value)
    selected.market_retry_every = 3
    selected.rank_market_retry = enabled
    result = list(selected.run_once(40, hot_only=True))
    retry_turns = [2, 5, 8, 11, 17, 20, 23, 26, 32, 35, 38]
    assert [n for n, item in enumerate(result) if item in pending] == retry_turns
    assert [n for n, item in enumerate(result) if item in old] == [
        4,
        9,
        14,
        19,
        24,
        29,
        34,
        39,
    ]
    assert sum(item in fresh for item in result) == 21
    expected = range(2040, 2029, -1) if enabled else range(2001, 2012)
    assert [UUID(result[n]).int for n in retry_turns] == list(expected)
    if enabled:
        assert (
            selected.last_run_diagnostics["market_retry_rank_status"] == "HEAD_ORDERED"
        )
    else:
        assert "market_retry_rank_status" not in selected.last_run_diagnostics
    with database() as conn:
        assert_no_order_authority(conn)


def test_pg_canonical_due_lease_completion_scope_and_expiry_remain_final(
    database, monkeypatch
):
    import v2_core.scheduling as module

    value = worker(database, deferred=True)
    value.source = "quant"
    now = [1000]
    value.runtime._now = lambda: now[0]
    with database() as conn:
        head_table(conn)
        signals(conn, 20, offset=1000)
        pending = signals(conn, 4)
        pending |= signals(conn, 1, offset=4, source="s3")
        pending |= signals(conn, 1, offset=5)
        pending |= signals(conn, 1, offset=6, expires=1001)
        retries(conn, value.scope.consumer, pending)
        for number in range(1, 8):
            head(conn, number, number * 100)
        conn.execute(
            "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()+interval '1 hour' WHERE signal_id=%s",
            (UUID(int=2),),
        )
        conn.execute(
            "UPDATE v2_strategy_tasks SET lease_token=%s,lease_until=clock_timestamp()+interval '1 hour' WHERE signal_id=%s",
            (uuid4(), UUID(int=3)),
        )
        conn.execute(
            "UPDATE v2_strategy_tasks SET completed_at=clock_timestamp() WHERE signal_id=%s",
            (UUID(int=4),),
        )
        conn.execute(
            "UPDATE v2_strategy_tasks SET next_attempt_at=clock_timestamp()+interval '1 hour' WHERE signal_id=%s",
            (UUID(int=6),),
        )
        conn.execute(
            "INSERT INTO v2_strategy_tasks(consumer,signal_id) VALUES('foreign-consumer',%s)",
            (UUID(int=6),),
        )
    original_page = module.bounded_claim_page

    def expire_after_hint(conn, **kwargs):
        page = original_page(conn, **kwargs)
        assert page["live_market_retry_ids"][0] == UUID(int=7)
        now[0] = 1002
        return page

    monkeypatch.setattr(module, "bounded_claim_page", expire_after_hint)
    selected = scheduler(value)
    selected.market_retry_every = 3
    selected.rank_market_retry = True
    result = list(selected.run_once(3, hot_only=True))
    assert len(result) == 3
    assert UUID(result[2]).int == 1
    assert all(UUID(item).int > 1000 for item in result[:2])
    with database() as conn:
        assert_no_order_authority(conn)
        assert conn.execute(
            "SELECT attempts FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=%s",
            (value.scope.consumer, UUID(int=2)),
        ).fetchone() == (1,)
        assert conn.execute(
            "SELECT attempts FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=%s",
            (value.scope.consumer, UUID(int=3)),
        ).fetchone() == (1,)
