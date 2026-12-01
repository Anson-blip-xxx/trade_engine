"""Isolated PostgreSQL demand cap, lock and real execution-fence acceptance.

Run only through the disposable QA harness. No market or venue requests.
"""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event

import psycopg
import pytest
from psycopg import sql

from services.v2_execution_guard import create_execution_guard
from services.v2_management_runtime import ManagementBinding
from services.v2_strategy_market_demand import BoundedMarketDemand, MarketRefreshPolicy
from tests.v2_core.test_v2_settlement_execution_fence import (
    ROOT,
    SCOPE,
    database,
    fenced,
    route_update,
)

__all__ = ["database", "fenced"]


def scene(fenced, *, max_active=32):
    with fenced.admin() as conn:
        conn.execute((ROOT / "db/migrations/20260929_shared_market.sql").read_text())
        conn.execute(
            sql.SQL("GRANT SELECT,INSERT,UPDATE ON v2_market_demands TO {}").format(
                sql.Identifier(fenced.worker)
            )
        )
    args = {key: value for key, value in fenced.args.items() if key != "environment"}
    binding = ManagementBinding(SCOPE, **args)
    return BoundedMarketDemand(
        fenced.restricted,
        binding=binding,
        guard=create_execution_guard(fenced.restricted, **fenced.args),
        stop=Event(),
        policy=MarketRefreshPolicy(max_active=max_active),
    )


def now(connect):
    with connect() as conn:
        return conn.execute(
            "SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint"
        ).fetchone()[0]


def request(demand, tick, target="BTCUSDT"):
    return demand.request(
        target, observed_at_ms=tick - 60000, expires_at_ms=tick + 90000
    )


def rows(connect):
    with connect() as conn:
        return conn.execute(
            "SELECT environment,symbol,expires_at_ms FROM v2_market_demands ORDER BY symbol"
        ).fetchall()


def test_real_fenced_request_is_bounded_idempotent_and_never_renews(fenced):
    demand = scene(fenced)
    before = now(fenced.admin)
    assert request(demand, before) == "REQUESTED"
    stored = rows(fenced.admin)
    after = now(fenced.admin)
    assert len(stored) == 1 and stored[0][:2] == ("SANDBOX", "BTCUSDT")
    assert before + 30000 <= stored[0][2] <= after + 30000
    assert request(demand, before) == "ALREADY_REQUESTED"
    assert rows(fenced.admin) == stored


def test_real_parallel_typed_requests_cannot_exceed_cap(fenced):
    demand = scene(fenced, max_active=1)
    tick = now(fenced.admin)
    barrier = Barrier(2)

    def attempt(target):
        barrier.wait(timeout=5)
        return request(demand, tick, target)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(attempt, ("BTCUSDT", "ETHUSDT")))
    assert results.count("REQUESTED") == 1
    assert set(results) <= {"REQUESTED", "BUSY", "CAPACITY"}
    assert len(rows(fenced.admin)) == 1


def test_real_existing_other_demand_is_not_evicted_when_at_cap(fenced):
    demand = scene(fenced, max_active=1)
    tick = now(fenced.admin)
    with fenced.admin() as conn:
        conn.execute(
            "INSERT INTO v2_market_demands VALUES('SANDBOX','ETHUSDT',%s)",
            (tick + 900000,),
        )
    stored = rows(fenced.admin)
    assert request(demand, tick) == "CAPACITY"
    assert rows(fenced.admin) == stored


def test_real_advisory_contention_returns_busy_without_wait(fenced):
    demand = scene(fenced)
    tick = now(fenced.admin)
    with fenced.admin() as owner:
        owner.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended('typed-market-refresh:SANDBOX',0))"
        )
        assert request(demand, tick) == "BUSY"
    assert rows(fenced.admin) == []


def test_real_row_conflict_is_bounded_and_leaves_other_writer_untouched(fenced):
    demand = scene(fenced)
    tick = now(fenced.admin)
    with fenced.admin() as conn:
        conn.execute(
            "INSERT INTO v2_market_demands VALUES('SANDBOX','BTCUSDT',%s)",
            (tick - 60001,),
        )
    with fenced.admin() as owner:
        owner.execute(
            "UPDATE v2_market_demands SET expires_at_ms=%s WHERE symbol='BTCUSDT'",
            (tick + 900000,),
        )
        with pytest.raises(psycopg.errors.LockNotAvailable):
            request(demand, tick)
    assert rows(fenced.admin) == [("SANDBOX", "BTCUSDT", tick + 900000)]


def test_real_draining_route_refuses_open_refresh_metadata(fenced):
    demand = scene(fenced)
    tick = now(fenced.admin)
    route_update(fenced, "SET phase='DRAINING'")
    with pytest.raises(ValueError, match="EXECUTION_FENCED"):
        request(demand, tick)
    assert rows(fenced.admin) == []


def test_real_source_expiry_and_renewal_cooldown(fenced):
    demand = scene(fenced)
    tick = now(fenced.admin)
    assert (
        demand.request("BTCUSDT", observed_at_ms=tick - 90000, expires_at_ms=tick - 1)
        == "SIGNAL_NOT_CURRENT"
    )
    with fenced.admin() as conn:
        conn.execute(
            "INSERT INTO v2_market_demands VALUES('SANDBOX','BTCUSDT',%s)",
            (tick - 10000,),
        )
    assert request(demand, tick) == "COOLDOWN"
    with fenced.admin() as conn:
        conn.execute(
            "UPDATE v2_market_demands SET expires_at_ms=%s WHERE symbol='BTCUSDT'",
            (tick - 70000,),
        )
    assert request(demand, tick) == "REQUESTED"
