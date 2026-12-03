"""Cycle-bound leases retain transaction, worker and daemon-lock boundaries."""

import threading
import time
from contextlib import ExitStack, contextmanager
from types import SimpleNamespace

import pytest

from services import v2_market_hub_entry as entry
from services.v2_market_cycle_connections import (
    MarketCycleConnections,
    MarketCycleShutdownFailed,
)
from services.v2_market_parallel_reads import MarketReadShutdownFailed, collect_reads
from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_job_connections import FakeConnection
from tests.v2_core.test_v2_shared_market import shared as shared_fixture
from v2_core.database import connection_factory
from v2_core.shared_market import HostBudget, MarketPolicy
from v2_core.state import BusinessState, StateKey

database = database_fixture
shared = shared_fixture


@pytest.fixture
def pure(monkeypatch):
    import v2_core.job_connections as module

    opened, pools = [], []

    def open_connection(*_args, **_kwargs):
        conn = FakeConnection()
        opened.append(conn)
        return conn

    monkeypatch.setattr(module._JobConnection, "connect", open_connection)
    base = connection_factory("qa-dsn", schema="qa_schema")
    original = base.job_context

    def new_pool(**kwargs):
        pool = original(**kwargs)
        pools.append(pool)
        return pool

    base.job_context = new_pool
    return SimpleNamespace(base=base, opened=opened, pools=pools)


def collect(inputs, read, **changes):
    clock = lambda: time.monotonic_ns() // 1_000_000
    return collect_reads(
        inputs,
        read,
        **{
            "workers": 8,
            "deadline_ms": clock() + 2000,
            "clock_ms": clock,
            "stop_requested": lambda: False,
            **changes,
        },
    )


@pytest.mark.parametrize("value", [True, False, 1, None, "TRUE", "yes", "", []])
def test_pure_config_rejects_implicit_or_malformed_activation(value):
    with pytest.raises(ValueError, match="PG_CYCLE_REUSE_MODE_INVALID"):
        entry.configured_pg_cycle_reuse({"V2_MARKET_PG_CYCLE_REUSE": value})


def test_pure_config_is_off_by_default_and_factory_capacity_stays_opt_in(pure):
    assert entry.configured_pg_cycle_reuse({}) is False
    for value in ("true", "false"):
        assert entry.configured_pg_cycle_reuse({"V2_MARKET_PG_CYCLE_REUSE": value}) is (
            value == "true"
        )
    assert pure.base.job_context()._maximum == 4
    assert pure.base.job_context(max_connections=8)._maximum == 8
    for value in (True, 0, 9, "8"):
        with pytest.raises(ValueError, match="JOB_CONNECTION_LIMIT_REQUIRED"):
            pure.base.job_context(max_connections=value)
    assert pure.opened == []


def test_pure_reuse_is_one_cycle_only_and_every_lease_commits_and_resets(pure):
    connect = MarketCycleConnections(pure.base, enabled=True)
    with pytest.raises(RuntimeError, match="INACTIVE"), connect():
        pytest.fail("no lease outside a cycle")
    with connect.cycle():
        with connect() as first:
            first.execute("SELECT first")
        with connect() as second:
            second.execute("SELECT second")
        assert first is second and first.commits == 2
        assert sum(sql == "DISCARD ALL" for sql, _ in first.statements) == 2
        delayed = connect()
    assert first.closed and pure.pools[0]._closed
    with connect.cycle():
        with pytest.raises(RuntimeError, match="FACTORY_CLOSED"), delayed:
            pytest.fail("an old lease cannot enter a new cycle")
        with connect() as third:
            assert third is not first
    assert all(conn.closed for conn in pure.opened)
    assert len(pure.pools) == len(pure.opened) == 2


def test_pure_disabled_mode_uses_original_factory_without_job_port():
    calls = []

    @contextmanager
    def base():
        calls.append(object())
        yield calls[-1]

    connect = MarketCycleConnections(base)
    with connect.cycle(), connect() as first, connect() as second:
        assert first is not second
    assert len(calls) == 2
    with pytest.raises(ValueError, match="FACTORY_REQUIRED"):
        MarketCycleConnections(base, enabled=True)


@pytest.mark.parametrize("enabled", [True, False])
def test_pure_late_worker_cannot_open_original_or_next_cycle_factory(pure, enabled):
    connect = MarketCycleConnections(pure.base, enabled=enabled)
    errors = []

    def late_worker():
        try:
            with connect():
                pytest.fail("late worker lease")
        except RuntimeError as exc:
            errors.append(str(exc))

    with connect.cycle():
        pass
    worker = threading.Thread(target=late_worker)
    worker.start()
    worker.join(1)
    assert not worker.is_alive() and errors == ["MARKET_CYCLE_CONNECTIONS_INACTIVE"]
    assert pure.opened == []


@pytest.mark.parametrize("stage", ["body", "commit", "reset", "broken"])
def test_pure_lease_failure_never_retries_or_falls_back_and_closes_cycle(pure, stage):
    connect = MarketCycleConnections(pure.base, enabled=True)
    original = RuntimeError("private failure detail")
    with pytest.raises(RuntimeError), connect.cycle():
        with connect() as conn:
            if stage == "body":
                raise original
            if stage == "commit":
                conn.failures["commit"] = original
            if stage == "reset":
                conn.failures["DISCARD ALL"] = original
        if stage == "broken":
            conn.broken = True
            with connect():
                pytest.fail("broken idle socket must not reconnect")
    assert len(pure.opened) == 1 and pure.opened[0].closed
    assert pure.pools[0]._closed
    with connect.cycle(), connect() as replacement:
        assert replacement is not pure.opened[0]
    assert len(pure.opened) == 2


def test_pure_pool_creation_failure_does_not_fall_back(pure):
    def failed(**_kwargs):
        raise RuntimeError("factory failed")

    pure.base.job_context = failed
    connect = MarketCycleConnections(pure.base, enabled=True)
    with pytest.raises(RuntimeError, match="factory failed"), connect.cycle():
        pytest.fail("cycle body must not run")
    assert not pure.opened
    with pytest.raises(RuntimeError, match="INACTIVE"), connect():
        pytest.fail("must not fall back to original factory")


def test_pure_owner_process_and_non_nested_cycle_are_enforced(pure, monkeypatch):
    connect = MarketCycleConnections(pure.base, enabled=True)
    with (
        connect.cycle(),
        pytest.raises(RuntimeError, match="OWNER_REQUIRED"),
        connect.cycle(),
    ):
        pytest.fail("nested cycle")
    errors = []

    def worker_cycle():
        try:
            with connect.cycle():
                pytest.fail("worker cannot own the cycle")
        except RuntimeError as exc:
            errors.append(str(exc))

    worker = threading.Thread(target=worker_cycle)
    worker.start()
    worker.join(1)
    assert not worker.is_alive() and errors == ["MARKET_CYCLE_OWNER_REQUIRED"]
    monkeypatch.setattr("services.v2_market_cycle_connections.os.getpid", lambda: -1)
    for operation in (connect, connect.cycle):
        with pytest.raises(RuntimeError, match="PROCESS_CHANGED"), operation():
            pytest.fail("forked process")
    assert not pure.opened


def test_pure_eight_workers_join_before_pool_close_and_ninth_lease_is_rejected(pure):
    connect = MarketCycleConnections(pure.base, enabled=True)
    barrier = threading.Barrier(8)

    def read(value):
        with connect() as conn:
            barrier.wait(timeout=1)
            assert not conn.closed
            conn.execute("SELECT budget")
        return value

    with connect.cycle():
        assert collect(list(range(8)), read) == [{"value": n} for n in range(8)]
        assert len(pure.opened) == 8 and not any(conn.closed for conn in pure.opened)
        assert not any(t.name == "market-public-read" for t in threading.enumerate())
        with ExitStack() as leases:
            for _ in range(8):
                leases.enter_context(connect())
            with pytest.raises(RuntimeError, match="CAPACITY"), connect():
                pytest.fail("ninth connection")
    assert len(pure.opened) == 8 and all(conn.closed for conn in pure.opened)


@pytest.mark.parametrize("before", [True, False])
def test_pure_stop_joins_workers_and_closes_cycle_without_new_work(pure, before):
    connect = MarketCycleConnections(pure.base, enabled=True)
    stop = threading.Event()
    if before:
        stop.set()

    def read(value):
        with connect() as conn:
            conn.execute("SELECT budget")
            stop.set()
        return value

    with connect.cycle():
        results = collect(list(range(32)), read, stop_requested=stop.is_set)
        assert results == [{"reason": "MARKET_COLLECTION_BUDGET"}] * 32
        assert not any(t.name == "market-public-read" for t in threading.enumerate())
    assert pure.pools[0]._closed and all(conn.closed for conn in pure.opened)
    if before:
        assert not pure.opened


def test_pure_failed_worker_join_closes_live_lease_and_fences_all_future_cycles(pure):
    connect = MarketCycleConnections(pure.base, enabled=True)
    release, entered = threading.Event(), threading.Event()
    workers = []

    def read(_value):
        workers.append(threading.current_thread())
        with connect():
            entered.set()
            release.wait(2)
        return "late"

    try:
        with (
            pytest.raises(MarketReadShutdownFailed, match="SHUTDOWN_FAILED"),
            connect.cycle(),
        ):
            collect(
                [0],
                read,
                workers=1,
                deadline_ms=time.monotonic_ns() // 1_000_000 + 30,
                join_ms=20,
            )
        assert entered.is_set() and pure.pools[0]._closed
        assert all(conn.closed for conn in pure.opened)
        with pytest.raises(MarketCycleShutdownFailed, match="FENCED"), connect.cycle():
            pytest.fail("fatal worker failure cannot start another cycle")
    finally:
        release.set()
        for worker in workers:
            worker.join(1)
    assert not any(worker.is_alive() for worker in workers)


def test_pure_close_failure_closes_remaining_sockets_and_is_fatal(pure):
    connect = MarketCycleConnections(pure.base, enabled=True)
    with (
        pytest.raises(MarketCycleShutdownFailed, match="CLOSE_FAILED"),
        connect.cycle(),
        connect() as first,
        connect() as second,
    ):
        first.failures["close"] = RuntimeError("private close detail")
    assert first.closed and second.closed
    with pytest.raises(MarketCycleShutdownFailed, match="FENCED"), connect.cycle():
        pytest.fail("unconfirmed close cannot be retried")


@pytest.mark.parametrize("failure", [None, "join", "close"])
def test_pure_daemon_lock_is_original_and_cycle_shutdown_prevents_next_loop(
    pure,
    monkeypatch,
    failure,
):
    import clickhouse_connect
    import redis

    lock = FakeConnection()
    original_calls = []

    @contextmanager
    def base():
        original_calls.append(lock)
        try:
            yield lock
        finally:
            lock.close()

    base.job_context = pure.base.job_context
    stop = threading.Event()
    stop.wait = lambda _seconds: stop.set()
    resources = []

    def resource():
        value = SimpleNamespace(closed=False)
        value.close = lambda: setattr(value, "closed", True)
        resources.append(value)
        return value

    monkeypatch.setenv("V2_MARKET_PG_CYCLE_REUSE", "true")
    monkeypatch.setattr(entry, "deployment_database", lambda: base)
    monkeypatch.setattr(entry.threading, "Event", lambda: stop)
    monkeypatch.setattr(entry.signal, "signal", lambda *_args: None)
    monkeypatch.setattr(redis, "Redis", lambda **_kwargs: resource())
    monkeypatch.setattr(clickhouse_connect, "get_client", lambda **_kwargs: resource())
    monkeypatch.setattr(
        entry.shutil, "disk_usage", lambda _path: SimpleNamespace(free=2**50)
    )

    def read_policy(connect, _environment):
        with connect() as conn:
            assert conn is not lock
            conn.execute("SELECT policy")
        return SimpleNamespace(minimum_free_disk_gib=8, interval_ms=500)

    def create_hub(connect, *_args, **_kwargs):
        def run_once():
            assert not lock.closed and lock.autocommit
            with connect() as conn:
                assert conn is not lock
                conn.execute("SELECT hub")
                if failure == "close":
                    conn.failures["close"] = RuntimeError("private close detail")
            if failure == "join":
                raise MarketReadShutdownFailed("MARKET_READ_SHUTDOWN_FAILED")
            return {"status": "CURRENT"}

        return SimpleNamespace(run_once=run_once)

    monkeypatch.setattr(entry.MarketPolicy, "read", read_policy)
    monkeypatch.setattr(entry, "create_hub", create_hub)
    if failure:
        expected = "READ_SHUTDOWN_FAILED" if failure == "join" else "CYCLE_CLOSE_FAILED"
        with pytest.raises(SystemExit, match=expected):
            entry.main()
    else:
        entry.main()
    assert original_calls == [lock] and lock.closed
    assert len(pure.pools) == 1 and pure.pools[0]._closed
    assert all(conn.closed for conn in pure.opened)
    assert all(item.closed for item in resources)


def test_pg_cycle_reuses_transactions_without_releasing_original_daemon_lock(database):
    with database() as conn:
        dsn = conn.info.dsn
        schema = conn.execute("SELECT current_schema()").fetchone()[0]
    base = connection_factory(dsn, schema=schema)
    connect = MarketCycleConnections(base, enabled=True)
    with base() as owner:
        owner.execute("SELECT pg_advisory_lock(873293518)")
        owner.commit()
        owner.autocommit = True
        with connect.cycle():
            with connect() as first:
                pid, xid = first.execute(
                    "SELECT pg_backend_pid(),txid_current()"
                ).fetchone()
                first.execute("CREATE TEMP TABLE cycle_temp(value int)")
                first.execute("SET statement_timeout='1s'")
            with connect() as second:
                assert second is first and second is not owner
                assert second.execute("SELECT txid_current()").fetchone()[0] != xid
                assert second.execute("SHOW statement_timeout").fetchone() == ("30s",)
                assert second.execute(
                    "SELECT to_regclass('pg_temp.cycle_temp')"
                ).fetchone() == (None,)
                assert second.execute(
                    "SELECT pg_try_advisory_lock(873293518)"
                ).fetchone() == (False,)
            barrier = threading.Barrier(8)
            leases = []

            def hold(_value):
                with connect() as conn:
                    leases.append(conn)
                    barrier.wait(timeout=2)
                    return conn.execute("SELECT pg_backend_pid()").fetchone()[0]

            results = collect(list(range(8)), hold)
            backends = {row["value"] for row in results}
            assert len(backends) == 8 and owner.info.backend_pid not in backends
        assert all(conn.closed for conn in leases) and not owner.closed
        assert owner.execute(
            "SELECT count(*) FROM pg_stat_activity WHERE pid=ANY(%s)",
            (list(backends),),
        ).fetchone() == (0,)
        with connect.cycle(), connect() as next_cycle:
            assert next_cycle.info.backend_pid != pid
            assert next_cycle.execute(
                "SELECT pg_try_advisory_lock(873293518)"
            ).fetchone() == (False,)
    assert owner.closed and next_cycle.closed


def test_pg_parallel_host_budget_retains_atomic_limit_and_management_reserve(
    shared, monkeypatch
):
    with shared() as conn:
        dsn = conn.info.dsn
        schema = conn.execute("SELECT current_schema()").fetchone()[0]
        fixed_now = conn.execute(
            "SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint"
        ).fetchone()[0]
    original = HostBudget._locked_state

    def same_minute(self, conn):
        window, used, market, blocked, _now = original(self, conn)
        return window, used, market, blocked, fixed_now

    monkeypatch.setattr(HostBudget, "_locked_state", same_minute)
    BusinessState(shared).change(
        StateKey(
            "BINANCE",
            "market-data",
            "SANDBOX",
            "FUTURES",
            "shared-market-policy",
            "current",
        ),
        expected_version=0,
        request_key="qa-cycle-budget",
        payload=MarketPolicy(shared_weight_limit=120, market_weight_limit=60).values(),
        reason="QA",
    )
    connect = MarketCycleConnections(
        connection_factory(dsn, schema=schema), enabled=True
    )
    market = HostBudget(connect, environment="SANDBOX", lane="market")
    manager = HostBudget(connect, environment="SANDBOX", lane="management")
    with connect.cycle():
        results = collect(list(range(20)), lambda _: market.permit(10))
        assert sum(row["value"] for row in results) == 6
        assert manager.permit(60) and not manager.permit(1)
    with connect.cycle():
        assert not market.permit(1) and not manager.permit(1)
