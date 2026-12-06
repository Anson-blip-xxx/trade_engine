"""Pure bounded public-read fanout and owner-thread market publication tests."""

import ssl
import threading
import time
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from services import v2_market_hub_entry as entry
from services.v2_market_parallel_reads import MarketReadShutdownFailed, collect_reads
from services.v2_shared_market import IncrementalArchive, SharedMarketHub
from tests.v2_core.test_v2_shared_market import CH, Cache, Public, contract
from v2_core.public_market import BinancePublicMarket, PublicMarketError
from v2_core.shared_market import MarketPolicy


def monotonic_ms():
    return time.monotonic_ns() // 1000000


def collect(inputs, read, **changes):
    return collect_reads(
        inputs,
        read,
        **{
            "workers": 4,
            "deadline_ms": monotonic_ms() + 3000,
            "clock_ms": monotonic_ms,
            "stop_requested": lambda: False,
            **changes,
        },
    )


@pytest.mark.parametrize("workers", [4, 8])
def test_inflight_reads_and_result_order_are_bounded(workers):
    barrier = threading.Barrier(workers)
    lock = threading.Lock()
    current = peak = 0
    threads = set()

    def read(value):
        nonlocal current, peak
        with lock:
            current += 1
            peak = max(peak, current)
            threads.add(threading.current_thread().ident)
        barrier.wait(timeout=2)
        with lock:
            current -= 1
        return value * 2

    result = collect(list(range(workers * 3)), read, workers=workers)
    assert result == [{"value": n * 2} for n in range(workers * 3)]
    assert peak == workers and len(threads) == workers
    assert not any(t.name == "market-public-read" for t in threading.enumerate())


def test_one_failed_read_isolated_without_retry_or_extra_requests():
    called = []

    def read(value):
        called.append(value)
        if value == 2:
            raise ValueError("MARKET_TIMEOUT")
        return value

    result = collect(list(range(5)), read)
    assert sorted(called) == list(range(5))
    assert result[2] == {"reason": "MARKET_TIMEOUT"}
    assert [result[n] for n in (0, 1, 3, 4)] == [{"value": n} for n in (0, 1, 3, 4)]


@pytest.mark.parametrize(
    "changes",
    [
        {"deadline_ms": 0},
        {"stop_requested": lambda: True},
    ],
)
def test_stopped_or_expired_batch_never_calls_transport(changes):
    result = collect(list(range(5)), lambda _: pytest.fail("late GET"), **changes)
    assert result == [{"reason": "MARKET_COLLECTION_BUDGET"}] * 5


def test_stop_prevents_queued_reads_and_discards_late_results():
    stop = threading.Event()
    called = []

    def read(value):
        called.append(value)
        stop.set()
        return value

    result = collect(list(range(30)), read, stop_requested=stop.is_set)
    assert 1 <= len(called) <= 4
    assert all(row == {"reason": "MARKET_COLLECTION_BUDGET"} for row in result)
    assert not any(t.name == "market-public-read" for t in threading.enumerate())


def test_late_read_is_discarded_and_remaining_queue_not_started():
    def read(value):
        time.sleep(0.03)
        return value

    result = collect(list(range(8)), read, workers=2, deadline_ms=monotonic_ms() + 10)
    assert result == [{"reason": "MARKET_COLLECTION_BUDGET"}] * 8
    assert not any(t.name == "market-public-read" for t in threading.enumerate())


def test_nonterminating_read_has_finite_shutdown_and_requires_process_exit():
    release = threading.Event()
    entered = threading.Event()
    worker = []

    def read(_value):
        worker.append(threading.current_thread())
        entered.set()
        release.wait(2)
        return "late"

    started = time.monotonic()
    try:
        with pytest.raises(MarketReadShutdownFailed, match="SHUTDOWN_FAILED"):
            collect([0], read, workers=1, deadline_ms=monotonic_ms() + 30, join_ms=20)
        assert entered.is_set() and time.monotonic() - started < 0.5
        assert worker[0].daemon
    finally:
        release.set()
        for thread in worker:
            thread.join(1)
    assert not any(t.name == "market-public-read" for t in threading.enumerate())


def test_fatal_worker_failure_is_not_an_ordinary_retry():
    def failed(_):
        raise SystemExit("sensitive message not surfaced")

    with pytest.raises(MarketReadShutdownFailed, match="WORKER_FAILED"):
        collect([0], failed)
    assert not issubclass(MarketReadShutdownFailed, Exception)


@pytest.mark.parametrize("workers", [0, 9, True, "4"])
def test_worker_count_is_strictly_bounded(workers):
    with pytest.raises(ValueError, match="PORTS_REQUIRED"):
        collect([0], lambda x: x, workers=workers)


def test_input_count_is_bounded():
    with pytest.raises(ValueError, match="PORTS_REQUIRED"):
        collect(list(range(101)), lambda x: x)


@pytest.mark.parametrize("value", [True, -1, 0.5, "2000", None])
def test_invalid_deadline_is_rejected_before_spawning(value):
    with pytest.raises(ValueError, match="PORTS_REQUIRED"):
        collect([0], lambda x: x, deadline_ms=value)


@pytest.mark.parametrize("value", ["0", "9", "08", "8.0", "", 8, True, []])
def test_invalid_process_worker_config_fails_closed(value):
    with pytest.raises(ValueError, match="COLLECT_WORKERS_INVALID"):
        entry.configured_collect_workers({"V2_MARKET_COLLECT_WORKERS": value})


@pytest.mark.parametrize("value", [str(n) for n in range(1, 9)])
def test_explicit_process_worker_config(value):
    assert entry.configured_collect_workers(
        {"V2_MARKET_COLLECT_WORKERS": value}
    ) == int(value)
    assert entry.configured_collect_workers({}) == 1
    assert "collect_workers" not in MarketPolicy().values()


@pytest.mark.parametrize("workers", [4, 8])
def test_one_transport_keeps_per_request_connections_and_original_weight_gate(workers):
    barrier = threading.Barrier(workers)
    lock = threading.Lock()
    weights, connections = [], []

    def permit(weight):
        with lock:
            weights.append(weight)
        return True

    class Connection:
        def __init__(self, host, timeout):
            assert host == "demo-fapi.binance.com" and timeout == 3
            self.owner = threading.get_ident()
            self.closed = False
            with lock:
                connections.append(self)

        def request(self, method, target, headers):
            assert threading.get_ident() == self.owner and method == "GET"
            assert target.startswith("/fapi/v1/klines?")
            barrier.wait(timeout=2)
            if "ETHUSDT" in target:
                raise TimeoutError("must not expose raw HTTP error")

        def getresponse(self):
            assert threading.get_ident() == self.owner
            return SimpleNamespace(status=200, read=lambda _: b"[]")

        def close(self):
            assert threading.get_ident() == self.owner
            self.closed = True

    transport = BinancePublicMarket(
        environment="SANDBOX",
        budget=SimpleNamespace(permit=permit),
        enabled=True,
        incremental=True,
        timeout=3,
        connection_factory=Connection,
    )

    def read(target):
        return transport(
            "/fapi/v1/klines",
            {
                "symbol": target,
                "interval": "1m",
                "startTime": 86400000,
                "endTime": 86459999,
                "limit": 1,
            },
        )

    names = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT"] + [
        f"COIN{index}USDT" for index in range(workers - 4)
    ]
    result = collect(names, read, workers=workers)
    expected = [{"value": []} for _ in names]
    expected[1] = {"reason": "PUBLIC_TRANSPORT_FAILURE"}
    assert result == expected
    assert weights == [1] * workers and len(connections) == workers
    assert all(conn.closed for conn in connections)
    assert len({conn.owner for conn in connections}) == workers


def test_factory_keeps_serial_default_and_binds_stop_to_explicit_parallel_mode():
    from services.v2_s3_candles import STRUCTURE_VERSION

    def connect():
        pytest.fail("factory must perform no IO")

    serial = entry.create_hub(connect, Cache(), CH(), feature_version=STRUCTURE_VERSION)
    assert serial.collect_workers == 1 and serial.stop_requested() is False
    stop = threading.Event()
    parallel = entry.create_hub(
        connect,
        Cache(),
        CH(),
        feature_version=STRUCTURE_VERSION,
        collect_workers=4,
        stop_requested=stop.is_set,
    )
    assert parallel.collect_workers == 4 and parallel.transport.timeout == 3
    assert parallel.transport.budget.lane == "market"
    assert parallel.environment == parallel.transport.environment == "SANDBOX"
    stop.set()
    assert parallel.run_once()["status"] == "STOPPED"


def test_market_factory_loads_trusted_roots_once_but_never_shares_connections(
    monkeypatch,
):
    create_context = entry.ssl.create_default_context
    loaded = []

    def counted_context(**kwargs):
        loaded.append(kwargs)
        return create_context(**kwargs)

    monkeypatch.setattr(entry.ssl, "create_default_context", counted_context)
    factory = entry.market_connection_factory()
    connections = [factory("demo-fapi.binance.com", timeout=3) for _ in range(8)]
    try:
        context = connections[0]._context
        assert loaded == [{"purpose": ssl.Purpose.SERVER_AUTH}]
        assert context.check_hostname is True
        assert context.verify_mode == ssl.CERT_REQUIRED
        assert all(connection._context is context for connection in connections)
        assert len({id(connection) for connection in connections}) == 8
        assert all(connection.timeout == 3 for connection in connections)
        assert all(connection.sock is None for connection in connections)  # no network
    finally:
        for connection in connections:
            connection.close()


def test_hub_shared_tls_policy_keeps_get_budget_timeout_and_close(monkeypatch):
    from services.v2_s3_candles import STRUCTURE_VERSION

    connections, weights = [], []
    allowed = [True]

    class Connection:
        def __init__(self, host, *, timeout, context):
            assert host == "demo-fapi.binance.com" and timeout == 3
            self.context, self.closed = context, False
            connections.append(self)

        def request(self, method, target, headers):
            assert method == "GET" and target.startswith("/fapi/v1/klines?")
            if "ETHUSDT" in target:
                raise TimeoutError("not surfaced")

        def getresponse(self):
            return SimpleNamespace(status=200, read=lambda _: b"[]")

        def close(self):
            self.closed = True

    def permit(weight):
        weights.append(weight)
        return allowed[0]

    monkeypatch.setattr(entry, "HTTPSConnection", Connection)
    hub = entry.create_hub(
        lambda: pytest.fail("no database access"),
        Cache(),
        CH(),
        feature_version=STRUCTURE_VERSION,
        collect_workers=4,
    )
    hub.transport.budget = SimpleNamespace(permit=permit)

    def read(target):
        return hub.transport(
            "/fapi/v1/klines",
            {
                "symbol": target,
                "interval": "1m",
                "startTime": 86400000,
                "endTime": 86459999,
                "limit": 1,
            },
        )

    result = collect(["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT"], read)
    assert result == [
        {"value": []},
        {"reason": "PUBLIC_TRANSPORT_FAILURE"},
        {"value": []},
        {"value": []},
    ]
    assert weights == [1] * 4 and len(connections) == 4
    assert all(connection.closed for connection in connections)
    assert len({id(connection.context) for connection in connections}) == 1
    assert connections[0].context.check_hostname is True
    assert connections[0].context.verify_mode == ssl.CERT_REQUIRED
    allowed[0] = False
    with pytest.raises(PublicMarketError, match="QUOTA_DENIED"):
        read("BTCUSDT")
    assert weights == [1] * 5 and len(connections) == 4


def hub_scene(monkeypatch, *, failed=(), stop=None, archive_failed=False):
    import services.v2_shared_market as module

    owner = threading.get_ident()
    writes = []
    heads = {}
    names = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "LINKUSDT")

    def owned(stage):
        assert threading.get_ident() == owner, stage + " crossed into HTTP worker"
        writes.append(stage)

    class Archive(CH):
        def query(self, *args, **kwargs):
            owned("CH_READ")
            return super().query(*args, **kwargs)

        def insert(self, *args, **kwargs):
            owned("CH_INSERT")
            if archive_failed:
                raise ValueError("CANDLE_ARCHIVE_UNCONFIRMED")
            return super().insert(*args, **kwargs)

    class OwnerCache(Cache):
        def hget(self, *args):
            owned("CACHE_READ")
            return super().hget(*args)

        def eval(self, *args):
            owned("CACHE_WRITE")
            return super().eval(*args)

        def expire(self, *args):
            owned("CACHE_EXPIRE")
            return super().expire(*args)

    class Transport(Public):
        environment = "LIVE"

        def __call__(self, path, params):
            assert path == "/fapi/v1/klines"
            assert threading.get_ident() != owner
            return super().__call__(path, params)

    @contextmanager
    def connect():
        owned("PG_TRANSACTION")

        def execute(_statement, _params):
            owned("PG_STATEMENT")
            return SimpleNamespace(
                fetchall=lambda: [(name, *head) for name, head in heads.items()]
            )

        yield SimpleNamespace(execute=execute)

    policy = MarketPolicy()
    monkeypatch.setattr(module.MarketPolicy, "read", lambda *_: policy)
    public, archive, cache = Transport(names=names), Archive(), OwnerCache()
    public.failed.update(failed)
    hub = SharedMarketHub(
        connect,
        transport=public,
        archive=IncrementalArchive(archive, "LIVE"),
        cache=cache,
        clock_ms=lambda: public.now,
        monotonic_ms=monotonic_ms,
        publish_signals=False,
        priority_environment="SANDBOX",
        collect_workers=4,
        stop_requested=stop,
    )
    hub.catalog_at = hub.ticker_at = hub.time_at = public.now
    hub.catalog = SimpleNamespace(
        read=lambda *_: {n: {**contract(n), "supported": True} for n in names}
    )
    hub._priorities = lambda _: []

    def head(target, observed, *_args):
        owned("HEAD")
        heads[target] = (observed, public.now)

    hub._head = head
    hub._project_regime = lambda *_: "PROJECTED"
    hub._project_shadow = lambda *_a, **_kw: owned("PUBLISH") or "PROJECTED"
    return hub, public, archive, cache, writes


@pytest.mark.parametrize("workers", [4, 8])
def test_parallel_hub_keeps_archive_cache_head_and_publication_on_owner(
    monkeypatch, workers
):
    hub, public, archive, _, writes = hub_scene(monkeypatch)
    hub.collect_workers = workers
    result = hub.run_once()
    assert result["collect_workers"] == workers
    assert len(result["results"]) == 5
    assert all(row["status"] == "CURRENT" for row in result["results"])
    assert len(public.calls) == 5 and len(archive.inserts) == 1
    assert (
        writes.index("CH_INSERT")
        < writes.index("CACHE_WRITE")
        < writes.index("PUBLISH")
    )
    assert set(result["phase_ms"]) == {
        "selection",
        "collection",
        "archive",
        "publication",
    }
    assert all(
        type(value) is int and value >= 0 for value in result["phase_ms"].values()
    )
    assert sum(result["phase_ms"].values()) <= result["elapsed_ms"]


def test_parallel_hub_isolates_one_read_failure_and_commits_successes_once(monkeypatch):
    hub, public, archive, _, writes = hub_scene(monkeypatch, failed=("LINKUSDT",))
    result = hub.run_once()
    states = {row["symbol"]: row["status"] for row in result["results"]}
    assert states["LINKUSDT"] == "RETRY" and list(states.values()).count("CURRENT") == 4
    assert len(public.calls) == 5 and len(archive.inserts) == 1
    assert writes.count("PUBLISH") == 4


def test_parallel_archive_failure_still_prevents_any_cache_or_publication(monkeypatch):
    hub, _, _, _, writes = hub_scene(monkeypatch, archive_failed=True)
    with pytest.raises(ValueError, match="ARCHIVE_UNCONFIRMED"):
        hub.run_once()
    assert "CACHE_WRITE" not in writes and "PUBLISH" not in writes


def test_stopping_hub_never_starts_reads_or_publishes(monkeypatch):
    stop = threading.Event()
    stop.set()
    hub, public, archive, _, writes = hub_scene(monkeypatch, stop=stop.is_set)
    assert hub.run_once()["status"] == "STOPPED"
    assert public.calls == [] and archive.inserts == [] and "PUBLISH" not in writes


def test_ending_fanout_fatally_is_not_caught_as_a_retry(monkeypatch):
    import services.v2_market_parallel_reads as parallel

    hub, _, archive, _, writes = hub_scene(monkeypatch)

    def failed(*_a, **_kw):
        raise MarketReadShutdownFailed("MARKET_READ_SHUTDOWN_FAILED")

    monkeypatch.setattr(parallel, "collect_reads", failed)
    with pytest.raises(MarketReadShutdownFailed):
        hub.run_once()
    assert archive.inserts == [] and "PUBLISH" not in writes


def test_first_get_starts_before_planning_the_rest_of_the_batch(monkeypatch):
    hub, _, _, _, _ = hub_scene(monkeypatch)
    sequence = []
    plan, fetch = hub.candles.plan_read, hub.candles.fetch_read

    def tracked_plan(target, observed):
        sequence.append(("PLAN", target))
        return plan(target, observed)

    def tracked_fetch(planned):
        sequence.append(("GET", planned["target"]))
        return fetch(planned)

    hub.candles.plan_read, hub.candles.fetch_read = tracked_plan, tracked_fetch
    assert len(hub.run_once()["results"]) == 5
    assert sequence[0][0] == "PLAN"
    assert sequence[1] == ("GET", sequence[0][1])
    assert [target for kind, target in sequence if kind == "PLAN"] == [
        target for kind, target in sequence if kind == "GET"
    ]


@pytest.mark.parametrize("plan_ms", [5000, 8001])
def test_slow_cold_plans_progress_across_cycles_instead_of_zero_get_starvation(
    monkeypatch, plan_ms
):
    hub, public, archive, _, writes = hub_scene(monkeypatch)
    now = [0]
    planned = []
    plan = hub.candles.plan_read
    hub.monotonic = lambda: now[0]

    def slow_plan(target, observed):
        planned.append(target)
        now[0] += plan_ms
        return plan(target, observed)

    hub.candles.plan_read = slow_plan
    cycles = [hub.run_once(), hub.run_once()]
    advanced = [
        row["symbol"]
        for cycle in cycles
        for row in cycle["results"]
        if row["status"] == "CURRENT"
    ]
    assert 2 <= len(advanced) == len(set(advanced)) <= 4
    assert len(public.calls) == len(advanced) and len(archive.inserts) == 2
    assert len(planned) == len(advanced)
    assert writes.count("HEAD") == len(advanced)  # No retry delay for DEFERRED.
    assert all(any(row["status"] == "CURRENT" for row in c["results"]) for c in cycles)
    assert all(
        row["status"] in {"CURRENT", "DEFERRED"}
        for cycle in cycles
        for row in cycle["results"]
    )


def test_cycle_tail_is_one_bounded_read_without_renewing_source_time(monkeypatch):
    import services.v2_market_parallel_reads as parallel

    hub, public, _, _, _ = hub_scene(monkeypatch)
    now = [0]
    plan = hub.candles.plan_read
    real_collect = parallel.collect_reads
    collected = []
    hub.monotonic = lambda: now[0]

    def almost_expired_plan(target, observed):
        now[0] += 1900
        return plan(target, observed)

    def collect(plans, read, **kwargs):
        collected.append(
            (len(plans), kwargs["deadline_ms"] - now[0], kwargs["tail_ms"])
        )
        return real_collect(plans, read, **kwargs)

    hub.candles.plan_read = almost_expired_plan
    monkeypatch.setattr(parallel, "collect_reads", collect)
    rows = hub.run_once()["results"]
    assert collected == [(5, 8000, 3000)]
    assert len(public.calls) == 3
    assert all(params["endTime"] == 86399999 for _, params in public.calls)
    assert sum(row["status"] == "CURRENT" for row in rows) == 3
    assert sum(row["status"] == "DEFERRED" for row in rows) == 2


def test_stop_during_slow_plan_does_not_use_tail_or_write(monkeypatch):
    stop = threading.Event()
    hub, public, archive, _, writes = hub_scene(monkeypatch, stop=stop.is_set)
    plan = hub.candles.plan_read

    def stopping_plan(target, observed):
        result = plan(target, observed)
        stop.set()
        return result

    hub.candles.plan_read = stopping_plan
    assert hub.run_once()["status"] == "STOPPED"
    assert public.calls == [] and archive.inserts == []
    assert "HEAD" not in writes and "PUBLISH" not in writes
