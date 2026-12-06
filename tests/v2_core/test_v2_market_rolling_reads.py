"""Pure rolling collection tests: no PG, sockets, archive, or exchange access."""

import threading
import time

import pytest

from services.v2_market_parallel_reads import MarketReadShutdownFailed, collect_reads
from tests.v2_core.test_v2_market_parallel_reads import hub_scene


def now_ms():
    return time.monotonic_ns() // 1000000


def collect(inputs, read, **changes):
    return collect_reads(
        inputs,
        read,
        **{
            "workers": 4,
            "deadline_ms": now_ms() + 8000,
            "clock_ms": now_ms,
            "stop_requested": lambda: False,
            "plan": lambda value: value,
            "tail_ms": 3000,
            **changes,
        },
    )


def assert_joined():
    assert not any(t.name == "market-public-read" for t in threading.enumerate())


def test_slow_first_get_does_not_block_next_wave_and_results_keep_input_order():
    owner = threading.get_ident()
    later = threading.Event()
    first_entered = threading.Event()
    finished = []

    def plan(value):
        assert threading.get_ident() == owner
        if value:
            assert first_entered.wait(1)
        return value

    def read(value):
        assert threading.get_ident() != owner
        if value == 0:
            first_entered.set()
            assert later.wait(1), "next wave waited for the first GET"
        if value == 4:
            later.set()
        finished.append(value)
        return value * 2

    assert collect(list(range(12)), read, plan=plan) == [
        {"value": n * 2} for n in range(12)
    ]
    assert finished.index(4) < finished.index(0)
    assert_joined()


@pytest.mark.parametrize("workers", [2, 8])
def test_outstanding_plans_and_active_gets_stay_within_workers(workers):
    lock = threading.Lock()
    barrier = threading.Barrier(workers)
    planned = finished = active = peak = 0

    def plan(value):
        nonlocal planned
        with lock:
            planned += 1
            assert planned - finished <= workers
        return value

    def read(value):
        nonlocal active, peak, finished
        with lock:
            active += 1
            peak = max(peak, active)
        barrier.wait(1)
        with lock:
            active -= 1
            finished += 1
        return value

    assert collect(list(range(workers * 3)), read, workers=workers, plan=plan) == [
        {"value": n} for n in range(workers * 3)
    ]
    assert active == 0 and peak == workers and planned == finished == workers * 3
    assert_joined()


def test_plan_and_get_failures_are_isolated_without_extra_requests():
    requested = []

    def plan(value):
        if value == 2:
            raise ValueError("CANDLE_HISTORY_INCOMPLETE")
        return value

    def read(value):
        requested.append(value)
        if value == 3:
            raise ValueError("PUBLIC_TRANSPORT_FAILURE")
        return value

    assert collect(list(range(6)), read, plan=plan) == [
        {"value": 0},
        {"value": 1},
        {"reason": "CANDLE_HISTORY_INCOMPLETE"},
        {"reason": "PUBLIC_TRANSPORT_FAILURE"},
        {"value": 4},
        {"value": 5},
    ]
    assert sorted(requested) == [0, 1, 3, 4, 5]
    assert_joined()


def test_unique_tail_does_not_revive_an_older_late_get():
    clock = [0]
    first_started, tail_finished = threading.Event(), threading.Event()
    planned = []

    def plan(value):
        planned.append(value)
        if value == 1:
            assert first_started.wait(1)
            clock[0] = 7500
        return value

    def read(value):
        if value == 0:
            first_started.set()
            assert tail_finished.wait(1)
        else:
            clock[0] = 8500
            tail_finished.set()
        return value

    assert collect(
        list(range(8)), read, plan=plan, deadline_ms=8000, clock_ms=lambda: clock[0]
    ) == [
        {"reason": "MARKET_COLLECTION_BUDGET"},
        {"value": 1},
        *[{"reason": "MARKET_COLLECTION_BUDGET"}] * 6,
    ]
    assert planned == [0, 1]
    assert_joined()


@pytest.mark.parametrize("plan_ms", [8001, 100000])
def test_one_slow_cold_plan_gets_only_one_tail_opportunity(plan_ms):
    clock = [0]
    requested, planned = [], []

    def plan(value):
        planned.append(value)
        clock[0] += plan_ms
        return value

    def read(value):
        requested.append(value)
        clock[0] += 2999
        return value

    assert collect(
        list(range(32)), read, plan=plan, deadline_ms=8000, clock_ms=lambda: clock[0]
    ) == [{"value": 0}, *[{"reason": "MARKET_COLLECTION_BUDGET"}] * 31]
    assert planned == requested == [0]
    assert_joined()


def test_tail_result_at_exact_deadline_is_discarded():
    clock = [0]

    def plan(value):
        clock[0] = 8001
        return value

    def read(value):
        clock[0] += 3000
        return value

    assert (
        collect([0, 1], read, plan=plan, deadline_ms=8000, clock_ms=lambda: clock[0])
        == [{"reason": "MARKET_COLLECTION_BUDGET"}] * 2
    )
    assert_joined()


def test_stop_during_plan_never_starts_get():
    stop = threading.Event()

    def plan(value):
        stop.set()
        return value

    assert (
        collect(
            list(range(32)),
            lambda _: pytest.fail("GET after stop"),
            plan=plan,
            stop_requested=stop.is_set,
        )
        == [{"reason": "MARKET_COLLECTION_BUDGET"}] * 32
    )
    assert_joined()


def test_stop_cancels_future_plans_and_discards_running_result():
    stop = threading.Event()
    planned = []

    def plan(value):
        planned.append(value)
        return value

    def read(value):
        stop.set()
        return value

    assert (
        collect(list(range(32)), read, plan=plan, stop_requested=stop.is_set)
        == [{"reason": "MARKET_COLLECTION_BUDGET"}] * 32
    )
    assert planned == [0]
    assert_joined()


def test_nonterminating_get_never_reports_clean_stop():
    stop, release = threading.Event(), threading.Event()
    running = []

    def read(_):
        running.append(threading.current_thread())
        stop.set()
        release.wait(2)

    started = time.monotonic()
    try:
        with pytest.raises(MarketReadShutdownFailed, match="SHUTDOWN_FAILED"):
            collect(list(range(32)), read, stop_requested=stop.is_set, join_ms=20)
        assert time.monotonic() - started < 0.5
    finally:
        release.set()
        for thread in running:
            thread.join(1)
    assert_joined()


def test_fatal_get_failure_is_not_converted_to_retry():
    def read(_):
        raise SystemExit("private failure")

    with pytest.raises(MarketReadShutdownFailed, match="WORKER_FAILED"):
        collect(list(range(32)), read)
    assert_joined()


@pytest.mark.parametrize(
    "changes",
    [{"plan": True}, {"tail_ms": 1}, {"tail_ms": True}, {"plan": None}],
)
def test_invalid_planning_ports_fail_before_get(changes):
    with pytest.raises(ValueError, match="PORTS_REQUIRED"):
        collect([0], lambda _: pytest.fail("unexpected GET"), **changes)
    assert_joined()


def test_hub_finishes_archives_and_publishes_on_owner_in_input_order(monkeypatch):
    hub, _, _, _, _ = hub_scene(monkeypatch)
    owner = threading.get_ident()
    planned, finished, archived, cached, published, heads = [], [], [], [], [], []
    later = threading.Event()
    plan, fetch, finish = (
        hub.candles.plan_read,
        hub.candles.fetch_read,
        hub.candles.finish_read,
    )
    archive, cache, publish, head = (
        hub.candles.archive.put_many,
        hub.candles.cache_prepared,
        hub._project_shadow,
        hub._head,
    )

    def owned():
        assert threading.get_ident() == owner

    def track_plan(target, observed):
        owned()
        planned.append(target)
        return plan(target, observed)

    def delayed_fetch(value):
        result = fetch(value)
        if value["target"] == planned[0]:
            assert later.wait(1)
        elif len(planned) == 5 and value["target"] == planned[4]:
            later.set()
        return result

    def track_finish(value, rows):
        owned()
        finished.append(value["target"])
        return finish(value, rows)

    def track_archive(groups):
        owned()
        assert finished == planned
        assert_joined()
        archived.extend(groups)
        return archive(groups)

    def track_cache(value):
        owned()
        assert archived == planned
        cached.append(value["target"])
        return cache(value)

    def track_publish(*args, **kwargs):
        owned()
        published.append(args[1])
        return publish(*args, **kwargs)

    def track_head(target, *args, **kwargs):
        owned()
        heads.append(target)
        return head(target, *args, **kwargs)

    hub.candles.plan_read = track_plan
    hub.candles.fetch_read = delayed_fetch
    hub.candles.finish_read = track_finish
    hub.candles.archive.put_many = track_archive
    hub.candles.cache_prepared = track_cache
    hub._project_shadow = track_publish
    hub._head = track_head
    rows = hub.run_once()["results"]
    assert len(planned) == 5
    assert finished == archived == cached == published == heads == planned
    assert [row["symbol"] for row in rows] == planned
    assert all(row["status"] == "CURRENT" for row in rows)
    assert_joined()


def test_hub_late_get_never_reaches_finish_archive_or_publication(monkeypatch):
    hub, _, _, _, writes = hub_scene(monkeypatch)
    clock = [0]
    first_started, tail_finished = threading.Event(), threading.Event()
    planned, finished, archived = [], [], []
    plan, fetch, finish, archive = (
        hub.candles.plan_read,
        hub.candles.fetch_read,
        hub.candles.finish_read,
        hub.candles.archive.put_many,
    )
    hub.monotonic = lambda: clock[0]

    def track_plan(target, observed):
        if planned:
            assert first_started.wait(1)
            clock[0] = 7500
        planned.append(target)
        return plan(target, observed)

    def delayed_fetch(value):
        result = fetch(value)
        if value["target"] == planned[0]:
            first_started.set()
            assert tail_finished.wait(1)
        else:
            clock[0] = 8500
            tail_finished.set()
        return result

    def track_finish(value, rows):
        finished.append(value["target"])
        return finish(value, rows)

    def track_archive(groups):
        archived.extend(groups)
        return archive(groups)

    hub.candles.plan_read = track_plan
    hub.candles.fetch_read = delayed_fetch
    hub.candles.finish_read = track_finish
    hub.candles.archive.put_many = track_archive
    rows = hub.run_once()["results"]
    assert len(planned) == 2
    assert finished == archived == [planned[1]]
    assert writes.count("PUBLISH") == writes.count("HEAD") == 1
    assert [row["symbol"] for row in rows if row["status"] == "CURRENT"] == [planned[1]]
    assert all(
        row["status"] == "DEFERRED" for row in rows if row["symbol"] != planned[1]
    )
    assert_joined()
