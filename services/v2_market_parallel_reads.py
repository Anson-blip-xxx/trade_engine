"""Finite public-read fanout; no archive, publication or account write port.

Socket timeouts are not a hard wall-clock guarantee. A read still running after
bounded shutdown makes this hub process unusable: the owner MUST exit, rather
than starting another batch and accumulating abandoned threads. Threads are
daemon-owned so process shutdown does not join an uninterruptible socket/DNS
operation indefinitely. This fatal signal is intentionally not an Exception.
"""

import queue
import threading
import time

from v2_core.scheduling import diagnostic_code


class MarketReadShutdownFailed(BaseException):
    """Fixed fatal diagnostic; the process owner exits and systemd restarts."""


def collect_reads(
    inputs,
    read,
    *,
    workers,
    deadline_ms,
    clock_ms,
    stop_requested,
    join_ms=3500,
):
    if (
        type(inputs) is not list
        or len(inputs) > 100
        or type(workers) is not int
        or not 1 <= workers <= 4
        or type(join_ms) is not int
        or not 1 <= join_ms <= 5000
        or type(deadline_ms) is not int
        or deadline_ms < 0
        or not callable(read)
        or not callable(clock_ms)
        or not callable(stop_requested)
    ):
        raise ValueError("BOUNDED_MARKET_READ_PORTS_REQUIRED")
    if not inputs:
        return []
    remaining = max(0, min(15000, deadline_ms - clock_ms()))
    hard_deadline = time.monotonic() + remaining / 1000
    cancel = threading.Event()
    failed = threading.Event()
    pending = queue.Queue(maxsize=len(inputs))
    completed = queue.Queue(maxsize=len(inputs))
    for index, value in enumerate(inputs):
        pending.put_nowait((index, value))

    def stopped():
        return (
            cancel.is_set()
            or stop_requested()
            or clock_ms() >= deadline_ms
            or time.monotonic() >= hard_deadline
        )

    def worker():
        try:
            while not stopped():
                try:
                    index, value = pending.get_nowait()
                except queue.Empty:
                    return
                # Recheck immediately before the GET/quota port. There is no
                # unbounded executor queue, per-symbol thread or write callback.
                if stopped():
                    return
                try:
                    result = read(value)
                except Exception as exc:  # noqa: BLE001 - isolate one public read
                    result = {"reason": diagnostic_code(exc)}
                else:
                    result = {"value": result}
                if not stopped():
                    completed.put_nowait((index, result))
        except BaseException:  # noqa: BLE001 - never silently lose a worker
            failed.set()
            cancel.set()

    threads = [
        threading.Thread(target=worker, name="market-public-read", daemon=True)
        for _ in range(min(workers, len(inputs)))
    ]
    try:
        for thread in threads:
            thread.start()
        while any(thread.is_alive() for thread in threads) and not stopped():
            cancel.wait(min(0.02, max(0, hard_deadline - time.monotonic())))
    finally:
        cancel.set()
        join_deadline = time.monotonic() + join_ms / 1000
        for thread in threads:
            if thread.ident is not None:
                thread.join(max(0, join_deadline - time.monotonic()))
        if any(thread.is_alive() for thread in threads):
            raise MarketReadShutdownFailed("MARKET_READ_SHUTDOWN_FAILED")
    if failed.is_set():
        raise MarketReadShutdownFailed("MARKET_READ_WORKER_FAILED")
    result = [{"reason": "MARKET_COLLECTION_BUDGET"} for _ in inputs]
    while not completed.empty():
        index, value = completed.get_nowait()
        result[index] = value
    return result
