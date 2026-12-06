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
    plan=None,
    tail_ms=0,
):
    if (
        type(inputs) is not list
        or len(inputs) > 100
        or type(workers) is not int
        or not 1 <= workers <= 8
        or type(join_ms) is not int
        or not 1 <= join_ms <= 5000
        or type(deadline_ms) is not int
        or deadline_ms < 0
        or not callable(read)
        or not callable(clock_ms)
        or not callable(stop_requested)
        or (plan is not None and not callable(plan))
        or type(tail_ms) is not int
        or (tail_ms != 0 if plan is None else tail_ms != 3000)
    ):
        raise ValueError("BOUNDED_MARKET_READ_PORTS_REQUIRED")
    if not inputs:
        return []
    if plan is not None:
        return _collect_planned_reads(
            inputs,
            read,
            plan=plan,
            workers=workers,
            deadline_ms=deadline_ms,
            clock_ms=clock_ms,
            stop_requested=stop_requested,
            join_ms=join_ms,
            tail_ms=tail_ms,
        )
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


def _collect_planned_reads(
    inputs,
    read,
    *,
    plan,
    workers,
    deadline_ms,
    clock_ms,
    stop_requested,
    join_ms,
    tail_ms,
):
    """Roll one finite batch through owner planning and independent GETs.

    At most ``workers`` plans can be outstanding. A slow cold plan therefore
    cannot delay every GET until the entire batch has been prepared. Planning
    and result validation remain on the caller; workers only invoke ``read``.
    A single tail plan may receive three seconds after planning, while already
    admitted reads retain their original deadlines and cannot be revived.
    """
    remaining = max(0, min(15000, deadline_ms - clock_ms()))
    hard_deadline = time.monotonic() + remaining / 1000
    cancel, failed = threading.Event(), threading.Event()
    pending, completed = queue.Queue(maxsize=workers), queue.Queue(maxsize=len(inputs))
    result = [{"reason": "MARKET_COLLECTION_BUDGET"} for _ in inputs]

    def stopped():
        return cancel.is_set() or failed.is_set() or stop_requested()

    def expired(soft, hard):
        return clock_ms() >= soft or time.monotonic() >= hard

    def worker():
        try:
            while not stopped():
                try:
                    index, value, soft, hard, admitted = pending.get(timeout=0.02)
                except queue.Empty:
                    continue
                outcome = {"reason": "MARKET_COLLECTION_BUDGET"}
                if not stopped() and not expired(soft, hard):
                    # Hand off this first opportunity before the owner begins
                    # another potentially slow cold archive plan.
                    admitted.set()
                    try:
                        value = read(value)
                    except Exception as exc:  # noqa: BLE001 - isolate one GET
                        outcome = {"reason": diagnostic_code(exc)}
                    else:
                        outcome = {"value": value}
                    if stopped() or expired(soft, hard):
                        outcome = {"reason": "MARKET_COLLECTION_BUDGET"}
                admitted.set()
                completed.put_nowait((index, outcome))
        except BaseException:  # noqa: BLE001 - fatal workers cannot be reused
            failed.set()
            cancel.set()

    threads = [
        threading.Thread(target=worker, name="market-public-read", daemon=True)
        for _ in range(min(workers, len(inputs)))
    ]
    outstanding = {}
    index = 0
    planning = True

    def accept(item):
        position, outcome = item
        outstanding.pop(position)
        result[position] = outcome

    try:
        for thread in threads:
            thread.start()
        while True:
            while not completed.empty():
                accept(completed.get_nowait())
            if stopped():
                break
            if planning and index < len(inputs) and len(outstanding) < workers:
                if expired(deadline_ms, hard_deadline):
                    planning = False
                    continue
                position = index
                index += 1
                try:
                    value = plan(inputs[position])
                except Exception as exc:  # noqa: BLE001 - owner-only plan failure
                    result[position] = {"reason": diagnostic_code(exc)}
                    continue
                if stopped():
                    break
                read_now, hard_now = clock_ms(), time.monotonic()
                tail = (
                    deadline_ms - read_now < tail_ms
                    or hard_deadline - hard_now < tail_ms / 1000
                )
                soft = read_now + tail_ms if tail else deadline_ms
                hard = hard_now + tail_ms / 1000 if tail else hard_deadline
                planning = not tail
                admitted = threading.Event()
                outstanding[position] = (soft, hard)
                pending.put_nowait((position, value, soft, hard, admitted))
                while (
                    not admitted.is_set() and not stopped() and not expired(soft, hard)
                ):
                    admitted.wait(min(0.02, max(0, hard - time.monotonic())))
                continue
            if not outstanding or not any(
                not expired(soft, hard) for soft, hard in outstanding.values()
            ):
                break
            try:
                accept(completed.get(timeout=0.02))
            except queue.Empty:
                continue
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
    # Completion that was already timely before cancellation remains valid;
    # stopped/late workers only enqueue the original budget diagnostic.
    while not completed.empty():
        accept(completed.get_nowait())
    return result
