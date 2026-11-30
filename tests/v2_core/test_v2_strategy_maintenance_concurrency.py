"""Independent PG transactions exercise raw terminal/task lock ordering."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Barrier
from uuid import uuid4

import psycopg
import pytest

from tests.v2_core.test_v2_strategy_entry_job import case
from tests.v2_core.test_v2_strategy_signal_maintenance import (
    adapter,
    database,
    fenced,
    raw,
    read,
)
from v2_core.signals import Signals

__all__ = ["database", "fenced"]


def task(connect, consumer, identity):
    with connect() as conn:
        return conn.execute(
            "SELECT completed_at IS NOT NULL,lease_token,attempts,error_code "
            "FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=%s",
            (consumer, identity),
        ).fetchone()


@pytest.mark.parametrize("live_lease", [False, True])
def test_concurrent_fk_insert_after_verified_read_does_not_deadlock(
    fenced, monkeypatch, live_lease
):
    selected = case(fenced)
    identity, _ = raw(fenced.admin)
    consumer = selected.worker.scope.consumer
    port = adapter(fenced, selected)
    original = port._finish_raw_task
    inserted = []
    token = uuid4() if live_lease else None

    def finish(conn, signal_id, receipt):
        # The maintenance transaction already holds its initial signal lock
        # AND the subsequent verified-reader SHARE lock. An independent task
        # insertion needs an inbound-signal FK KEY SHARE lock here. FOR UPDATE
        # would block it, causing a signal->task / task->signal deadlock when
        # maintenance then tries to create that same task. NO KEY UPDATE must
        # remain compatible even after the reader's additional SHARE request.
        with fenced.admin() as other:
            other.execute("SET LOCAL lock_timeout='100ms'")
            other.execute("SET LOCAL statement_timeout='500ms'")
            other.execute(
                "INSERT INTO v2_strategy_tasks(consumer,signal_id,lease_token,"
                "lease_until,attempts,error_code) VALUES(%s,%s,%s,"
                "CASE WHEN %s THEN clock_timestamp()+interval '1 minute' END,"
                "4,'CANDLE_HISTORY_INCOMPLETE')",
                (consumer, signal_id, token, live_lease),
            )
        inserted.append(signal_id)
        return original(conn, signal_id, receipt)

    monkeypatch.setattr(port, "_finish_raw_task", finish)
    assert port.maintain(identity)["status"] == "EXPIRED"
    assert inserted == [identity]
    assert read(fenced, selected, identity).receipt.outcome == "EXPIRED"
    assert task(fenced.admin, consumer, identity) == (
        not live_lease,
        token,
        4,
        "CANDLE_HISTORY_INCOMPLETE" if live_lease else None,
    )
    monkeypatch.setattr(port, "_finish_raw_task", original)
    if live_lease:
        with fenced.admin() as conn:
            conn.execute(
                "UPDATE v2_strategy_tasks SET lease_until=clock_timestamp()-interval '1 second' "
                "WHERE consumer=%s AND signal_id=%s",
                (consumer, identity),
            )
    assert port.maintain(identity)["status"] == "RECOVERY_REQUIRED"
    assert task(fenced.admin, consumer, identity) == (True, None, 4, None)


@pytest.mark.parametrize("uncommitted_update", [False, True])
def test_locked_existing_task_is_skipped_and_revisited_without_waiting(
    fenced, monkeypatch, uncommitted_update
):
    selected = case(fenced)
    identity, _ = raw(fenced.admin)
    consumer = selected.worker.scope.consumer
    with fenced.admin() as conn:
        conn.execute(
            "INSERT INTO v2_strategy_tasks(consumer,signal_id,attempts,error_code) "
            "VALUES(%s,%s,5,'CANDLE_HISTORY_INCOMPLETE')",
            (consumer, identity),
        )
    port = adapter(fenced, selected)
    original = port._finish_raw_task

    def bounded_finish(conn, signal_id, receipt):
        conn.execute("SET LOCAL lock_timeout='100ms'")
        conn.execute("SET LOCAL statement_timeout='500ms'")
        return original(conn, signal_id, receipt)

    monkeypatch.setattr(port, "_finish_raw_task", bounded_finish)
    with fenced.admin() as owner:
        owner.execute(
            "SELECT signal_id FROM v2_strategy_tasks "
            "WHERE consumer=%s AND signal_id=%s FOR UPDATE",
            (consumer, identity),
        ).fetchone()
        if uncommitted_update:
            owner.execute(
                "UPDATE v2_strategy_tasks SET error_code='CONCURRENT_WORKER' "
                "WHERE consumer=%s AND signal_id=%s",
                (consumer, identity),
            )
        assert port.maintain(identity)["status"] == "EXPIRED"
        assert task(fenced.admin, consumer, identity)[0] is False
    assert task(fenced.admin, consumer, identity) == (
        False,
        None,
        5,
        "CONCURRENT_WORKER" if uncommitted_update else "CANDLE_HISTORY_INCOMPLETE",
    )
    assert read(fenced, selected, identity).receipt.outcome == "EXPIRED"
    assert port.maintain(identity)["status"] == "RECOVERY_REQUIRED"
    assert task(fenced.admin, consumer, identity) == (True, None, 5, None)


def test_conflicting_completions_still_serialize_to_one_outcome(fenced):
    selected = case(fenced)
    identity, _ = raw(fenced.admin)
    consumer = selected.worker.scope.consumer
    gate = Barrier(2)

    def complete(outcome):
        gate.wait(timeout=5)
        try:
            Signals(fenced.admin).complete(
                consumer=consumer,
                signal_id=identity,
                outcome=outcome,
                reason="QA_CONCURRENT",
            )
            return outcome
        except ValueError as exc:
            assert str(exc) == "signal outcome conflict"
            return "CONFLICT"

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(complete, ("EXPIRED", "IGNORED")))
    assert results.count("CONFLICT") == 1
    with fenced.admin() as conn:
        receipts = conn.execute(
            "SELECT outcome FROM v2_signal_receipts WHERE consumer=%s AND signal_id=%s",
            (consumer, identity),
        ).fetchall()
    assert len(receipts) == 1 and receipts[0][0] in results


def test_completion_still_excludes_freeze_update_lock(fenced):
    selected = case(fenced)
    identity, _ = raw(fenced.admin)
    consumer = selected.worker.scope.consumer

    @contextmanager
    def bounded():
        with fenced.admin() as conn:
            conn.execute("SET LOCAL lock_timeout='100ms'")
            yield conn

    with fenced.admin() as writer:
        writer.execute(
            "SELECT 1 FROM v2_inbound_signals WHERE signal_id=%s FOR UPDATE",
            (identity,),
        )
        with pytest.raises(psycopg.errors.LockNotAvailable):
            Signals(bounded).complete(
                consumer=consumer,
                signal_id=identity,
                outcome="EXPIRED",
                reason="QA_CONCURRENT",
            )
    with fenced.admin() as conn:
        assert (
            conn.execute(
                "SELECT 1 FROM v2_signal_receipts WHERE consumer=%s AND signal_id=%s",
                (consumer, identity),
            ).fetchone()
            is None
        )
