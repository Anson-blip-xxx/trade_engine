"""Claim-time aggregates never become scheduling or trading authority."""

from uuid import UUID

import pytest

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_typed_hot_capacity import queue, seed, tasks, worker
from tests.v2_core.test_v2_typed_hot_refresh import pure_queue
from v2_core.scheduling import CLAIM_COUNT_FIELDS, _record_claim_counts

database = database_fixture


def record(diagnostics=None, **changes):
    values = {
        "attempt": 1,
        "previous_error": None,
        "snapshot": {"signal": "TREND_UP", "observed_at": 90, "expires_at_ms": 200},
        "claim_started_ms": 100,
        "claim_ended_ms": 101,
        **changes,
    }
    result = {} if diagnostics is None else diagnostics
    _record_claim_counts(result, **values)
    return result


@pytest.mark.parametrize(
    ("attempt", "expiry", "expected"),
    [
        (1, 200, "first_live"),
        (1, 100, "first_expired"),
        (2, 200, "retry_live"),
        (20, 100, "retry_expired"),
    ],
)
def test_pure_claim_partition_uses_acquired_attempt_and_original_deadline(
    attempt, expiry, expected
):
    result = record(
        attempt=attempt,
        snapshot={"signal": "TREND_UP", "observed_at": 90, "expires_at_ms": expiry},
    )["claim_counts"]
    assert result["total"] == result[expected] == 1
    assert sum(result[key] for key in CLAIM_COUNT_FIELDS[1:6]) == 1
    assert result["event_non_end"] == result["previous_none"] == 1


@pytest.mark.parametrize(
    "changes",
    [
        {"attempt": None},
        {"attempt": True},
        {"attempt": 0},
        {"attempt": "1"},
        {"claim_started_ms": None},
        {"claim_started_ms": True},
        {"claim_ended_ms": 99},
        {"claim_ended_ms": float("inf")},
        {"claim_ended_ms": 200},  # Expiry overlaps the SQL interval: unknown.
        {"snapshot": None},
        {"snapshot": []},
        {"snapshot": {"signal": "EVENT_END", "observed_at": 150, "expires_at_ms": 200}},
        {"snapshot": {"signal": "EVENT_END", "observed_at": 200, "expires_at_ms": 200}},
        {
            "snapshot": {
                "signal": "EVENT_END",
                "observed_at": 90,
                "expires_at_ms": "200",
            }
        },
    ],
)
def test_pure_ambiguous_or_malformed_claims_are_unknown(changes):
    counts = record(**changes)["claim_counts"]
    assert counts["total"] == counts["freshness_unknown"] == 1
    assert not any(counts[key] for key in CLAIM_COUNT_FIELDS[1:5])


@pytest.mark.parametrize(
    ("previous", "key"),
    [
        (None, "previous_none"),
        ("TYPED_WAIT_NO_SETUP_VOLUME_UNCONFIRMED", "previous_no_setup"),
        ("TYPED_WAIT_NO_SETUP_STRUCTURE_UNCONFIRMED", "previous_no_setup"),
        ("CANDLE_ARCHIVE_STALE", "previous_stale"),
        ("TYPED_WAIT_NO_SETUP_INVENTED", "previous_other"),
        ("JEV_RESULT_PENDING", "previous_other"),
        (False, "previous_unknown"),
        ([], "previous_unknown"),
        ("x" * 129, "previous_unknown"),
    ],
)
def test_pure_previous_error_has_fixed_exact_categories(previous, key):
    counts = record(previous_error=previous)["claim_counts"]
    assert counts[key] == 1
    assert sum(counts[name] for name in CLAIM_COUNT_FIELDS[9:]) == 1
    assert set(counts) == set(CLAIM_COUNT_FIELDS)
    assert all(type(value) is int and 0 <= value <= 1000 for value in counts.values())


@pytest.mark.parametrize(
    ("signal", "key"),
    [
        ("EVENT_END", "event_end"),
        ("LOW_VOL", "event_non_end"),
        (None, "event_unknown"),
        (False, "event_unknown"),
        ("", "event_unknown"),
    ],
)
def test_pure_end_partition_does_not_make_an_actionable_claim(signal, key):
    counts = record(
        snapshot={"signal": signal, "observed_at": 90, "expires_at_ms": 200}
    )["claim_counts"]
    assert counts[key] == 1
    assert sum(counts[name] for name in CLAIM_COUNT_FIELDS[6:9]) == 1


def test_pure_counts_are_bounded_and_do_not_emit_identity_or_arbitrary_fields():
    diagnostics = {"claim_counts": {"secret": "never export", "first_live": True}}
    for _ in range(1005):
        record(diagnostics)
    assert diagnostics["claim_counts"]["total"] == 1000
    assert diagnostics["claim_counts"]["first_live"] == 1000
    assert set(diagnostics["claim_counts"]) == set(CLAIM_COUNT_FIELDS)
    record([])  # Invalid optional diagnostic sinks must never raise.


def test_pure_failed_wall_clock_does_not_block_claims(monkeypatch):
    import v2_core.scheduling as module

    selected, _, _, _, claims, consumed = pure_queue(monkeypatch, step=0)

    def fail():
        raise RuntimeError("diagnostic clock unavailable")

    monkeypatch.setattr(module.time, "time_ns", fail)
    assert len(selected.run_once(2, hot_only=True)) == 2
    assert claims == consumed
    assert selected.last_run_diagnostics["claim_counts"]["freshness_unknown"] == 2


def test_pure_slow_consume_cannot_reclassify_claim_as_expired(monkeypatch):
    import v2_core.scheduling as module

    selected, clock, _, _, claims, consumed = pure_queue(monkeypatch, step=1)
    monkeypatch.setattr(module, "_claim_wall_ms", lambda: 3 + int(clock[0] * 1000))
    selected.worker._read = lambda *_: (
        {"signal": "TREND_UP", "observed_at": 1, "expires_at_ms": 10},
        None,
        None,
    )
    selected.run_once(1, hot_only=True)
    assert clock[0] == 1 and claims == consumed
    assert selected.last_run_diagnostics["claim_counts"]["first_live"] == 1


def test_pure_failed_read_keeps_actual_claim_but_unknown_event_and_freshness(
    monkeypatch,
):
    selected, _, _, _, claims, consumed = pure_queue(monkeypatch)

    def fail(*_):
        raise ValueError("QA_READ_FAILURE")

    selected.worker._read = fail
    assert list(selected.run_once(1, hot_only=True).values()) == ["UNAVAILABLE"]
    counts = selected.last_run_diagnostics["claim_counts"]
    assert len(claims) == counts["total"] == 1 and not consumed
    assert counts["event_unknown"] == counts["freshness_unknown"] == 1


def test_pure_each_run_resets_aggregates_and_stop_does_not_invent_claim(monkeypatch):
    selected, _, _, _, claims, _ = pure_queue(monkeypatch, step=0)
    selected.run_once(2, hot_only=True)
    assert selected.last_run_diagnostics["claim_counts"]["total"] == 2
    selected.run_once(1, hot_only=True)
    assert selected.last_run_diagnostics["claim_counts"]["total"] == 1
    selected.run_once(1, hot_only=True, stop_requested=lambda: True)
    assert len(claims) == 3 and "claim_counts" not in selected.last_run_diagnostics


def test_pg_counts_match_canonical_claims_without_new_business_records(
    database, monkeypatch
):
    import v2_core.scheduling as module

    value = worker(database, deferred=True)
    with database() as conn:
        first_expired = seed(conn, 2, expires=2)
        first_live = seed(conn, 2, offset=10)
        retry_expired = seed(conn, 2, offset=20, expires=2)
        retry_live = seed(conn, 2, offset=30)
        tasks(conn, value.scope.consumer)
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,error_code=%s "
            "WHERE signal_id=ANY(%s::uuid[])",
            ("TYPED_WAIT_NO_SETUP_VOLUME_UNCONFIRMED", sorted(retry_expired)),
        )
        conn.execute(
            "UPDATE v2_strategy_tasks SET attempts=1,error_code=%s "
            "WHERE signal_id=ANY(%s::uuid[])",
            ("CANDLE_ARCHIVE_STALE", sorted(retry_live)),
        )
    monkeypatch.setattr(module, "_claim_wall_ms", lambda: 3)
    selected = queue(value)
    result = selected.run_once(8, hot_only=True)
    assert set(result) == first_expired | first_live | retry_expired | retry_live
    counts = selected.last_run_diagnostics["claim_counts"]
    assert counts["total"] == counts["event_non_end"] == 8
    assert all(counts[key] == 2 for key in CLAIM_COUNT_FIELDS[1:5])
    assert counts["previous_no_setup"] == counts["previous_stale"] == 2
    assert counts["previous_none"] == 4 and counts["freshness_unknown"] == 0
    with database() as conn:
        assert conn.execute(
            "SELECT sum(attempts),count(lease_token) FROM v2_strategy_tasks"
        ).fetchone() == (12, 0)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM v2_signal_receipts").fetchone() == (
            0,
        )
        assert conn.execute(
            "SELECT attempts FROM v2_strategy_tasks WHERE signal_id=%s",
            (str(UUID(int=1)),),
        ).fetchone() == (1,)
