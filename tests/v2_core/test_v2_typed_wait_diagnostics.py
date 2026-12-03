"""Latest typed waits are observability, never retry/authority/completion proof."""

import json
from decimal import Decimal
from types import SimpleNamespace
from uuid import uuid4

import pytest

from services import v2_strategy_runtime_job as runtime
from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_strategy_entry_scheduler import due, frozen, task
from v2_core.scheduling import StrategyScheduler, typed_candidate_wait

database = database_fixture


def deferred(reason="STRUCTURE_UNCONFIRMED", observation="NO_SETUP"):
    return {
        "status": "DEFERRED",
        "reason": reason,
        "observation": observation,
        "execution_authorized": False,
    }


@pytest.mark.parametrize(
    "observation,reason,category",
    [
        ("NO_SETUP", "STRUCTURE_UNCONFIRMED", "NO_SETUP"),
        ("NO_SETUP", "VOLUME_UNCONFIRMED", "NO_SETUP"),
        ("UNKNOWN", "TAKER_FLOW_UNAVAILABLE", "DATA_MISSING"),
        ("UNKNOWN", "STRUCTURE_WARMUP", "DATA_MISSING"),
        ("UNKNOWN", "VOLUME_BASELINE_UNAVAILABLE", "DATA_MISSING"),
        ("UNKNOWN", "ZERO_ATR", "DATA_MISSING"),
        ("NO_BUDGET", "NO_USABLE_BUDGET", "SIZING_REFUSED"),
        ("NO_BUDGET", "BELOW_VENUE_MINIMUM", "SIZING_REFUSED"),
        (None, "STRATEGY_PRODUCER_MARKET_STALE", "FACTS_EXPIRED"),
        (None, "STRATEGY_PRODUCER_FACTS_EXPIRED", "FACTS_EXPIRED"),
        (None, "STRATEGY_PRODUCER_WAIT_CLOSED_MINUTE", "DATA_PENDING"),
        (None, "STRATEGY_PRODUCER_DEPLOYMENT_DISABLED", "CONTROL_WAIT"),
    ],
)
def test_only_exact_observation_reason_pairs_are_reported(
    observation, reason, category
):
    result = typed_candidate_wait(deferred(reason, observation))
    assert result["category"] == category
    assert result["reason"] == reason
    assert result["observation"] == (observation or "WAIT")
    assert len(result["task_code"]) < 128


@pytest.mark.parametrize(
    "observation,reason",
    [
        ("NO_SETUP", "TAKER_FLOW_UNAVAILABLE"),
        ("UNKNOWN", "STRUCTURE_UNCONFIRMED"),
        (None, "STRUCTURE_UNCONFIRMED"),
        ("SECRET_OBSERVATION", "SECRET_REASON"),
        ("NO_SETUP", "SELECT api_key FROM secret"),
        ({"private": "value"}, ["private-value"]),
    ],
)
def test_unknown_or_mismatched_waits_cannot_become_no_setup(observation, reason):
    assert typed_candidate_wait(deferred(reason, observation)) == {
        "stage": "CANDIDATE",
        "observation": "UNKNOWN",
        "category": "UNCLASSIFIED",
        "reason": "UNCLASSIFIED",
        "task_code": "TYPED_WAIT_UNKNOWN_UNCLASSIFIED",
    }


@pytest.mark.parametrize(
    "value", [None, {}, {"status": "PREPARED"}, {"status": "DEFERRED"}]
)
def test_non_observations_are_not_reclassified(value):
    assert typed_candidate_wait(value) is None


@pytest.mark.parametrize("audited,actionable", [(False, None), (True, ("PULSE_UP",))])
def test_opt_in_rejects_legacy_or_filtered_selection(audited, actionable):
    worker = SimpleNamespace(_connect=lambda: None, requires_audited_expiry=audited)
    with pytest.raises(
        ValueError, match="TYPED_DIAGNOSTICS_UNFILTERED_TYPED_WORKER_REQUIRED"
    ):
        StrategyScheduler(
            worker,
            context_provider=lambda _: {},
            actionable_events=actionable,
            typed_candidate_diagnostics=True,
        )


@pytest.mark.parametrize("enabled", [False, True])
def test_latest_wait_keeps_cadence_and_clears_after_verified_completion(
    database, enabled
):
    _, _, _, identity, worker = frozen(database, action="IGNORED")
    consume = worker.consume
    worker.consume = lambda *_a, **_kw: deferred()
    queue = StrategyScheduler(
        worker,
        context_provider=lambda _: {},
        context_required=lambda _: False,
        typed_candidate_diagnostics=enabled,
    )
    with database() as conn:
        conn.execute(
            "INSERT INTO v2_strategy_tasks(consumer,signal_id,attempts) VALUES(%s,%s,8)",
            (worker.scope.consumer, identity),
        )
    assert queue.run_once(limit=1, interval_seconds=5)[identity] == "DEFERRED"
    expected = "TYPED_WAIT_NO_SETUP_STRUCTURE_UNCONFIRMED" if enabled else None
    assert task(database, worker, identity) == (9, False, expected, None)
    with database() as conn:
        delay = conn.execute(
            "SELECT extract(epoch FROM (next_attempt_at-clock_timestamp())) "
            "FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=%s",
            (worker.scope.consumer, identity),
        ).fetchone()[0]
        assert 0 < delay <= 5  # not the error backoff at attempt 9 (300 seconds)
        assert conn.execute("SELECT count(*) FROM v2_signal_receipts").fetchone() == (
            0,
        )
    assert not queue.last_run_diagnostics["failures"]
    assert bool(queue.last_run_diagnostics.get("typed_candidate_waits")) is enabled
    worker.consume = consume
    due(database, worker, identity)
    assert queue.run_once(limit=1)[identity] == "IGNORED"
    assert task(database, worker, identity) == (10, True, None, None)


def test_wait_cannot_overwrite_another_lease_owner(database):
    _, _, _, identity, worker = frozen(database, action="IGNORED")
    replacement = str(uuid4())

    def consume(*_a, **_kw):
        with database() as conn:
            conn.execute(
                "UPDATE v2_strategy_tasks SET lease_token=%s,error_code='OTHER_OWNER' "
                "WHERE consumer=%s AND signal_id=%s",
                (replacement, worker.scope.consumer, identity),
            )
        return deferred()

    worker.consume = consume
    queue = StrategyScheduler(
        worker,
        context_provider=lambda _: {},
        context_required=lambda _: False,
        typed_candidate_diagnostics=True,
    )
    assert queue.run_once(limit=1)[identity] == "DEFERRED"
    observed = task(database, worker, identity)
    assert observed[:3] == (1, False, "OTHER_OWNER")
    assert str(observed[3]) == replacement


def test_real_exception_is_not_an_expected_wait(database):
    _, _, _, identity, worker = frozen(database, action="IGNORED")

    def consume(*_a, **_kw):
        raise ValueError("CANDLE_HISTORY_INCOMPLETE")

    worker.consume = consume
    queue = StrategyScheduler(
        worker,
        context_provider=lambda _: {},
        context_required=lambda _: False,
        typed_candidate_diagnostics=True,
    )
    assert queue.run_once(limit=1)[identity] == "UNAVAILABLE"
    assert not queue.last_run_diagnostics.get("typed_candidate_waits")
    assert task(database, worker, identity)[1:3] == (False, "CANDLE_HISTORY_INCOMPLETE")
    assert queue.last_run_diagnostics["failures"][0]["stage"] == "CONSUME"


def test_batch_summary_distinguishes_no_setup_data_and_failures(capsys):
    observations = [
        deferred(),
        deferred(),
        deferred("TAKER_FLOW_UNAVAILABLE", "UNKNOWN"),
        deferred("STRATEGY_PRODUCER_FACTS_EXPIRED", None),
    ]
    runtime._batch_diagnostic(
        {
            "status": "BLOCKED",
            "signals": {str(i): "DEFERRED" for i in range(4)},
            "diagnostics": {
                "typed_candidate_waits": [
                    {"signal_id": "private-signal", **typed_candidate_wait(value)}
                    for value in observations
                ],
                "failures": [
                    {
                        "stage": "CONSUME",
                        "error_code": "CANDLE_HISTORY_INCOMPLETE",
                        "scope": "private-scope",
                        "sql": "private-sql",
                    }
                ],
            },
        },
        "quant",
    )
    output = capsys.readouterr().out
    assert "private" not in output
    report = json.loads(output)
    assert report["status"] == "BLOCKED"
    assert report["processed"] == 4
    assert {row["category"]: row["count"] for row in report["wait_counts"]} == {
        "NO_SETUP": 2,
        "DATA_MISSING": 1,
        "FACTS_EXPIRED": 1,
    }
    assert report["failure_counts"] == [
        {"stage": "CONSUME", "reason": "CANDLE_HISTORY_INCOMPLETE", "count": 1}
    ]


@pytest.mark.parametrize(
    "rounds,scanned,expected",
    [
        (4, 800, {"hot_discovery_rounds": 4, "hot_discovery_scanned": 800}),
        (4, 1200, {"hot_discovery_rounds": 4, "hot_discovery_scanned": 1200}),
        (99, 9999, {}),
    ],
)
def test_hot_discovery_failure_remains_visible_without_driver_details(
    capsys, rounds, scanned, expected
):
    runtime._batch_diagnostic(
        {
            "status": "BLOCKED",
            "signals": {"private-id": "DEFERRED"},
            "metrics": {
                "hot_discovery_rounds": rounds,
                "hot_discovery_scanned": scanned,
                "private_metric": 1,
            },
            "diagnostics": {
                "failures": [
                    {
                        "stage": "HOT_DISCOVERY",
                        "error_code": "private-driver-message",
                        "sql": "private-query",
                    }
                ]
            },
        },
        "s3",
    )
    output = capsys.readouterr().out
    assert "private" not in output
    assert json.loads(output)["failure_counts"] == [
        {"stage": "HOT_DISCOVERY", "reason": "ENTRY_UNAVAILABLE", "count": 1}
    ]
    assert json.loads(output)["metrics"] == expected


@pytest.mark.parametrize(
    "hint,recent",
    [
        ("READY", "BOUNDED_ARRIVAL_HEAD"),
        ("LIVE_TASK_HINTS_INDEX_INVALID", "FALLBACK_RECENT_INDEX_UNAVAILABLE"),
        ("LIVE_TASK_HINTS_QUERY_UNAVAILABLE", "FALLBACK_RECENT_READ_UNAVAILABLE"),
        ("private-secret", {"dsn": "private-secret"}),
    ],
)
def test_live_queue_paths_expose_fallback_without_sensitive_details(
    capsys, hint, recent
):
    runtime._batch_diagnostic(
        {
            "status": "COMPLETED",
            "signals": {},
            "diagnostics": {
                "live_hint_status": hint,
                "recent_discovery_status": recent,
            },
        },
        "s3",
    )
    output = capsys.readouterr().out
    assert "private-secret" not in output
    assert json.loads(output)["queue_paths"] == {
        "live_hint_status": "UNKNOWN" if hint == "private-secret" else hint,
        "recent_discovery_status": "UNKNOWN" if type(recent) is not str else recent,
    }


def test_dispatch_wait_diagnostic_keeps_busy_visible_without_identity(capsys):
    runtime._dispatch_diagnostic(
        {
            "private-account-order": "DEFERRED_ACCOUNT_PROTOCOL_BUSY",
            "private-second": {"dsn": "private-secret"},
            "private-third": "FILLED",
        }
    )
    output = capsys.readouterr().out
    assert "private" not in output
    assert json.loads(output) == {
        "component": "typed-entry-dispatch",
        "outcome_counts": {
            "DEFERRED_ACCOUNT_PROTOCOL_BUSY": 1,
            "UNKNOWN": 1,
            "FILLED": 1,
        },
        "truncated": False,
    }
    runtime._dispatch_diagnostic({str(i): "PRIVATE_ERROR" for i in range(11)})
    bounded = json.loads(capsys.readouterr().out)
    assert bounded["truncated"] is True and bounded["outcome_counts"] == {"UNKNOWN": 10}
    runtime._dispatch_diagnostic({})
    assert capsys.readouterr().out == ""


def test_batch_summary_bounds_and_sanitizes_unknown_payload(capsys):
    runtime._batch_diagnostic(
        {
            "status": "SECRET_STATUS",
            "signals": {str(i): "SECRET_OUTCOME" for i in range(100)},
            "diagnostics": {
                "typed_candidate_waits": [
                    {"observation": "NO_SETUP", "reason": "SECRET_TOKEN"}
                ]
                * 300,
                "failures": [{"stage": "SECRET_STAGE", "error_code": "SECRET_TOKEN"}]
                * 300,
            },
        },
        "SECRET_SOURCE",
    )
    output = capsys.readouterr().out
    assert "SECRET" not in output
    report = json.loads(output)
    assert report["status"] == report["source"] == "UNKNOWN"
    assert report["processed"] == 100
    assert report["truncated"] is True
    assert report["wait_counts"][0]["count"] == 100
    assert report["failure_counts"][0]["count"] == 200
    assert report["wait_counts"][0]["category"] == "UNCLASSIFIED"
    assert len(output) < 1000


def test_batch_log_failure_cannot_interrupt_dispatch(monkeypatch):
    def unavailable(*_args, **_kwargs):
        raise OSError("journal unavailable")

    monkeypatch.setattr("builtins.print", unavailable)
    runtime._batch_diagnostic({"status": "COMPLETED", "signals": {}}, "s3")
    runtime._batch_diagnostic(None, "s3")


def test_batch_metrics_only_emit_fixed_bounded_numeric_fields(capsys):
    expected = {
        "elapsed_ms": 16000,
        "discovery_ms": 0,
        "claim_ms": 200.25,
        "context_ms": 100,
        "consume_ms": 13000,
        "ack_ms": 300,
        "processed": 40,
    }
    runtime._batch_diagnostic(
        {
            "status": "BLOCKED",
            "metrics": {
                **expected,
                "secret": "private-value",
                "scope": "private-scope",
                "history_page": {"raw_query": "private-sql"},
            },
        },
        "quant",
    )
    output = capsys.readouterr().out
    assert "private" not in output
    assert json.loads(output)["metrics"] == expected


@pytest.mark.parametrize(
    "value",
    [
        True,
        False,
        None,
        "123",
        -1,
        3600001,
        float("nan"),
        float("inf"),
        float("-inf"),
        {},
        [],
        Decimal(1),
    ],
)
def test_batch_metrics_reject_invalid_values_without_leaking_payload(capsys, value):
    fields = (
        "elapsed_ms",
        "discovery_ms",
        "claim_ms",
        "context_ms",
        "consume_ms",
        "ack_ms",
        "processed",
    )
    runtime._batch_diagnostic({"metrics": dict.fromkeys(fields, value)}, "s3")
    assert json.loads(capsys.readouterr().out)["metrics"] == {}


@pytest.mark.parametrize(
    "source,count", [("s3", 201), ("s3", 1.0), ("quant", 101), ("tv_bridge", 101)]
)
def test_batch_metrics_processed_requires_bounded_integer(capsys, source, count):
    runtime._batch_diagnostic(
        {"metrics": {"processed": count, "elapsed_ms": 3600000}}, source
    )
    assert json.loads(capsys.readouterr().out)["metrics"] == {"elapsed_ms": 3600000}


def test_job_metrics_filter_unknown_fields_and_invalid_identifiers(capsys):
    runtime._job_diagnostic(
        {
            "maintenance_ms": 20,
            "scan_ms": float("nan"),
            "entry_ms": True,
            "dispatch_ms": -1,
            "scope": "private-scope",
            "secret": "private-value",
        },
        "private-source",
        "private-status",
        None,
    )
    output = capsys.readouterr().out
    assert "private" not in output
    assert json.loads(output) == {
        "component": "typed-entry-job",
        "source": "UNKNOWN",
        "status": "UNKNOWN",
        "metrics": {"maintenance_ms": 20},
    }


@pytest.mark.parametrize("metrics", [None, [], "private-metrics", 42])
def test_job_metrics_malformed_container_is_not_serialized(capsys, metrics):
    runtime._job_diagnostic(metrics, {"private-source": True}, [], None)
    report = json.loads(capsys.readouterr().out)
    assert report == {
        "component": "typed-entry-job",
        "source": "UNKNOWN",
        "status": "UNKNOWN",
        "metrics": {},
    }


def test_job_metric_output_is_bounded_and_backwards_clock_is_ignored(
    monkeypatch, capsys
):
    monkeypatch.setattr(runtime, "_diagnostic_tick", lambda: 100)
    runtime._job_diagnostic(
        {
            **{f"private-{index}": "sensitive-value" for index in range(1000)},
            "elapsed_ms": 100,
            "maintenance_ms": 3600001,
            "scan_ms": 10.5,
            "entry_ms": float("inf"),
            "dispatch_ms": 3600000,
        },
        "s3",
        "FAILED",
        101,
    )
    output = capsys.readouterr().out
    assert len(output) < 250
    assert "sensitive" not in output and "private" not in output
    assert json.loads(output)["metrics"] == {
        "elapsed_ms": 100,
        "scan_ms": 10.5,
        "dispatch_ms": 3600000,
    }
