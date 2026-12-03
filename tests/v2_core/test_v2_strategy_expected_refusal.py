"""An audited refusal is not an outage, permission or completed signal."""

from types import SimpleNamespace
from uuid import uuid4

import pytest

from services import v2_strategy_entry_job as entry
from services import v2_strategy_runtime_job as runtime
from services import v2_strategy_signal_maintenance as maintenance
from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_settlement_execution_fence import fenced as fenced_fixture
from tests.v2_core.test_v2_strategy_entry_job import case, run
from tests.v2_core.test_v2_strategy_plan_admission import counts
from tests.v2_core.test_v2_strategy_runtime_job import job_case as job_case_fixture
from v2_core.scheduling import TYPED_NO_SETUP_REASONS, typed_candidate_wait
from v2_core.signals import Signals

database = database_fixture
fenced = fenced_fixture
job_case = job_case_fixture


def refusal(reason="REFERENCE_PRICE_DRIFT", observation="NO_BUDGET", **changes):
    return {
        "status": "DEFERRED",
        "reason": reason,
        "observation": observation,
        "execution_authorized": False,
        **changes,
    }


@pytest.mark.parametrize(
    "observation,reason",
    [("NO_SETUP", reason) for reason in sorted(TYPED_NO_SETUP_REASONS)]
    + [("NO_BUDGET", "REFERENCE_PRICE_DRIFT")],
)
def test_pure_only_audited_pair_is_expected(observation, reason):
    value = refusal(reason, observation)
    before = dict(value)
    assert entry._expected_candidate_wait(value) == reason
    assert value == before and value["execution_authorized"] is False


@pytest.mark.parametrize(
    "value",
    [
        None,
        {},
        refusal(status="PREPARED"),
        refusal(execution_authorized=True),
        refusal(execution_authorized=None),
        refusal(observation="UNKNOWN"),
        refusal(observation="NO_SETUP"),
        refusal(observation=None),
        refusal(reason="DEPLOYMENT_NOT_EVALUABLE"),
        refusal(reason="INVALID_STOP_TICK"),
        refusal(reason="NO_USABLE_BUDGET"),
        refusal(reason="BELOW_VENUE_MINIMUM"),
        refusal(reason="VENUE_PRICE_LIMIT"),
        refusal(reason="STOP_DISTANCE_LIMIT"),
        refusal(reason="PRICE_ENVELOPE_CROSSES_STOP"),
        refusal(reason="LEVERAGE_LIQUIDITY_LIMIT"),
        refusal(reason="LEVERAGE_MARGIN_UNSAFE"),
        refusal(reason="CANDLE_ARCHIVE_STALE"),
        refusal(reason="ZERO_ATR", observation="UNKNOWN"),
        refusal(reason=["REFERENCE_PRICE_DRIFT"]),
        refusal(reason="OTHER"),
    ],
)
def test_pure_unknown_malformed_control_and_other_sizing_are_not_expected(value):
    assert entry._expected_candidate_wait(value) is None


def test_pure_normal_refusal_summary_keeps_rejection_visible_without_authority(capsys):
    import json

    runtime._batch_diagnostic(
        {
            "status": "COMPLETED",
            "signals": {"private-id": "DEFERRED"},
            "diagnostics": {
                "typed_candidate_waits": [
                    {"signal_id": "private-id", **typed_candidate_wait(refusal())}
                ],
                "failures": [],
            },
        },
        "s3",
    )
    output = capsys.readouterr().out
    report = json.loads(output)
    assert "private-id" not in output
    assert report["status"] == "COMPLETED"
    assert report["wait_counts"] == [
        {
            "stage": "CANDIDATE",
            "category": "SIZING_REFUSED",
            "observation": "NO_BUDGET",
            "reason": "REFERENCE_PRICE_DRIFT",
            "count": 1,
        }
    ]


@pytest.mark.parametrize(
    "fault",
    [None, "maintenance", "cleanup", "dispatch_unknown", "dispatch_rejected"],
)
def test_pure_normal_refusal_does_not_mask_runtime_faults(job_case, monkeypatch, fault):
    value = job_case
    value.entry_result = {
        "status": "COMPLETED",
        "signals": {"qa-signal": "DEFERRED"},
        "pending": [{"signal_id": "qa-signal", "reason": "REFERENCE_PRICE_DRIFT"}],
        "expected_waits": {"qa-signal": "REFERENCE_PRICE_DRIFT"},
        "execution_authorized": False,
        "trading_health": "NOT_EVALUATED",
    }
    if fault in {"maintenance", "cleanup"}:
        lane = "signals" if fault == "maintenance" else "cleanup"
        monkeypatch.setattr(
            maintenance,
            "run_signal_maintenance",
            lambda *_a, **_kw: {
                "status": "COMPLETED",
                lane: {"qa": {"status": "BLOCKED"}},
            },
        )
    elif fault is not None:
        value.dispatch_results = {
            "qa-order": "UNKNOWN" if fault == "dispatch_unknown" else "REJECTED"
        }
    assert runtime.typed_runtime_job(value.stop, value.config, "s3") == (
        "COMPLETED" if fault is None else "BLOCKED"
    )


def raw_signal(fenced, selected):
    now = selected.worker.runtime._now()
    return Signals(fenced.admin).admit(
        source="s3",
        environment="SANDBOX",
        request_key=str(uuid4()),
        snapshot={
            "observed_at": now,
            "expires_at_ms": now + 60000,
            "symbol": selected.plan.symbol,
            "signal": "STRUCTURE_SCAN",
            "features": {},
        },
    )


@pytest.mark.parametrize(
    "observation,reason,expected",
    [
        ("NO_BUDGET", "REFERENCE_PRICE_DRIFT", "COMPLETED"),
        ("NO_SETUP", "VOLUME_UNCONFIRMED", "COMPLETED"),
        ("UNKNOWN", "ZERO_ATR", "BLOCKED"),
        ("NO_BUDGET", "DEPLOYMENT_NOT_EVALUABLE", "BLOCKED"),
        ("NO_BUDGET", "INVALID_STOP_TICK", "BLOCKED"),
        ("NO_BUDGET", "NO_USABLE_BUDGET", "BLOCKED"),
        ("NO_SETUP", "REFERENCE_PRICE_DRIFT", "BLOCKED"),
    ],
)
def test_pg_evaluation_status_never_terminalizes_or_authorizes_signal(
    fenced, observation, reason, expected
):
    selected = case(fenced)
    identity = raw_signal(fenced, selected)
    producer = SimpleNamespace(prepare=lambda _: refusal(reason, observation))
    result = run(fenced, selected, source="s3", candidate_producer=producer)
    assert result["status"] == expected
    assert result["signals"] == {identity: "DEFERRED"}
    assert result["execution_authorized"] is False
    assert result["trading_health"] == "NOT_EVALUATED"
    diagnostic = typed_candidate_wait(refusal(reason, observation))
    assert result["pending"] == [
        {"signal_id": identity, "reason": diagnostic["reason"]}
    ]
    with fenced.admin() as conn:
        completed, token, code, delay = conn.execute(
            "SELECT completed_at,lease_token,error_code,"
            "extract(epoch FROM(next_attempt_at-clock_timestamp())) "
            "FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=%s",
            (selected.worker.scope.consumer, identity),
        ).fetchone()
        assert completed is None and token is None
        assert code == diagnostic["task_code"] and 0 < delay <= 5
        assert conn.execute(
            "SELECT count(*) FROM v2_signal_receipts WHERE signal_id=%s", (identity,)
        ).fetchone() == (0,)
    assert counts(fenced.admin)[0] == 0


@pytest.mark.parametrize("fault", ["history", "HOT_DISCOVERY", "CLAIM", "ACK"])
def test_pg_expected_refusal_does_not_hide_failed_progress(fenced, monkeypatch, fault):
    selected = case(fenced)
    identity = raw_signal(fenced, selected)
    original = entry.StrategyScheduler.run_once

    def run_once(queue, *args, **kwargs):
        if fault == "history" and kwargs.get("discover_only"):
            raise RuntimeError("QA_HISTORY_FAILURE")
        result = original(queue, *args, **kwargs)
        if fault != "history" and kwargs.get("hot_only"):
            queue.last_run_diagnostics["failures"].append(
                {"signal_id": identity, "stage": fault, "error_code": "QA_UNAVAILABLE"}
            )
        return result

    monkeypatch.setattr(entry.StrategyScheduler, "run_once", run_once)
    result = run(
        fenced,
        selected,
        source="s3",
        candidate_producer=SimpleNamespace(prepare=lambda _: refusal()),
    )
    assert result["status"] == "BLOCKED"
    assert result["signals"] == {identity: "DEFERRED"}
    assert result["expected_waits"] == {identity: "REFERENCE_PRICE_DRIFT"}
    assert result["execution_authorized"] is False
    if fault == "history":
        assert result["history_error"] == "QA_HISTORY_FAILURE"
    else:
        assert result["diagnostics"]["failures"][0]["stage"] == fault


@pytest.mark.parametrize("code", ["REFERENCE_PRICE_DRIFT", "CANDLE_ARCHIVE_STALE"])
def test_pg_exception_text_is_never_normal_refusal(fenced, code):
    selected = case(fenced)
    identity = raw_signal(fenced, selected)

    def fail(_):
        raise ValueError(code)

    result = run(
        fenced, selected, source="s3", candidate_producer=SimpleNamespace(prepare=fail)
    )
    assert result["status"] == "BLOCKED"
    assert result["signals"] == {identity: "UNAVAILABLE"}
    assert result["expected_waits"] == {}
    assert result["diagnostics"]["failures"][0]["error_code"] == code
