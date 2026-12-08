"""Pure pre-submit diagnostics: no database, credentials or venue transport."""

from contextlib import contextmanager, nullcontext
from dataclasses import asdict
from types import SimpleNamespace
from uuid import UUID

import pytest

from v2_core.account_risk import AccountScope
from v2_core.errors import SubmissionNotSent
from v2_core.runner import ExecutionRunner
from v2_core.venue_readiness import GuardedOpeningSubmit


@pytest.fixture
def opening(monkeypatch):
    import v2_core.entry_controls as entry
    import v2_core.liquidity_submission as liquidity
    import v2_core.venue_readiness as module

    scope = AccountScope("BINANCE", "qa-diagnostics", "SANDBOX", "FUTURES")
    order = {
        **asdict(scope),
        "order_id": str(UUID(int=1)),
        "client_order_id": "qa-client",
        "symbol": "BTCUSDT",
        "side": "BUY",
        "quantity": "1",
        "leg": "OPEN",
        "reduce_only": False,
        "status": "PREPARED",
        "version": 1,
    }
    calls, events = [], []

    class Connection:
        def execute(self, query, *_):
            row = (
                (
                    "SUBMITTING",
                    "qa-client",
                    "1",
                    "BTCUSDT",
                    "BUY",
                    "OPEN",
                    *asdict(scope).values(),
                    2000,
                )
                if "SELECT o.status,o.client_order_id" in query
                else None
            )
            return SimpleNamespace(fetchone=lambda: row)

    @contextmanager
    def owned(*_):
        yield True

    monkeypatch.setattr(module, "session_advisory_lock", owned)
    monkeypatch.setattr(module, "lock_order_episode", lambda *_: None)
    monkeypatch.setattr(entry, "validate_submission", lambda *_, **__: None)
    monkeypatch.setattr(liquidity, "validate_opening_liquidity", lambda *_, **__: None)
    monkeypatch.setattr(
        module,
        "BusinessState",
        lambda *_: SimpleNamespace(
            change=lambda *_, **__: SimpleNamespace(code="APPLIED")
        ),
    )
    readiness = SimpleNamespace(
        scope=scope,
        clock=lambda: 1000,
        inspect=lambda **_: {
            "blockers": [],
            "finished_at_ms": 1000,
            "deadline_ms": 2000,
        },
    )
    gate = GuardedOpeningSubmit(
        lambda: nullcontext(Connection()),
        readiness=readiness,
        plan=lambda _: (
            calls.append("plan") or {"leverage": 2, "margin_type": "ISOLATED"}
        ),
        configure=lambda *_: calls.append("settings") or {"status": "VERIFIED"},
        reference=lambda _: calls.append("reference") or {},
        validate_reference=lambda *_: calls.append("reference_validation"),
        submit=lambda _: calls.append("submit") or "sent",
        enabled=True,
    )
    runner = ExecutionRunner(
        lambda: None,
        submit=gate,
        query=lambda _: None,
        risk_check=lambda _: True,
    )
    runner.snapshot = lambda _: dict(order)
    runner.orders = SimpleNamespace(
        transition=lambda _, **event: events.append(event) or True
    )
    return module, gate, runner, order, calls, events


def test_protocol_busy_is_exact_redacted_wait_before_any_callback(opening, monkeypatch):
    module, _, runner, order, calls, events = opening

    @contextmanager
    def busy(*_):
        yield False

    monkeypatch.setattr(module, "session_advisory_lock", busy)
    assert runner.dispatch(order["order_id"]) == "DEFERRED_ACCOUNT_PROTOCOL_BUSY"
    assert calls == []
    # Lock contention has no submission CAS/event; the original PREPARED
    # identity and deadline remain available to a subsequent dispatch.
    assert events == []


@pytest.mark.parametrize(
    "stage",
    [
        "ACCOUNT_LOCK",
        "PLAN_REVALIDATION",
        "SETTINGS",
        "REFERENCE",
        "REFERENCE_REVALIDATION",
        "READINESS_INSPECT",
        "PROOF_COMMIT",
        "FINAL_DEADLINE",
    ],
)
def test_pre_submit_stages_are_fixed_and_never_capture_exception_text(
    opening, monkeypatch, stage
):
    module, gate, runner, order, calls, events = opening

    def fail(*_, **__):
        raise RuntimeError("secret credential SQL and remote response")

    if stage == "ACCOUNT_LOCK":
        monkeypatch.setattr(module, "session_advisory_lock", fail)
    elif stage == "READINESS_INSPECT":
        gate.readiness.inspect = fail
    elif stage == "PROOF_COMMIT":
        monkeypatch.setattr(module, "BusinessState", fail)
    elif stage == "FINAL_DEADLINE":
        gate.readiness.clock = lambda: 2000
    else:
        setattr(
            gate,
            {
                "PLAN_REVALIDATION": "plan",
                "SETTINGS": "configure",
                "REFERENCE": "reference",
                "REFERENCE_REVALIDATION": "validate_reference",
            }[stage],
            fail,
        )
    if stage == "ACCOUNT_LOCK":
        with pytest.raises(SubmissionNotSent) as failure:
            runner.dispatch(order["order_id"])
        assert failure.value.diagnostic_evidence() == {
            "pre_submit": {"stage": stage, "code": "PRE_SUBMIT_FAILED"},
        }
        assert "secret" not in str(failure.value)
        assert calls == events == []
        return
    assert runner.dispatch(order["order_id"]) == "REJECTED"
    assert "submit" not in calls
    assert events[-1]["evidence"] == {
        "reason": "VENUE_READINESS_BLOCKED",
        "submission_sent": False,
        "pre_submit": {"stage": stage, "code": "PRE_SUBMIT_FAILED"},
    }
    assert "secret" not in repr(events)


def test_typed_failure_preserves_reason_and_adds_current_stage(opening):
    _, gate, runner, order, _, events = opening

    def denied(*_):
        raise SubmissionNotSent("QUOTA_DENIED")

    gate.configure = denied
    assert runner.dispatch(order["order_id"]) == "REJECTED"
    assert events[-1]["evidence"] == {
        "reason": "QUOTA_DENIED",
        "submission_sent": False,
        "pre_submit": {"stage": "SETTINGS", "code": "PRE_SUBMIT_FAILED"},
    }


@pytest.mark.parametrize(
    "cause",
    [
        "STRATEGY_OPEN_PRICE_MOVED",
        "STRATEGY_OPEN_EXPIRED",
        "STRATEGY_OPEN_REFERENCE_INVALID",
        "STRATEGY_OPEN_STOP_INVALID",
    ],
)
def test_known_refusal_cause_reaches_rejected_order_event(opening, cause):
    _, gate, runner, order, calls, events = opening

    def refused(*_):
        raise ValueError(cause)

    gate.validate_reference = refused
    assert runner.dispatch(order["order_id"]) == "REJECTED"
    assert "submit" not in calls
    assert [event["status"] for event in events] == ["SUBMITTING", "REJECTED"]
    assert events[-1]["evidence"] == {
        "reason": "VENUE_READINESS_BLOCKED",
        "submission_sent": False,
        "pre_submit": {
            "stage": "REFERENCE_REVALIDATION",
            "code": "PRE_SUBMIT_FAILED",
            "cause": cause,
        },
    }


def test_nested_typed_diagnostic_preserves_validated_stage_code_pair(opening):
    _, gate, runner, order, calls, events = opening

    def busy(*_):
        raise SubmissionNotSent(
            "VENUE_READINESS_BLOCKED",
            stage="ACCOUNT_LOCK",
            code="ACCOUNT_PROTOCOL_BUSY",
        )

    gate.configure = busy
    assert runner.dispatch(order["order_id"]) == "REJECTED"
    assert "submit" not in calls
    assert events[-1]["evidence"] == {
        "reason": "VENUE_READINESS_BLOCKED",
        "submission_sent": False,
        "pre_submit": {"stage": "ACCOUNT_LOCK", "code": "ACCOUNT_PROTOCOL_BUSY"},
    }


@pytest.mark.parametrize("after_submit", [False, True])
def test_transport_or_unlock_failure_stays_unknown_without_not_sent_claim(
    opening, monkeypatch, after_submit
):
    module, gate, runner, order, calls, events = opening

    def fail(_):
        calls.append("submit")
        raise TimeoutError("secret remote response")

    @contextmanager
    def release_failure(*_):
        yield True
        raise RuntimeError("secret lock release response")

    if after_submit:
        monkeypatch.setattr(module, "session_advisory_lock", release_failure)
    else:
        gate.submit = fail
    assert runner.dispatch(order["order_id"]) == "UNKNOWN"
    assert calls.count("submit") == 1
    assert events[-1]["evidence"] == {"reason": "submission response unavailable"}


@pytest.mark.parametrize(
    "kwargs",
    [
        {"stage": "secret"},
        {"code": "ACCOUNT_PROTOCOL_BUSY"},
        {"stage": "SETTINGS", "code": "ACCOUNT_PROTOCOL_BUSY"},
        {"stage": "ACCOUNT_LOCK", "code": "secret"},
    ],
)
def test_diagnostic_constants_reject_untrusted_values(kwargs):
    with pytest.raises(ValueError):
        SubmissionNotSent("VENUE_READINESS_BLOCKED", **kwargs)


def test_legacy_no_submission_evidence_has_no_new_fields():
    assert SubmissionNotSent("QUOTA_DENIED").diagnostic_evidence() == {}
