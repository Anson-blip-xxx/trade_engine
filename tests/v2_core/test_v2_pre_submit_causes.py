"""Pure pre-submit refusal diagnostics; no sockets, database or venue calls."""

import json
from types import SimpleNamespace

import pytest

from v2_core.account_risk import AccountRiskDenied
from v2_core.errors import PRE_SUBMIT_CAUSES, SubmissionNotSent, pre_submit_cause
from v2_core.venue_readiness import GuardedOpeningSubmit


def forbidden(*_args, **_kwargs):
    pytest.fail("diagnostic refusal must precede database and order transport")


def rejected(error, *, stage):
    def fail(*_args, **_kwargs):
        raise error

    scope = object()
    gate = GuardedOpeningSubmit(
        forbidden,
        readiness=SimpleNamespace(scope=scope, inspect=forbidden),
        reference=lambda _: {},
        plan=lambda _: {"leverage": 2, "margin_type": "ISOLATED"},
        submit=forbidden,
        enabled=True,
    )
    setattr(
        gate,
        {
            "PLAN_REVALIDATION": "plan",
            "SETTINGS": "configure",
            "REFERENCE_REVALIDATION": "validate_reference",
        }[stage],
        fail,
    )
    with pytest.raises(SubmissionNotSent) as caught:
        gate._submit_opening_owned({"symbol": "BTCUSDT"}, scope)
    return caught.value


@pytest.mark.parametrize("cause", sorted(PRE_SUBMIT_CAUSES))
@pytest.mark.parametrize("stage", ["PLAN_REVALIDATION", "REFERENCE_REVALIDATION"])
def test_exact_local_refusal_is_preserved_without_changing_rejection(cause, stage):
    exc = rejected(ValueError(cause), stage=stage)
    assert exc.reason == "VENUE_READINESS_BLOCKED"
    assert str(exc) == "VENUE_READINESS_BLOCKED"
    assert exc.diagnostic_evidence() == {
        "pre_submit": {"stage": stage, "code": "PRE_SUBMIT_FAILED", "cause": cause}
    }
    assert exc.__cause__ is None and exc.__suppress_context__ is True


def test_account_risk_refusal_uses_only_code_not_private_evidence():
    error = AccountRiskDenied("STRATEGY_ENTRY_EXPIRED", {"api_key": "private-key"})
    exc = rejected(error, stage="PLAN_REVALIDATION")
    assert exc.cause == "STRATEGY_ENTRY_EXPIRED"
    assert "private-key" not in json.dumps(exc.diagnostic_evidence())


class UnrenderableValueError(ValueError):
    def __str__(self):
        raise AssertionError("unknown exception text must never be rendered")


class StringSubclass(str):
    pass


@pytest.mark.parametrize(
    "error",
    [
        ValueError("https://private.example/api?signature=private-key"),
        ValueError("STRATEGY_OPEN_PRICE_MOVED private-key"),
        ValueError("STRATEGY_OPEN_PRICE_MOVED\nhttps://private.example"),
        ValueError("UNRECOGNIZED_PRIVATE_DIAGNOSTIC"),
        ValueError("STRATEGY_OPEN_PRICE_MOVED", "private-key"),
        ValueError({"cause": "STRATEGY_OPEN_PRICE_MOVED", "api_key": "private-key"}),
        ValueError(StringSubclass("STRATEGY_OPEN_PRICE_MOVED")),
        ValueError(),
        RuntimeError("STRATEGY_OPEN_PRICE_MOVED"),
        UnrenderableValueError("private-key"),
    ],
)
def test_unknown_or_decorated_failure_keeps_only_generic_stage(error):
    exc = rejected(error, stage="REFERENCE_REVALIDATION")
    assert exc.cause is None
    assert exc.diagnostic_evidence() == {
        "pre_submit": {"stage": "REFERENCE_REVALIDATION", "code": "PRE_SUBMIT_FAILED"}
    }


def test_nested_typed_refusal_preserves_validated_cause():
    original = SubmissionNotSent(
        "VENUE_READINESS_BLOCKED",
        stage="REFERENCE_REVALIDATION",
        cause="STRATEGY_OPEN_PRICE_MOVED",
    )
    exc = rejected(original, stage="SETTINGS")
    assert exc.diagnostic_evidence() == original.diagnostic_evidence()


def test_existing_typed_refusal_without_cause_keeps_legacy_shape():
    exc = rejected(SubmissionNotSent("QUOTA_DENIED"), stage="SETTINGS")
    assert exc.reason == "QUOTA_DENIED"
    assert exc.diagnostic_evidence() == {
        "pre_submit": {"stage": "SETTINGS", "code": "PRE_SUBMIT_FAILED"}
    }
    assert SubmissionNotSent("VENUE_READINESS_BLOCKED").diagnostic_evidence() == {}


@pytest.mark.parametrize(
    "cause",
    [
        "private-key",
        "https://private.example",
        "STRATEGY_OPEN_EXPIRED private-key",
        True,
        [],
        {},
        StringSubclass("STRATEGY_OPEN_EXPIRED"),
    ],
)
def test_constructor_rejects_unrecognized_cause(cause):
    with pytest.raises(ValueError, match="^unsupported pre-submit cause$"):
        SubmissionNotSent("VENUE_READINESS_BLOCKED", stage="SETTINGS", cause=cause)


def test_cause_requires_stage_and_does_not_stringify_objects():
    with pytest.raises(ValueError, match="^unsupported pre-submit cause$"):
        SubmissionNotSent("VENUE_READINESS_BLOCKED", cause="STRATEGY_OPEN_EXPIRED")
    assert pre_submit_cause(object()) is None
