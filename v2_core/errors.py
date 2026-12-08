"""Explicit evidence that a submission has not reached the write transport."""

PRE_SUBMIT_CAUSES = frozenset(
    {
        "STRATEGY_OPEN_EXPIRED",
        "STRATEGY_OPEN_PRICE_MOVED",
        "STRATEGY_OPEN_REFERENCE_INVALID",
        "STRATEGY_OPEN_STOP_INVALID",
        "STRATEGY_OPEN_ORDER_MISSING",
        "STRATEGY_OPEN_ORDER_MISMATCH",
        "STRATEGY_OPEN_CAPITAL_REQUIRED",
        "STRATEGY_OPEN_CAPITAL_GUARDS_REQUIRED",
        "STRATEGY_ENTRY_EXPIRED",
        "STRATEGY_ENTRY_DISABLED",
        "STRATEGY_DEPLOYMENT_MISSING",
        "STRATEGY_DEPLOYMENT_MISMATCH",
    }
)


def pre_submit_cause(exc):
    """Recognize exact local refusal constants without rendering exceptions."""
    if isinstance(exc, ValueError):
        args = BaseException.args.__get__(exc)
        if len(args) == 1 and type(args[0]) is str and args[0] in PRE_SUBMIT_CAUSES:
            return args[0]
    return None


class SubmissionNotSent(ValueError):
    def __init__(self, reason, *, stage=None, code=None, cause=None):
        if reason not in {
            "VENUE_PREFLIGHT_UNAVAILABLE",
            "VENUE_MODE_UNSUPPORTED",
            "ENDPOINT_OR_WRITE_DISABLED",
            "QUOTA_DENIED",
            "EXCHANGE_CREATED_ORDER_QUERY_ONLY",
            "VENUE_READINESS_BLOCKED",
            "EXECUTION_FENCED",
            "EXECUTION_GUARD_PERMISSION_DENIED",
            "DIRECTIONAL_SUBMISSION_PRICE_INVALID",
            "DIRECTIONAL_SUBMISSION_STOP_INVALID",
            "DIRECTIONAL_SUBMISSION_PRICE_MOVED",
            "REENTRY_SUBMISSION_BLOCKED",
            "REDUCE_ONLY_REVALIDATION_FAILED",
        }:
            raise ValueError("unsupported no-submission evidence")
        if stage is not None and stage not in {
            "ACCOUNT_LOCK",
            "PLAN_REVALIDATION",
            "SETTINGS",
            "REFERENCE",
            "REFERENCE_REVALIDATION",
            "READINESS_INSPECT",
            "PROOF_COMMIT",
            "FINAL_DEADLINE",
        }:
            raise ValueError("unsupported pre-submit stage")
        if (
            code not in {None, "PRE_SUBMIT_FAILED", "ACCOUNT_PROTOCOL_BUSY"}
            or (code is not None and stage is None)
            or (code == "ACCOUNT_PROTOCOL_BUSY" and stage != "ACCOUNT_LOCK")
        ):
            raise ValueError("unsupported pre-submit code")
        if cause is not None and (
            type(cause) is not str or cause not in PRE_SUBMIT_CAUSES or stage is None
        ):
            raise ValueError("unsupported pre-submit cause")
        super().__init__(
            reason
            + (
                ": one-way account mode required"
                if reason == "VENUE_MODE_UNSUPPORTED"
                else ""
            )
        )
        self.reason = reason
        self.stage = stage
        self.cause = cause
        self.code = (
            code
            if code is not None
            else ("PRE_SUBMIT_FAILED" if stage is not None else None)
        )

    def diagnostic_evidence(self):
        """Only constructor-validated constants; never exception text or locals."""
        return (
            {
                "pre_submit": {
                    "stage": self.stage,
                    "code": self.code,
                    **({"cause": self.cause} if self.cause is not None else {}),
                }
            }
            if self.stage is not None
            else {}
        )
