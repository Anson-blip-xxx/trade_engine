"""Explicit evidence that a submission has not reached the write transport."""


class SubmissionNotSent(ValueError):
    def __init__(self, reason, *, stage=None, code=None):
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
        self.code = (
            code
            if code is not None
            else ("PRE_SUBMIT_FAILED" if stage is not None else None)
        )

    def diagnostic_evidence(self):
        """Only constructor-validated constants; never exception text or locals."""
        return (
            {"pre_submit": {"stage": self.stage, "code": self.code}}
            if self.stage is not None
            else {}
        )
