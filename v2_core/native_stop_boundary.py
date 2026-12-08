"""Durable sampled evidence that a native stop remains crossed.

This pure timer grants no execution authority. Its caller binds the account,
episode and native parent, verifies that parent remains NEW, and separately
revalidates market, ledger and venue facts before any reduce-only dispatch.
"""

import re

SCHEMA = "native-stop-boundary-v1"
_MAX_INTEGER = 2**53 - 1
_FIELDS = {
    "schema",
    "binding_digest",
    "first_observed_ms",
    "last_observed_ms",
    "samples",
    "status",
}


def _integer(value, *, minimum=0):
    return type(value) is int and minimum <= value <= _MAX_INTEGER


def _binding(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None


def _previous(value):
    if value is None:
        return
    if (
        not isinstance(value, dict)
        or set(value) != _FIELDS
        or value["schema"] != SCHEMA
        or not _binding(value["binding_digest"])
        or not _integer(value["first_observed_ms"])
        or not _integer(value["last_observed_ms"])
        or not _integer(value["samples"], minimum=1)
        or value["status"] not in ("GRACE", "OVERDUE")
    ):
        raise ValueError("NATIVE_STOP_BOUNDARY_STATE_INVALID")
    elapsed = value["last_observed_ms"] - value["first_observed_ms"]
    if (
        elapsed < 0
        or (value["samples"] == 1) != (elapsed == 0)
        or value["samples"] > elapsed + 1
        or (value["status"] == "OVERDUE" and value["samples"] < 2)
    ):
        raise ValueError("NATIVE_STOP_BOUNDARY_STATE_INVALID")


def observe_native_stop_boundary(
    previous,
    *,
    binding_digest,
    observed_at_ms,
    now_ms,
    crossed,
    grace_ms,
    max_gap_ms,
):
    """Advance only fresh, ordered observations of the same crossed parent.

    Repeated quotes never add samples or elapsed time. Grace is measured from
    source observation timestamps, not processing time; even zero grace needs
    two distinct observations. A fresh non-crossed quote clears the timer, and
    a new parent binding or excessive sample gap starts a new grace period.
    Invalid evidence raises a fixed error rather than granting an exit.
    """
    if (
        not _binding(binding_digest)
        or type(crossed) is not bool
        or not _integer(grace_ms)
        or not _integer(max_gap_ms, minimum=1)
    ):
        raise ValueError("NATIVE_STOP_BOUNDARY_ARGUMENT_INVALID")
    if (
        not _integer(observed_at_ms)
        or not _integer(now_ms)
        or not 0 <= now_ms - observed_at_ms < 10000
    ):
        raise ValueError("NATIVE_STOP_BOUNDARY_OBSERVATION_INVALID")
    _previous(previous)
    if previous is not None and observed_at_ms < previous["last_observed_ms"]:
        raise ValueError("NATIVE_STOP_BOUNDARY_OBSERVATION_REGRESSION")
    if not crossed:
        return None
    if (
        previous is None
        or previous["binding_digest"] != binding_digest
        or observed_at_ms - previous["last_observed_ms"] > max_gap_ms
    ):
        first, samples = observed_at_ms, 1
    else:
        first = previous["first_observed_ms"]
        samples = min(
            _MAX_INTEGER,
            previous["samples"] + (observed_at_ms > previous["last_observed_ms"]),
        )
    return {
        "schema": SCHEMA,
        "binding_digest": binding_digest,
        "first_observed_ms": first,
        "last_observed_ms": observed_at_ms,
        "samples": samples,
        "status": "OVERDUE"
        if samples >= 2 and observed_at_ms - first >= grace_ms
        else "GRACE",
    }
