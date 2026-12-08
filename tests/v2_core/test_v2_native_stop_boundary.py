"""Pure native-stop timing: no clock, database or exchange access."""

import json
from copy import deepcopy

import pytest

from v2_core.native_stop_boundary import SCHEMA, observe_native_stop_boundary

BINDING = "a" * 64


def observe(previous=None, *, at=100000, **changes):
    return observe_native_stop_boundary(
        previous,
        **{
            "binding_digest": BINDING,
            "observed_at_ms": at,
            "now_ms": at,
            "crossed": True,
            "grace_ms": 30000,
            "max_gap_ms": 60000,
            **changes,
        },
    )


def test_first_crossing_starts_grace_and_exact_deadline_needs_a_second_quote():
    first = observe()
    assert first == {
        "schema": SCHEMA,
        "binding_digest": BINDING,
        "first_observed_ms": 100000,
        "last_observed_ms": 100000,
        "samples": 1,
        "status": "GRACE",
    }
    assert observe(first, at=129999)["status"] == "GRACE"
    overdue = observe(first, at=130000)
    assert overdue["status"] == "OVERDUE"
    assert overdue["samples"] == 2
    assert overdue["first_observed_ms"] == 100000


def test_zero_grace_still_requires_two_distinct_quotes():
    first = observe(grace_ms=0)
    assert first["status"] == "GRACE"
    assert observe(first, grace_ms=0, now_ms=109999) == first
    assert observe(first, at=100001, grace_ms=0)["status"] == "OVERDUE"


def test_repeated_quote_never_ages_into_overdue_from_processing_time():
    first = observe(grace_ms=1000)
    assert observe(first, now_ms=109999, grace_ms=1000) == first
    second = observe(first, at=100500, grace_ms=1000)
    assert observe(second, at=100500, now_ms=109999, grace_ms=1000) == second
    assert second["samples"] == 2
    assert second["status"] == "GRACE"


def test_restart_roundtrip_preserves_timer_without_mutating_prior():
    first = json.loads(json.dumps(observe()))
    original = deepcopy(first)
    second = observe(first, at=115000)
    third = observe(json.loads(json.dumps(second)), at=130000)
    assert first == original
    assert third["first_observed_ms"] == 100000
    assert third["samples"] == 3
    assert third["status"] == "OVERDUE"
    assert observe(third, at=130000) == third
    assert observe(third, at=130000) is not third


def test_receded_price_clears_and_next_crossing_starts_a_new_epoch():
    overdue = observe(observe(), at=130000)
    cleared = observe(overdue, at=130001, crossed=False)
    assert cleared is None
    renewed = observe(cleared, at=130002)
    assert renewed["first_observed_ms"] == 130002
    assert renewed["samples"] == 1
    assert renewed["status"] == "GRACE"
    assert observe(crossed=False) is None


def test_parent_replacement_cannot_inherit_an_overdue_timer():
    overdue = observe(observe(), at=130000)
    replacement = observe(overdue, at=130001, binding_digest="b" * 64)
    assert replacement["binding_digest"] == "b" * 64
    assert replacement["first_observed_ms"] == 130001
    assert replacement["samples"] == 1
    assert replacement["status"] == "GRACE"


def test_gap_limit_is_inclusive_but_larger_gap_restarts_grace():
    first = observe()
    assert observe(first, at=160000)["status"] == "OVERDUE"
    reset = observe(first, at=160001)
    assert reset["first_observed_ms"] == 160001
    assert reset["samples"] == 1
    assert reset["status"] == "GRACE"


def test_grace_can_span_multiple_bounded_sampling_gaps():
    value = observe(grace_ms=90000, max_gap_ms=30000)
    for at in (130000, 160000):
        value = observe(value, at=at, grace_ms=90000, max_gap_ms=30000)
        assert value["status"] == "GRACE"
    value = observe(value, at=190000, grace_ms=90000, max_gap_ms=30000)
    assert value["status"] == "OVERDUE"
    assert value["samples"] == 4


def test_current_policy_recomputes_status_without_inventing_elapsed_time():
    overdue = observe(observe(), at=130000)
    updated = observe(overdue, at=130000, grace_ms=60000)
    assert updated == {**overdue, "status": "GRACE"}
    assert observe(updated, at=130000, grace_ms=30000) == overdue


@pytest.mark.parametrize("crossed", [True, False])
@pytest.mark.parametrize(
    "changes",
    [
        {"observed_at_ms": True},
        {"observed_at_ms": "100000"},
        {"observed_at_ms": 100000.0},
        {"observed_at_ms": -1},
        {"observed_at_ms": 2**53},
        {"now_ms": True},
        {"now_ms": "100000"},
        {"now_ms": 100000.0},
        {"now_ms": -1},
        {"now_ms": 2**53},
        {"now_ms": 99999},
        {"now_ms": 110000},
    ],
)
def test_invalid_future_or_stale_observation_fails_closed(crossed, changes):
    with pytest.raises(ValueError, match="NATIVE_STOP_BOUNDARY_OBSERVATION_INVALID"):
        observe(crossed=crossed, **changes)


def test_freshness_accepts_exactly_9999_milliseconds():
    assert observe(now_ms=109999)["status"] == "GRACE"


@pytest.mark.parametrize("crossed", [True, False])
@pytest.mark.parametrize("binding", [BINDING, "b" * 64])
def test_out_of_order_observation_never_clears_or_resets_prior(crossed, binding):
    previous = observe()
    with pytest.raises(ValueError, match="OBSERVATION_REGRESSION"):
        observe(previous, at=99999, crossed=crossed, binding_digest=binding)


@pytest.mark.parametrize(
    "changes",
    [
        {"binding_digest": ""},
        {"binding_digest": "a" * 63},
        {"binding_digest": "A" * 64},
        {"binding_digest": "g" * 64},
        {"binding_digest": None},
        {"crossed": 1},
        {"crossed": "true"},
        {"grace_ms": True},
        {"grace_ms": -1},
        {"grace_ms": 1.0},
        {"grace_ms": 2**53},
        {"max_gap_ms": True},
        {"max_gap_ms": 0},
        {"max_gap_ms": -1},
        {"max_gap_ms": 1.0},
        {"max_gap_ms": 2**53},
    ],
)
def test_invalid_arguments_fail_closed(changes):
    with pytest.raises(ValueError, match="NATIVE_STOP_BOUNDARY_ARGUMENT_INVALID"):
        observe(**changes)


@pytest.mark.parametrize("crossed", [True, False])
@pytest.mark.parametrize(
    "previous",
    [False, 0, "", [], {}, {"schema": SCHEMA}],
)
def test_invalid_prior_is_not_treated_as_no_timer(previous, crossed):
    with pytest.raises(ValueError, match="NATIVE_STOP_BOUNDARY_STATE_INVALID"):
        observe(previous, crossed=crossed)


@pytest.mark.parametrize(
    "changes",
    [
        {"schema": "unknown"},
        {"binding_digest": "bad"},
        {"first_observed_ms": True},
        {"first_observed_ms": -1},
        {"first_observed_ms": 100001},
        {"last_observed_ms": "100000"},
        {"last_observed_ms": 2**53},
        {"last_observed_ms": 99999},
        {"last_observed_ms": 100001},
        {"samples": True},
        {"samples": 0},
        {"samples": 2},
        {"samples": 2**53},
        {"status": "unknown"},
        {"status": []},
        {"status": {}},
        {"status": "OVERDUE"},
        {"extra": None},
    ],
)
def test_malformed_prior_fields_never_authorize_a_fallback(changes):
    with pytest.raises(ValueError, match="NATIVE_STOP_BOUNDARY_STATE_INVALID"):
        observe({**observe(), **changes})


def test_samples_cannot_exceed_distinct_millisecond_timestamps():
    previous = {**observe(), "last_observed_ms": 100001, "samples": 3}
    with pytest.raises(ValueError, match="NATIVE_STOP_BOUNDARY_STATE_INVALID"):
        observe(previous, at=100002)


def test_malformed_old_parent_still_fails_closed_after_replacement():
    previous = {**observe(), "samples": 0}
    with pytest.raises(ValueError, match="NATIVE_STOP_BOUNDARY_STATE_INVALID"):
        observe(previous, binding_digest="b" * 64)


def test_timestamp_and_sample_arithmetic_stays_within_json_integer_bounds():
    maximum = 2**53 - 1
    previous = {
        "schema": SCHEMA,
        "binding_digest": BINDING,
        "first_observed_ms": 0,
        "last_observed_ms": maximum - 1,
        "samples": maximum,
        "status": "OVERDUE",
    }
    answer = observe(previous, at=maximum)
    assert answer["samples"] == maximum
    assert answer["status"] == "OVERDUE"
