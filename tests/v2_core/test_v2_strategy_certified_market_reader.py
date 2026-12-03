"""Pure certificate/cache checks; no accounts, databases, Redis or network."""

import copy
import json
from dataclasses import FrozenInstanceError
from decimal import ROUND_DOWN, ROUND_UP, Context, Inexact, localcontext

import pytest

from services.v2_strategy_certified_market_reader import (
    CERTIFICATE_SCHEMA,
    CertifiedMarketReader,
    validate_incremental_cache,
)
from services.v2_strategy_market_reader import ClosedMarketBars
from v2_core.evidence import canonical, digest
from v2_core.symbols import shared_frame_id

CLOSED = 1_800_000_000_000
MINUTE = 60000
TARGET = "BTCUSDT"


def payload(target=TARGET):
    return {
        "environment": "SANDBOX",
        "symbol": target,
        "bars": [
            {
                "t": CLOSED - offset * MINUTE,
                "o": "10",
                "h": "11",
                "l": "9",
                "c": "10.5",
                "v": "8",
                "tbv": "4",
            }
            for offset in range(1, 1441)
        ],
    }


class Fallback:
    def __init__(self, error=None):
        self.calls, self.error = [], error
        self.value = object()

    def read(self, target, **arguments):
        self.calls.append(("read", target, arguments))
        if self.error:
            raise self.error
        return self.value

    def read_latest(self, target, **arguments):
        self.calls.append(("read_latest", target, arguments))
        if self.error:
            raise self.error
        return self.value


class Cache:
    def __init__(self, values):
        self.values, self.calls, self.error = values, [], None

    def hmget(self, key, fields):
        self.calls.append((key, fields))
        if self.error:
            raise self.error
        return self.values


def fixture(*, target=TARGET, times=(CLOSED + 2, CLOSED + 7)):
    contents = payload(target)
    encoded = canonical(contents)
    head = {
        "environment": "SANDBOX",
        "symbol": target,
        "observed_at_ms": CLOSED,
        "status": "CURRENT",
        "frame_id": shared_frame_id("s3-shared-v6", target, CLOSED),
        "cache_digest": digest(encoded),
        "cache_schema": CERTIFICATE_SCHEMA,
    }
    heads, head_calls = [head, copy.deepcopy(head)], []

    def read_head(symbol):
        head_calls.append(symbol)
        result = heads[min(len(head_calls) - 1, len(heads) - 1)]
        if isinstance(result, BaseException):
            raise result
        return result

    cache = Cache([str(CLOSED), digest(encoded), encoded])
    fallback = Fallback()
    clocks = iter(times)
    subject = CertifiedMarketReader(
        fallback, read_head=read_head, cache=cache, clock_ms=lambda: next(clocks)
    )
    return subject, fallback, cache, heads, head_calls, contents


def latest(subject, target=TARGET, **changes):
    return subject.read_latest(
        target,
        **{
            "closed_at_ms": CLOSED,
            "not_before_ms": CLOSED - 1,
            "max_age_ms": 90000,
            **changes,
        },
    )


def resign(cache, heads, value):
    encoded = canonical(value) if type(value) is dict else value
    cache.values = [str(CLOSED), digest(encoded), encoded]
    for head in heads:
        head["cache_digest"] = digest(encoded)


def test_certified_full_window_is_byte_identical_immutable_and_atomic():
    subject, fallback, cache, _heads, calls, contents = fixture()
    result = latest(subject)
    expected = ClosedMarketBars(
        TARGET, "SANDBOX", CLOSED, CLOSED + 7, json.dumps(contents["bars"][::-1])
    )
    assert type(result) is ClosedMarketBars and result == expected
    assert calls == [TARGET, TARGET]
    assert cache.calls == [
        ("v2:incremental:SANDBOX:BTCUSDT", ("version", "digest", "payload"))
    ]
    assert fallback.calls == []
    contents["bars"][0]["c"] = "100"
    result.bars[0]["c"] = "200"
    assert result == expected
    with pytest.raises(FrozenInstanceError):
        result.bars_json = "[]"


@pytest.mark.parametrize("target", ["牛来USDT", "1000PEPEUSDT"])
def test_unicode_and_numeric_symbols_keep_exact_scope(target):
    subject, fallback, cache, _heads, _calls, _contents = fixture(target=target)
    assert latest(subject, target).symbol == target
    assert cache.calls[0][0] == "v2:incremental:SANDBOX:" + target
    assert not fallback.calls


def test_redis_bytes_are_supported_without_text_normalization():
    subject, fallback, cache, *_ = fixture()
    cache.values = [value.encode() for value in cache.values]
    assert type(latest(subject)) is ClosedMarketBars
    assert not fallback.calls


def test_exact_risk_read_never_touches_cache_or_head():
    subject, fallback, cache, _heads, calls, _contents = fixture(times=())
    assert subject.read(TARGET, closed_at_ms=CLOSED) is fallback.value
    assert fallback.calls == [
        ("read", TARGET, {"closed_at_ms": CLOSED, "minutes": 1440})
    ]
    assert not calls and not cache.calls


@pytest.mark.parametrize("minutes", [1, 1439, 1441, True, "1440"])
def test_other_window_delegates_unchanged_without_pg_or_cache(minutes):
    subject, fallback, cache, _heads, calls, _contents = fixture(times=())
    assert latest(subject, minutes=minutes) is fallback.value
    assert len(fallback.calls) == 1 and fallback.calls[0][2]["minutes"] == minutes
    assert not calls and not cache.calls


@pytest.mark.parametrize(
    "field,value",
    [
        ("environment", "LIVE"),
        ("symbol", "ETHUSDT"),
        ("status", "RETRY"),
        ("cache_schema", "future-certificate-v2"),
        ("cache_digest", "z" * 64),
        ("cache_digest", "A" * 64),
        ("cache_digest", None),
        ("observed_at_ms", True),
        ("observed_at_ms", str(CLOSED)),
        ("observed_at_ms", CLOSED + 1),
        ("frame_id", "s3-shared-v6:ETHUSDT:" + str(CLOSED)),
        ("frame_id", "s3-shared-v6:BTCUSDT:" + str(CLOSED - MINUTE)),
    ],
)
def test_invalid_certificate_cannot_authorize_cache(field, value):
    subject, fallback, cache, heads, _calls, _contents = fixture()
    heads[0][field] = value
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1 and not cache.calls


@pytest.mark.parametrize("head", [None, {}, {"status": "CURRENT"}, []])
def test_missing_incomplete_head_degrades_once(head):
    subject, fallback, cache, heads, _calls, _contents = fixture()
    heads[0] = head
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1 and not cache.calls


@pytest.mark.parametrize(
    "changed",
    [
        {"status": "RETRY"},
        {"cache_digest": "f" * 64},
        {"cache_schema": "revoked"},
        {"frame_id": "s3-shared-v5:BTCUSDT:" + str(CLOSED)},
        {"observed_at_ms": CLOSED + MINUTE},
        {"symbol": "ETHUSDT"},
    ],
)
def test_second_fresh_pg_read_detects_update_or_revocation(changed):
    subject, fallback, _cache, heads, calls, _contents = fixture()
    heads[1].update(changed)
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1 and calls == [TARGET, TARGET]


def test_head_port_mutating_its_previous_object_cannot_hide_change():
    subject, fallback, _cache, heads, _calls, _contents = fixture()
    shared = heads[0]
    calls = []

    def mutate(_symbol):
        calls.append(True)
        if len(calls) == 2:
            shared["frame_id"] = "s3-shared-v5:BTCUSDT:" + str(CLOSED)
        return shared

    subject.read_head = mutate
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1 and len(calls) == 2


@pytest.mark.parametrize(
    "index,value",
    [
        (0, str(CLOSED + MINUTE)),
        (0, "0" + str(CLOSED)),
        (0, CLOSED),
        (0, None),
        (1, "0" * 64),
        (1, None),
        (2, None),
        (2, b"\xff"),
        (2, "x" * (4 * 1024 * 1024 + 1)),
    ],
)
def test_cache_missing_corrupt_oversized_or_ahead_of_pg_falls_back(index, value):
    subject, fallback, cache, *_ = fixture()
    cache.values[index] = value
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1


def test_redis_self_signed_mutation_does_not_replace_pg_authority():
    subject, fallback, cache, _heads, _calls, contents = fixture()
    contents["bars"][0]["c"] = "10.6"
    encoded = canonical(contents)
    cache.values = [str(CLOSED), digest(encoded), encoded]
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1


@pytest.mark.parametrize("bad_shape", [[], [None], [None] * 4, {}, "raw"])
def test_hmget_result_shape_fails_closed(bad_shape):
    subject, fallback, cache, *_ = fixture()
    cache.values = bad_shape
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1


@pytest.mark.parametrize("source", ["head", "cache", "second_head"])
def test_transient_read_failures_fall_back_once(source):
    subject, fallback, cache, heads, _calls, _contents = fixture()
    if source == "cache":
        cache.error = TimeoutError("not exposed")
    else:
        heads[1 if source == "second_head" else 0] = TimeoutError("not exposed")
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1


def test_archive_error_propagates_unmodified_and_without_second_retry():
    subject, fallback, _cache, heads, _calls, _contents = fixture()
    heads[0] = None
    error = ValueError("CANDLE_ARCHIVE_CONFLICT")
    fallback.error = error
    with pytest.raises(ValueError) as failure:
        latest(subject)
    assert failure.value is error and len(fallback.calls) == 1


def test_cancellation_is_not_swallowed_into_archive_work():
    subject, fallback, _cache, heads, *_ = fixture()
    heads[0] = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        latest(subject)
    assert not fallback.calls


@pytest.mark.parametrize(
    "change",
    [
        lambda p: p["bars"].pop(),
        lambda p: p["bars"].append(copy.deepcopy(p["bars"][-1])),
        lambda p: p["bars"].reverse(),
        lambda p: p["bars"][1].update(t=p["bars"][0]["t"]),
        lambda p: p["bars"][10].update(t=p["bars"][10]["t"] - MINUTE),
        lambda p: p["bars"][0].update(t=CLOSED),
        lambda p: p["bars"][0].update(extra="1"),
        lambda p: p["bars"][0].pop("tbv"),
        lambda p: p.update(environment="LIVE"),
        lambda p: p.update(symbol="ETHUSDT"),
        lambda p: p.update(extra="invalid"),
    ],
)
def test_even_signed_malformed_history_retains_full_original_validation(change):
    subject, fallback, cache, heads, _calls, contents = fixture()
    change(contents)
    resign(cache, heads, contents)
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1


@pytest.mark.parametrize(
    "field,value",
    [
        ("o", "12"),
        ("c", "8"),
        ("l", "0"),
        ("v", "-1"),
        ("tbv", "9"),
        ("tbv", "-1"),
        ("o", "NaN"),
        ("o", "Infinity"),
        ("o", "1e201"),
        ("o", "1e-201"),
        ("o", "1" * 129),
        ("v", 8),
        ("v", True),
        ("t", True),
    ],
)
def test_even_signed_invalid_numeric_facts_cannot_bypass_validation(field, value):
    subject, fallback, cache, heads, _calls, contents = fixture()
    contents["bars"][0][field] = value
    resign(cache, heads, contents)
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1


@pytest.mark.parametrize("kind", ["duplicate_top", "duplicate_bar", "spacing", "float"])
def test_strict_json_and_canonical_wire_representation(kind):
    subject, fallback, cache, heads, _calls, contents = fixture()
    encoded = canonical(contents)
    if kind == "duplicate_top":
        encoded = encoded[:-1] + ',"symbol":"BTCUSDT"}'
    elif kind == "duplicate_bar":
        encoded = encoded.replace('"c":"10.5"', '"c":"10.5","c":"10.5"', 1)
    elif kind == "spacing":
        encoded = json.dumps(contents, indent=2)
    else:
        encoded = encoded.replace('"v":"8"', '"v":8.0', 1)
    resign(cache, heads, encoded)
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1


@pytest.mark.parametrize(
    "times,changes,hit",
    [
        ((CLOSED + 2, CLOSED + 89999), {}, True),
        ((CLOSED + 2, CLOSED + 90000), {}, False),
        ((CLOSED + 90000, CLOSED + 90000), {}, False),
        ((CLOSED + 7, CLOSED + 2), {}, False),
        ((CLOSED + 2, CLOSED + 7), {"not_before_ms": CLOSED + 1}, False),
        ((CLOSED + 2, CLOSED + 7), {"closed_at_ms": CLOSED - MINUTE}, False),
        ((CLOSED + 2, CLOSED + 7), {"closed_at_ms": CLOSED + MINUTE}, False),
        ((CLOSED + 2, CLOSED + 7), {"max_age_ms": 90001}, False),
        ((CLOSED + 2, CLOSED + 7), {"max_age_ms": 7}, False),
        ((CLOSED + 2, CLOSED + 7), {"max_age_ms": 8}, True),
    ],
)
def test_strict_causal_and_return_time_freshness_boundaries(times, changes, hit):
    subject, fallback, *_ = fixture(times=times)
    result = latest(subject, **changes)
    assert (type(result) is ClosedMarketBars) is hit
    assert len(fallback.calls) == (0 if hit else 1)


@pytest.mark.parametrize("precision,rounding", [(6, ROUND_DOWN), (80, ROUND_UP)])
def test_valid_evidence_is_independent_of_hostile_decimal_context(precision, rounding):
    subject, fallback, *_ = fixture()
    context = Context(prec=precision, rounding=rounding)
    context.traps[Inexact] = True
    with localcontext(context):
        result = latest(subject)
    assert type(result) is ClosedMarketBars and not fallback.calls


def test_each_call_rechecks_pg_and_redis_without_retaining_cached_authority():
    subject, fallback, cache, heads, calls, _contents = fixture(
        times=(CLOSED + 2, CLOSED + 7, CLOSED + 8)
    )
    assert type(latest(subject)) is ClosedMarketBars
    heads[1]["status"] = "RETRY"
    assert latest(subject) is fallback.value
    assert calls == [TARGET] * 3 and len(cache.calls) == 1
    assert len(fallback.calls) == 1


def test_public_parser_validates_facts_without_claiming_archive_authority():
    _subject, _fallback, cache, _heads, _calls, contents = fixture()
    fingerprint, frame = validate_incremental_cache(
        cache.values,
        symbol=TARGET,
        observed_at_ms=CLOSED,
        available_at_ms=CLOSED + 7,
    )
    assert fingerprint == digest(canonical(contents))
    assert frame.bars == contents["bars"][::-1]
    assert not hasattr(frame, "certified") and not hasattr(
        frame, "execution_authorized"
    )


@pytest.mark.parametrize(
    "field,value", [("max_raw_rows", 1000), ("max_payload_bytes", 1024)]
)
def test_fast_path_does_not_relax_stricter_original_archive_bounds(field, value):
    subject, fallback, *_ = fixture()
    setattr(fallback, field, value)
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1


def test_counters_are_detached_and_do_not_count_exact_risk_read_as_cache_fallback():
    subject, fallback, _cache, heads, *_ = fixture(
        times=(CLOSED + 2, CLOSED + 7, CLOSED + 8)
    )
    assert subject.counters == {"certified_hits": 0, "certified_fallbacks": 0}
    assert type(latest(subject)) is ClosedMarketBars
    heads[1]["status"] = "RETRY"
    assert latest(subject) is fallback.value
    assert subject.read(TARGET, closed_at_ms=CLOSED) is fallback.value
    counters = subject.counters
    assert counters == {"certified_hits": 1, "certified_fallbacks": 1}
    counters["certified_hits"] = 999
    assert subject.counters["certified_hits"] == 1


def test_broken_statistics_cannot_change_valid_data_or_fallback_result():
    subject, fallback, _cache, heads, *_ = fixture(
        times=(CLOSED + 2, CLOSED + 7, CLOSED + 8)
    )
    subject._counts = None
    assert type(latest(subject)) is ClosedMarketBars
    heads[1]["status"] = "RETRY"
    assert latest(subject) is fallback.value
    assert len(fallback.calls) == 1
    assert subject.counters == {"certified_hits": 0, "certified_fallbacks": 0}


@pytest.mark.parametrize("source", ["head", "cache", "second_head"])
@pytest.mark.parametrize("error", [TimeoutError, ValueError])
def test_optional_port_outage_disables_cache_only_for_this_reader(source, error):
    subject, fallback, cache, heads, calls, _contents = fixture()
    if source == "cache":
        cache.error = error("connection unavailable")
    else:
        heads[1 if source == "second_head" else 0] = error("connection unavailable")
    assert latest(subject) is fallback.value
    before = (list(calls), list(cache.calls))
    assert latest(subject, target="ETHUSDT") is fallback.value
    assert (calls, cache.calls) == before
    assert [call[1] for call in fallback.calls] == [TARGET, "ETHUSDT"]
    assert subject.counters == {"certified_hits": 0, "certified_fallbacks": 2}
    assert subject.read(TARGET, closed_at_ms=CLOSED) is fallback.value
    assert (calls, cache.calls) == before
    other, *_ = fixture()
    assert type(latest(other)) is ClosedMarketBars


def test_circuit_open_does_not_hide_original_archive_failure():
    subject, fallback, cache, *_ = fixture()
    cache.error = TimeoutError()
    assert latest(subject) is fallback.value
    fallback.error = ValueError("CANDLE_ARCHIVE_CONFLICT")
    with pytest.raises(ValueError, match="CANDLE_ARCHIVE_CONFLICT"):
        latest(subject)
    assert len(fallback.calls) == 2 and len(cache.calls) == 1


@pytest.mark.parametrize("cause", ["missing", "mismatch", "stale"])
def test_per_symbol_certificate_failures_do_not_open_global_job_circuit(cause):
    times = (CLOSED + 2, CLOSED + 3, CLOSED + 7)
    subject, fallback, cache, heads, calls, _contents = fixture(times=times)
    original_head = copy.deepcopy(heads[0])
    original_values = list(cache.values)
    if cause == "missing":
        heads[0] = None
    elif cause == "mismatch":
        cache.values[1] = "0" * 64
    else:
        heads[0]["observed_at_ms"] = CLOSED - 2 * MINUTE
        heads[0]["frame_id"] = shared_frame_id(
            "s3-shared-v6", TARGET, CLOSED - 2 * MINUTE
        )
    assert latest(subject) is fallback.value
    heads[:] = [copy.deepcopy(original_head), copy.deepcopy(original_head)]
    cache.values = original_values
    assert type(latest(subject)) is ClosedMarketBars
    assert len(calls) == 3 and len(fallback.calls) == 1
    assert subject.counters == {"certified_hits": 1, "certified_fallbacks": 1}


def test_diagnostic_counts_saturate_without_growing_or_changing_results():
    subject, fallback, cache, *_ = fixture()
    subject._counts = {"certified_hits": 1000, "certified_fallbacks": 999}
    cache.error = TimeoutError()
    assert latest(subject) is fallback.value
    assert latest(subject) is fallback.value
    assert subject.counters == {"certified_hits": 1000, "certified_fallbacks": 1000}
