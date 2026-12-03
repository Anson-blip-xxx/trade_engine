"""Read-only acceleration for PG-certified, completely archived minute facts.

Redis remains non-authoritative. A trusted publisher must prove that *all* 1440
bars, not just its newly appended minutes, match the immutable archive before
publishing ``archived-candles-v1``. An exact CURRENT PG head, its SHA-256 and a
second fresh PG read certify this one cache observation. A missing certificate,
concurrent head change or any cache failure delegates once to the original
archive reader. No cache hit grants admission, account or order authority.

``read_head(symbol)`` is an owner-supplied bounded, read-only PG port returning
the seven fields in ``_HEAD_FIELDS`` from a fresh statement snapshot. It must
not retain an earlier result, hold an account lock or borrow a repeatable-read
snapshot across calls. ``cache`` needs only bounded read-only HMGET access to
the SANDBOX incremental namespace. Transport deadlines belong to composition.
"""

import json
import re

from services.v2_strategy_market_reader import (
    _bounded_int,
    _closed_market_bars_from_rows,
    _json,
)
from v2_core.evidence import digest
from v2_core.ingress import milliseconds
from v2_core.ingress import symbol as validate_symbol
from v2_core.symbols import shared_frame_id

CERTIFICATE_SCHEMA = "archived-candles-v1"
_MINUTE = 60000
_MINUTES = 1440
_PAYLOAD_LIMIT = 4 * 1024 * 1024
_HEAD_FIELDS = frozenset(
    {
        "environment",
        "symbol",
        "observed_at_ms",
        "status",
        "frame_id",
        "cache_digest",
        "cache_schema",
    }
)
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_FRAME_VERSION = re.compile(r"(s3-shared-v[1-9][0-9]{0,2}):")


class _CachePortUnavailable(Exception):
    """A failed optional I/O port, not a single-symbol validation failure."""


def _optional_read(port, *args):
    try:
        return port(*args)
    except Exception:  # noqa: BLE001 - do not leak transport/server diagnostics
        raise _CachePortUnavailable from None


def _text(value, bound):
    if type(value) not in (str, bytes) or len(value) > bound:
        raise ValueError("CANDLE_CACHE_VALUE_BOUND")
    if type(value) is bytes:
        value = value.decode("utf-8", errors="strict")
    if len(value.encode("utf-8")) > bound:
        raise ValueError("CANDLE_CACHE_VALUE_BOUND")
    return value


def _head(value, target):
    if type(value) is not dict or set(value) != _HEAD_FIELDS:
        raise ValueError("CANDLE_CACHE_CERTIFICATE_MISSING")
    # Copy fixed scalar fields: the port cannot mutate the first observation
    # in place to make a changed/revoked second observation look identical.
    result = dict(value)
    if (
        result["environment"] != "SANDBOX"
        or result["symbol"] != target
        or result["status"] != "CURRENT"
        or result["cache_schema"] != CERTIFICATE_SCHEMA
        or any(type(result[k]) is not str for k in _HEAD_FIELDS - {"observed_at_ms"})
        or _SHA256.fullmatch(result["cache_digest"]) is None
    ):
        raise ValueError("CANDLE_CACHE_CERTIFICATE_INVALID")
    observed = milliseconds(result["observed_at_ms"])
    if observed % _MINUTE or observed < _MINUTES * _MINUTE:
        raise ValueError("CANDLE_CACHE_CERTIFICATE_INVALID")
    frame = result["frame_id"]
    match = _FRAME_VERSION.match(frame) if len(frame) <= 256 else None
    if match is None or shared_frame_id(match[1], target, observed) != frame:
        raise ValueError("CANDLE_CACHE_CERTIFICATE_INVALID")
    return result


def validate_incremental_cache(
    values, *, symbol, observed_at_ms, available_at_ms, max_payload_bytes=_PAYLOAD_LIMIT
):
    """Validate raw cache facts, NOT their archive or PG authority.

    Returns ``(payload_digest, immutable_oldest_first_bars)``. Bootstrap callers
    must still compare every bar against the archive before issuing a PG proof.
    Entry callers must separately compare this digest to a current PG proof.
    """
    validate_symbol(symbol)
    milliseconds(observed_at_ms)
    milliseconds(available_at_ms)
    _bounded_int(max_payload_bytes, 1024, _PAYLOAD_LIMIT)
    if type(values) not in (list, tuple) or len(values) != 3:
        raise ValueError("CANDLE_CACHE_VALUE_INVALID")
    version, fingerprint, encoded = (
        _text(value, bound)
        for value, bound in zip(values, (16, 64, max_payload_bytes), strict=True)
    )
    if version != str(observed_at_ms) or digest(encoded) != fingerprint:
        raise ValueError("CANDLE_CACHE_CERTIFICATE_MISMATCH")
    payload = _json(encoded)
    if (
        type(payload) is not dict
        or set(payload) != {"environment", "symbol", "bars"}
        or type(payload["environment"]) is not str
        or payload["environment"] != "SANDBOX"
        or type(payload["symbol"]) is not str
        or payload["symbol"] != symbol
        or type(payload["bars"]) is not list
        or len(payload["bars"]) != _MINUTES
    ):
        raise ValueError("CANDLE_CACHE_PAYLOAD_INVALID")
    # No sorting/deduplication may hide out-of-order, duplicate or missing
    # minutes. This factory checks all original scope/time/OHLCV constraints.
    result = _closed_market_bars_from_rows(
        symbol=symbol,
        environment="SANDBOX",
        closed_at_ms=observed_at_ms,
        available_at_ms=available_at_ms,
        bars=list(reversed(payload["bars"])),
    )
    # Fields/types are fully checked above: this is the canonical serializer
    # without another generic recursive traversal of already checked facts.
    if (
        json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False)
        != encoded
    ):
        raise ValueError("CANDLE_CACHE_PAYLOAD_NOT_CANONICAL")
    return fingerprint, result


class CertifiedMarketReader:
    """A per-call proof check, not a retained market-data or negative cache."""

    def __init__(self, fallback, *, read_head, cache, clock_ms):
        if (
            not callable(getattr(fallback, "read", None))
            or not callable(getattr(fallback, "read_latest", None))
            or not callable(read_head)
            or not callable(getattr(cache, "hmget", None))
            or not callable(clock_ms)
        ):
            raise TypeError("CANDLE_CERTIFIED_READ_PORT_REQUIRED")
        self.fallback, self.read_head, self.cache, self.clock_ms = (
            fallback,
            read_head,
            cache,
            clock_ms,
        )
        self._counts = {"certified_hits": 0, "certified_fallbacks": 0}
        self._cache_disabled = False

    @property
    def counters(self):
        """Detached, bounded diagnostics; not freshness or execution evidence."""
        result = {"certified_hits": 0, "certified_fallbacks": 0}
        try:
            for key in result:
                value = self._counts[key]
                if type(value) is int and 0 <= value <= 1000:
                    result[key] = value
        except Exception:  # noqa: BLE001 - unavailable diagnostics cannot break a job
            return result
        return result

    def _count(self, key):
        try:
            self._counts[key] = min(1000, self._counts[key] + 1)
        except Exception:  # noqa: BLE001 - diagnostics never change read semantics
            return

    def read(self, symbol, *, closed_at_ms, minutes=1440):
        """Exact risk/history provenance always retains the original CH path."""
        return self.fallback.read(symbol, closed_at_ms=closed_at_ms, minutes=minutes)

    def read_latest(
        self, symbol, *, closed_at_ms, not_before_ms, max_age_ms, minutes=1440
    ):
        arguments = {
            "closed_at_ms": closed_at_ms,
            "not_before_ms": not_before_ms,
            "max_age_ms": max_age_ms,
            "minutes": minutes,
        }
        if self._cache_disabled:
            self._count("certified_fallbacks")
            return self.fallback.read_latest(symbol, **arguments)
        try:
            result = self._cached(symbol, **arguments)
        except _CachePortUnavailable:
            # This reader belongs to one bounded job, not a global circuit.
            # Avoid spending the PG/Redis outage timeout on every signal.
            self._cache_disabled = True
            self._count("certified_fallbacks")
            return self.fallback.read_latest(symbol, **arguments)
        except Exception:  # noqa: BLE001 - cache/PG failure never changes archive semantics
            # This except suite is outside the protected cache attempt. The
            # fallback's own exception propagates, without recursion/retry.
            self._count("certified_fallbacks")
            return self.fallback.read_latest(symbol, **arguments)
        self._count("certified_hits")
        return result

    def _cached(self, target, *, closed_at_ms, not_before_ms, max_age_ms, minutes):
        validate_symbol(target)
        milliseconds(closed_at_ms)
        milliseconds(not_before_ms)
        _bounded_int(max_age_ms, 1, 90000)
        if type(minutes) is not int or minutes != _MINUTES:
            raise ValueError("CANDLE_CACHE_WINDOW_UNSUPPORTED")
        raw_limit = _bounded_int(getattr(self.fallback, "max_raw_rows", 2880), 1, 10000)
        payload_limit = _bounded_int(
            getattr(self.fallback, "max_payload_bytes", _PAYLOAD_LIMIT),
            1024,
            8 * 1024 * 1024,
        )
        if minutes > raw_limit:
            raise ValueError("CANDLE_ARCHIVE_SCOPE")
        started = milliseconds(self.clock_ms())
        if closed_at_ms % _MINUTE or closed_at_ms > started:
            raise ValueError("CANDLE_ARCHIVE_SCOPE")
        head = _head(_optional_read(self.read_head, target), target)
        observed = head["observed_at_ms"]
        if not not_before_ms <= observed <= closed_at_ms:
            raise ValueError("CANDLE_CACHE_WINDOW_MISMATCH")
        if not 0 <= started - observed < max_age_ms:
            raise ValueError("CANDLE_ARCHIVE_STALE")
        values = _optional_read(
            self.cache.hmget,
            "v2:incremental:SANDBOX:" + target,
            ("version", "digest", "payload"),
        )
        fingerprint, result = validate_incremental_cache(
            values,
            symbol=target,
            observed_at_ms=observed,
            available_at_ms=started,
            max_payload_bytes=min(payload_limit, _PAYLOAD_LIMIT),
        )
        if fingerprint != head["cache_digest"]:
            raise ValueError("CANDLE_CACHE_CERTIFICATE_MISMATCH")
        current = _head(_optional_read(self.read_head, target), target)
        available = milliseconds(self.clock_ms())
        if current != head:
            raise ValueError("CANDLE_CACHE_CERTIFICATE_CHANGED")
        if available < started:
            raise ValueError("CANDLE_ARCHIVE_CLOCK_REGRESSION")
        if not 0 <= available - observed < max_age_ms:
            raise ValueError("CANDLE_ARCHIVE_STALE")
        # Immutable bars were validated above. Only observation time advances;
        # the producer still performs its original post-read state/time checks.
        object.__setattr__(result, "available_at_ms", available)
        return result
