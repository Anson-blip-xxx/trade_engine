"""PG certificates for completely archived, immutable incremental candle windows.

A Redis hash is never its own authority. Bootstrap compares the complete window
with the archive; subsequent publication extends a PG-authenticated prior window
only with the newly confirmed archive rows. Call ``extend`` *after* put_many has
confirmed those rows. These facts confer no account, risk or order authority.

Optional certificate I/O failures are deliberately visible to composition. The
publisher must isolate ``write`` in a savepoint in its existing head transaction;
readers must fall back to the original archive on any unavailable proof.
"""

import json
import re
from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Context, Decimal, localcontext

from v2_core.evidence import canonical, digest
from v2_core.ingress import milliseconds
from v2_core.ingress import symbol as validate_symbol
from v2_core.quant_indicators import decimal
from v2_core.symbols import shared_frame_id

CERTIFICATE_SCHEMA = "archived-candles-v1"
MINUTE = 60_000
WINDOW = 1440
MAX_PAYLOAD_BYTES = 4 * 1024 * 1024
_BAR_FIELDS = frozenset({"t", "o", "h", "l", "c", "v", "tbv"})
_HEAD_FIELDS = (
    "environment",
    "symbol",
    "observed_at_ms",
    "frame_id",
    "cache_digest",
    "cache_schema",
    "status",
)
_FRAME_VERSION = re.compile(r"(s3-shared-v[1-9][0-9]{0,2}):")
_SEAL = object()


def _scope(environment, symbol, observed, frame_id=None):
    if environment not in ("SANDBOX", "LIVE") or type(environment) is not str:
        raise ValueError("CANDLE_CERTIFICATE_ENVIRONMENT")
    validate_symbol(symbol)
    milliseconds(observed)
    if observed < WINDOW * MINUTE or observed % MINUTE:
        raise ValueError("CANDLE_CERTIFICATE_BOUNDARY")
    if frame_id is not None:
        match = (
            _FRAME_VERSION.match(frame_id)
            if type(frame_id) is str and len(frame_id) <= 256
            else None
        )
        if match is None or shared_frame_id(match[1], symbol, observed) != frame_id:
            raise ValueError("CANDLE_CERTIFICATE_FRAME")


def _version(value):
    if type(value) is int:
        result = value
    elif type(value) is str and value.isascii() and value.isdecimal():
        if len(value) > 16:
            raise ValueError("CANDLE_CERTIFICATE_VERSION")
        result = int(value)
        if str(result) != value:
            raise ValueError("CANDLE_CERTIFICATE_VERSION")
    else:
        raise ValueError("CANDLE_CERTIFICATE_VERSION")
    milliseconds(result)
    return result


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("CANDLE_CERTIFICATE_DUPLICATE_FIELD")
        result[key] = value
    return result


def _encoded(value):
    if type(value) is not str or len(value.encode("utf-8")) > MAX_PAYLOAD_BYTES:
        raise ValueError("CANDLE_CERTIFICATE_PAYLOAD_BOUND")
    return value


def _parse(payload, environment, symbol, *, authenticated=False):
    encoded = _encoded(payload)
    try:
        value = json.loads(encoded, object_pairs_hook=_unique_object)
    except (TypeError, ValueError, RecursionError):
        raise ValueError("CANDLE_CERTIFICATE_PAYLOAD") from None
    if (
        type(value) is not dict
        or set(value) != {"environment", "symbol", "bars"}
        or value["environment"] != environment
        or value["symbol"] != symbol
        or type(value["bars"]) is not list
        or len(value["bars"]) != WINDOW
    ):
        raise ValueError("CANDLE_CERTIFICATE_PAYLOAD")
    # Trusted PG SHA-256 authenticates the original canonical bytes and full
    # validation. Bootstrap never takes this shortcut; unknown Redis bytes
    # cannot turn their own hash into a certificate.
    if not authenticated and canonical(value) != encoded:
        raise ValueError("CANDLE_CERTIFICATE_NONCANONICAL")
    return value["bars"]


def _validate_rows(rows, observed, count):
    """Exact newest-first closed minutes; no sorting or decimal normalization."""
    if type(rows) is not list or len(rows) != count or not 0 <= count <= WINDOW:
        raise ValueError("CANDLE_CERTIFICATE_HISTORY_INCOMPLETE")
    parsed = {}

    def number(value):
        if value not in parsed:
            result = decimal(value)
            if len(parsed) < 4096:
                parsed[value] = result
            return result
        return parsed[value]

    with localcontext(Context(prec=60, rounding=ROUND_HALF_EVEN)):
        for index, row in enumerate(rows):
            if (
                type(row) is not dict
                or set(row) != _BAR_FIELDS
                or type(row["t"]) is not int
                or row["t"] != observed - (index + 1) * MINUTE
                or not 0 <= row["t"] <= 2**53 - 1
                or any(type(row[key]) is not str for key in _BAR_FIELDS - {"t"})
            ):
                raise ValueError("CANDLE_CERTIFICATE_BAR")
            try:
                opened, high, low, close, volume, taker = (
                    number(row[k]) for k in ("o", "h", "l", "c", "v", "tbv")
                )
                if not (
                    Decimal("1e-18") <= low <= opened <= high
                    and low <= close <= high
                    and 0 <= taker <= volume
                ):
                    raise ValueError
            except (ArithmeticError, ValueError):
                raise ValueError("CANDLE_CERTIFICATE_BAR") from None


@dataclass(frozen=True, init=False)
class ArchivedCandleProof:
    """Detached proof created only by the bootstrap/verified-extension ports.

    The private construction seal prevents accidental bare-digest signing. It
    is not protection against arbitrary malicious Python with process access;
    the trusted PG write role and publisher code are the authority boundary.
    """

    environment: str
    symbol: str
    observed_at_ms: int
    frame_id: str
    cache_digest: str
    cache_schema: str
    payload: str
    _seal: object

    @property
    def bars(self):
        return json.loads(self.payload)["bars"]


def _proof(environment, symbol, observed, frame_id, payload):
    _scope(environment, symbol, observed, frame_id)
    value = object.__new__(ArchivedCandleProof)
    for name, item in (
        ("environment", environment),
        ("symbol", symbol),
        ("observed_at_ms", observed),
        ("frame_id", frame_id),
        ("cache_digest", digest(payload)),
        ("cache_schema", CERTIFICATE_SCHEMA),
        ("payload", payload),
        ("_seal", _SEAL),
    ):
        object.__setattr__(value, name, item)
    return value


def _require_proof(value):
    if (
        type(value) is not ArchivedCandleProof
        or getattr(value, "_seal", None) is not _SEAL
    ):
        raise ValueError("CANDLE_ARCHIVE_PROOF_REQUIRED")
    return value


def bootstrap_from_archive(
    symbol, *, payload, version, frame_id, archived_bars, environment="SANDBOX"
):
    """Offline-only factory: actual strict CH rows must be passed oldest first.

    This pure port checks equality, not network provenance. The owning bootstrap
    script must use the original exact archive reader and double-read unchanged
    current PG head/cache tuples. ``write`` rechecks the head under its row lock.
    Never call this factory with rows obtained from Redis itself.
    """
    observed = _version(version)
    _scope(environment, symbol, observed, frame_id)
    bars = _parse(payload, environment, symbol)
    _validate_rows(bars, observed, WINDOW)
    if type(archived_bars) is not list or len(archived_bars) != WINDOW:
        raise ValueError("CANDLE_CERTIFICATE_HISTORY_INCOMPLETE")
    archive = list(reversed(archived_bars))
    _validate_rows(archive, observed, WINDOW)
    if (
        canonical({"environment": environment, "symbol": symbol, "bars": archive})
        != payload
    ):
        raise ValueError("CANDLE_ARCHIVE_CACHE_MISMATCH")
    return _proof(environment, symbol, observed, frame_id, payload)


def extend(prior, *, confirmed_new, payload, observed_at_ms, frame_id):
    """Extend an authenticated window AFTER archive confirmation of new rows."""
    _require_proof(prior)
    _scope(prior.environment, prior.symbol, observed_at_ms, frame_id)
    delta = observed_at_ms - prior.observed_at_ms
    if delta < 0 or delta % MINUTE:
        raise ValueError("CANDLE_CERTIFICATE_REGRESSION")
    count = min(WINDOW, delta // MINUTE)
    _validate_rows(confirmed_new, observed_at_ms, count)
    combined = (confirmed_new + prior.bars)[:WINDOW]
    # New rows passed exact field/type/Decimal checks; retained rows are already
    # authenticated. Keep canonical byte encoding without another recursive
    # traversal of 1440 known facts.
    expected = json.dumps(
        {
            "environment": prior.environment,
            "symbol": prior.symbol,
            "bars": combined,
        },
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    if _encoded(payload) != expected:
        raise ValueError("CANDLE_CERTIFICATE_CHAIN_MISMATCH")
    # For delta >= one full window, every retained bar was independently
    # validated above. For smaller deltas, the contiguous prior is inherited.
    return _proof(prior.environment, prior.symbol, observed_at_ms, frame_id, payload)


class MarketCandleCertificates:
    def __init__(self, connect, environment="SANDBOX"):
        if not callable(connect) or environment not in ("SANDBOX", "LIVE"):
            raise ValueError("CANDLE_CERTIFICATE_PORT")
        self._connect, self.environment = connect, environment

    @staticmethod
    def _read_limits(conn):
        conn.execute("SET LOCAL statement_timeout='200ms'")
        conn.execute("SET LOCAL lock_timeout='100ms'")
        conn.execute("SET TRANSACTION READ ONLY")

    def read_head(self, symbol):
        validate_symbol(symbol)
        with self._connect() as conn:
            self._read_limits(conn)
            row = conn.execute(
                """SELECT c.environment,c.symbol,c.observed_at_ms,c.frame_id,
                          c.cache_digest,c.cache_schema,h.status
                   FROM v2_market_candle_certificates c
                   JOIN v2_market_symbol_heads h
                     ON h.environment=c.environment AND h.symbol=c.symbol
                    AND h.observed_at_ms=c.observed_at_ms AND h.frame_id=c.frame_id
                   WHERE c.environment=%s AND c.symbol=%s AND h.status='CURRENT'""",
                (self.environment, symbol),
            ).fetchone()
        return dict(zip(_HEAD_FIELDS, row, strict=True)) if row else None

    def verify_prior(self, symbol, *, version, payload):
        """Read prior archive proof even when its head is currently RETRY.

        The exact payload hash authenticates its previous complete validation;
        this path deliberately does not repeat 1440 Decimal validations.
        """
        validate_symbol(symbol)
        try:
            observed = _version(version)
            _scope(self.environment, symbol, observed)
            fingerprint = digest(_encoded(payload))
        except (TypeError, ValueError, UnicodeError):
            return None
        with self._connect() as conn:
            self._read_limits(conn)
            row = conn.execute(
                """SELECT frame_id,cache_digest,cache_schema
                   FROM v2_market_candle_certificates
                   WHERE environment=%s AND symbol=%s AND observed_at_ms=%s""",
                (self.environment, symbol, observed),
            ).fetchone()
        if not row or row[1] != fingerprint or row[2] != CERTIFICATE_SCHEMA:
            return None
        try:
            _scope(self.environment, symbol, observed, row[0])
            _parse(payload, self.environment, symbol, authenticated=True)
        except (TypeError, ValueError, UnicodeError, RecursionError):
            return None
        return _proof(self.environment, symbol, observed, row[0], payload)

    extend = staticmethod(extend)

    def write(self, conn, proof):
        """Caller transaction/savepoint; no commit, network/cache read or head write."""
        _require_proof(proof)
        if proof.environment != self.environment:
            raise ValueError("CANDLE_CERTIFICATE_ENVIRONMENT")
        head = conn.execute(
            """SELECT observed_at_ms,frame_id,status FROM v2_market_symbol_heads
               WHERE environment=%s AND symbol=%s FOR UPDATE""",
            (proof.environment, proof.symbol),
        ).fetchone()
        if head != (proof.observed_at_ms, proof.frame_id, "CURRENT"):
            return False
        row = conn.execute(
            """INSERT INTO v2_market_candle_certificates
                 (environment,symbol,observed_at_ms,frame_id,cache_digest,cache_schema)
               VALUES (%s,%s,%s,%s,%s,%s)
               ON CONFLICT (environment,symbol) DO UPDATE SET
                 observed_at_ms=EXCLUDED.observed_at_ms,frame_id=EXCLUDED.frame_id,
                 cache_digest=EXCLUDED.cache_digest,cache_schema=EXCLUDED.cache_schema
               WHERE v2_market_candle_certificates.observed_at_ms < EXCLUDED.observed_at_ms
               RETURNING observed_at_ms,frame_id,cache_digest,cache_schema""",
            (
                proof.environment,
                proof.symbol,
                proof.observed_at_ms,
                proof.frame_id,
                proof.cache_digest,
                proof.cache_schema,
            ),
        ).fetchone()
        if row is None:
            row = conn.execute(
                """SELECT observed_at_ms,frame_id,cache_digest,cache_schema
                   FROM v2_market_candle_certificates WHERE environment=%s AND symbol=%s""",
                (proof.environment, proof.symbol),
            ).fetchone()
        return row == (
            proof.observed_at_ms,
            proof.frame_id,
            proof.cache_digest,
            proof.cache_schema,
        )


CandleCertificates = MarketCandleCertificates
