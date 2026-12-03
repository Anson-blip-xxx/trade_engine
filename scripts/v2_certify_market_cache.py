"""Bounded SANDBOX archive certification; dry-run unless explicitly requested.

This maintenance tool has no account, exchange, order or cache-write ports.
Existing Redis facts only become certified after the original strict archive
reader verifies every minute, followed by fresh head/cache reads and a PG CAS.
The 3-second round budget is soft: an already-running archive query retains its
original 5-second server bound. The operator must supervise the whole process
with a hard timeout. A late result never authorizes a certificate write.

The returned keyset cursor is a traversal hint, never trading business state.
Explicit --resume-progress persists only this auxiliary cursor with a PG CAS.
Wrap to an empty cursor for a later pass; failed/racing symbols are never fixed
in place. No service, schema, trading state or policy is changed by this tool.
"""

import argparse
import json
import re
import sys
import time
from collections import Counter
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from services.v2_strategy_certified_market_reader import validate_incremental_cache
from services.v2_strategy_market_reader import ClosedMarketBars, ClosedMarketReader
from v2_core.database import connection_factory
from v2_core.ingress import milliseconds
from v2_core.ingress import symbol as validate_symbol
from v2_core.symbols import shared_frame_id

_HEAD_FIELDS = ("environment", "symbol", "observed_at_ms", "status", "frame_id")
_CACHE_FIELDS = ("version", "digest", "payload")
_FRAME_VERSION = re.compile(r"(s3-shared-v[1-9][0-9]{0,2}):")
_DSN = "host=/var/run/postgresql port=55432 dbname=trade_v2_testnet user=ubuntu"


class _BudgetExpired(Exception):
    pass


def _bounded_integer(value, low, high):
    if type(value) is not int or not low <= value <= high:
        raise ValueError("CERTIFY_LIMIT_INVALID")
    return value


def _symbols(values, limit):
    if type(values) not in (tuple, list) or not 0 <= len(values) <= limit:
        raise ValueError("CERTIFY_SYMBOL_LIMIT_INVALID")
    result = tuple(values)
    for target in result:
        validate_symbol(target)
    if len(set(result)) != len(result):
        raise ValueError("CERTIFY_DUPLICATE_SYMBOL")
    return result


def _head(value, target):
    if type(value) is not dict or set(value) != set(_HEAD_FIELDS):
        raise ValueError("CERTIFY_HEAD_MISSING")
    result = dict(value)
    if (
        result["environment"] != "SANDBOX"
        or result["symbol"] != target
        or result["status"] != "CURRENT"
        or any(type(result[k]) is not str for k in _HEAD_FIELDS if k != "observed_at_ms")
    ):
        raise ValueError("CERTIFY_HEAD_INVALID")
    observed = milliseconds(result["observed_at_ms"])
    frame = result["frame_id"]
    match = _FRAME_VERSION.match(frame) if len(frame) <= 256 else None
    if (
        observed < 1440 * 60000
        or observed % 60000
        or match is None
        or frame != shared_frame_id(match[1], target, observed)
    ):
        raise ValueError("CERTIFY_HEAD_INVALID")
    return result


def _cache_values(cache, target):
    values = cache.hmget(f"v2:incremental:SANDBOX:{target}", _CACHE_FIELDS)
    if type(values) not in (tuple, list) or len(values) != 3:
        raise ValueError("CERTIFY_CACHE_INVALID")
    # Scalar copies, not a retained mutable container from the I/O port.
    if any(type(value) not in (str, bytes) for value in values):
        raise ValueError("CERTIFY_CACHE_INVALID")
    return tuple(values)


def certify_market_cache(
    *, read_head, cache, archive, write_certificate, select_symbols,
    symbols=None, after="", limit=16, budget_ms=3000, write_certificates=False,
    uncertified_only=False, resume_progress=False, read_progress=None,
    advance_progress=None, clock_ms=None, monotonic=time.monotonic,
):
    """One bounded round; injected ports make failure/race behavior testable."""
    from v2_core.market_candle_certificates import bootstrap_from_archive

    _bounded_integer(limit, 1, 16)
    _bounded_integer(budget_ms, 1, 3000)
    if (
        type(write_certificates) is not bool
        or type(uncertified_only) is not bool
        or type(resume_progress) is not bool
        or type(after) is not str
    ):
        raise ValueError("CERTIFY_ARGUMENT_INVALID")
    if after:
        validate_symbol(after)
    if symbols is not None and after:
        raise ValueError("CERTIFY_SELECTION_CONFLICT")
    if symbols is not None and uncertified_only:
        raise ValueError("CERTIFY_UNCERTIFIED_REQUIRES_KEYSET")
    if resume_progress and (
        not write_certificates or not uncertified_only or after
        or not callable(read_progress) or not callable(advance_progress)
    ):
        raise ValueError("CERTIFY_PROGRESS_REQUIRES_EXPLICIT_WRITES")
    if clock_ms is None:
        clock_ms = lambda: time.time_ns() // 1_000_000
    started = monotonic()
    deadline = started + budget_ms / 1000
    counts = Counter()
    reasons = Counter()
    next_after = after
    exhausted = False
    progress_revision, progress_after = None, None
    progress_status = "DISABLED"
    selection_complete = False
    targets = ()

    def check_budget():
        if monotonic() >= deadline:
            raise _BudgetExpired

    try:
        check_budget()
        if resume_progress:
            progress_status = "READ_FAILED"
            try:
                progress = read_progress()
                if type(progress) not in (tuple, list) or len(progress) != 2:
                    raise ValueError("CERTIFY_PROGRESS_MISSING")
                revision, cursor = progress
                _bounded_integer(revision, 0, 2**63 - 2)
                if type(cursor) is not str:
                    raise ValueError("CERTIFY_PROGRESS_INVALID")
                if cursor:
                    validate_symbol(cursor)
                progress_revision, progress_after = revision, cursor
                after = next_after = cursor
                progress_status = "READ"
            except Exception:  # noqa: BLE001 - auxiliary state cannot grant authority
                reasons["PROGRESS_READ"] += 1
        check_budget()
        if progress_status == "READ_FAILED":
            targets = ()
        else:
            selected = (
                select_symbols(after, limit, uncertified_only=True)
                if uncertified_only
                else select_symbols(after, limit) if symbols is None else symbols
            )
            targets = _symbols(selected, limit)
            selection_complete = True
            check_budget()
    except _BudgetExpired:
        exhausted = True
    for target in targets:
        stage = "HEAD_READ"
        try:
            check_budget()
            counts["attempted"] += 1
            next_after = target if symbols is None else after
            before = _head(read_head(target), target)
            check_budget()
            stage = "CACHE_READ"
            values = _cache_values(cache, target)
            stage = "CACHE_VALIDATION"
            _, cached = validate_incremental_cache(
                values, symbol=target,
                observed_at_ms=before["observed_at_ms"], available_at_ms=clock_ms(),
            )
            check_budget()
            stage = "ARCHIVE_READ"
            archived = archive.read(
                target, closed_at_ms=before["observed_at_ms"], minutes=1440
            )
            check_budget()
            stage = "ARCHIVE_MISMATCH"
            if (
                type(archived) is not ClosedMarketBars
                or archived.symbol != target
                or archived.environment != "SANDBOX"
                or archived.closed_at_ms != before["observed_at_ms"]
                or archived.bars_json != cached.bars_json
            ):
                raise ValueError("CERTIFY_ARCHIVE_MISMATCH")
            stage = "HEAD_RECHECK"
            if _head(read_head(target), target) != before:
                raise ValueError("CERTIFY_HEAD_CHANGED")
            check_budget()
            stage = "CACHE_RECHECK"
            if _cache_values(cache, target) != values:
                raise ValueError("CERTIFY_CACHE_CHANGED")
            check_budget()
            stage = "PROOF_VALIDATION"
            version, _, payload = values
            proof = bootstrap_from_archive(
                target, environment="SANDBOX",
                payload=payload.decode("utf-8") if type(payload) is bytes else payload,
                version=version.decode("utf-8") if type(version) is bytes else version,
                frame_id=before["frame_id"], archived_bars=archived.bars,
            )
            check_budget()
            counts["verified"] += 1
            if write_certificates:
                stage = "CERTIFICATE_CAS"
                check_budget()
                if write_certificate(proof):
                    counts["written"] += 1
                else:
                    reasons["CERTIFICATE_CAS_REJECTED"] += 1
        except _BudgetExpired:
            exhausted = True
            reasons["ROUND_BUDGET_EXHAUSTED"] += 1
            break
        except Exception:  # noqa: BLE001 - public output never contains backend details
            reasons[stage] += 1
    # The original archive query can exceed the soft round budget. One final
    # auxiliary CAS (200ms SQL / 100ms lock) is allowed for traversal fairness,
    # never for a certificate or a freshness renewal. The service hard timeout
    # still bounds the entire process; a kill leaves prior commits safe.
    if resume_progress and selection_complete and (counts["attempted"] or not targets):
        if not targets:
            next_after = ""
        try:
            progress_status = (
                "ADVANCED" if advance_progress(progress_revision, progress_after, next_after)
                is True else "CONFLICT"
            )
            if progress_status == "CONFLICT":
                reasons["PROGRESS_CAS_CONFLICT"] += 1
        except Exception:  # noqa: BLE001 - retry on a later independently supervised round
            progress_status = "WRITE_FAILED"
            reasons["PROGRESS_WRITE"] += 1
    return {
        "environment": "SANDBOX", "dry_run": not write_certificates,
        "uncertified_only": uncertified_only,
        "resume_progress": resume_progress, "progress_status": progress_status,
        "progress_revision": progress_revision,
        "selected": len(targets), "attempted": counts["attempted"],
        "verified": counts["verified"], "written": counts["written"],
        "budget_exhausted": exhausted, "reasons": dict(sorted(reasons.items())),
        "next_after": next_after, "elapsed_ms": round((monotonic() - started) * 1000, 1),
    }


class PostgresBootstrapPort:
    """Fresh read-only statements; writes lock only a matching market head."""

    def __init__(self, connect):
        self.connect = connect

    @staticmethod
    def _bounds(conn, *, read_only):
        if read_only:
            conn.execute("SET TRANSACTION READ ONLY")
        conn.execute("SET LOCAL statement_timeout TO '2s'")
        conn.execute("SET LOCAL lock_timeout TO '100ms'")

    def head(self, target):
        validate_symbol(target)
        with self.connect() as conn:
            self._bounds(conn, read_only=True)
            row = conn.execute(
                "SELECT environment,symbol,observed_at_ms,status,frame_id "
                "FROM v2_market_symbol_heads "
                "WHERE environment='SANDBOX' AND symbol=%s LIMIT 1", (target,),
            ).fetchone()
        return dict(zip(_HEAD_FIELDS, row, strict=True)) if row else None

    def symbols(self, after, limit, *, uncertified_only=False):
        _bounded_integer(limit, 1, 16)
        if type(uncertified_only) is not bool:
            raise ValueError("CERTIFY_ARGUMENT_INVALID")
        if after:
            validate_symbol(after)
        with self.connect() as conn:
            self._bounds(conn, read_only=True)
            if uncertified_only:
                rows = conn.execute(
                    "SELECT h.symbol FROM v2_market_symbol_heads h "
                    "WHERE h.environment='SANDBOX' AND h.status='CURRENT' AND h.symbol>%s "
                    "AND NOT EXISTS (SELECT 1 FROM v2_market_candle_certificates c "
                    "WHERE c.environment=h.environment AND c.symbol=h.symbol "
                    "AND c.observed_at_ms=h.observed_at_ms AND c.frame_id=h.frame_id LIMIT 1) "
                    "ORDER BY h.symbol LIMIT %s", (after, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT symbol FROM v2_market_symbol_heads "
                    "WHERE environment='SANDBOX' AND status='CURRENT' AND symbol>%s "
                    "ORDER BY symbol LIMIT %s", (after, limit),
                ).fetchall()
        return [row[0] for row in rows]

    def write(self, proof):
        from v2_core.market_candle_certificates import MarketCandleCertificates

        with self.connect() as conn:
            self._bounds(conn, read_only=False)
            return MarketCandleCertificates(self.connect, environment="SANDBOX").write(
                conn, proof
            )

    def progress(self):
        with self.connect() as conn:
            conn.execute("SET TRANSACTION READ ONLY")
            conn.execute("SET LOCAL statement_timeout TO '200ms'")
            conn.execute("SET LOCAL lock_timeout TO '100ms'")
            return conn.execute(
                "SELECT revision,after_symbol FROM v2_market_certifier_progress "
                "WHERE environment='SANDBOX' LIMIT 1"
            ).fetchone()

    def advance(self, revision, previous, following):
        _bounded_integer(revision, 0, 2**63 - 2)
        for cursor in (previous, following):
            if type(cursor) is not str:
                raise ValueError("CERTIFY_PROGRESS_INVALID")
            if cursor:
                validate_symbol(cursor)
        with self.connect() as conn:
            conn.execute("SET LOCAL statement_timeout TO '200ms'")
            conn.execute("SET LOCAL lock_timeout TO '100ms'")
            result = conn.execute(
                "UPDATE v2_market_certifier_progress "
                "SET after_symbol=%s,revision=revision+1,updated_at=clock_timestamp() "
                "WHERE environment='SANDBOX' AND revision=%s AND after_symbol=%s "
                "RETURNING revision", (following, revision, previous),
            ).fetchone()
        return result == (revision + 1,)


def argument_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument("--symbols", nargs="+", help="Explicit set, at most 16 symbols")
    selection.add_argument("--after", default="", help="Exclusive PG symbol keyset cursor")
    parser.add_argument("--limit", type=int, default=16, choices=range(1, 17))
    parser.add_argument("--budget-ms", type=int, default=3000)
    parser.add_argument("--write-certificates", action="store_true",
                        help="CAS validated proofs into PG; default is verification only")
    parser.add_argument("--uncertified-only", action="store_true",
                        help="Keyset selection excludes exact CURRENT head certificates")
    parser.add_argument("--resume-progress", action="store_true",
                        help="Explicit writable auxiliary PG cursor; requires uncertified-only")
    return parser


def main(argv=None):
    args = argument_parser().parse_args(argv)
    # Reject invalid/unbounded requests before opening any external connection.
    _bounded_integer(args.budget_ms, 1, 3000)
    if args.symbols is not None:
        _symbols(args.symbols, args.limit)
        if args.uncertified_only:
            raise ValueError("CERTIFY_UNCERTIFIED_REQUIRES_KEYSET")
    if args.after:
        validate_symbol(args.after)
    if args.resume_progress and (
        not args.write_certificates or not args.uncertified_only or args.after
    ):
        raise ValueError("CERTIFY_PROGRESS_REQUIRES_EXPLICIT_WRITES")
    import clickhouse_connect
    import redis
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    pg = PostgresBootstrapPort(connection_factory(_DSN, schema="trade_v2"))
    cache = redis.Redis(
        unix_socket_path="/var/lib/trade-engine-v2/redis.sock",
        socket_connect_timeout=0.2, socket_timeout=0.2, retry_on_timeout=False,
        retry=Retry(NoBackoff(), 0),
    )
    client = reader = None
    clock_ms = lambda: time.time_ns() // 1_000_000

    class LazyArchive:
        def read(self, *args, **kwargs):
            nonlocal client, reader
            # Client construction itself performs metadata I/O. Empty pages must
            # not contact CH, and first construction belongs to the round budget.
            if client is None:
                client = clickhouse_connect.get_client(
                    host="127.0.0.1", port=18123, database="trade_v2_testnet",
                    username="tradev2strategy", password="", connect_timeout=1,
                    send_receive_timeout=5, query_limit=0, query_retries=0,
                )
            if reader is None:
                reader = ClosedMarketReader(client, clock_ms=clock_ms)
            return reader.read(*args, **kwargs)

    try:
        result = certify_market_cache(
            read_head=pg.head, cache=cache,
            archive=LazyArchive(),
            write_certificate=pg.write, select_symbols=pg.symbols,
            symbols=args.symbols, after=args.after, limit=args.limit,
            budget_ms=args.budget_ms, write_certificates=args.write_certificates,
            uncertified_only=args.uncertified_only,
            resume_progress=args.resume_progress, read_progress=pg.progress,
            advance_progress=pg.advance,
            clock_ms=clock_ms,
        )
        print(json.dumps(result, ensure_ascii=False, sort_keys=True))
        return 0
    finally:
        try:
            cache.close()
        finally:
            if client is not None:
                client.close()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception:  # noqa: BLE001 - credentials/backend details never reach stdout
        print('{"error":"CERTIFY_FAILED","environment":"SANDBOX"}')
        raise SystemExit(1) from None
