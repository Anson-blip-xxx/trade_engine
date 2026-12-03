"""Archive proof chains cannot launder unauthenticated Redis history."""

import json
from contextlib import contextmanager
from dataclasses import FrozenInstanceError, replace
from decimal import Context, Inexact, localcontext
from pathlib import Path

import pytest

from tests.support.v2_admission import database as database_fixture
from v2_core.evidence import canonical, digest
from v2_core.market_candle_certificates import (
    CERTIFICATE_SCHEMA,
    ArchivedCandleProof,
    CandleCertificates,
    MarketCandleCertificates,
    bootstrap_from_archive,
    extend,
)
from v2_core.symbols import shared_frame_id

database = database_fixture
MINUTE = 60000
CLOSED = 1_800_000_000_000
ROOT = Path(__file__).resolve().parents[2]


def frame(closed=CLOSED, symbol="BTCUSDT", version="s3-shared-v6"):
    return shared_frame_id(version, symbol, closed)


def bars(closed=CLOSED, count=1440):
    return [
        {
            "t": closed - (i + 1) * MINUTE,
            "o": "10",
            "h": "12",
            "l": "9",
            "c": "11",
            "v": "20",
            "tbv": "12",
        }
        for i in range(count)
    ]


def payload(rows=None, symbol="BTCUSDT", environment="SANDBOX"):
    return canonical(
        {
            "environment": environment,
            "symbol": symbol,
            "bars": bars() if rows is None else rows,
        }
    )


def proof(closed=CLOSED, symbol="BTCUSDT", environment="SANDBOX"):
    rows = bars(closed)
    return bootstrap_from_archive(
        symbol,
        payload=payload(rows, symbol, environment),
        version=str(closed),
        frame_id=frame(closed, symbol),
        archived_bars=list(reversed(rows)),
        environment=environment,
    )


class Cursor:
    def __init__(self, row):
        self.row = row

    def fetchone(self):
        return self.row


class FakeConnection:
    def __init__(self, rows):
        self.rows, self.calls = list(rows), []

    def execute(self, sql, params=None):
        self.calls.append((sql, params))
        if sql.startswith("SET "):
            return Cursor(None)
        return Cursor(self.rows.pop(0))


def store_with(rows, environment="SANDBOX"):
    conn = FakeConnection(rows)

    @contextmanager
    def connect():
        yield conn

    return MarketCandleCertificates(connect, environment), conn


@pytest.mark.parametrize("symbol", ["BTCUSDT", "牛来USDT"])
def test_pure_bootstrap_exact_full_archive_and_detached_proof(symbol):
    value = proof(symbol=symbol)
    assert value.cache_digest == digest(value.payload)
    assert value.cache_schema == CERTIFICATE_SCHEMA
    detached = value.bars
    detached[0]["c"] = "10"
    assert value.bars[0]["c"] == "11"
    with pytest.raises(FrozenInstanceError):
        value.payload = "{}"
    with pytest.raises(TypeError):
        replace(value, cache_digest="0" * 64)


def test_pure_validated_decimal_contract_does_not_depend_on_ambient_context():
    rows = bars()
    for row in rows:
        row["o"] = "10.1234567890123456789"
    with localcontext(Context(prec=1, traps=[Inexact])):
        value = bootstrap_from_archive(
            "BTCUSDT",
            payload=payload(rows),
            version=CLOSED,
            frame_id=frame(),
            archived_bars=list(reversed(rows)),
        )
        assert value.bars[0]["o"] == "10.1234567890123456789"


@pytest.mark.parametrize(
    "mutation",
    [
        "archive_changed",
        "archive_short",
        "archive_reversed",
        "cache_short",
        "cache_gap",
        "cache_duplicate",
        "cache_ascending",
        "future_bar",
        "bad_ohlc",
        "negative_volume",
        "excess_taker",
        "number_not_string",
        "nan",
        "infinity",
        "extra_bar_key",
        "bool_timestamp",
        "decimal_too_long",
        "zero_price",
    ],
)
def test_pure_bootstrap_rejects_incomplete_mixed_or_invalid_rows(mutation):
    rows = bars()
    archived = list(reversed(bars()))
    if mutation == "archive_changed":
        archived[0]["c"] = "10"
    elif mutation == "archive_short":
        archived.pop()
    elif mutation == "archive_reversed":
        archived.reverse()
    elif mutation == "cache_short":
        rows.pop()
    elif mutation == "cache_gap":
        rows[10]["t"] -= MINUTE
    elif mutation == "cache_duplicate":
        rows[10] = rows[9]
    elif mutation == "cache_ascending":
        rows.reverse()
    elif mutation == "future_bar":
        rows[0]["t"] += MINUTE
    elif mutation == "bad_ohlc":
        rows[0]["h"] = "5"
    elif mutation == "negative_volume":
        rows[0]["v"] = "-1"
    elif mutation == "excess_taker":
        rows[0]["tbv"] = "21"
    elif mutation == "number_not_string":
        rows[0]["c"] = 11
    elif mutation == "nan":
        rows[0]["c"] = "NaN"
    elif mutation == "infinity":
        rows[0]["c"] = "Infinity"
    elif mutation == "extra_bar_key":
        rows[0]["added"] = "1"
    elif mutation == "bool_timestamp":
        rows[0]["t"] = True
    elif mutation == "decimal_too_long":
        rows[0]["c"] = "1" * 129
    else:
        rows[0]["l"] = "0"
    with pytest.raises(ValueError):
        bootstrap_from_archive(
            "BTCUSDT",
            payload=payload(rows),
            version=CLOSED,
            frame_id=frame(),
            archived_bars=archived,
        )


@pytest.mark.parametrize(
    "mutation",
    [
        "duplicate_key",
        "whitespace",
        "wrong_symbol",
        "wrong_environment",
        "extra_key",
        "payload_bytes",
        "oversize",
        "wrong_frame",
        "wrong_version",
    ],
)
def test_pure_bootstrap_rejects_noncanonical_identity_or_bytes(mutation):
    encoded, identity, version = payload(), frame(), CLOSED
    if mutation == "duplicate_key":
        encoded = '{"symbol":"BTCUSDT",' + encoded[1:]
    elif mutation == "whitespace":
        encoded += " "
    elif mutation == "wrong_symbol":
        encoded = payload(symbol="ETHUSDT")
    elif mutation == "wrong_environment":
        encoded = payload(environment="LIVE")
    elif mutation == "extra_key":
        parsed = json.loads(encoded)
        parsed["extra"] = 1
        encoded = canonical(parsed)
    elif mutation == "payload_bytes":
        encoded = encoded.encode()
    elif mutation == "oversize":
        encoded = " " * (4 * 1024 * 1024 + 1)
    elif mutation == "wrong_frame":
        identity = frame(CLOSED - MINUTE)
    else:
        version += MINUTE
    with pytest.raises(ValueError):
        bootstrap_from_archive(
            "BTCUSDT",
            payload=encoded,
            version=version,
            frame_id=identity,
            archived_bars=list(reversed(bars())),
        )


@pytest.mark.parametrize(
    "version",
    [True, "001800000000000", "+1800000000000", "1e12", "１２", 1.0, -1, CLOSED + 1],
)
def test_pure_version_must_be_plain_canonical_closed_millisecond(version):
    with pytest.raises(ValueError):
        bootstrap_from_archive(
            "BTCUSDT",
            payload=payload(),
            version=version,
            frame_id=frame(),
            archived_bars=list(reversed(bars())),
        )


@pytest.mark.parametrize("minutes", [0, 1, 5, 1439, 1440, 1500])
def test_pure_chain_matches_exact_confirmed_new_plus_prior(minutes):
    prior = proof()
    observed = CLOSED + minutes * MINUTE
    new = bars(observed, min(minutes, 1440))
    expected = payload((new + prior.bars)[:1440])
    result = extend(
        prior,
        confirmed_new=new,
        payload=expected,
        observed_at_ms=observed,
        frame_id=frame(observed),
    )
    assert result.payload == expected
    assert result.cache_digest == digest(expected)
    assert result.observed_at_ms == observed
    assert CandleCertificates.extend is extend


@pytest.mark.parametrize("symbol", ["BTCUSDT", "牛来USDT"])
def test_pure_optimized_authenticated_chain_is_exact_canonical_without_generic_walk(
    monkeypatch, symbol
):
    import v2_core.market_candle_certificates as module

    prior = proof(symbol=symbol)
    new = bars(CLOSED + MINUTE, 1)
    new[0]["o"] = "10.000000000000000000"
    expected = payload((new + prior.bars)[:1440], symbol)
    store, _ = store_with([(prior.frame_id, prior.cache_digest, CERTIFICATE_SCHEMA)])

    def no_repeated_walk(_):
        pytest.fail("already certified facts must not repeat generic recursion")

    monkeypatch.setattr(module, "canonical", no_repeated_walk)
    verified = store.verify_prior(symbol, version=CLOSED, payload=prior.payload)
    actual = extend(
        verified,
        confirmed_new=new,
        payload=expected,
        observed_at_ms=CLOSED + MINUTE,
        frame_id=frame(CLOSED + MINUTE, symbol),
    )
    assert actual.payload == expected and actual.cache_digest == digest(expected)


@pytest.mark.parametrize(
    "key,value",
    [
        ("o", True),
        ("o", 10.0),
        ("o", []),
        ("o", {}),
        ("h", "1"),
        ("l", "0"),
        ("c", "NaN"),
        ("c", "1e201"),
        ("v", "-1"),
        ("tbv", "21"),
        ("t", True),
        ("t", CLOSED - MINUTE),
        ("extra", "10"),
    ],
)
def test_pure_optimized_chain_still_validates_every_new_row(key, value):
    prior = proof()
    new = bars(CLOSED + MINUTE, 1)
    new[0][key] = value
    # Encoding is not evidence; even serializable adversarial input must fail.
    encoded = json.dumps(
        {
            "environment": "SANDBOX",
            "symbol": "BTCUSDT",
            "bars": (new + prior.bars)[:1440],
        },
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    )
    with pytest.raises(ValueError):
        extend(
            prior,
            confirmed_new=new,
            payload=encoded,
            observed_at_ms=CLOSED + MINUTE,
            frame_id=frame(CLOSED + MINUTE),
        )


@pytest.mark.parametrize(
    "mutation",
    [
        "untrusted_prior",
        "bare_proof",
        "changed_old",
        "missing_new",
        "gap_new",
        "bad_new",
        "regression",
        "wrong_frame",
        "noncanonical",
        "same_time_mutation",
    ],
)
def test_pure_chain_cannot_sign_old_cache_or_unconfirmed_combined_rows(mutation):
    prior = proof()
    observed = CLOSED + MINUTE
    new = bars(observed, 1)
    combined = (new + prior.bars)[:1440]
    if mutation == "untrusted_prior":
        prior = {"cache_digest": digest(payload())}
    elif mutation == "bare_proof":
        prior = ArchivedCandleProof()
    elif mutation == "changed_old":
        combined[100]["c"] = "10"
    elif mutation == "missing_new":
        new = []
    elif mutation == "gap_new":
        new[0]["t"] -= MINUTE
    elif mutation == "bad_new":
        new[0]["tbv"] = "-1"
    elif mutation == "regression":
        observed = CLOSED - MINUTE
    elif mutation == "same_time_mutation":
        observed = CLOSED
        new = []
        combined = bars()
        combined[0]["c"] = "10"
    encoded = payload(combined) + (" " if mutation == "noncanonical" else "")
    with pytest.raises(ValueError):
        extend(
            prior,
            confirmed_new=new,
            payload=encoded,
            observed_at_ms=observed,
            frame_id=frame(CLOSED) if mutation == "wrong_frame" else frame(observed),
        )


def test_pure_prior_requires_pg_exact_digest_not_cache_self_hash():
    prior = proof()
    store, conn = store_with([(prior.frame_id, prior.cache_digest, CERTIFICATE_SCHEMA)])
    altered = prior.bars
    altered[-1]["c"] = "10"
    assert (
        store.verify_prior("BTCUSDT", version=CLOSED, payload=payload(altered)) is None
    )
    assert "v2_market_symbol_heads" not in conn.calls[-1][0]
    assert "observed_at_ms=%s" in conn.calls[-1][0]


@pytest.mark.parametrize(
    "row",
    [
        None,
        (frame(), "f" * 64, CERTIFICATE_SCHEMA),
        (frame(), digest(payload()), "other"),
        (frame(CLOSED - MINUTE), digest(payload()), CERTIFICATE_SCHEMA),
    ],
)
def test_pure_missing_or_mismatched_prior_is_not_a_proof(row):
    store, _ = store_with([row])
    assert store.verify_prior("BTCUSDT", version=CLOSED, payload=payload()) is None


def test_pure_valid_prior_read_is_bounded_readonly_and_detached():
    prior = proof()
    store, conn = store_with([(prior.frame_id, prior.cache_digest, CERTIFICATE_SCHEMA)])
    result = store.verify_prior("BTCUSDT", version=str(CLOSED), payload=prior.payload)
    assert result == prior
    assert [sql for sql, _ in conn.calls[:3]] == [
        "SET LOCAL statement_timeout='200ms'",
        "SET LOCAL lock_timeout='100ms'",
        "SET TRANSACTION READ ONLY",
    ]
    assert len(conn.calls) == 4


def test_pure_read_head_joins_exact_current_tuple_and_has_seven_fields():
    value = proof()
    store, conn = store_with(
        [
            (
                "SANDBOX",
                "BTCUSDT",
                CLOSED,
                frame(),
                value.cache_digest,
                CERTIFICATE_SCHEMA,
                "CURRENT",
            )
        ]
    )
    result = store.read_head("BTCUSDT")
    assert set(result) == {
        "environment",
        "symbol",
        "observed_at_ms",
        "frame_id",
        "cache_digest",
        "cache_schema",
        "status",
    }
    assert (
        "h.observed_at_ms=c.observed_at_ms AND h.frame_id=c.frame_id"
        in conn.calls[-1][0]
    )
    assert "h.status='CURRENT'" in conn.calls[-1][0]
    assert conn.calls[-1][1] == ("SANDBOX", "BTCUSDT")


@pytest.mark.parametrize(
    "head",
    [
        None,
        (CLOSED, frame(), "RETRY"),
        (CLOSED + MINUTE, frame(), "CURRENT"),
        (CLOSED, frame(CLOSED + MINUTE), "CURRENT"),
    ],
)
def test_pure_write_rejects_missing_or_torn_or_noncurrent_head_without_insert(head):
    store, conn = store_with([head])
    assert store.write(conn, proof()) is False
    assert len(conn.calls) == 1 and "FOR UPDATE" in conn.calls[0][0]


def test_pure_write_does_not_commit_or_write_head_or_accept_bare_digest():
    value = proof()
    store, conn = store_with(
        [
            (CLOSED, frame(), "CURRENT"),
            (CLOSED, frame(), value.cache_digest, CERTIFICATE_SCHEMA),
        ]
    )
    assert store.write(conn, value) is True
    assert len(conn.calls) == 2
    assert (
        "v2_market_candle_certificates.observed_at_ms < EXCLUDED.observed_at_ms"
        in conn.calls[1][0]
    )
    with pytest.raises(ValueError, match="PROOF_REQUIRED"):
        store.write(conn, {"cache_digest": value.cache_digest})


@pytest.fixture
def certificate_database(database):
    with database() as conn:
        conn.execute("""CREATE TABLE v2_market_symbol_heads (
            environment text NOT NULL,symbol text NOT NULL,observed_at_ms bigint NOT NULL,
            attempted_at_ms bigint NOT NULL,status text NOT NULL,reason text,frame_id text,
            PRIMARY KEY(environment,symbol))""")
        conn.execute(
            (ROOT / "db/postgres_v2_market_candle_certificates.sql").read_text()
        )
    return database


def put_head(conn, closed=CLOSED, symbol="BTCUSDT", status="CURRENT"):
    conn.execute(
        """INSERT INTO v2_market_symbol_heads VALUES (%s,%s,%s,0,%s,'OK',%s)
        ON CONFLICT (environment,symbol) DO UPDATE SET observed_at_ms=EXCLUDED.observed_at_ms,
        status=EXCLUDED.status,frame_id=EXCLUDED.frame_id""",
        ("SANDBOX", symbol, closed, status, frame(closed, symbol)),
    )


def test_pg_certificate_atomic_head_chain_and_retry_prior(certificate_database):
    connect = certificate_database
    store = MarketCandleCertificates(connect)
    value = proof()
    with connect() as conn:
        assert store.write(conn, value) is False
        put_head(conn)
        assert store.write(conn, value) is True
        assert store.write(conn, value) is True
    assert store.read_head("BTCUSDT")["cache_digest"] == value.cache_digest
    with connect() as conn:
        put_head(conn, status="RETRY")
    assert store.read_head("BTCUSDT") is None
    prior = store.verify_prior("BTCUSDT", version=CLOSED, payload=value.payload)
    assert prior == value
    next_value = extend(
        prior,
        confirmed_new=bars(CLOSED + MINUTE, 1),
        payload=payload(bars(CLOSED + MINUTE)),
        observed_at_ms=CLOSED + MINUTE,
        frame_id=frame(CLOSED + MINUTE),
    )
    with connect() as conn:
        put_head(conn, CLOSED + MINUTE)
        assert store.write(conn, value) is False
        assert store.write(conn, next_value) is True
    assert store.read_head("BTCUSDT")["observed_at_ms"] == CLOSED + MINUTE
    assert store.verify_prior("BTCUSDT", version=CLOSED, payload=value.payload) is None


def test_pg_same_time_changed_payload_rejected_and_savepoint_keeps_head(
    certificate_database,
):
    connect = certificate_database
    store = MarketCandleCertificates(connect)
    first = proof()
    rows = bars()
    rows[0]["c"] = "10"
    conflict = bootstrap_from_archive(
        "BTCUSDT",
        payload=payload(rows),
        version=CLOSED,
        frame_id=frame(),
        archived_bars=list(reversed(rows)),
    )
    with connect() as conn:
        put_head(conn)
        assert store.write(conn, first)
        assert not store.write(conn, conflict)
        put_head(conn, CLOSED + MINUTE)
        with (
            pytest.raises(Exception, match="REGRESSION_OR_CONFLICT"),
            conn.transaction(),
        ):
            conn.execute(
                "UPDATE v2_market_candle_certificates SET cache_digest=%s",
                (conflict.cache_digest,),
            )
        assert conn.execute(
            "SELECT observed_at_ms FROM v2_market_symbol_heads"
        ).fetchone() == (CLOSED + MINUTE,)
    assert store.read_head("BTCUSDT") is None
    assert store.verify_prior("BTCUSDT", version=CLOSED, payload=first.payload) == first


@pytest.mark.parametrize("change", ["missing", "retry", "time", "frame"])
def test_pg_raw_certificate_insert_requires_exact_current_head(
    certificate_database, change
):
    connect = certificate_database
    value = proof()
    with connect() as conn:
        if change != "missing":
            put_head(
                conn,
                CLOSED + MINUTE if change == "time" else CLOSED,
                status="RETRY" if change == "retry" else "CURRENT",
            )
            if change == "frame":
                conn.execute("UPDATE v2_market_symbol_heads SET frame_id='wrong'")
        with (
            pytest.raises(Exception, match="CURRENT_HEAD_REQUIRED"),
            conn.transaction(),
        ):
            conn.execute(
                "INSERT INTO v2_market_candle_certificates VALUES (%s,%s,%s,%s,%s,%s)",
                (
                    "SANDBOX",
                    "BTCUSDT",
                    CLOSED,
                    frame(),
                    value.cache_digest,
                    CERTIFICATE_SCHEMA,
                ),
            )
        assert conn.execute(
            "SELECT count(*) FROM v2_market_candle_certificates"
        ).fetchone() == (0,)


def test_pg_old_certificate_cannot_overwrite_new_even_if_head_regresses(
    certificate_database,
):
    connect = certificate_database
    store = MarketCandleCertificates(connect)
    newest, oldest = proof(CLOSED + MINUTE), proof()
    with connect() as conn:
        put_head(conn, CLOSED + MINUTE)
        assert store.write(conn, newest)
        put_head(conn)
        assert not store.write(conn, oldest)
        assert conn.execute(
            "SELECT observed_at_ms FROM v2_market_candle_certificates"
        ).fetchone() == (CLOSED + MINUTE,)
        assert conn.execute("SELECT count(*) FROM v2_trade_intents").fetchone() == (0,)
        assert conn.execute("SELECT count(*) FROM v2_signal_receipts").fetchone() == (
            0,
        )
