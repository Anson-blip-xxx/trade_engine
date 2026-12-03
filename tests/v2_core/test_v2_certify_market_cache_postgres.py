"""Run only with the parent's disposable PostgreSQL QA harness."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from scripts.v2_certify_market_cache import PostgresBootstrapPort, certify_market_cache
from tests.v2_core.test_v2_market_candle_certificates import (
    CLOSED,
    MINUTE,
    ROOT,
    certificate_database,
    database,
    frame,
    proof,
    put_head,
)
from v2_core.market_candle_certificates import MarketCandleCertificates

__all__ = ["certificate_database", "database"]


def test_pg_uncertified_keyset_matches_exact_current_tuple(certificate_database):
    connect = certificate_database
    store = MarketCandleCertificates(connect)
    with connect() as conn:
        for target in ("AAAUSDT", "BBBUSDT", "CCCUSDT", "DDDUSDT"):
            put_head(conn, symbol=target)
        for target in ("AAAUSDT", "CCCUSDT", "DDDUSDT"):
            assert store.write(conn, proof(symbol=target))
        put_head(conn, closed=CLOSED + MINUTE, symbol="CCCUSDT")
        conn.execute(
            "UPDATE v2_market_symbol_heads SET frame_id=%s "
            "WHERE environment='SANDBOX' AND symbol='DDDUSDT'",
            (frame(symbol="DDDUSDT", version="s3-shared-v7"),),
        )
        put_head(conn, symbol="EEEUSDT", status="RETRY")
        conn.execute(
            "INSERT INTO v2_market_symbol_heads VALUES "
            "('LIVE','FFFUSDT',%s,0,'CURRENT','OK',%s)",
            (CLOSED, frame(symbol="FFFUSDT")),
        )
    port = PostgresBootstrapPort(connect)
    assert port.symbols("", 16, uncertified_only=True) == ["BBBUSDT", "CCCUSDT", "DDDUSDT"]
    assert port.symbols("AAAUSDT", 2, uncertified_only=True) == ["BBBUSDT", "CCCUSDT"]
    assert port.symbols("CCCUSDT", 16, uncertified_only=True) == ["DDDUSDT"]
    assert port.symbols("DDDUSDT", 16, uncertified_only=True) == []
    assert port.symbols("", 16) == ["AAAUSDT", "BBBUSDT", "CCCUSDT", "DDDUSDT"]


def test_pg_fully_certified_round_never_calls_ch_cache_or_writer(certificate_database):
    connect = certificate_database
    with connect() as conn:
        put_head(conn)
        assert MarketCandleCertificates(connect).write(conn, proof())

    def forbidden(*args, **kwargs):
        raise AssertionError("Fully certified selection must not do any symbol I/O")

    class ForbiddenPort:
        hmget = read = staticmethod(forbidden)

    result = certify_market_cache(
        select_symbols=PostgresBootstrapPort(connect).symbols,
        read_head=forbidden, cache=ForbiddenPort(), archive=ForbiddenPort(),
        write_certificate=forbidden, uncertified_only=True, write_certificates=True,
        clock_ms=lambda: CLOSED + 10, monotonic=lambda: 0.0,
    )
    assert result["selected"] == result["attempted"] == result["written"] == 0
    assert result["reasons"] == {} and not result["budget_exhausted"]


@pytest.fixture
def progress_database(certificate_database):
    with certificate_database() as conn:
        ddl = (ROOT / "db/postgres_v2_market_certifier_progress.sql").read_text()
        conn.execute(ddl)
        conn.execute(ddl)
    return certificate_database


def test_pg_progress_cas_is_monotone_no_overwrite_or_implicit_wrap(progress_database):
    port = PostgresBootstrapPort(progress_database)
    assert port.progress() == (0, "")
    assert port.advance(0, "", "BTCUSDT")
    assert port.progress() == (1, "BTCUSDT")
    assert not port.advance(0, "", "AAAUSDT")
    assert not port.advance(1, "WRONGUSDT", "ETHUSDT")
    assert port.progress() == (1, "BTCUSDT")
    assert port.advance(1, "BTCUSDT", "")
    assert port.progress() == (2, "")


def test_pg_concurrent_progress_snapshot_allows_exactly_one_cas(progress_database):
    port = PostgresBootstrapPort(progress_database)
    barrier = Barrier(2)

    def advance(target):
        revision, cursor = port.progress()
        barrier.wait(timeout=3)
        return port.advance(revision, cursor, target)

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(advance, ("BTCUSDT", "ETHUSDT")))
    assert sorted(results) == [False, True]
    revision, cursor = port.progress()
    assert revision == 1 and cursor in {"BTCUSDT", "ETHUSDT"}


def test_pg_progress_failed_first_page_rotates_to_other_symbols_then_wraps(progress_database):
    connect = progress_database
    with connect() as conn:
        for symbol in ("AAAUSDT", "BBBUSDT", "CCCUSDT"):
            put_head(conn, symbol=symbol)
    port = PostgresBootstrapPort(connect)

    def failed(*args, **kwargs):
        raise ValueError("Permanent malformed cache must not monopolize traversal")

    class FailingPort:
        hmget = read = staticmethod(failed)

    def run():
        return certify_market_cache(
            read_head=failed, cache=FailingPort(), archive=FailingPort(),
            write_certificate=failed, select_symbols=port.symbols, limit=2,
            uncertified_only=True, write_certificates=True, resume_progress=True,
            read_progress=port.progress, advance_progress=port.advance,
            monotonic=lambda: 0.0,
        )

    assert run()["attempted"] == 2
    assert port.progress() == (1, "BBBUSDT")
    assert run()["attempted"] == 1
    assert port.progress() == (2, "CCCUSDT")
    assert run()["attempted"] == 0
    assert port.progress() == (3, "")
    assert run()["attempted"] == 2
    assert port.progress() == (4, "BBBUSDT")


def test_pg_progress_locked_auxiliary_row_times_out_without_changing_cursor(progress_database):
    import psycopg

    port = PostgresBootstrapPort(progress_database)
    with progress_database() as owner:
        owner.execute("SELECT revision FROM v2_market_certifier_progress WHERE environment='SANDBOX' FOR UPDATE")
        with pytest.raises(psycopg.errors.LockNotAvailable):
            port.advance(0, "", "BTCUSDT")
    assert port.progress() == (0, "")
