"""Real isolated PG publication/reader composition; no venue/order access."""

from pathlib import Path
from types import SimpleNamespace

import pytest
from test_v2_shared_market import CH, Cache, Public
from test_v2_shared_market import shared as shared_fixture
from test_v2_strategy_market_reader import Client

from services.v2_market_hub_entry import configured_certified_candles
from services.v2_shared_market import IncrementalArchive, SharedMarketHub
from services.v2_strategy_certified_market_reader import CertifiedMarketReader
from services.v2_strategy_market_reader import ClosedMarketReader
from tests.support.v2_admission import database  # noqa: F401
from v2_core.market_candle_certificates import (
    CandleCertificates,
    bootstrap_from_archive,
)

shared = shared_fixture


class ByteCache(Cache):
    def hmget(self, key, fields):
        return [
            str(value).encode() if value is not None else None
            for field in fields
            for value in [self.hget(key, field)]
        ]


@pytest.fixture
def publication(shared):
    with shared() as conn:
        conn.execute((Path(__file__).resolve().parents[2] /
                      "db/postgres_v2_market_candle_certificates.sql").read_text())
    public, cache, ch = Public(now=172804000), ByteCache(), CH()
    certificates = CandleCertificates(shared)
    hub = SharedMarketHub(
        shared, transport=public, cache=cache,
        archive=IncrementalArchive(ch, "SANDBOX"),
        clock_ms=lambda: public.now, monotonic_ms=lambda: 0,
        candle_certificates=certificates,
    )
    return SimpleNamespace(
        db=shared, public=public, cache=cache, ch=ch, cert=certificates, hub=hub
    )


def publish(case):
    candles = case.hub.candles
    observed = case.public.now // 60000 * 60000
    prepared = candles.prepare("BTCUSDT", observed)
    candles.archive.put_many({prepared["target"]: prepared["new"]})
    candles.cache_prepared(prepared)
    proof = candles.certificate_after_archive(prepared)
    case.hub._head("BTCUSDT", observed, "CURRENT", "OK",
                   prepared["frame"]["frame_id"], proof)
    return prepared, proof


def bootstrap(case, prepared):
    encoded = case.cache.hget("v2:incremental:SANDBOX:BTCUSDT", "payload")
    proof = bootstrap_from_archive(
        "BTCUSDT", payload=encoded, version=prepared["observed"],
        frame_id=prepared["frame"]["frame_id"],
        archived_bars=list(reversed(prepared["combined"])),
    )
    with case.db() as conn:
        assert case.cert.write(conn, proof)
    return proof


def reader(case):
    class ArchiveReaderClient(Client):
        def query(self, sql, *, parameters, settings):
            self.calls.append(sql)
            return SimpleNamespace(result_rows=[
                item for item in case.ch.rows
                if parameters["start"] <= item[2] < parameters["end"]
            ])

    client = ArchiveReaderClient([])
    fallback = ClosedMarketReader(client, clock_ms=lambda: case.public.now)
    return CertifiedMarketReader(
        fallback, read_head=case.cert.read_head, cache=case.cache,
        clock_ms=lambda: case.public.now,
    ), client


def latest(subject, case):
    closed = case.public.now // 60000 * 60000
    return subject.read_latest("BTCUSDT", closed_at_ms=closed,
                               not_before_ms=closed - 60000, max_age_ms=90000)


def test_uncertified_old_cache_cannot_self_certify(publication):
    case = publication
    first, proof = publish(case)
    assert proof is None and case.cert.read_head("BTCUSDT") is None
    subject, client = reader(case)
    assert latest(subject, case).closed_at_ms == first["observed"]
    assert subject.counters == {"certified_hits": 0, "certified_fallbacks": 1}
    assert len(client.calls) == 1
    case.public.now += 60000
    _, proof = publish(case)
    assert proof is None and case.cert.read_head("BTCUSDT") is None


def test_bytes_cache_bootstrap_and_confirmed_increment_extend_to_reader(publication):
    case = publication
    first, _ = publish(case)
    bootstrap(case, first)
    subject, client = reader(case)
    initial = latest(subject, case)
    assert initial.closed_at_ms == first["observed"] and not client.calls
    case.public.now += 60000
    second, proof = publish(case)
    assert proof is not None and second["archived_prior"] is not None
    assert case.cert.read_head("BTCUSDT")["observed_at_ms"] == second["observed"]
    actual = latest(subject, case)
    assert actual.bars == list(reversed(second["combined"]))
    assert subject.counters == {"certified_hits": 2, "certified_fallbacks": 0}
    assert not client.calls
    assert subject.read("BTCUSDT", closed_at_ms=second["observed"]).bars == actual.bars
    assert len(client.calls) == 1  # exact risk reads always retain CH


def test_retry_revokes_fresh_read_but_can_extend_archived_prior(publication):
    case = publication
    first, _ = publish(case)
    bootstrap(case, first)
    case.hub._head("BTCUSDT", first["observed"], "RETRY", "QA")
    assert case.cert.read_head("BTCUSDT") is None
    subject, client = reader(case)
    latest(subject, case)
    assert len(client.calls) == 1
    case.public.now += 60000
    second, proof = publish(case)
    assert proof is not None
    assert case.cert.read_head("BTCUSDT")["observed_at_ms"] == second["observed"]


def test_auxiliary_write_failure_savepoint_preserves_original_current_head(
    publication, monkeypatch
):
    case = publication
    first, _ = publish(case)
    bootstrap(case, first)

    def broken(conn, _proof):
        conn.execute("SELECT 1/0")

    monkeypatch.setattr(case.cert, "write", broken)
    case.public.now += 60000
    second, proof = publish(case)
    assert proof is not None
    with case.db() as conn:
        assert conn.execute(
            "SELECT observed_at_ms,status,frame_id FROM v2_market_symbol_heads "
            "WHERE environment='SANDBOX' AND symbol='BTCUSDT'"
        ).fetchone() == (second["observed"], "CURRENT", second["frame"]["frame_id"])
    assert case.cert.read_head("BTCUSDT") is None
    subject, client = reader(case)
    assert latest(subject, case).closed_at_ms == second["observed"]
    assert len(client.calls) == 1


def test_older_publication_cannot_replace_newer_current_frame(publication):
    case = publication
    first, _ = publish(case)
    bootstrap(case, first)
    case.public.now += 60000
    second, _ = publish(case)
    case.hub._head("BTCUSDT", first["observed"], "CURRENT", "OLD",
                   first["frame"]["frame_id"])
    assert case.cert.read_head("BTCUSDT")["frame_id"] == second["frame"]["frame_id"]


def test_bad_auxiliary_prior_read_does_not_stop_normal_archive_publication(
    publication, monkeypatch
):
    case = publication
    first, _ = publish(case)
    bootstrap(case, first)

    def unavailable(*_args, **_kwargs):
        raise TimeoutError("optional port")

    monkeypatch.setattr(case.cert, "verify_prior", unavailable)
    case.public.now += 60000
    second, proof = publish(case)
    assert proof is None
    assert second["observed"] == first["observed"] + 60000
    assert len(case.ch.rows) == 1441
    subject, client = reader(case)
    assert latest(subject, case).closed_at_ms == second["observed"]
    assert len(client.calls) == 1


@pytest.mark.parametrize("value", [True, 1, None, "1", "TRUE", " true"])
def test_hub_certificate_mode_is_explicit(value):
    with pytest.raises(ValueError, match="MODE_INVALID"):
        configured_certified_candles({"V2_MARKET_CERTIFIED_CANDLES": value})


def test_hub_certificate_mode_defaults_off():
    assert configured_certified_candles({}) is False
    assert configured_certified_candles({"V2_MARKET_CERTIFIED_CANDLES": "true"}) is True
