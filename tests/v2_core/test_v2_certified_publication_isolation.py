"""Optional proof outages cannot consume a whole collector cycle or head tx."""

from contextlib import contextmanager
from types import SimpleNamespace

import pytest
from test_v2_certified_market_publication import (
    bootstrap,
    publish,
)
from test_v2_certified_market_publication import (
    publication as publication,  # noqa: PLC0414
)
from test_v2_shared_market import shared  # noqa: F401

from services.v2_shared_market import IncrementalCandles, MarketPolicy, SharedMarketHub
from tests.support.v2_admission import database  # noqa: F401
from v2_core.evidence import canonical

CLOSED = 1_800_000_000_000


class Cache:
    def __init__(self):
        self.calls, self.error = [], None
        self.payload = canonical(
            {
                "environment": "SANDBOX",
                "symbol": "BTCUSDT",
                "bars": [{"t": CLOSED - 60000}],
            }
        )

    def hget(self, key, field):
        self.calls.append(("hget", key, field))
        return self.payload

    def hmget(self, key, fields):
        self.calls.append(("hmget", key, fields))
        if self.error:
            raise self.error
        return [str(CLOSED).encode(), b"unused", self.payload.encode()]


class Certificates:
    def __init__(self):
        self.calls, self.error, self.result = [], None, object()

    def verify_prior(self, target, **kwargs):
        self.calls.append((target, kwargs))
        if self.error:
            raise self.error
        return self.result

    def extend(self, *_args, **_kwargs):
        raise AssertionError("disabled/absent proof must not be extended")


def candles(certificates=None):
    cache = Cache()
    subject = IncrementalCandles(
        SimpleNamespace(environment="SANDBOX"),
        cache,
        SimpleNamespace(environment="SANDBOX"),
        certificates=certificates,
    )
    return subject, cache


def test_default_off_preserves_original_hget_and_never_reads_optional_proof():
    subject, cache = candles()
    assert subject.plan_read("BTCUSDT", CLOSED)["archived_prior"] is None
    assert [row[0] for row in cache.calls] == ["hget"]
    assert not subject.certificate_cycle_enabled


@pytest.mark.parametrize("where", ["redis", "pg"])
@pytest.mark.parametrize("error", [TimeoutError, ValueError])
def test_one_optional_port_failure_disables_remainder_of_cycle(where, error):
    certificate = Certificates()
    subject, cache = candles(certificate)
    if where == "redis":
        cache.error = error("optional transport")
    else:
        certificate.error = error("optional transport")
    assert subject.plan_read("BTCUSDT", CLOSED)["archived_prior"] is None
    assert not subject.certificate_cycle_enabled
    calls = (len(certificate.calls), sum(call[0] == "hmget" for call in cache.calls))
    assert subject.plan_read("BTCUSDT", CLOSED)["archived_prior"] is None
    assert (
        len(certificate.calls),
        sum(call[0] == "hmget" for call in cache.calls),
    ) == calls
    assert subject.certificate_after_archive({"archived_prior": object()}) is None
    assert sum(call[0] == "hget" for call in cache.calls) == 2
    subject.begin_certificate_cycle()
    cache.error = certificate.error = None
    assert subject.plan_read("BTCUSDT", CLOSED)["archived_prior"] is certificate.result
    assert subject.certificate_cycle_enabled


def test_missing_proof_is_per_symbol_and_does_not_open_cycle_circuit():
    certificate = Certificates()
    certificate.result = None
    subject, cache = candles(certificate)
    for _ in range(2):
        assert subject.plan_read("BTCUSDT", CLOSED)["archived_prior"] is None
    assert subject.certificate_cycle_enabled and len(certificate.calls) == 2
    assert [row[0] for row in cache.calls] == ["hmget", "hmget"]


def test_real_redis_bytes_are_decoded_exactly_for_prior_authentication():
    certificate = Certificates()
    subject, cache = candles(certificate)
    assert subject.plan_read("BTCUSDT", CLOSED)["archived_prior"] is certificate.result
    assert certificate.calls == [
        ("BTCUSDT", {"version": str(CLOSED), "payload": cache.payload})
    ]


@pytest.mark.parametrize("where", ["redis", "pg"])
def test_read_cancellation_is_not_swallowed(where):
    certificate = Certificates()
    subject, cache = candles(certificate)
    if where == "redis":
        cache.error = KeyboardInterrupt()
    else:
        certificate.error = KeyboardInterrupt()
    with pytest.raises(KeyboardInterrupt):
        subject.plan_read("BTCUSDT", CLOSED)
    assert not any(row[0] == "hget" for row in cache.calls)


def test_standalone_prepare_starts_a_new_one_symbol_cycle(monkeypatch):
    subject, _ = candles(Certificates())
    subject.disable_certificate_cycle()
    states = []
    monkeypatch.setattr(
        subject,
        "plan_read",
        lambda *_: states.append(subject.certificate_cycle_enabled) or {},
    )
    monkeypatch.setattr(subject, "fetch_read", lambda _: [])
    monkeypatch.setattr(subject, "finish_read", lambda *_: "prepared")
    assert subject.prepare("BTCUSDT", CLOSED) == "prepared" and states == [True]


class Connection:
    def __init__(self):
        self.calls = []
        self.settings = ("30s", "5s")
        self.rollbacks = 0

    def execute(self, sql, arguments=None):
        self.calls.append((sql, arguments))
        if sql.startswith("SELECT current_setting"):
            return SimpleNamespace(fetchone=lambda: self.settings)
        if sql == "SET LOCAL statement_timeout='200ms'":
            self.settings = ("200ms", self.settings[1])
        elif sql == "SET LOCAL lock_timeout='100ms'":
            self.settings = (self.settings[0], "100ms")
        elif sql.startswith("SELECT set_config"):
            self.settings = arguments
        return None

    @contextmanager
    def transaction(self):
        before = self.settings
        try:
            yield self
        except BaseException:
            self.settings = before
            self.rollbacks += 1
            raise


def head_hub(write):
    subject, _ = candles(Certificates())
    conn = Connection()

    @contextmanager
    def connect():
        yield conn

    hub = object.__new__(SharedMarketHub)
    hub.connect, hub.candles = connect, subject
    hub.candle_certificates = SimpleNamespace(write=write)
    hub.clock, hub.environment = lambda: CLOSED, "SANDBOX"
    hub.stop_requested, hub.collect_workers = lambda: False, 1
    return hub, conn


@pytest.mark.parametrize("result", [True, False])
def test_success_or_cas_refusal_restores_original_timeouts(result):
    writes = []

    def write(conn, _proof):
        writes.append(conn.settings)
        return result

    hub, conn = head_hub(write)
    hub._head("BTCUSDT", CLOSED, "CURRENT", "OK", "frame", object())
    assert writes == [("200ms", "100ms")]
    assert conn.settings == ("30s", "5s") and conn.rollbacks == 0
    assert hub.candles.certificate_cycle_enabled
    assert conn.calls[0][0].startswith("INSERT INTO v2_market_symbol_heads")


def test_optional_write_fault_rolls_back_savepoint_and_disables_all_later_proofs():
    writes = []

    def write(conn, _proof):
        writes.append(conn.settings)
        raise TimeoutError("optional table unavailable")

    hub, conn = head_hub(write)
    hub._head("BTCUSDT", CLOSED, "CURRENT", "OK", "frame", object())
    assert writes == [("200ms", "100ms")]
    assert conn.settings == ("30s", "5s") and conn.rollbacks == 1
    assert not hub.candles.certificate_cycle_enabled
    hub._head("ETHUSDT", CLOSED, "CURRENT", "OK", "frame2", object())
    assert len(writes) == 1
    assert (
        sum(
            sql.startswith("INSERT INTO v2_market_symbol_heads")
            for sql, _ in conn.calls
        )
        == 2
    )
    hub.candles.begin_certificate_cycle()
    hub._head("BTCUSDT", CLOSED, "CURRENT", "OK", "frame", object())
    assert len(writes) == 2


def test_hub_begins_one_new_certificate_cycle_before_market_work(monkeypatch):
    hub, _conn = head_hub(lambda *_: None)
    hub.candles.disable_certificate_cycle()

    def halt_before_any_io(*_):
        assert hub.candles.certificate_cycle_enabled
        raise RuntimeError("pure test boundary")

    monkeypatch.setattr(MarketPolicy, "read", halt_before_any_io)
    with pytest.raises(RuntimeError, match="pure test boundary"):
        hub.run_once()


def test_write_cancellation_propagates_through_savepoint():
    def cancel(*_):
        raise KeyboardInterrupt()

    hub, conn = head_hub(cancel)
    with pytest.raises(KeyboardInterrupt):
        hub._head("BTCUSDT", CLOSED, "CURRENT", "OK", "frame", object())
    assert conn.settings == ("30s", "5s") and conn.rollbacks == 1


def test_real_optional_statement_timeout_preserves_head_and_limits_later_proofs(
    publication, monkeypatch
):
    case = publication
    first, _ = publish(case)
    bootstrap(case, first)
    calls = []

    def slow(conn, _proof):
        calls.append(
            conn.execute(
                "SELECT current_setting('statement_timeout'),current_setting('lock_timeout')"
            ).fetchone()
        )
        conn.execute("SELECT pg_sleep(0.35)")
        raise AssertionError("the 200ms optional timeout did not fire")

    monkeypatch.setattr(case.cert, "write", slow)
    case.public.now += 60000
    second, proof = publish(case)
    assert proof is not None and calls == [("200ms", "100ms")]
    assert not case.hub.candles.certificate_cycle_enabled
    with case.db() as conn:
        assert conn.execute(
            "SELECT observed_at_ms,status FROM v2_market_symbol_heads "
            "WHERE environment='SANDBOX' AND symbol='BTCUSDT'"
        ).fetchone() == (second["observed"], "CURRENT")
    case.hub._head(
        "BTCUSDT",
        second["observed"],
        "CURRENT",
        "OK",
        second["frame"]["frame_id"],
        proof,
    )
    assert len(calls) == 1


@pytest.mark.parametrize("settings", [("0", "0"), ("30s", "5s")])
def test_real_successful_optional_write_restores_outer_transaction_settings(
    publication, monkeypatch, settings
):
    case = publication
    first, _ = publish(case)
    bootstrap(case, first)
    connection = case.hub.connect
    inspected = []

    @contextmanager
    def inspect():
        with connection() as conn:
            conn.execute(
                "SELECT set_config('statement_timeout',%s,true),"
                "set_config('lock_timeout',%s,true)",
                settings,
            )
            before = conn.execute(
                "SELECT current_setting('statement_timeout'),current_setting('lock_timeout')"
            ).fetchone()
            yield conn
            after = conn.execute(
                "SELECT current_setting('statement_timeout'),current_setting('lock_timeout')"
            ).fetchone()
            inspected.append((before, after))

    monkeypatch.setattr(case.hub, "connect", inspect)
    case.public.now += 60000
    second, proof = publish(case)
    assert proof is not None
    assert inspected == [(settings, settings)]
    assert case.cert.read_head("BTCUSDT")["observed_at_ms"] == second["observed"]
