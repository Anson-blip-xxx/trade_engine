"""Bootstrap safety is verified without databases, credentials or exchange I/O."""

import copy
import json
import sys
from contextlib import contextmanager
from types import SimpleNamespace

import pytest

from scripts import v2_certify_market_cache as subject
from services.v2_strategy_market_reader import ClosedMarketBars
from v2_core.evidence import canonical, digest
from v2_core.symbols import shared_frame_id

CLOSED = 1_800_000_000_000
TARGET = "BTCUSDT"


class Scenario:
    def __init__(self, target=TARGET):
        self.target, self.now = target, 0.0
        self.head = {
            "environment": "SANDBOX", "symbol": target, "observed_at_ms": CLOSED,
            "status": "CURRENT", "frame_id": shared_frame_id("s3-shared-v6", target, CLOSED),
        }
        self.heads = [self.head, copy.deepcopy(self.head)]
        self.payload = {
            "environment": "SANDBOX", "symbol": target,
            "bars": [
                {"t": CLOSED - i * 60000, "o": "10", "h": "11", "l": "9",
                 "c": "10.5", "v": "8", "tbv": "4"}
                for i in range(1, 1441)
            ],
        }
        encoded = canonical(self.payload)
        self.values = [str(CLOSED), digest(encoded), encoded]
        self.cache_reads = [self.values, self.values.copy()]
        self.archived = self.archive_bars(list(reversed(self.payload["bars"])))
        self.head_calls, self.cache_calls, self.archive_calls, self.writes = [], [], [], []
        self.archive_error = self.write_error = None
        self.after_archive = self.after_head = self.after_cache = lambda: None
        self.write_result = True

    def archive_bars(self, rows, **changes):
        fields = {
            "symbol": self.target, "environment": "SANDBOX", "closed_at_ms": CLOSED,
            "available_at_ms": CLOSED + 10, "bars_json": json.dumps(rows),
        }
        return ClosedMarketBars(**(fields | changes))

    def read_head(self, target):
        self.head_calls.append(target)
        value = self.heads[min(len(self.head_calls) - 1, len(self.heads) - 1)]
        self.after_head()
        if isinstance(value, BaseException):
            raise value
        return value

    def hmget(self, key, fields):
        self.cache_calls.append((key, fields))
        value = self.cache_reads[min(len(self.cache_calls) - 1, len(self.cache_reads) - 1)]
        self.after_cache()
        if isinstance(value, BaseException):
            raise value
        return value

    def read(self, target, **kwargs):
        self.archive_calls.append((target, kwargs))
        self.after_archive()
        if self.archive_error:
            raise self.archive_error
        return self.archived

    def write(self, proof):
        self.writes.append(proof)
        if self.write_error:
            raise self.write_error
        return self.write_result

    def run(self, **changes):
        kwargs = {
            "read_head": self.read_head, "cache": self, "archive": self,
            "write_certificate": self.write,
            "select_symbols": lambda after, limit: [self.target],
            "symbols": [self.target], "clock_ms": lambda: CLOSED + 100,
            "monotonic": lambda: self.now,
        }
        return subject.certify_market_cache(**(kwargs | changes))


@pytest.mark.parametrize("write", [False, True])
@pytest.mark.parametrize("target", [TARGET, "牛来USDT"])
@pytest.mark.parametrize("as_bytes", [False, True])
def test_full_1440_archive_proof_requires_explicit_write(write, target, as_bytes):
    s = Scenario(target)
    if as_bytes:
        s.cache_reads = [[x.encode() for x in s.values]] * 2
    result = s.run(write_certificates=write)
    assert result == {
        "environment": "SANDBOX", "dry_run": not write, "selected": 1,
        "attempted": 1, "verified": 1, "written": int(write),
        "budget_exhausted": False, "reasons": {}, "next_after": "", "elapsed_ms": 0.0,
        "uncertified_only": False,
        "resume_progress": False, "progress_status": "DISABLED", "progress_revision": None,
    }
    assert s.archive_calls == [(target, {"closed_at_ms": CLOSED, "minutes": 1440})]
    assert s.cache_calls == [(f"v2:incremental:SANDBOX:{target}", subject._CACHE_FIELDS)] * 2
    assert s.head_calls == [target] * 2
    assert len(s.writes) == int(write)
    if write:
        assert s.writes[0].payload == s.values[2]
        assert s.writes[0].cache_digest == s.values[1]


@pytest.mark.parametrize("patch", [
    {"environment": "LIVE"}, {"symbol": "ETHUSDT"}, {"status": "RETRY"},
    {"observed_at_ms": True}, {"observed_at_ms": CLOSED + 1}, {"observed_at_ms": 0},
    {"frame_id": "bad"}, {"frame_id": "s3-shared-v6:ETHUSDT:1800000000000"},
    {"extra": "unexpected"}, {"frame_id": 7},
])
def test_invalid_head_never_reads_archive_or_writes(patch):
    s = Scenario()
    s.heads[0].update(patch)
    result = s.run(write_certificates=True)
    assert result["reasons"] == {"HEAD_READ": 1}
    assert not s.archive_calls and not s.writes


@pytest.mark.parametrize("value", [None, [], {}, RuntimeError("secret-private-dsn")])
def test_missing_or_failed_initial_head_is_bounded_failure(value):
    s = Scenario()
    s.heads[0] = value
    result = s.run(write_certificates=True)
    assert result["reasons"] == {"HEAD_READ": 1}
    assert "secret" not in json.dumps(result)
    assert not s.writes


@pytest.mark.parametrize("index,value", [
    (0, str(CLOSED - 60000)), (0, "0" + str(CLOSED)),
    (1, "a" * 64), (2, "{}"), (2, b"\xff"), (1, None),
])
def test_invalid_cache_cannot_claim_archive_authority(index, value):
    s = Scenario()
    s.cache_reads[0][index] = value
    result = s.run(write_certificates=True)
    assert result["verified"] == 0
    assert not s.archive_calls and not s.writes


@pytest.mark.parametrize("field,replacement", [
    ("o", "10.1"), ("h", "11.1"), ("l", "8.9"),
    ("c", "10.6"), ("v", "9"), ("tbv", "3"),
])
@pytest.mark.parametrize("index", [0, 719, 1439])
def test_any_archive_bar_field_difference_blocks_certificate(field, replacement, index):
    s = Scenario()
    rows = s.archived.bars
    rows[index][field] = replacement
    s.archived = s.archive_bars(rows)
    result = s.run(write_certificates=True)
    assert result["reasons"] == {"ARCHIVE_MISMATCH": 1}
    assert not s.writes


@pytest.mark.parametrize("bad", ["object", "short", "different_symbol", "different_time"])
def test_archive_result_must_be_exact_immutable_scope_and_complete_window(bad):
    s = Scenario()
    if bad == "object":
        s.archived = object()
    elif bad == "short":
        s.archived = s.archive_bars(s.archived.bars[-60:])
    elif bad == "different_symbol":
        s.archived = s.archive_bars(s.archived.bars, symbol="ETHUSDT")
    else:
        rows = s.archived.bars
        for row in rows:
            row["t"] -= 60000
        s.archived = s.archive_bars(rows, closed_at_ms=CLOSED - 60000)
    result = s.run(write_certificates=True)
    assert result["reasons"] == {"ARCHIVE_MISMATCH": 1}
    assert not s.writes


def test_archive_transport_error_does_not_echo_private_server_message():
    s = Scenario()
    s.archive_error = RuntimeError("private-server-password-and-query")
    result = s.run(write_certificates=True)
    assert result["reasons"] == {"ARCHIVE_READ": 1}
    assert "private" not in json.dumps(result) and not s.writes


def test_numerically_equal_but_different_archive_encoding_does_not_certify():
    s = Scenario()
    rows = s.archived.bars
    rows[0]["o"] = "10.0"
    s.archived = s.archive_bars(rows)
    result = s.run(write_certificates=True)
    assert result["reasons"] == {"ARCHIVE_MISMATCH": 1} and not s.writes


@pytest.mark.parametrize("read", [0, 1])
def test_either_atomic_cache_read_failure_is_safe(read):
    s = Scenario()
    s.cache_reads[read] = RuntimeError("private-redis-password")
    result = s.run(write_certificates=True)
    expected = "CACHE_READ" if read == 0 else "CACHE_RECHECK"
    assert result["reasons"] == {expected: 1}
    assert "private" not in json.dumps(result) and not s.writes


@pytest.mark.parametrize("field,value", [
    ("status", "RETRY"), ("observed_at_ms", CLOSED + 60000),
    ("frame_id", shared_frame_id("s3-shared-v5", TARGET, CLOSED)),
    ("environment", "LIVE"), ("symbol", "ETHUSDT"),
])
def test_fresh_second_head_rejects_any_identity_change(field, value):
    s = Scenario()
    s.heads[1][field] = value
    result = s.run(write_certificates=True)
    assert result["reasons"] == {"HEAD_RECHECK": 1}
    assert not s.writes


@pytest.mark.parametrize("field", [0, 1, 2])
def test_second_atomic_hmget_must_match_each_original_raw_field(field):
    s = Scenario()
    s.cache_reads[1][field] += " "
    result = s.run(write_certificates=True)
    assert result["reasons"] == {"CACHE_RECHECK": 1}
    assert not s.writes


def test_mutable_head_port_cannot_rewrite_earlier_observation():
    s = Scenario()
    s.heads[1] = s.heads[0]
    s.after_archive = lambda: s.heads[0].update(
        frame_id=shared_frame_id("s3-shared-v5", TARGET, CLOSED)
    )
    result = s.run(write_certificates=True)
    assert result["reasons"] == {"HEAD_RECHECK": 1} and not s.writes


def test_false_cas_is_not_success_and_write_exception_is_safe():
    s = Scenario()
    s.write_result = False
    result = s.run(write_certificates=True)
    assert result["verified"] == 1 and result["written"] == 0
    assert result["reasons"] == {"CERTIFICATE_CAS_REJECTED": 1}
    s = Scenario()
    s.write_error = RuntimeError("private-database-password")
    result = s.run(write_certificates=True)
    assert result["written"] == 0 and result["reasons"] == {"CERTIFICATE_CAS": 1}
    assert "private" not in json.dumps(result)


@pytest.mark.parametrize("stage", ["head", "archive", "head_recheck", "cache_recheck"])
def test_soft_budget_expiring_at_io_stage_prevents_any_new_write(stage):
    s = Scenario()

    def expire():
        s.now = 3.001

    if stage == "head":
        s.after_head = expire
    elif stage == "archive":
        s.after_archive = expire
    elif stage == "head_recheck":
        s.after_head = lambda: expire() if len(s.head_calls) == 2 else None
    else:
        s.after_cache = lambda: expire() if len(s.cache_calls) == 2 else None
    result = s.run(write_certificates=True)
    assert result["budget_exhausted"]
    assert result["reasons"] == {"ROUND_BUDGET_EXHAUSTED": 1}
    assert not s.writes


def test_late_proof_computation_cannot_write(monkeypatch):
    from v2_core import market_candle_certificates as certificates

    s = Scenario()
    real = certificates.bootstrap_from_archive

    def delayed(*args, **kwargs):
        result = real(*args, **kwargs)
        s.now = 3.1
        return result

    monkeypatch.setattr(certificates, "bootstrap_from_archive", delayed)
    result = s.run(write_certificates=True)
    assert result["budget_exhausted"] and not s.writes


def test_keyset_cursor_never_skips_unattempted_symbols_on_budget():
    s = Scenario()
    s.after_archive = lambda: setattr(s, "now", 3.1)
    result = s.run(symbols=None, after="AAAUSDT",
                   select_symbols=lambda after, limit: [TARGET, "ETHUSDT"])
    assert result["selected"] == 2 and result["attempted"] == 1
    assert result["next_after"] == TARGET


def test_expired_before_selection_does_not_read_any_ports():
    s = Scenario()
    ticks = iter([0, 4, 4])
    result = s.run(monotonic=lambda: next(ticks))
    assert result["budget_exhausted"] and result["attempted"] == 0
    assert not s.head_calls


@pytest.mark.parametrize("changes", [
    {"limit": 0}, {"limit": 17}, {"limit": True}, {"budget_ms": 0},
    {"budget_ms": 3001}, {"budget_ms": True}, {"write_certificates": 1},
    {"symbols": [TARGET] * 2}, {"symbols": [f"S{i}USDT" for i in range(17)]},
    {"symbols": [TARGET], "after": "AAAUSDT"}, {"after": False},
    {"uncertified_only": 1}, {"uncertified_only": True},
    {"resume_progress": 1}, {"resume_progress": True},
])
def test_unbounded_or_ambiguous_inputs_fail_before_any_io(changes):
    s = Scenario()
    with pytest.raises(ValueError):
        s.run(**changes)
    assert not s.head_calls and not s.archive_calls and not s.writes


def test_sixteen_is_hard_per_round_limit_and_failures_do_not_stop_next_symbol():
    s = Scenario()
    symbols = [f"S{i}USDT" for i in range(16)]
    result = s.run(symbols=symbols)
    assert result["attempted"] == 16
    assert result["reasons"] == {"HEAD_READ": 16}
    assert not s.writes


def test_failed_symbol_does_not_block_later_verified_symbol():
    s = Scenario()
    real = s.read_head

    def read_head(target):
        if target == "AAAUSDT":
            raise RuntimeError("public-symbol-unavailable")
        return real(target)

    result = s.run(symbols=["AAAUSDT", TARGET], read_head=read_head, write_certificates=True)
    assert result["attempted"] == 2 and result["written"] == 1
    assert result["reasons"] == {"HEAD_READ": 1}


class FakeConnection:
    def __init__(self, row=None, rows=()):
        self.calls, self.row, self.rows = [], row, rows

    def execute(self, query, args=None):
        self.calls.append((query, args))
        return self

    def fetchone(self):
        return self.row

    def fetchall(self):
        return self.rows


def test_pg_reads_use_fresh_readonly_transactions_and_physical_limits():
    s = Scenario()
    connections = []

    @contextmanager
    def connect():
        conn = FakeConnection(row=tuple(s.head[key] for key in subject._HEAD_FIELDS),
                              rows=[(TARGET,)])
        connections.append(conn)
        yield conn

    port = subject.PostgresBootstrapPort(connect)
    assert port.head(TARGET) == s.head
    assert port.head(TARGET) == s.head
    assert port.symbols("AAAUSDT", 16) == [TARGET]
    assert len(connections) == 3
    for conn in connections:
        queries = [query for query, _ in conn.calls]
        assert queries[:3] == ["SET TRANSACTION READ ONLY",
                               "SET LOCAL statement_timeout TO '2s'",
                               "SET LOCAL lock_timeout TO '100ms'"]
        assert "LIMIT " in queries[-1] and "environment='SANDBOX'" in queries[-1]
        assert "FOR UPDATE" not in queries[-1] and "account" not in queries[-1]
    assert connections[-1].calls[-1][1] == ("AAAUSDT", 16)


def test_pg_write_uses_one_bounded_caller_owned_transaction(monkeypatch):
    from v2_core import market_candle_certificates as certificates

    conn, events = FakeConnection(), []

    @contextmanager
    def connect():
        events.append("begin")
        yield conn
        events.append("commit")

    class Store:
        def __init__(self, connection, environment):
            assert connection is connect and environment == "SANDBOX"

        def write(self, connection, proof):
            assert connection is conn and proof == "validated-proof"
            assert events == ["begin"]
            events.append("cas")
            return False

    monkeypatch.setattr(certificates, "MarketCandleCertificates", Store)
    assert subject.PostgresBootstrapPort(connect).write("validated-proof") is False
    assert events == ["begin", "cas", "commit"]
    assert conn.calls == [
        ("SET LOCAL statement_timeout TO '2s'", None),
        ("SET LOCAL lock_timeout TO '100ms'", None),
    ]


def test_uncertified_selection_is_exact_current_head_keyset_not_blanket_missing_symbol():
    conn = FakeConnection(rows=[(TARGET,)])

    @contextmanager
    def connect():
        yield conn

    assert subject.PostgresBootstrapPort(connect).symbols(
        "AAAUSDT", 16, uncertified_only=True
    ) == [TARGET]
    query, values = conn.calls[-1]
    assert values == ("AAAUSDT", 16)
    assert "h.environment='SANDBOX'" in query and "h.status='CURRENT'" in query
    assert "h.symbol>%s" in query and "ORDER BY h.symbol LIMIT %s" in query
    assert "NOT EXISTS" in query and "c.environment=h.environment" in query
    assert "c.symbol=h.symbol" in query and "c.observed_at_ms=h.observed_at_ms" in query
    assert "c.frame_id=h.frame_id LIMIT 1" in query
    assert conn.calls[0] == ("SET TRANSACTION READ ONLY", None)


def test_fully_certified_selection_makes_zero_archive_cache_head_or_write_calls():
    s = Scenario()
    selections = []

    def select(after, limit, *, uncertified_only):
        selections.append((after, limit, uncertified_only))
        return []

    result = s.run(symbols=None, after="AAAUSDT", uncertified_only=True,
                   select_symbols=select, write_certificates=True)
    assert selections == [("AAAUSDT", 16, True)]
    assert result["selected"] == result["attempted"] == result["written"] == 0
    assert result["uncertified_only"] and result["next_after"] == "AAAUSDT"
    assert not s.head_calls and not s.cache_calls and not s.archive_calls and not s.writes


def test_uncertified_selection_preserves_full_archive_proof_and_cas():
    s = Scenario()
    result = s.run(symbols=None, uncertified_only=True,
                   select_symbols=lambda after, limit, **kw: [TARGET],
                   write_certificates=True)
    assert result["written"] == 1 and result["next_after"] == TARGET
    assert len(s.head_calls) == len(s.cache_calls) == 2
    assert len(s.archive_calls) == len(s.writes) == 1


def progress_run(s, *, revision=7, after="AAAUSDT", **changes):
    advances = []

    def advance(*args):
        advances.append(args)
        return True

    result = s.run(**({
        "symbols": None, "uncertified_only": True, "write_certificates": True,
        "resume_progress": True, "read_progress": lambda: (revision, after),
        "advance_progress": advance,
        "select_symbols": lambda cursor, limit, **kwargs: [TARGET],
    } | changes))
    return result, advances


@pytest.mark.parametrize("failure", ["none", "bad_head", "bad_archive", "budget"])
def test_progress_advances_every_attempt_even_invalid_or_over_budget(failure):
    s = Scenario()
    if failure == "bad_head":
        s.heads[0] = None
    elif failure == "bad_archive":
        s.archive_error = ValueError("unavailable")
    elif failure == "budget":
        s.after_archive = lambda: setattr(s, "now", 3.5)
    result, advances = progress_run(s)
    assert result["progress_status"] == "ADVANCED" and result["progress_revision"] == 7
    assert advances == [(7, "AAAUSDT", TARGET)]
    assert result["written"] == int(failure == "none")
    assert result["budget_exhausted"] is (failure == "budget")


def test_progress_empty_page_wraps_without_any_symbol_io():
    s = Scenario()
    result, advances = progress_run(s, after="ZZZUSDT",
                                   select_symbols=lambda *args, **kwargs: [])
    assert advances == [(7, "ZZZUSDT", "")]
    assert result["next_after"] == "" and result["progress_status"] == "ADVANCED"
    assert not s.head_calls and not s.archive_calls and not s.writes


def test_progress_does_not_skip_selected_but_unattempted_page():
    s = Scenario()

    def select(*args, **kwargs):
        s.now = 3.1
        return [TARGET, "ETHUSDT"]

    result, advances = progress_run(s, select_symbols=select)
    assert result["selected"] == 2 and result["attempted"] == 0
    assert result["budget_exhausted"] and result["next_after"] == "AAAUSDT"
    assert not advances and not s.head_calls


@pytest.mark.parametrize("value", [None, (True, ""), (0, None), (0, "bad"), (0,), (-1, "")])
def test_progress_missing_or_invalid_stops_auxiliary_round_without_any_market_io(value):
    s = Scenario()
    result, advances = progress_run(s, read_progress=lambda: value)
    assert result["progress_status"] == "READ_FAILED"
    assert result["reasons"] == {"PROGRESS_READ": 1}
    assert not advances and not s.head_calls and not s.writes


def test_progress_read_transport_failure_is_sanitized():
    s = Scenario()

    def failed():
        raise RuntimeError("private-connection-string")

    result, advances = progress_run(s, read_progress=failed)
    assert result["progress_status"] == "READ_FAILED"
    assert "private" not in json.dumps(result) and not advances


@pytest.mark.parametrize("failure", ["conflict", "exception"])
def test_progress_cas_failure_does_not_erase_previously_committed_certificate(failure):
    s = Scenario()

    def advance(*args):
        if failure == "exception":
            raise RuntimeError("private-dsn")
        return False

    result, _ = progress_run(s, advance_progress=advance)
    assert result["written"] == 1 and len(s.writes) == 1
    assert result["progress_status"] == ("CONFLICT" if failure == "conflict" else "WRITE_FAILED")
    assert "private" not in json.dumps(result)


def test_progress_sql_is_short_fresh_read_and_cas_without_cross_io_locks():
    connections = []

    @contextmanager
    def connect():
        conn = FakeConnection(row=(7, "AAAUSDT") if not connections else (8,))
        connections.append(conn)
        yield conn

    port = subject.PostgresBootstrapPort(connect)
    assert port.progress() == (7, "AAAUSDT")
    assert port.advance(7, "AAAUSDT", TARGET)
    assert len(connections) == 2
    for conn in connections:
        assert ("SET LOCAL statement_timeout TO '200ms'", None) in conn.calls
        assert ("SET LOCAL lock_timeout TO '100ms'", None) in conn.calls
        assert not any("FOR UPDATE" in q for q, _ in conn.calls)
    update, params = connections[1].calls[-1]
    assert "revision=%s AND after_symbol=%s" in update
    assert params == (TARGET, 7, "AAAUSDT")


@pytest.mark.parametrize("args", [
    ["--resume-progress"], ["--resume-progress", "--write-certificates"],
    ["--resume-progress", "--uncertified-only"],
    ["--resume-progress", "--uncertified-only", "--write-certificates", "--after", TARGET],
])
def test_resume_cli_requires_explicit_unambiguous_write_authority_before_io(args):
    with pytest.raises(ValueError, match="PROGRESS_REQUIRES"):
        subject.main(args)


def test_cli_defaults_to_dry_run_and_does_not_accept_live_or_two_selectors():
    parser = subject.argument_parser()
    args = parser.parse_args([])
    assert not args.write_certificates and args.limit == 16 and args.budget_ms == 3000
    with pytest.raises(SystemExit):
        parser.parse_args(["--environment", "LIVE"])
    with pytest.raises(SystemExit):
        parser.parse_args(["--symbols", TARGET, "--after", "AAAUSDT"])


def test_cli_help_needs_no_network(capsys):
    with pytest.raises(SystemExit) as exc:
        subject.main(["--help"])
    assert exc.value.code == 0
    assert "--write-certificates" in capsys.readouterr().out


@pytest.mark.parametrize("write", [False, True])
def test_main_uses_only_local_sandbox_ports_and_preserves_original_reader_limits(
    monkeypatch, capsys, write
):
    from redis.backoff import NoBackoff
    from redis.retry import Retry

    cache_settings, client_settings, reader_settings, calls = [], [], [], []
    cache = SimpleNamespace(close=lambda: calls.append("cache-close"))
    client = SimpleNamespace(close=lambda: calls.append("client-close"))

    def redis_factory(**kwargs):
        cache_settings.append(kwargs)
        return cache

    def client_factory(**kwargs):
        client_settings.append(kwargs)
        return client

    def reader_factory(value, **kwargs):
        assert value is client
        reader_settings.append(kwargs)
        return SimpleNamespace(read=lambda *a, **kw: (a, kw))

    def certify(**kwargs):
        assert kwargs["cache"] is cache and client_settings == []
        assert kwargs["write_certificates"] is write
        assert kwargs["symbols"] == [TARGET] and kwargs["limit"] == 16
        for _ in range(2):
            assert kwargs["archive"].read(TARGET, closed_at_ms=CLOSED) == (
                (TARGET,), {"closed_at_ms": CLOSED}
            )
        return {"dry_run": not write, "written": 0}

    monkeypatch.setitem(sys.modules, "redis", SimpleNamespace(Redis=redis_factory))
    monkeypatch.setitem(sys.modules, "clickhouse_connect",
                        SimpleNamespace(get_client=client_factory))
    monkeypatch.setattr(subject, "ClosedMarketReader", reader_factory)
    monkeypatch.setattr(subject, "certify_market_cache", certify)
    args = ["--symbols", TARGET] + (["--write-certificates"] if write else [])
    assert subject.main(args) == 0
    assert json.loads(capsys.readouterr().out)["dry_run"] is not write
    assert calls == ["cache-close", "client-close"]
    retry = cache_settings[0].pop("retry")
    assert type(retry) is Retry and retry._retries == 0
    assert type(retry._backoff) is NoBackoff
    assert cache_settings == [{
        "unix_socket_path": "/var/lib/trade-engine-v2/redis.sock",
        "socket_connect_timeout": 0.2, "socket_timeout": 0.2, "retry_on_timeout": False,
    }]
    assert client_settings == [{
        "host": "127.0.0.1", "port": 18123, "database": "trade_v2_testnet",
        "username": "tradev2strategy", "password": "", "connect_timeout": 1,
        "send_receive_timeout": 5, "query_limit": 0, "query_retries": 0,
    }]
    assert set(reader_settings[0]) == {"clock_ms"}


def test_main_empty_uncertified_page_never_constructs_ch_client(monkeypatch, capsys):
    calls = []

    def forbidden(*args, **kwargs):
        raise AssertionError("EMPTY_PAGE_MUST_NOT_CONTACT_ARCHIVE")

    monkeypatch.setitem(sys.modules, "redis", SimpleNamespace(
        Redis=lambda **kwargs: SimpleNamespace(close=lambda: calls.append("cache-close"))
    ))
    monkeypatch.setitem(sys.modules, "clickhouse_connect", SimpleNamespace(get_client=forbidden))
    monkeypatch.setattr(subject, "ClosedMarketReader", forbidden)
    monkeypatch.setattr(subject.PostgresBootstrapPort, "symbols", lambda *a, **kw: [])
    assert subject.main(["--uncertified-only"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["selected"] == result["attempted"] == result["written"] == 0
    assert calls == ["cache-close"]


@pytest.mark.parametrize("failure", ["client", "reader", "round", "cache_close"])
def test_main_lazy_archive_failure_closes_only_constructed_resources(monkeypatch, failure):
    calls = []

    def cache_close():
        calls.append("cache-close")
        if failure == "cache_close":
            raise RuntimeError("cache-close")

    def client_factory(**kwargs):
        calls.append("client-open")
        if failure == "client":
            raise RuntimeError("client")
        return SimpleNamespace(close=lambda: calls.append("client-close"))

    def reader_factory(*args, **kwargs):
        calls.append("reader-open")
        if failure == "reader":
            raise RuntimeError("reader")
        return SimpleNamespace(read=lambda *a, **kw: None)

    def certify(**kwargs):
        kwargs["archive"].read(TARGET)
        if failure == "round":
            raise RuntimeError("round")
        return {"written": 0}

    monkeypatch.setitem(sys.modules, "redis", SimpleNamespace(
        Redis=lambda **kwargs: SimpleNamespace(close=cache_close)
    ))
    monkeypatch.setitem(sys.modules, "clickhouse_connect",
                        SimpleNamespace(get_client=client_factory))
    monkeypatch.setattr(subject, "ClosedMarketReader", reader_factory)
    monkeypatch.setattr(subject, "certify_market_cache", certify)
    with pytest.raises(RuntimeError, match=failure.replace("_", "-")):
        subject.main(["--symbols", TARGET])
    assert calls.count("client-open") == 1
    assert calls.count("cache-close") == 1
    assert calls.count("client-close") == (failure != "client")
