"""Pure demand bounds/rollback tests; no live DB, exchange, or market writes."""

import json
from contextlib import contextmanager
from threading import Event
from types import SimpleNamespace
from uuid import uuid4

import pytest

from services import v2_strategy_candidate_producer as producer_module
from services.v2_management_runtime import ManagementBinding
from services.v2_strategy_market_demand import BoundedMarketDemand, MarketRefreshPolicy
from v2_core.account_risk import AccountScope

NOW = 1800000000000


class Rows:
    def __init__(self, row=None):
        self.row = row

    def fetchone(self):
        return self.row


class Database:
    def __init__(self, **demands):
        self.demands = demands
        self.events = []
        self.times = [NOW, NOW]
        self.locked = True
        self.failure = None
        self.before_insert = lambda: None
        self.after_insert = lambda: None

    @contextmanager
    def connect(self):
        self.events.append("BEGIN")
        before = dict(self.demands)
        try:
            yield self
        except BaseException:
            self.demands = before
            self.events.append("ROLLBACK")
            raise
        else:
            self.events.append("COMMIT")

    def execute(self, sql, params=()):
        self.events.append((sql, params))
        if sql.startswith("SET LOCAL"):
            return Rows()
        if "pg_try_advisory_xact_lock" in sql:
            return Rows((self.locked,))
        if "clock_timestamp" in sql:
            return Rows((self.times.pop(0),))
        if sql.startswith("SELECT expires_at_ms"):
            deadline = self.demands.get(params[0])
            return Rows(None if deadline is None else (deadline,))
        if sql.startswith("SELECT count(*)"):
            now, limit = params
            return Rows((min(limit, sum(v > now for v in self.demands.values())),))
        if sql.startswith("INSERT INTO v2_market_demands"):
            self.before_insert()
            if self.failure:
                raise self.failure
            target, deadline, renew_before = params
            if target in self.demands and self.demands[target] > renew_before:
                return Rows()
            self.demands[target] = deadline
            self.after_insert()
            return Rows((target,))
        pytest.fail("unexpected SQL in pure fake")


def scene(db=None, **policy):
    db = Database() if db is None else db
    stop = Event()
    binding = ManagementBinding(
        AccountScope("BINANCE", "refresh-qa", "SANDBOX", "FUTURES"),
        str(uuid4()),
        str(uuid4()),
        1,
        1,
        str(uuid4()),
    )

    def fence(conn, *, scope, operation):
        assert conn is db and scope == binding.scope and operation == "OPEN"
        db.events.append("FENCE")

    guard = SimpleNamespace(_args=binding.guard_args, require_transaction=fence)
    demand = BoundedMarketDemand(
        db.connect,
        binding=binding,
        guard=guard,
        stop=stop,
        policy=MarketRefreshPolicy(**policy),
    )
    return demand, db, guard, stop


def request(demand, target="BTCUSDT", **changes):
    return demand.request(
        target,
        **{
            "observed_at_ms": NOW - 60000,
            "expires_at_ms": NOW + 90000,
            **changes,
        },
    )


def test_short_ttl_and_open_fence_precede_serialized_bounded_write():
    demand, db, _, _ = scene()
    assert request(demand) == "REQUESTED"
    assert db.demands == {"BTCUSDT": NOW + 30000}
    assert db.events[0] == "BEGIN" and db.events[-1] == "COMMIT"
    statements = [item[0] for item in db.events if type(item) is tuple]
    assert statements[:2] == [
        "SET LOCAL lock_timeout='50ms'",
        "SET LOCAL statement_timeout='250ms'",
    ]
    lock = next(
        i
        for i, item in enumerate(db.events)
        if type(item) is tuple and "pg_try_advisory" in item[0]
    )
    assert db.events.index("FENCE") < lock
    assert "LIMIT %s" in next(s for s in statements if s.startswith("SELECT count"))


def test_signal_deadline_caps_ttl_and_unicode_contract_is_supported():
    demand, db, _, _ = scene()
    assert request(demand, "牛来USDT", expires_at_ms=NOW + 1200) == "REQUESTED"
    assert db.demands == {"牛来USDT": NOW + 1200}


def test_existing_legacy_or_typed_demand_never_extended_or_shortened():
    demand, db, _, _ = scene(Database(BTCUSDT=NOW + 900000))
    assert request(demand) == "ALREADY_REQUESTED"
    assert db.demands["BTCUSDT"] == NOW + 900000
    assert not any(type(e) is tuple and e[0].startswith("INSERT") for e in db.events)


@pytest.mark.parametrize(
    "elapsed,outcome", [(0, "COOLDOWN"), (59999, "COOLDOWN"), (60000, "REQUESTED")]
)
def test_expiry_cooldown_prevents_permanent_renewal(elapsed, outcome):
    demand, db, _, _ = scene(Database(BTCUSDT=NOW - elapsed))
    assert request(demand) == outcome
    assert db.demands["BTCUSDT"] == (
        NOW + 30000 if outcome == "REQUESTED" else NOW - elapsed
    )


def test_cap_counts_all_active_demands_without_eviction():
    demand, db, _, _ = scene(
        Database(ETHUSDT=NOW + 1, SOLUSDT=NOW + 60000), max_active=2
    )
    before = dict(db.demands)
    assert request(demand) == "CAPACITY"
    assert db.demands == before


def test_expired_entries_do_not_consume_active_cap():
    demand, db, _, _ = scene(Database(ETHUSDT=NOW, SOLUSDT=NOW - 1), max_active=1)
    assert request(demand) == "REQUESTED"
    assert db.demands["BTCUSDT"] == NOW + 30000


def test_contending_environment_hint_does_not_wait():
    demand, db, _, _ = scene()
    db.locked = False
    assert request(demand) == "BUSY"
    assert db.times == [NOW, NOW] and db.demands == {}


@pytest.mark.parametrize(
    "changes",
    [
        {"observed_at_ms": NOW + 1},
        {"expires_at_ms": NOW},
    ],
)
def test_source_signal_must_still_be_current(changes):
    demand, db, _, _ = scene()
    assert request(demand, **changes) == "SIGNAL_NOT_CURRENT"
    assert not db.demands


@pytest.mark.parametrize("final_time", [NOW + 90000, NOW - 1])
def test_post_read_expiry_or_clock_regression_does_not_publish(final_time):
    demand, db, _, _ = scene()
    db.times = [NOW, final_time]
    assert request(demand) == "SIGNAL_NOT_CURRENT"
    assert not db.demands


def test_competing_legacy_update_cannot_be_overwritten_or_extended():
    demand, db, _, _ = scene(Database(BTCUSDT=NOW - 60001))
    db.before_insert = lambda: db.demands.update(BTCUSDT=NOW + 180000)
    assert request(demand) == "ALREADY_REQUESTED"
    assert db.demands["BTCUSDT"] == NOW + 180000


def test_write_failure_is_rolled_back_and_not_swallowed_by_helper():
    demand, db, _, _ = scene()
    db.failure = RuntimeError("private database diagnostic")
    with pytest.raises(RuntimeError):
        request(demand)
    assert db.demands == {} and db.events[-1] == "ROLLBACK"


def test_stop_before_request_has_no_transaction():
    demand, db, _, stop = scene()
    stop.set()
    assert request(demand) == "STOPPED"
    assert db.events == []


def test_stop_after_write_rolls_back():
    demand, db, _, stop = scene()
    db.after_insert = stop.set
    with pytest.raises(ValueError, match="TYPED_MARKET_REFRESH_STOPPED"):
        request(demand)
    assert db.demands == {} and db.events[-1] == "ROLLBACK"


def test_route_fence_failure_prevents_metadata_writes():
    demand, db, guard, _ = scene()

    def refused(*_a, **_kw):
        raise ValueError("EXECUTION_FENCED")

    guard.require_transaction = refused
    with pytest.raises(ValueError, match="EXECUTION_FENCED"):
        request(demand)
    assert db.demands == {} and db.events[-1] == "ROLLBACK"
    assert not any(type(e) is tuple and "v2_market_demands" in e[0] for e in db.events)


def test_changed_binding_is_rejected_before_opening_connection():
    demand, db, guard, _ = scene()
    guard._args = {**guard._args, "epoch": 2}
    with pytest.raises(ValueError, match="BINDING_CHANGED"):
        request(demand)
    assert db.events == []


@pytest.mark.parametrize(
    "policy",
    [
        {"max_active": 0},
        {"max_active": 129},
        {"max_active": True},
        {"ttl_ms": 999},
        {"ttl_ms": 60001},
        {"ttl_ms": True},
        {"cooldown_ms": 29999},
        {"cooldown_ms": 300001},
        {"cooldown_ms": True},
    ],
)
def test_policy_bounds(policy):
    with pytest.raises(ValueError, match="POLICY_INVALID"):
        MarketRefreshPolicy(**policy)


def producer_scene(monkeypatch, error, *, refresh=None, catalog_valid=True):
    """Only exercise prepare's ordered pre-market path; fake every I/O port."""
    calls = []
    snapshot = {
        "observed_at": NOW - 60000,
        "expires_at_ms": NOW + 90000,
        "symbol": "BTCUSDT",
        "signal": "STRUCTURE_SCAN",
    }
    state = SimpleNamespace(
        snapshot=snapshot,
        now_ms=NOW,
        environment="SANDBOX",
        receipt=None,
        candidate=None,
    )

    @contextmanager
    def write():
        calls.append("FENCE")
        yield None

    class Catalog:
        def __init__(self, *_a):
            pass

        def snapshot_contract(self, target, max_age_ms):
            assert target == "BTCUSDT"
            assert max_age_ms == 60000
            calls.append("CATALOG")
            return {"contract": {"valid": catalog_valid}}

    def rules(row, target):
        calls.append("RULES")
        if not row["valid"]:
            raise ValueError("STRATEGY_PRODUCER_MARKET_UNAVAILABLE")
        return {}

    def market(*_a, **_kw):
        calls.append("MARKET")
        raise error

    producer = object.__new__(producer_module.CandidateProducer)
    producer.stop = Event()
    producer._state = lambda _: state
    producer._read_connection = lambda: None
    producer._now = lambda: NOW
    producer.write = write
    producer.binding = SimpleNamespace(scope="SANDBOX")
    producer.instance_id = "causal-trend-v1"
    producer.registry = SimpleNamespace(resolve_entry=lambda _: None)
    producer.market = SimpleNamespace(read_latest=market)
    producer.market_max_age_ms = 90000
    producer.market_refresh = refresh
    # This __new__ fixture bypasses constructor-owned ports. Mirror the real
    # producer's per-job catalog instance, preserving the same call assertions.
    producer.catalog = Catalog()
    producer.source = "quant"
    monkeypatch.setattr(
        producer_module,
        "StrategyDeployments",
        lambda *_: SimpleNamespace(read=lambda *_: SimpleNamespace(mode="ACTIVE")),
    )
    monkeypatch.setattr(
        producer_module,
        "_policies",
        lambda _: (None, None, {"catalog_max_age_ms": 60000}),
    )
    monkeypatch.setattr(producer_module, "Catalog", Catalog)
    monkeypatch.setattr(producer_module, "_rules", rules)
    return producer, calls, snapshot


@pytest.mark.parametrize(
    "reason", ["CANDLE_ARCHIVE_STALE", "CANDLE_HISTORY_INCOMPLETE"]
)
def test_only_proven_missing_or_stale_market_requests_after_catalog_and_keeps_original(
    monkeypatch, capsys, reason
):
    requests = []
    refresh = SimpleNamespace(
        request=lambda target, **kw: requests.append((target, kw)) or "REQUESTED"
    )
    original = ValueError(reason)
    producer, calls, snapshot = producer_scene(monkeypatch, original, refresh=refresh)
    with pytest.raises(ValueError) as raised:
        producer.prepare(str(uuid4()))
    assert raised.value is original
    assert calls == ["FENCE", "CATALOG", "RULES", "MARKET"]
    assert requests == [
        (
            "BTCUSDT",
            {
                "observed_at_ms": snapshot["observed_at"],
                "expires_at_ms": snapshot["expires_at_ms"],
            },
        )
    ]
    diagnostic = json.loads(capsys.readouterr().out)
    assert diagnostic["status"] == "REQUESTED" and diagnostic["market_reason"] == reason
    assert diagnostic["execution_authorized"] is False


@pytest.mark.parametrize(
    "reason",
    [
        "CANDLE_ARCHIVE_READ_FAILED",
        "CANDLE_ARCHIVE_CONFLICT",
        "CANDLE_ARCHIVE_SCOPE",
        "CANDLE_READ_SETTINGS_UNVERIFIED",
    ],
)
def test_other_market_failures_never_generate_refresh(monkeypatch, reason):
    def forbidden(*_a, **_kw):
        pytest.fail("non-refreshable failure requested refresh")

    producer, _, _ = producer_scene(
        monkeypatch, ValueError(reason), refresh=SimpleNamespace(request=forbidden)
    )
    with pytest.raises(ValueError, match=reason):
        producer.prepare(str(uuid4()))


def test_failed_optional_hint_preserves_original_market_error_and_redacts(
    monkeypatch, capsys
):
    def failure(*_a, **_kw):
        raise RuntimeError("credential=DO_NOT_LOG_ME")

    original = ValueError("CANDLE_ARCHIVE_STALE")
    producer, _, _ = producer_scene(
        monkeypatch, original, refresh=SimpleNamespace(request=failure)
    )
    with pytest.raises(ValueError) as raised:
        producer.prepare(str(uuid4()))
    assert raised.value is original
    captured = capsys.readouterr().out
    assert json.loads(captured)["status"] == "UNAVAILABLE"
    assert "DO_NOT_LOG_ME" not in captured


def test_unlisted_catalog_never_reads_market_or_requests_refresh(monkeypatch):
    def forbidden(*_a, **_kw):
        pytest.fail("unlisted symbol requested refresh")

    producer, calls, _ = producer_scene(
        monkeypatch,
        ValueError("CANDLE_ARCHIVE_STALE"),
        refresh=SimpleNamespace(request=forbidden),
        catalog_valid=False,
    )
    with pytest.raises(ValueError, match="MARKET_UNAVAILABLE"):
        producer.prepare(str(uuid4()))
    assert calls == ["FENCE", "CATALOG", "RULES"]


def test_absent_optional_port_preserves_existing_market_failure(monkeypatch, capsys):
    original = ValueError("CANDLE_HISTORY_INCOMPLETE")
    producer, _, _ = producer_scene(monkeypatch, original)
    with pytest.raises(ValueError) as raised:
        producer.prepare(str(uuid4()))
    assert raised.value is original and capsys.readouterr().out == ""
