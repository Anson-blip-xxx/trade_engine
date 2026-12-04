"""Pure checks: byte validation reuse is never listing/freshness authority."""

import json
from contextlib import contextmanager, nullcontext
from copy import deepcopy
from threading import Event
from types import SimpleNamespace
from uuid import uuid4

import pytest

import v2_core.shared_market as market
from services.v2_management_runtime import ManagementBinding
from v2_core.account_risk import AccountScope
from v2_core.evidence import canonical, digest
from v2_core.shared_market import Catalog
from v2_core.strategy_registry import StrategyRegistry, StrategySpec


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


class Database:
    def __init__(self, data=None):
        data = (
            {"BTCUSDT": {"supported": True, "filters": [{"tickSize": "0.1"}]}}
            if data is None
            else data
        )
        self.row = (100000, data, digest(canonical(data)))
        self.clock = 100000
        self.reads = 0
        self.clock_reads = 0
        self.failure = None

    @contextmanager
    def connect(self):
        yield self

    def execute(self, query, parameters):
        assert query == (
            "SELECT observed_at_ms,contracts,digest FROM v2_market_catalog WHERE environment=%s"
        )
        assert parameters in (("SANDBOX",), ("LIVE",))
        self.reads += 1
        if self.failure:
            raise self.failure
        return self

    def fetchone(self):
        return deepcopy(self.row)

    def now(self):
        self.clock_reads += 1
        return self.clock

    def catalog(self, environment="SANDBOX"):
        return Catalog(self.connect, environment, self.now)


@pytest.fixture
def validation_calls(monkeypatch):
    calls = []

    def counted(value):
        calls.append(deepcopy(value))
        return canonical(value)

    monkeypatch.setattr(market, "canonical", counted)
    return calls


def test_every_read_gets_full_db_row_and_clock_but_identical_bytes_validate_once(
    validation_calls,
):
    db = Database()
    catalog = db.catalog()
    results = [catalog.snapshot(1000) for _ in range(5)]
    assert len(validation_calls) == 1
    assert db.reads == db.clock_reads == 5
    assert all(result == results[0] for result in results)
    assert all(
        result["contracts"] is not results[0]["contracts"] for result in results[1:]
    )
    assert catalog._verified_catalog == (canonical(db.row[1]), db.row[2])
    assert all(type(value) is str for value in catalog._verified_catalog)


@pytest.mark.parametrize("now,age", [(101001, 1000), (99999, 1000), (100001, 0)])
def test_identical_bytes_never_cache_freshness_or_future_timestamps(
    now, age, validation_calls
):
    db = Database()
    catalog = db.catalog()
    catalog.snapshot(1000)
    db.clock = now
    with pytest.raises(ValueError, match="CONTRACT_CATALOG_STALE"):
        catalog.snapshot(age)
    assert db.reads == db.clock_reads == 2
    assert len(validation_calls) == 1


def test_new_observation_time_returned_from_db_not_prior_snapshot(validation_calls):
    db = Database()
    catalog = db.catalog()
    catalog.snapshot(1000)
    db.clock = 150000
    db.row = (150000, db.row[1], db.row[2])
    assert catalog.snapshot(1000)["observed_at_ms"] == 150000
    assert len(validation_calls) == 1


@pytest.mark.parametrize("failure", [None, RuntimeError("database unavailable")])
def test_db_absence_or_failure_never_falls_back_to_previous_listing(failure):
    db = Database()
    catalog = db.catalog()
    catalog.snapshot(1000)
    if failure:
        db.failure = failure
    else:
        db.row = None
    with pytest.raises(RuntimeError if failure else ValueError):
        catalog.snapshot(1000)
    assert db.reads == 2


def test_changed_listing_needs_new_canonical_digest_even_with_same_observed_time(
    validation_calls,
):
    db = Database()
    catalog = db.catalog()
    catalog.snapshot(1000)
    changed = {"BTCUSDT": {"supported": False, "filters": [{"tickSize": "0.2"}]}}
    db.row = (100000, changed, digest(canonical(changed)))
    result = catalog.snapshot(1000)
    assert result["contracts"] == changed
    assert len(validation_calls) == 2
    catalog.snapshot(1000)
    assert len(validation_calls) == 2


@pytest.mark.parametrize("change_payload", [False, True])
def test_digest_mismatch_cannot_replace_good_byte_proof(
    change_payload, validation_calls
):
    db = Database()
    catalog = db.catalog()
    catalog.snapshot(1000)
    good = deepcopy(db.row)
    if change_payload:
        db.row[1]["BTCUSDT"]["supported"] = False
    else:
        db.row = (db.row[0], db.row[1], "0" * 64)
    with pytest.raises(ValueError, match="CONTRACT_CATALOG_CORRUPT"):
        catalog.snapshot(1000)
    db.row = good
    catalog.snapshot(1000)
    assert len(validation_calls) == 2


@pytest.mark.parametrize("before,after", [(True, 1), (False, 0), (1, True), (0, False)])
def test_python_equal_bool_int_values_are_not_byte_equal(
    before, after, validation_calls
):
    db = Database({"value": before})
    catalog = db.catalog()
    catalog.snapshot(1000)
    changed = {"value": after}
    assert changed == db.row[1]  # A dict-equality cache would be unsafe here.
    db.row = (100000, changed, db.row[2])
    with pytest.raises(ValueError, match="CONTRACT_CATALOG_CORRUPT"):
        catalog.snapshot(1000)
    db.row = (100000, changed, digest(canonical(changed)))
    assert type(catalog.snapshot(1000)["contracts"]["value"]) is type(after)
    assert len(validation_calls) == 3


@pytest.mark.parametrize(
    "before,after",
    [
        ({"1": "a"}, {1: "a"}),
        ({"true": "a"}, {True: "a"}),
        ({"null": "a"}, {None: "a"}),
        ({"nested": {"1": "a"}}, {"nested": {1: "a"}}),
        ({"nested": [1, 2]}, {"nested": (1, 2)}),
    ],
)
def test_encoder_coercions_cannot_borrow_a_prior_validation(
    before, after, validation_calls
):
    db = Database(before)
    catalog = db.catalog()
    catalog.snapshot(1000)
    assert encoded(before) == encoded(after)
    db.row = (100000, after, db.row[2])
    with pytest.raises(ValueError, match="decimal strings instead of floats"):
        catalog.snapshot(1000)
    assert len(validation_calls) == 2


@pytest.mark.parametrize(
    "bad",
    [
        {"secret": "redacted-test-value"},
        {"nested": [{"API_key": "redacted-test-value"}]},
        {"nested": float("nan")},
        {"nested": float("inf")},
        {"nested": 0.5},
        {"nested": b"x"},
        {"nested": {1, 2}},
        {"nested": {1: "x", "a": "y"}},
    ],
)
def test_changed_or_unencodable_invalid_payload_uses_original_validator(
    bad, validation_calls
):
    db = Database()
    catalog = db.catalog()
    catalog.snapshot(1000)
    try:
        claimed_digest = digest(encoded(bad))
    except (TypeError, ValueError):
        claimed_digest = db.row[2]
    db.row = (100000, bad, claimed_digest)
    with pytest.raises(ValueError):
        catalog.snapshot(1000)
    assert len(validation_calls) == 2


def test_mutating_a_returned_listing_cannot_mutate_the_cached_byte_proof(
    validation_calls,
):
    db = Database()
    catalog = db.catalog()
    result = catalog.snapshot(1000)
    result["contracts"]["BTCUSDT"]["supported"] = False
    assert catalog.snapshot(1000)["contracts"]["BTCUSDT"]["supported"] is True
    assert len(validation_calls) == 1


def test_catalog_instances_do_not_share_validation_proofs(validation_calls):
    db = Database()
    first, second, live = db.catalog(), db.catalog(), db.catalog("LIVE")
    for catalog in (first, first, second, second, live, live):
        catalog.snapshot(1000)
    assert len(validation_calls) == 3
    assert db.reads == 6


def test_producer_reuses_catalog_only_within_its_own_job(monkeypatch):
    from services import v2_strategy_candidate_producer as producer_module

    made = []

    class ReachedCatalog(Exception):
        pass

    class ProbeCatalog:
        def __init__(self, connect, environment, clock, *, immutable_row_cache):
            assert immutable_row_cache is True
            self.connect, self.environment, self.clock = connect, environment, clock
            self.calls = []
            made.append(self)

        def snapshot_contract(self, target, age):
            self.calls.append((target, age))
            raise ReachedCatalog

    monkeypatch.setattr(producer_module, "Catalog", ProbeCatalog)
    scope = AccountScope("BINANCE", "qa-catalog-cache", "SANDBOX", "FUTURES")
    binding = ManagementBinding(scope, str(uuid4()), str(uuid4()), 1, 1, str(uuid4()))
    spec = StrategySpec("qa", "v1", "qa-plan", "qa-entry", "qa-exit")
    registry = StrategyRegistry(
        [spec],
        entry_handlers=["qa-entry"],
        exit_handlers=["qa-exit"],
        plan_schemas=["qa-plan"],
    )
    monkeypatch.setattr(StrategyRegistry, "resolve_entry", lambda *_: None)
    monkeypatch.setattr(
        producer_module,
        "StrategyDeployments",
        lambda *_: SimpleNamespace(read=lambda *_: SimpleNamespace(mode="ACTIVE")),
    )
    monkeypatch.setattr(
        producer_module,
        "_policies",
        lambda _: (None, None, {"catalog_max_age_ms": 1000}),
    )
    args = {
        "binding": binding,
        "registry": registry,
        "instance_id": "qa",
        "source": "quant",
        "market_reader": SimpleNamespace(read_latest=lambda *_: None),
        "account_reader": lambda *_: None,
        "execution_reader": lambda *_: None,
        "stop": Event(),
        "guard": SimpleNamespace(
            _args=binding.guard_args, require_transaction=lambda *_: None
        ),
        "store_factory": lambda _: None,
    }
    first = producer_module.CandidateProducer(lambda: None, **args)
    second = producer_module.CandidateProducer(lambda: None, **args)
    assert len(made) == 2 and first.catalog is not second.catalog
    assert first.catalog.connect.__self__ is first
    assert first.catalog.clock.__self__ is first
    first.write = nullcontext
    first._state = lambda _: SimpleNamespace(
        receipt=None,
        candidate=None,
        now_ms=100000,
        environment="SANDBOX",
        snapshot={
            "symbol": "BTCUSDT",
            "signal": "TREND_UP_LONG",
            "observed_at": 99000,
            "expires_at_ms": 101000,
        },
    )
    for _ in range(2):
        with pytest.raises(ReachedCatalog):
            first.prepare(str(uuid4()))
    assert first.catalog.calls == [("BTCUSDT", 1000), ("BTCUSDT", 1000)]
    assert second.catalog.calls == []
