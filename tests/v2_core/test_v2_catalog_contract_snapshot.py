"""Single-contract projections retain current whole-catalog integrity proofs."""

import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from copy import deepcopy
from hashlib import sha256
from pathlib import Path
from threading import Event, Lock
from types import SimpleNamespace

import pytest

import v2_core.shared_market as market
from services.v2_strategy_candidate_producer import _rules
from tests.support.v2_admission import database as database_fixture
from v2_core.evidence import canonical, digest
from v2_core.shared_market import Catalog

database = database_fixture


def contract(target):
    return {
        "symbol": target,
        "supported": True,
        "status": "TRADING",
        "contractType": "PERPETUAL",
        "quoteAsset": "USDT",
        "filters": [
            {
                "filterType": "LOT_SIZE",
                "stepSize": "0.1",
                "minQty": "0.1",
                "maxQty": "100",
            },
            {
                "filterType": "PRICE_FILTER",
                "tickSize": "0.01",
                "minPrice": "0.01",
                "maxPrice": "1000",
            },
            {"filterType": "MIN_NOTIONAL", "notional": "5"},
        ],
    }


class ProjectedDatabase:
    """Each execute has a detached row, including during concurrent readers."""

    def __init__(self):
        self.lock = Lock()
        data = {name: contract(name) for name in ("BTCUSDT", "ETHUSDT", "牛来USDT")}
        self.rows = {
            environment: [100000, deepcopy(data), digest(canonical(data))]
            for environment in ("SANDBOX", "LIVE")
        }
        self.clock = 100000
        self.clock_reads = self.reads = self.full_reads = self.projected_reads = 0
        self.failure = self.after_query = None

    def now(self):
        with self.lock:
            self.clock_reads += 1
            return self.clock

    @contextmanager
    def connect(self):
        yield self

    def execute(self, query, args):
        with self.lock:
            self.reads += 1
            if self.failure:
                raise self.failure
            observed = deepcopy(self.rows.get(args[0]))
            if observed is None:
                result = None
            elif "catalog_row_proof" not in query:
                assert query == (
                    "SELECT observed_at_ms,contracts,digest FROM v2_market_catalog WHERE environment=%s"
                )
                self.full_reads += 1
                result = tuple(observed)
            else:
                assert "sha256(convert_to(contracts::text,'UTF8'))" in query
                assert "FROM v2_market_catalog WHERE environment=%s" in query
                assert query.count("MATERIALIZED") == 2
                timestamp, data, claimed = observed
                row_hash = sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
                reused = (row_hash, claimed) == args[1:3]
                self.full_reads += not reused
                result = (
                    timestamp,
                    claimed,
                    row_hash,
                    reused,
                    None if reused else data,
                )
                if len(args) == 4:
                    assert (
                        "CASE WHEN reuse THEN contracts->%s::text ELSE NULL END"
                        in query
                    )
                    self.projected_reads += reused
                    result += (data.get(args[3]) if reused else None,)
                else:
                    assert len(args) == 3
            callback = self.after_query
        if callback:
            callback()
        return SimpleNamespace(fetchone=lambda: result)

    def catalog(self, *, cached=True, environment="SANDBOX"):
        return Catalog(self.connect, environment, self.now, immutable_row_cache=cached)

    def replace(self, data, *, environment="SANDBOX", validate=True):
        encoded = (
            canonical(data)
            if validate
            else json.dumps(
                data, sort_keys=True, separators=(",", ":"), allow_nan=False
            )
        )
        with self.lock:
            self.rows[environment] = [self.clock, deepcopy(data), digest(encoded)]


@pytest.mark.parametrize("cached", [False, True])
@pytest.mark.parametrize("target", ["BTCUSDT", "ETHUSDT", "牛来USDT", "MISSINGUSDT"])
def test_targeted_and_full_snapshots_have_identical_values(cached, target):
    db = ProjectedDatabase()
    catalog = db.catalog(cached=cached)
    full = catalog.snapshot(1000)
    for _ in range(2):
        assert catalog.snapshot_contract(target, 1000) == {
            "observed_at_ms": full["observed_at_ms"],
            "digest": full["digest"],
            "contract": full["contracts"].get(target),
        }
    assert catalog.read(1000) == full["contracts"]
    assert db.reads == db.clock_reads == 4


def test_hit_projects_current_target_without_deserializing_full_proof(monkeypatch):
    db = ProjectedDatabase()
    catalog = db.catalog()
    calls, original = [], market.canonical

    def counted(value):
        calls.append(value)
        return original(value)

    monkeypatch.setattr(market, "canonical", counted)
    first = catalog.snapshot_contract("BTCUSDT", 1000)
    first["contract"]["filters"][0]["stepSize"] = "99"

    def forbidden(*_args, **_kwargs):
        pytest.fail("a targeted hit must not parse the full cached catalog")

    monkeypatch.setattr(json, "loads", forbidden)
    for target in ("ETHUSDT", "BTCUSDT"):
        result = catalog.snapshot_contract(target, 1000)
        assert result["contract"] == contract(target)
    assert len(calls) == db.full_reads == 1
    assert db.projected_reads == 2 and db.reads == db.clock_reads == 3
    assert all(type(value) is str for value in catalog._verified_row)


@pytest.mark.parametrize("change", ["payload", "declared_digest", "secret", "float"])
def test_unselected_contract_corruption_cannot_borrow_target_proof(change):
    db = ProjectedDatabase()
    catalog = db.catalog()
    catalog.snapshot_contract("BTCUSDT", 1000)
    data = deepcopy(db.rows["SANDBOX"][1])
    if change == "payload":
        db.rows["SANDBOX"][1]["ETHUSDT"]["status"] = "HALT"
    elif change == "declared_digest":
        db.rows["SANDBOX"][2] = "0" * 64
    else:
        data["ETHUSDT"]["secret" if change == "secret" else "invalid"] = (
            "redacted-fixture" if change == "secret" else 0.5
        )
        db.replace(data, validate=False)
    with pytest.raises(ValueError):
        catalog.snapshot_contract("BTCUSDT", 1000)
    assert db.full_reads == 2 and db.projected_reads == 0


@pytest.mark.parametrize("change", ["removed", "unsupported", "status", "filter"])
def test_current_listing_changes_are_not_cached_permissions(change):
    db = ProjectedDatabase()
    catalog = db.catalog()
    catalog.snapshot_contract("BTCUSDT", 1000)
    data = deepcopy(db.rows["SANDBOX"][1])
    if change == "removed":
        del data["BTCUSDT"]
    elif change == "unsupported":
        data["BTCUSDT"]["supported"] = False
    elif change == "status":
        data["BTCUSDT"]["status"] = "HALT"
    else:
        data["BTCUSDT"]["filters"][0]["stepSize"] = "1"
    db.replace(data)
    for _ in range(2):
        row = catalog.snapshot_contract("BTCUSDT", 1000)["contract"]
        if change == "filter":
            assert _rules(row, "BTCUSDT")["quantity_step"] == "1"
        else:
            with pytest.raises(
                ValueError, match="STRATEGY_PRODUCER_MARKET_UNAVAILABLE"
            ):
                _rules(row, "BTCUSDT")
    assert db.full_reads == 2 and db.projected_reads == 1


@pytest.mark.parametrize("change", ["stale", "future", "deleted", "database_error"])
def test_targeted_cache_never_masks_unavailable_current_row(change):
    db = ProjectedDatabase()
    catalog = db.catalog()
    catalog.snapshot_contract("BTCUSDT", 1000)
    if change == "stale":
        db.clock += 1001
    elif change == "future":
        db.rows["SANDBOX"][0] += 1
    elif change == "deleted":
        del db.rows["SANDBOX"]
    else:
        db.failure = RuntimeError("database unavailable")
    with pytest.raises((ValueError, RuntimeError)):
        catalog.snapshot_contract("BTCUSDT", 1000)
    assert db.reads == 2


def test_timestamp_refresh_changes_age_without_reusing_old_timestamp():
    db = ProjectedDatabase()
    catalog = db.catalog()
    catalog.snapshot_contract("BTCUSDT", 1000)
    db.clock = db.rows["SANDBOX"][0] = 200000
    result = catalog.snapshot_contract("BTCUSDT", 1000)
    assert result["observed_at_ms"] == 200000
    assert db.full_reads == 1 and db.projected_reads == 1


def test_catalog_instances_and_environments_do_not_share_byte_proofs():
    db = ProjectedDatabase()
    live_data = deepcopy(db.rows["LIVE"][1])
    live_data["BTCUSDT"]["status"] = "HALT"
    db.replace(live_data, environment="LIVE")
    one, two, live = db.catalog(), db.catalog(), db.catalog(environment="LIVE")
    for reader in (one, two, live):
        for _ in range(2):
            result = reader.snapshot_contract("BTCUSDT", 1000)
            assert result["contract"]["status"] == (
                "HALT" if reader is live else "TRADING"
            )
    assert db.full_reads == 3 and db.projected_reads == 3


@pytest.mark.parametrize("warm", [False, True])
def test_concurrent_row_change_cannot_mix_another_calls_cached_proof(warm):
    db = ProjectedDatabase()
    catalog = db.catalog()
    if warm:
        catalog.snapshot_contract("BTCUSDT", 1000)
    captured, release = Event(), Event()

    def delay_old_query():
        captured.set()
        assert release.wait(timeout=3)

    db.after_query = delay_old_query
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(catalog.snapshot_contract, "BTCUSDT", 1000)
        try:
            assert captured.wait(timeout=2)
            with db.lock:
                db.after_query = None
            data = deepcopy(db.rows["SANDBOX"][1])
            data["BTCUSDT"]["status"] = "HALT"
            db.replace(data)
            second = pool.submit(catalog.snapshot_contract, "BTCUSDT", 1000)
            assert second.result(timeout=2)["contract"]["status"] == "HALT"
        finally:
            release.set()
        # The first query really observed the old row before replacement.
        assert first.result(timeout=2)["contract"]["status"] == "TRADING"
    # Even if an older cold proof finishes last, a new read proves the DB row.
    assert catalog.snapshot_contract("BTCUSDT", 1000)["contract"]["status"] == "HALT"


def test_large_catalog_remains_valid_but_does_not_expand_the_cache():
    db = ProjectedDatabase()
    data = deepcopy(db.rows["SANDBOX"][1])
    data["padding"] = "x" * (8 * 1024 * 1024)
    db.replace(data)
    catalog = db.catalog()
    for _ in range(2):
        assert catalog.snapshot_contract("BTCUSDT", 1000)["contract"] == contract(
            "BTCUSDT"
        )
        assert catalog._verified_row is None
    assert db.full_reads == 2


@pytest.mark.parametrize("target", [None, True, "", " btcusdt", "BTC/USDT"])
def test_invalid_target_cannot_trigger_io(target):
    db = ProjectedDatabase()
    with pytest.raises(ValueError):
        db.catalog().snapshot_contract(target, 1000)
    assert db.reads == db.clock_reads == 0


def test_real_pg_projection_and_unselected_corruption_use_one_current_row(database):
    data = {target: contract(target) for target in ("BTCUSDT", "ETHUSDT")}
    with database() as conn:
        conn.execute(
            (
                Path(__file__).resolve().parents[2]
                / "db/migrations/20260929_shared_market.sql"
            ).read_text()
        )
        conn.execute(
            "INSERT INTO v2_market_catalog VALUES('SANDBOX',100000,%s,%s::jsonb)",
            (digest(canonical(data)), canonical(data)),
        )
    catalog = Catalog(database, "SANDBOX", lambda: 100000, immutable_row_cache=True)
    for target in ("BTCUSDT", "ETHUSDT", "MISSINGUSDT"):
        assert catalog.snapshot_contract(target, 1000)["contract"] == data.get(target)
    assert catalog.snapshot(1000)["contracts"] == data
    with database() as conn:
        conn.execute(
            "UPDATE v2_market_catalog SET contracts=jsonb_set(contracts,'{ETHUSDT,status}','\"HALT\"') WHERE environment='SANDBOX'"
        )
    with pytest.raises(ValueError, match="CONTRACT_CATALOG_CORRUPT"):
        catalog.snapshot_contract("BTCUSDT", 1000)


def test_real_pg_valid_replacement_refreshes_selected_contract(database):
    data = {"BTCUSDT": contract("BTCUSDT")}
    with database() as conn:
        conn.execute(
            (
                Path(__file__).resolve().parents[2]
                / "db/migrations/20260929_shared_market.sql"
            ).read_text()
        )
        conn.execute(
            "INSERT INTO v2_market_catalog VALUES('SANDBOX',100000,%s,%s::jsonb)",
            (digest(canonical(data)), canonical(data)),
        )
    catalog = Catalog(database, "SANDBOX", lambda: 100000, immutable_row_cache=True)
    catalog.snapshot_contract("BTCUSDT", 1000)
    data["BTCUSDT"]["supported"] = False
    with database() as conn:
        conn.execute(
            "UPDATE v2_market_catalog SET contracts=%s::jsonb,digest=%s WHERE environment='SANDBOX'",
            (canonical(data), digest(canonical(data))),
        )
    for _ in range(2):
        assert (
            catalog.snapshot_contract("BTCUSDT", 1000)["contract"]["supported"] is False
        )
