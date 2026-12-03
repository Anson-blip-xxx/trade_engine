"""Current PG row hashes can reuse byte proofs, never freshness or permission."""

import json
from contextlib import contextmanager
from copy import deepcopy
from hashlib import sha256

import pytest

import v2_core.shared_market as market
from tests.v2_core.test_v2_settlement_execution_fence import database, fenced
from v2_core.evidence import canonical, digest
from v2_core.shared_market import Catalog

__all__ = ["database", "fenced"]


class RowDatabase:
    def __init__(self):
        self.data = {"BTCUSDT": {"supported": True, "filters": [{"tickSize": "0.1"}]}}
        self.digest = digest(canonical(self.data))
        self.observed = self.clock = 100000
        self.reads = self.full_reads = 0
        self.present = True
        self.failure = None
        self.scope = None

    @contextmanager
    def connect(self):
        yield self

    def execute(self, sql, args):
        assert "sha256(convert_to(contracts::text,'UTF8'))" in sql
        assert "MATERIALIZED" in sql
        assert "FROM v2_market_catalog WHERE environment=%s" in sql
        self.reads += 1
        self.scope = args[0]
        if self.failure:
            raise self.failure
        fingerprint = sha256(json.dumps(self.data, sort_keys=True).encode()).hexdigest()
        reused = (fingerprint, self.digest) == args[1:]
        self.full_reads += not reused
        self.row = (
            (
                self.observed,
                self.digest,
                fingerprint,
                reused,
                None if reused else deepcopy(self.data),
            )
            if self.present
            else None
        )
        return self

    def fetchone(self):
        return self.row

    def catalog(self, environment="SANDBOX"):
        return Catalog(
            self.connect, environment, lambda: self.clock, immutable_row_cache=True
        )


def test_identical_current_row_reads_metadata_each_time_and_validates_once(monkeypatch):
    db = RowDatabase()
    calls = []
    original = market.canonical

    def counted(data):
        calls.append(data)
        return original(data)

    monkeypatch.setattr(market, "canonical", counted)
    catalog = db.catalog()
    first = catalog.snapshot(1000)
    first["contracts"]["BTCUSDT"]["supported"] = False
    assert catalog.snapshot(1000)["contracts"]["BTCUSDT"]["supported"] is True
    assert catalog.snapshot(1000)["contracts"]["BTCUSDT"]["supported"] is True
    assert db.reads == 3 and db.full_reads == 1 and len(calls) == 1
    assert all(type(value) is str for value in catalog._verified_row)


@pytest.mark.parametrize("change", ["payload", "digest", "both_valid"])
def test_changed_payload_without_changed_digest_is_not_a_cache_hit(change):
    db = RowDatabase()
    catalog = db.catalog()
    catalog.snapshot(1000)
    if change in {"payload", "both_valid"}:
        db.data["BTCUSDT"]["filters"][0]["tickSize"] = "1"
    if change == "digest":
        db.digest = "0" * 64
    elif change == "both_valid":
        db.digest = digest(canonical(db.data))
    if change == "both_valid":
        assert catalog.snapshot(1000)["contracts"] == db.data
    else:
        with pytest.raises(ValueError, match="CONTRACT_CATALOG_CORRUPT"):
            catalog.snapshot(1000)
    assert db.full_reads == 2


@pytest.mark.parametrize("state", ["stale", "future", "deleted", "failure"])
def test_prior_good_row_never_masks_freshness_deletion_or_database_failure(state):
    db = RowDatabase()
    catalog = db.catalog()
    catalog.snapshot(1000)
    if state == "stale":
        db.clock += 1001
    elif state == "future":
        db.observed += 1
    elif state == "deleted":
        db.present = False
    else:
        db.failure = RuntimeError("database unavailable")
    with pytest.raises((ValueError, RuntimeError)):
        catalog.snapshot(1000)
    assert db.reads == 2


def test_timestamp_only_refresh_is_observed_without_redownloading_catalog():
    db = RowDatabase()
    catalog = db.catalog()
    catalog.snapshot(1000)
    db.clock = db.observed = 200000
    result = catalog.snapshot(1000)
    assert result["observed_at_ms"] == 200000
    assert db.full_reads == 1 and db.reads == 2


@pytest.mark.parametrize("value", [None, 1, "true", [], {}])
def test_flag_requires_explicit_boolean(value):
    with pytest.raises(ValueError, match="CATALOG_ROW_CACHE_FLAG_INVALID"):
        Catalog(None, "SANDBOX", None, immutable_row_cache=value)


def test_instances_do_not_share_verified_bytes_or_environment():
    db = RowDatabase()
    first, second, live = db.catalog(), db.catalog(), db.catalog("LIVE")
    for cat in (first, first, second, second, live, live):
        cat.snapshot(1000)
    assert db.reads == 6 and db.full_reads == 3 and db.scope == "LIVE"


def test_large_catalog_is_validated_but_not_retained():
    db = RowDatabase()
    db.data = {"padding": "x" * (8 * 1024 * 1024)}
    db.digest = digest(canonical(db.data))
    catalog = db.catalog()
    catalog.snapshot(1000)
    assert catalog._verified_row is None


def test_real_pg_hash_detects_same_declared_digest_payload_change(fenced):
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    data = {"BTCUSDT": {"supported": True, "filters": [{"tickSize": "0.1"}]}}
    with fenced.admin() as conn:
        conn.execute((root / "db/migrations/20260929_shared_market.sql").read_text())
        conn.execute(
            "INSERT INTO v2_market_catalog VALUES('SANDBOX',100000,%s,%s::jsonb)",
            (digest(canonical(data)), json.dumps(data)),
        )
    catalog = Catalog(fenced.admin, "SANDBOX", lambda: 100000, immutable_row_cache=True)
    assert catalog.snapshot(1000)["contracts"] == data
    assert catalog.snapshot(1000)["contracts"] == data
    with fenced.admin() as conn:
        conn.execute(
            "UPDATE v2_market_catalog SET contracts=jsonb_set(contracts,'{BTCUSDT,supported}','false') WHERE environment='SANDBOX'"
        )
    with pytest.raises(ValueError, match="CONTRACT_CATALOG_CORRUPT"):
        catalog.snapshot(1000)


def test_real_pg_catalog_replacement_updates_current_verified_bytes(fenced):
    from pathlib import Path

    root = Path(__file__).resolve().parents[2]
    data = {"BTCUSDT": {"supported": True}}
    with fenced.admin() as conn:
        conn.execute((root / "db/migrations/20260929_shared_market.sql").read_text())
        conn.execute(
            "INSERT INTO v2_market_catalog VALUES('SANDBOX',100000,%s,%s::jsonb)",
            (digest(canonical(data)), json.dumps(data)),
        )
    catalog = Catalog(fenced.admin, "SANDBOX", lambda: 100000, immutable_row_cache=True)
    catalog.snapshot(1000)
    data = {"ETHUSDT": {"supported": True}}
    with fenced.admin() as conn:
        conn.execute(
            "UPDATE v2_market_catalog SET contracts=%s::jsonb,digest=%s WHERE environment='SANDBOX'",
            (json.dumps(data), digest(canonical(data))),
        )
    assert catalog.snapshot(1000)["contracts"] == data
    assert catalog.snapshot(1000)["contracts"] == data
