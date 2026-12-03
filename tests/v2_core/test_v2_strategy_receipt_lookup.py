"""Missing typed receipts must not scan an account's reporting-time index."""

import json
from pathlib import Path
from uuid import UUID, uuid4

import pytest

from tests.support.v2_admission import database as database_fixture
from v2_core.strategy_receipts import _LOOKUP, read_strategy_receipt
from v2_core.strategy_signal_admission import _outcome

database = database_fixture
ROOT = Path(__file__).resolve().parents[2]
CONSUMER = json.dumps(
    ["BINANCE", "qa-receipt-account-a", "SANDBOX", "FUTURES", "typed-trend"],
    separators=(",", ":"),
)
OTHER = CONSUMER.replace("account-a", "account-b")


class Stub:
    def __init__(self, row):
        self.row = row
        self.calls = []

    def execute(self, query, args):
        self.calls.append((query, args))
        return self

    def fetchone(self):
        return self.row


@pytest.mark.parametrize("outcome", ["EXPIRED", "IGNORED", "INTENT"])
def test_pure_exact_identity_returns_original_semantics(outcome):
    identity, intent = str(uuid4()), str(uuid4()) if outcome == "INTENT" else None
    conn = Stub((identity, outcome, intent, "original immutable reason"))
    assert read_strategy_receipt(conn, CONSUMER, identity) == (
        outcome,
        intent,
        "original immutable reason",
    )
    assert conn.calls == [(_LOOKUP, (CONSUMER, identity))]
    assert "ORDER BY v2_signal_receipts.signal_id LIMIT 1" in _LOOKUP
    assert "AS receipt_signal_id" in _LOOKUP  # Do not sort the UUID cast as text.


@pytest.mark.parametrize("row", [None, (str(UUID(int=3)), "IGNORED", None, "next")])
def test_pure_successor_or_empty_tail_is_not_membership(row):
    conn = Stub(row)
    assert read_strategy_receipt(conn, CONSUMER, str(UUID(int=2))) is None
    assert len(conn.calls) == 1


def test_uuid_spelling_normalizes_before_strict_identity_comparison():
    identity = str(uuid4())
    conn = Stub((identity, "EXPIRED", None, "expired"))
    assert read_strategy_receipt(conn, CONSUMER, identity.upper()) == (
        "EXPIRED",
        None,
        "expired",
    )
    assert conn.calls[0][1] == (CONSUMER, identity)


@pytest.mark.parametrize("identity", ["bad", "", None])
def test_invalid_uuid_fails_before_query(identity):
    conn = Stub(None)
    with pytest.raises(ValueError):
        read_strategy_receipt(conn, CONSUMER, identity)
    assert conn.calls == []


def _raw(conn, identity):
    conn.execute(
        "INSERT INTO v2_inbound_signals(signal_id,source,environment,request_key,snapshot) "
        "VALUES(%s,'s3','SANDBOX',%s,%s::jsonb)",
        (
            identity,
            identity,
            json.dumps(
                {
                    "observed_at": 1,
                    "expires_at_ms": 2,
                    "symbol": "BTCUSDT",
                    "signal": "TREND_UP_LONG",
                    "features": {},
                }
            ),
        ),
    )


def _receipt(conn, consumer, identity, outcome="EXPIRED", reason="lookup fixture"):
    conn.execute(
        "INSERT INTO v2_signal_receipts(consumer,signal_id,outcome,reason) "
        "VALUES(%s,%s,%s,%s)",
        (consumer, identity, outcome, reason),
    )


def test_pg_exact_absent_successor_tail_and_account_separation(database):
    low, absent, high, tail = (str(UUID(int=n)) for n in (1, 2, 3, 4))
    with database() as conn:
        for identity in (low, absent, high, tail):
            _raw(conn, identity)
        _receipt(conn, CONSUMER, low)
        _receipt(conn, CONSUMER, high, "IGNORED", "same-account successor")
        _receipt(conn, OTHER, absent, "IGNORED", "different-account exact UUID")
        assert read_strategy_receipt(conn, CONSUMER, low) == (
            "EXPIRED",
            None,
            "lookup fixture",
        )
        assert read_strategy_receipt(conn, CONSUMER, absent) is None
        assert read_strategy_receipt(conn, CONSUMER, tail) is None
        assert read_strategy_receipt(conn, OTHER, absent) == (
            "IGNORED",
            None,
            "different-account exact UUID",
        )
        assert read_strategy_receipt(conn, OTHER, high) is None
        assert _outcome(conn, CONSUMER, absent) == (None, None)
        assert _outcome(conn, CONSUMER, high) == (
            None,
            ("IGNORED", None, "same-account successor"),
        )


def test_pg_actual_intent_receipt_still_validates_plan_and_replay(database):
    from tests.v2_core.test_v2_strategy_duplicate_signals import claimed, consume
    from v2_core.strategy_deployment import deployment_snapshot
    from v2_core.strategy_plan_admission import require_plan_admission

    adapter, _, _, binding, plan, identity, admitted = claimed(database)
    with database() as conn:
        assert read_strategy_receipt(conn, binding.consumer, identity) == (
            "INTENT",
            admitted["intent_id"],
            "signal admitted",
        )
        verified = require_plan_admission(
            conn, admitted["intent_id"], deployment=deployment_snapshot(binding)
        )
        assert verified is not None
    assert consume(adapter, plan, binding, identity)["status"] == "ALREADY_ACCEPTED"


def _nodes(value):
    if isinstance(value, dict):
        if "Node Type" in value:
            yield value
        for child in value.values():
            yield from _nodes(child)
    elif isinstance(value, list):
        for child in value:
            yield from _nodes(child)


def test_pg_new_consumer_stale_statistics_keep_lookup_on_bounded_pk(database):
    with database() as conn:
        # Competing operational reporting index, as on the affected server.
        conn.execute(
            "CREATE INDEX v2_receipts_analysis_recent ON v2_signal_receipts"
            "(consumer,completed_at DESC,signal_id)"
        )
        # Only in the disposable QA database: retain deliberately stale stats.
        conn.execute("ALTER TABLE v2_signal_receipts SET (autovacuum_enabled=false)")
        conn.execute(
            "INSERT INTO v2_inbound_signals(signal_id,source,environment,request_key,snapshot) "
            "SELECT md5('receipt-plan-'||n)::uuid,'s3','SANDBOX','receipt-plan-'||n,"
            "jsonb_build_object('observed_at',1,'expires_at_ms',2,'symbol','BTCUSDT',"
            "'signal','TREND_UP_LONG','features','{}'::jsonb) FROM generate_series(1,20000) n"
        )
        for old in ("legacy-a", "legacy-b"):
            conn.execute(
                "INSERT INTO v2_signal_receipts(consumer,signal_id,outcome,reason) "
                "SELECT %s,signal_id,'EXPIRED','old indexed fixture' FROM v2_inbound_signals",
                (old,),
            )
        conn.execute("ANALYZE v2_signal_receipts")
        conn.execute(
            "INSERT INTO v2_signal_receipts(consumer,signal_id,outcome,reason) "
            "SELECT %s,signal_id,'EXPIRED','new consumer fixture' FROM v2_inbound_signals",
            (CONSUMER,),
        )
        target = str(UUID(int=0))
        assert read_strategy_receipt(conn, CONSUMER, target) is None
        plan = conn.execute(
            "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) " + _LOOKUP,
            (CONSUMER, target),
        ).fetchone()[0]
        lookups = [
            n for n in _nodes(plan) if n.get("Relation Name") == "v2_signal_receipts"
        ]
        assert len(lookups) == 1
        assert lookups[0].get("Index Name") == "v2_signal_receipts_pkey"
        assert lookups[0]["Actual Rows"] <= 1
        assert lookups[0]["Actual Loops"] == 1
        assert lookups[0].get("Shared Hit Blocks", 0) < 64


def test_pg_statistics_migration_is_repeatable_and_metadata_only(database):
    migration = (
        ROOT / "db/migrations/20261203_strategy_receipt_statistics.sql"
    ).read_text()
    with database() as conn:
        identity = str(uuid4())
        _raw(conn, identity)
        _receipt(conn, CONSUMER, identity)
        before = conn.execute("SELECT * FROM v2_signal_receipts").fetchall()
        conn.execute(migration)
        conn.execute(migration)
        assert conn.execute("SELECT * FROM v2_signal_receipts").fetchall() == before
        options = conn.execute(
            "SELECT reloptions FROM pg_class WHERE oid='v2_signal_receipts'::regclass"
        ).fetchone()[0]
        assert "autovacuum_analyze_scale_factor=0" in options
        assert "autovacuum_analyze_threshold=10000" in options
        assert (
            conn.execute(
                "SELECT attstattarget FROM pg_attribute WHERE attrelid='v2_signal_receipts'::regclass "
                "AND attname='consumer'"
            ).fetchone()[0]
            == 1000
        )
