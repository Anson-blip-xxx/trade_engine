"""Fresh canonical reads with physical one-row bounds, never cached permits."""

import json
from concurrent.futures import ThreadPoolExecutor, TimeoutError
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from threading import Event
from uuid import UUID, uuid4

import pytest

from tests.support.v2_admission import database as database_fixture
from tests.v2_core.test_v2_strategy_entry_store import (
    MIGRATION,
    finish,
    read,
    ready,
    strategy_scope,
)
from tests.v2_core.test_v2_strategy_plan_admission import contracts
from tests.v2_core.test_v2_strategy_receipt_lookup import _nodes, _raw, _receipt
from v2_core.evidence import canonical, digest
from v2_core.strategy_entry_store import (
    _CLOCK_SQL,
    _READ_STATE_SQL,
    StrategyEntryStore,
    _candidate_proof,
    _read_state_rows,
)
from v2_core.strategy_entry_worker import FrozenEntryCandidate
from v2_core.strategy_receipts import _LOOKUP

database = database_fixture


@pytest.fixture
def entry_database(database):
    with database() as conn:
        conn.execute(MIGRATION.read_text())
    return database


def candidate_contract():
    _, binding, plan = contracts()
    identity = str(uuid4())
    signal = {
        "observed_at": plan.observed_at_ms,
        "expires_at_ms": plan.expires_at_ms,
        "symbol": plan.symbol,
        "signal": "TREND_UP_LONG",
        "features": {},
    }
    candidate = FrozenEntryCandidate(
        binding=binding,
        signal_id=identity,
        source="tv_bridge",
        signal_digest=digest(canonical(signal)),
        action="IGNORED",
        rationale="no confirmed structure",
        observed_at_ms=plan.observed_at_ms,
        decided_at_ms=plan.decided_at_ms,
        expires_at_ms=plan.expires_at_ms,
    )
    proof = _candidate_proof(candidate, signal)
    row = [
        identity,
        proof.evidence_ref,
        proof.strategy_version,
        proof.config_digest,
        json.loads(proof.config_json),
        json.loads(proof.snapshot_json),
    ]
    return candidate, signal, row


class Stub:
    def __init__(self, rows, signal=None):
        self.rows = rows
        self.signal = signal
        self.calls = []
        self.row = None

    def execute(self, query, params=None):
        self.calls.append((query, params))
        if query == _READ_STATE_SQL:
            self.row = self.rows
        elif query == _CLOCK_SQL:
            self.row = (1000,)
        elif query.startswith("SELECT source,environment,snapshot"):
            self.row = self.signal
        elif not query.startswith("SET LOCAL "):
            raise AssertionError("unexpected query: " + query)
        return self

    def fetchone(self):
        return self.row


def test_pure_combined_lookup_preserves_original_shapes_and_scoped_bounds():
    candidate, _, candidate_row = candidate_contract()
    scope, identity = strategy_scope(candidate.binding), candidate.signal_id
    decision = [
        identity,
        "decision",
        "evidence",
        "IGNORED",
        None,
        None,
        "v1",
        "digest",
        {},
        {},
    ]
    receipt = [identity, "INTENT", "intent", "signal admitted"]
    intent = [identity, "intent"]
    conn = Stub((decision, receipt, intent, candidate_row))
    assert _read_state_rows(conn, scope, identity) == (
        tuple(decision[1:]),
        tuple(receipt[1:]),
        [("intent",)],
        tuple(candidate_row[1:]),
    )
    assert conn.calls == [
        (
            _READ_STATE_SQL,
            (
                scope.consumer,
                identity,
                scope.consumer,
                identity,
                scope.exchange,
                scope.account_id,
                scope.environment,
                scope.product,
                scope.producer,
                identity,
                scope.consumer,
                identity,
            ),
        )
    ]
    assert _READ_STATE_SQL.count("AS MATERIALIZED (") == 4
    assert _READ_STATE_SQL.count("LIMIT 1") == 4
    assert _LOOKUP in _READ_STATE_SQL
    assert "v2_strategy_entry_tasks" not in _READ_STATE_SQL


@pytest.mark.parametrize("probe_index", range(4))
def test_pure_every_successor_is_discarded_before_proof_interpretation(probe_index):
    candidate, _, _ = candidate_contract()
    rows = [None] * 4
    rows[probe_index] = [str(UUID(int=3)), "not this signal"]
    conn = Stub(tuple(rows))
    assert _read_state_rows(
        conn, strategy_scope(candidate.binding), str(UUID(int=2))
    ) == (None, None, [], None)


def test_pure_public_read_acquires_lock_before_state_snapshot_and_normalizes_uuid():
    candidate, signal, row = candidate_contract()
    conn = Stub((None, None, None, row), (candidate.source, "SANDBOX", signal))
    store = StrategyEntryStore(lambda: nullcontext(conn))
    saved = store.read(
        conn,
        scope=strategy_scope(candidate.binding),
        source=candidate.source,
        signal_id=candidate.signal_id.upper(),
    )
    assert saved.candidate == candidate
    assert saved.candidate.execution_authorized is False
    assert saved.receipt is None
    assert len(conn.calls) == 5  # Two SET LOCAL and three data SELECT statements.
    assert conn.calls[2][0].endswith("FOR SHARE")
    assert conn.calls[2][1] == (candidate.signal_id,)
    assert conn.calls[3] == (_CLOCK_SQL, None)
    assert conn.calls[4][0] == _READ_STATE_SQL
    assert "FOR SHARE" not in _READ_STATE_SQL


def test_pure_absence_is_re_read_and_new_candidate_proof_is_verified():
    candidate, signal, row = candidate_contract()
    conn = Stub((None,) * 4, (candidate.source, "SANDBOX", signal))
    store = StrategyEntryStore(lambda: nullcontext(conn))
    assert read(store, candidate).candidate is None
    conn.rows = (None, None, None, row)
    assert read(store, candidate).candidate == candidate
    conn.rows[3][5]["execution_authorized"] = True
    with pytest.raises(ValueError, match="STRATEGY_ENTRY_FROZEN_EVIDENCE_INVALID"):
        read(store, candidate)
    assert sum(query == _READ_STATE_SQL for query, _ in conn.calls) == 3


@pytest.mark.parametrize("decision,intent", [(True, False), (False, True)])
def test_pure_receipt_absence_never_hides_conflicting_canonical_rows(decision, intent):
    candidate, signal, _ = candidate_contract()
    identity = candidate.signal_id
    conn = Stub(
        (
            [identity, "conflict"] if decision else None,
            None,
            [identity, "intent"] if intent else None,
            None,
        ),
        (candidate.source, "SANDBOX", signal),
    )
    store = StrategyEntryStore(lambda: nullcontext(conn))
    with pytest.raises(ValueError, match="STRATEGY_ENTRY_DURABLE_STATE_CONFLICT"):
        read(store, candidate)


@pytest.mark.parametrize(
    "signal", [None, ("s3", "SANDBOX", {}), ("tv_bridge", "LIVE", {})]
)
def test_pure_bad_signal_scope_stops_before_state_probes(signal):
    candidate, _, _ = candidate_contract()
    conn = Stub((None,) * 4, signal)
    store = StrategyEntryStore(lambda: nullcontext(conn))
    with pytest.raises(ValueError, match="STRATEGY_ENTRY_SIGNAL_SCOPE_MISMATCH"):
        read(store, candidate)
    assert not any(query == _READ_STATE_SQL for query, _ in conn.calls)


def test_pg_repeated_read_observes_freeze_then_verified_terminal_receipt(
    entry_database,
):
    _, candidate, store = ready(entry_database, action="IGNORED")
    assert read(store, candidate).candidate is None
    store.freeze(candidate)
    assert read(store, candidate).candidate == candidate
    finish(store, candidate)
    saved = read(store, candidate)
    assert saved.candidate is None
    assert saved.receipt.outcome == "IGNORED"
    assert saved.receipt.reason == candidate.rationale


@pytest.mark.parametrize(
    "change", [{"account_id": "foreign-account"}, {"producer": "other-strategy"}]
)
def test_pg_foreign_consumer_cannot_observe_candidate_or_terminal_receipt(
    entry_database, change
):
    _, candidate, store = ready(entry_database, action="IGNORED")
    scope = replace(strategy_scope(candidate.binding), **change)
    store.freeze(candidate)
    assert read(store, candidate, scope=scope).candidate is None
    finish(store, candidate)
    saved = read(store, candidate, scope=scope)
    assert saved.candidate is None and saved.receipt is None


def test_pg_successors_do_not_become_the_requested_signal(entry_database):
    _, candidate, store = ready(entry_database, action="IGNORED")
    store.freeze(candidate)
    finish(store, candidate)
    identity = str(UUID(int=0))
    with entry_database() as conn:
        _raw(conn, identity)
        state = store.read(
            conn,
            scope=strategy_scope(candidate.binding),
            source="s3",
            signal_id=identity,
        )
        assert state.candidate is None and state.receipt is None


def test_pg_signal_lock_wait_refreshes_snapshot_after_writer_commit(entry_database):
    _, candidate, _ = ready(entry_database, action="IGNORED")
    waiting = Event()

    class ObservedConnection:
        def __init__(self, conn):
            self.conn = conn

        def execute(self, query, *args, **kwargs):
            if query.startswith(
                "SELECT source,environment,snapshot"
            ) and query.endswith("FOR SHARE"):
                waiting.set()
            return self.conn.execute(query, *args, **kwargs)

    @contextmanager
    def observed_database():
        with entry_database() as conn:
            yield ObservedConnection(conn)

    with ThreadPoolExecutor(max_workers=1) as pool:
        with entry_database() as writer:
            # Keep the writer's UPDATE lock and candidate insert uncommitted.
            StrategyEntryStore(lambda: nullcontext(writer)).freeze(candidate)
            future = pool.submit(read, StrategyEntryStore(observed_database), candidate)
            assert waiting.wait(timeout=3)
            with pytest.raises(TimeoutError):
                future.result(timeout=0.05)
        # The post-lock data statement must see the newly committed candidate.
        saved = future.result(timeout=5)
    assert saved.candidate == candidate and saved.receipt is None


def test_pg_combined_query_stays_bounded_with_stale_history_statistics(entry_database):
    _, binding, _ = contracts()
    scope = strategy_scope(binding)
    target = str(UUID(int=0))
    with entry_database() as conn:
        conn.execute(
            "CREATE INDEX v2_receipts_analysis_recent ON v2_signal_receipts"
            "(consumer,completed_at DESC,signal_id)"
        )
        conn.execute("ALTER TABLE v2_signal_receipts SET (autovacuum_enabled=false)")
        conn.execute(
            "INSERT INTO v2_inbound_signals(signal_id,source,environment,request_key,snapshot) "
            "SELECT md5('entry-read-plan-'||n)::uuid,'s3','SANDBOX','entry-read-plan-'||n,"
            "jsonb_build_object('observed_at',1,'expires_at_ms',2,'symbol','BTCUSDT',"
            "'signal','TREND_UP_LONG','features','{}'::jsonb) FROM generate_series(1,20000) n"
        )
        for consumer in ("legacy-a", "legacy-b"):
            conn.execute(
                "INSERT INTO v2_signal_receipts(consumer,signal_id,outcome,reason) "
                "SELECT %s,signal_id,'EXPIRED','old consumer fixture' FROM v2_inbound_signals",
                (consumer,),
            )
        conn.execute("ANALYZE v2_signal_receipts")
        conn.execute(
            "INSERT INTO v2_signal_receipts(consumer,signal_id,outcome,reason) "
            "SELECT %s,signal_id,'EXPIRED','new consumer fixture' FROM v2_inbound_signals",
            (scope.consumer,),
        )
        # Include another scope's exact UUID and this scope's next UUID.
        _raw(conn, target)
        _receipt(conn, scope.consumer + "-other", target)
        assert _read_state_rows(conn, scope, target) == (None, None, [], None)
        stub = Stub((None,) * 4)
        _read_state_rows(stub, scope, target)
        plan = conn.execute(
            "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) " + _READ_STATE_SQL,
            stub.calls[0][1],
        ).fetchone()[0]
        lookups = [
            n for n in _nodes(plan) if n.get("Relation Name") == "v2_signal_receipts"
        ]
        assert len(lookups) == 1
        assert lookups[0].get("Index Name") == "v2_signal_receipts_pkey"
        assert lookups[0]["Actual Rows"] <= 1
        assert lookups[0]["Actual Loops"] == 1
        assert lookups[0].get("Shared Hit Blocks", 0) < 64
        probes = [
            n for n in _nodes(plan) if n.get("Subplan Name", "").startswith("CTE ")
        ]
        assert len(probes) == 4
        assert all(n["Node Type"] == "Limit" and n["Actual Rows"] <= 1 for n in probes)
