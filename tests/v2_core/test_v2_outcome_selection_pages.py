"""Bounded derived-outcome inspection; no candidate page is cash clearance."""

from contextlib import contextmanager, nullcontext
from dataclasses import asdict
from types import SimpleNamespace
from uuid import UUID

import pytest

from services.v2_directional_settlement import DirectionalSettlementStage
from tests.support.v2_admission import database as database_fixture
from v2_core.account_risk import AccountScope
from v2_core.state import StateKey

database = database_fixture
SCOPE = AccountScope("BINANCE", "qa-outcome-pages", "SANDBOX", "FUTURES")


def identity(number):
    return str(UUID(int=number))


def fake_stage(*, count=250, pending=()):
    calls = []
    values = [identity(number) for number in range(1, count + 1)]
    pending = set(pending)
    state = SimpleNamespace(error=None, oversize=False, pending_overflow=False)

    class Connection:
        def execute(self, sql, params=()):
            calls.append((sql, params))
            if sql.startswith("SET "):
                return None
            if sql.startswith("SELECT raw.intent_id::text"):
                assert "ORDER BY raw.intent_id LIMIT 100" in sql
                assert "scope" not in sql and "JOIN" not in sql
                after = params[0] if params else ""
                rows = [(item,) for item in values if item > after]
                return SimpleNamespace(
                    fetchall=lambda: rows[: 101 if state.oversize else 100]
                )
            assert sql.startswith("WITH physical AS MATERIALIZED")
            if state.error:
                raise state.error
            rows = [(item,) for item in params[0] if item in pending]
            return SimpleNamespace(
                fetchall=lambda: rows[: params[-1] + int(state.pending_overflow)]
            )

    stage = object.__new__(DirectionalSettlementStage)
    stage.connect = lambda: nullcontext(Connection())
    stage.scope = SCOPE
    stage._outcome_after = ""
    return stage, calls, state


def test_verified_prefix_advances_one_physical_page_and_reaches_high_uuid():
    stage, calls, _ = fake_stage(pending=(identity(215),))
    assert stage._pending_outcomes(after="", limit=1) == []
    assert stage._outcome_after == identity(100)

    assert stage._pending_outcomes(after=stage._outcome_after, limit=1) == []
    assert stage._outcome_after == identity(200)
    assert stage._pending_outcomes(after=stage._outcome_after, limit=1) == [
        (identity(215),)
    ]
    assert stage._outcome_after == identity(215)
    assert len([sql for sql, _ in calls if sql.startswith("SELECT raw.intent_id")]) == 3


def test_dispatch_limit_does_not_skip_unattempted_suffix():
    stage, _, _ = fake_stage(pending=(identity(20), identity(30), identity(40)))
    assert stage._pending_outcomes(after="", limit=2) == [
        (identity(20),),
        (identity(30),),
    ]
    assert stage._outcome_after == identity(30)
    assert stage._pending_outcomes(after=stage._outcome_after, limit=2) == [
        (identity(40),)
    ]
    assert stage._outcome_after == identity(130)


def test_tail_wraps_only_once_and_restart_replays():
    stage, calls, _ = fake_stage(pending=(identity(10),))
    stage._outcome_after = identity(250)
    assert stage._pending_outcomes(after=stage._outcome_after, limit=1) == [
        (identity(10),)
    ]
    raw = [(sql, args) for sql, args in calls if sql.startswith("SELECT raw.intent_id")]
    assert len(raw) == 2 and raw[0][1] == (identity(250),) and raw[1][1] == ()
    restarted, _, _ = fake_stage(pending=(identity(10),))
    assert restarted._outcome_after == ""
    assert restarted._pending_outcomes(after="", limit=1) == [(identity(10),)]


def test_empty_page_is_not_authoritative_and_failed_reads_do_not_advance():
    stage, _, state = fake_stage()
    stage._outcome_after = identity(25)
    state.error = TimeoutError("private database detail")
    with pytest.raises(TimeoutError):
        stage._pending_outcomes(after=stage._outcome_after, limit=1)
    assert stage._outcome_after == identity(25)


@pytest.mark.parametrize("count", [0, 10])
def test_transaction_exit_failure_preserves_cursor_including_empty_page(count):
    stage, _, _ = fake_stage(count=count)
    original = stage.connect

    @contextmanager
    def failing_exit():
        with original() as conn:
            yield conn
            raise ConnectionError("private commit failure")

    stage.connect = failing_exit
    stage._outcome_after = identity(100)
    with pytest.raises(ConnectionError):
        stage._pending_outcomes(after=stage._outcome_after, limit=1)
    assert stage._outcome_after == identity(100)


@pytest.mark.parametrize("limit", [True, 0, -1, 21, 10000, "1", None])
def test_unbounded_dispatch_allowance_rejected_before_read(limit):
    stage, calls, _ = fake_stage()
    with pytest.raises(ValueError, match="BOUNDED_OUTCOME_SELECTION_REQUIRED"):
        stage._pending_outcomes(after="", limit=limit)
    assert calls == []


@pytest.mark.parametrize(
    "after", [None, 1, False, "bad", "{00000000-0000-0000-0000-000000000001}"]
)
def test_cursor_requires_canonical_uuid(after):
    stage, calls, _ = fake_stage()
    with pytest.raises(ValueError):
        stage._pending_outcomes(after=after, limit=1)
    assert calls == []


@pytest.mark.parametrize("defect", ["oversize", "pending_overflow"])
def test_overlarge_results_do_not_advance_or_silently_drop_work(defect):
    stage, _, state = fake_stage(pending=(identity(1), identity(2)))
    setattr(state, defect, True)
    with pytest.raises(ValueError, match="BOUNDED_OUTCOME_SELECTION_REQUIRED"):
        stage._pending_outcomes(after="", limit=1)
    assert stage._outcome_after == ""


def test_exact_state_pk_binds_account_and_history_predicates_remain():
    stage, calls, _ = fake_stage(count=2)
    stage._pending_outcomes(after="", limit=1)
    sql, args = next(call for call in calls if call[0].startswith("WITH physical"))
    assert args[0] == [identity(1), identity(2)]
    assert args[1] == [
        StateKey(**asdict(SCOPE), namespace="strategy-outcome-v1", key=item).identity
        for item in args[0]
    ]
    assert args[2:6] == tuple(asdict(SCOPE).values())
    for required in (
        "outcome.state_id=physical.state_id",
        "outcome_original.version=1",
        "outcome_original.payload=outcome.payload",
        "outcome.version=1",
        "AND NOT outcome.deleted",
        "AND NOT outcome_original.deleted",
        "outcome_original.reason='VERIFIED_STRATEGY_OUTCOME'",
        "outcome_settlement.revision=e.accounting_revision",
        "outcome_decision.snapshot->'strategy_plan'->'deployment_generation'",
    ):
        assert required in sql
    assert calls[0][0] == "SET TRANSACTION READ ONLY"
    assert calls[1][0] == "SET LOCAL statement_timeout='2000ms'"
    assert calls[2][0] == "SET LOCAL lock_timeout='100ms'"


def test_real_pg_foreign_physical_pages_and_bad_outcome_still_reached(database):
    from test_v2_strategy_settlement import closed_plan

    case = closed_plan(database)
    # Commit financial facts without derived analysis. Clone immutable input
    # rows only as selector fixtures: these foreign rows grant no trade authority.
    assert case.stage.settle(case.episode, record_outcome=False)["status"] == "SETTLED"
    assert UUID(case.episode).int > 205
    with database() as conn:
        conn.execute(
            """INSERT INTO v2_trade_intents(
            intent_id,exchange,account_id,environment,product,producer,request_key,
            payload,payload_digest,evidence_ref,config_digest,strategy_version)
            SELECT lpad(to_hex(n),32,'0')::uuid,exchange,'qa-other-account',
              environment,product,producer,'foreign-page-'||n,
              payload,payload_digest,evidence_ref,config_digest,strategy_version
            FROM v2_trade_intents CROSS JOIN generate_series(1,205) n
            WHERE intent_id=%s""",
            (case.episode,),
        )
        conn.execute("""INSERT INTO v2_episodes(episode_id,slot_key,status)
            SELECT intent_id,'foreign-selector-'||intent_id,'SETTLED'
            FROM v2_trade_intents WHERE account_id='qa-other-account'""")
    stage = case.stage
    assert stage._pending_outcomes(after="", limit=1) == []
    assert stage._outcome_after == identity(100)
    assert stage._pending_outcomes(after=stage._outcome_after, limit=1) == []
    assert stage._outcome_after == identity(200)
    assert stage._pending_outcomes(after=stage._outcome_after, limit=1) == [
        (case.episode,)
    ]
    # A completed derived record is excluded; wrapping still inspects just one
    # page, not a compensating scan through every foreign row.
    stage._record_outcome(case.episode)
    assert stage._pending_outcomes(after=identity(200), limit=1) == []
    assert stage._outcome_after == case.episode
    assert stage._pending_outcomes(after=stage._outcome_after, limit=1) == []
    assert stage._outcome_after == identity(100)


def _nodes(value):
    if isinstance(value, dict):
        if "Node Type" in value:
            yield value
        for child in value.values():
            yield from _nodes(child)
    elif isinstance(value, list):
        for child in value:
            yield from _nodes(child)


def test_pg_large_history_physical_seek_is_pk_ordered_without_text_sort(database):
    from tests.support.v2_admission import evidence

    stage, calls, _ = fake_stage(count=2)
    stage._pending_outcomes(after="", limit=1)
    stage._pending_outcomes(after=identity(1), limit=1)
    physical = [call for call in calls if call[0].startswith("SELECT raw.intent_id")]
    with database() as conn:
        # All writes and EXPLAIN ANALYZE here are confined by the guarded
        # disposable fixture. Production diagnosis uses EXPLAIN only.
        conn.execute("ALTER TABLE v2_trade_intents SET (autovacuum_enabled=false)")
        conn.execute(
            """INSERT INTO v2_trade_intents(
              intent_id,exchange,account_id,environment,product,producer,request_key,
              payload,payload_digest,evidence_ref,config_digest,strategy_version)
            SELECT md5('bounded-outcome-'||n)::uuid,'BINANCE','qa-history',
              'SANDBOX','FUTURES','qa','physical-'||n,'{}'::jsonb,repeat('0',64),
              evidence_ref,config_digest,strategy_version
            FROM v2_decision_evidence CROSS JOIN generate_series(1,20000) n
            WHERE evidence_ref=%s""",
            (evidence().evidence_ref,),
        )
        conn.execute("ANALYZE v2_trade_intents")
        for sql, args in physical:
            plan = conn.execute(
                "EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) " + sql, args
            ).fetchone()[0]
            nodes = list(_nodes(plan))
            assert not any(node["Node Type"] in {"Sort", "Seq Scan"} for node in nodes)
            scans = [
                node
                for node in nodes
                if node.get("Relation Name") == "v2_trade_intents"
            ]
            assert len(scans) == 1
            assert scans[0]["Index Name"] == "v2_trade_intents_pkey"
            assert scans[0]["Actual Rows"] <= 100
            assert scans[0]["Actual Loops"] == 1
            assert scans[0].get("Rows Removed by Filter", 0) == 0
            if args:
                assert "Index Cond" in scans[0]


def test_real_bootstrap_uses_inspection_cursor_not_last_attempt_hint(monkeypatch):
    from services import v2_managed_testnet as managed
    from services import v2_settlement_worker as worker

    stage, _, _ = fake_stage(pending=(identity(215),))
    financial = []
    stage._pending_episodes = lambda **kw: financial.append(kw) or []
    guard = SimpleNamespace(preflight=lambda **kw: None)

    class Guard:
        preflight = staticmethod(guard.preflight)

        def __call__(self, **_kw):
            return nullcontext()

    monkeypatch.setattr(managed, "database", lambda: object())
    monkeypatch.setattr(managed, "scope_for", lambda *_args: SCOPE)
    monkeypatch.setattr(worker, "create_execution_guard", lambda *args, **kw: Guard())
    monkeypatch.setattr(worker, "DirectionalSettlementStage", lambda *args, **kw: stage)
    target = {
        "target_registry": identity(1),
        "binding_version": 1,
        "epoch": 1,
        "worker_token": identity(2),
    }
    ports = worker._bootstrap(identity(3), target, {})
    assert ports.select("OUTCOME", "") is None
    assert ports.select("OUTCOME", "") is None
    assert ports.select("OUTCOME", "") == identity(215)
    # A factory failure (no actual attempt) must replay the single held item,
    # regardless of stale/same UUID worker hints or another source's progress.
    assert ports.select("OUTCOME", "") == identity(215)
    assert ports.select("OUTCOME", identity(215)) == identity(215)
    ports.on_attempt("OUTCOME", identity(215))
    assert ports.select("OUTCOME", identity(215)) is None
    assert ports.select("FINANCIAL", identity(999)) is None
    assert financial == [{"after": identity(999), "limit": 1}]
