"""Bounded diagnostic classification, with no database or venue side effects."""

from contextlib import nullcontext
from dataclasses import asdict
from uuid import uuid4

import psycopg
import pytest
from test_v2_strategy_deployment import binding

from services import v2_dashboard_execution_health as health
from v2_core.state import StateKey

NOW = 2000000


class Rows:
    def __init__(self, rows):
        self.rows = rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


class Connection:
    def __init__(self, rows=()):
        self.rows, self.queries = rows, []

    def execute(self, query, params=None):
        self.queries.append((query, params))
        return Rows(self.rows)

    def transaction(self):
        return nullcontext()


def sampled(monkeypatch, *, facts=None, rows=None):
    selected = binding()
    conn = Connection(
        rows
        if rows is not None
        else [(uuid4(), NOW - 100, NOW + 100, "STRUCTURE_SCAN")]
    )
    monkeypatch.setattr(
        health, "_facts", lambda *args: facts or (None, None, False, [])
    )
    result = health._source(
        conn,
        "s3",
        selected.scope,
        selected.instance_id,
        {"binding_digest": selected.binding_digest},
        NOW,
        {"from_ms": NOW - 1000},
    )
    return result, conn


@pytest.mark.parametrize(
    "code,status,reason",
    [
        ("TYPED_WAIT_NO_SETUP_VOLUME_UNCONFIRMED", "WAITING", "NO_SETUP"),
        ("CANDLE_ARCHIVE_STALE", "WAITING", "MARKET_WAIT"),
        ("CANDLE_HISTORY_INCOMPLETE", "WAITING", "MARKET_WAIT"),
        ("ACCOUNT_RISK_CAPACITY_UNAVAILABLE", "WAITING", "RISK_REJECTED"),
        ("RISK_ACCOUNT_OVER_LIMIT", "WAITING", "RISK_REJECTED"),
        (
            "TYPED_WAIT_POSITION_WAIT_STRATEGY_FACTS_EXISTING_POSITION",
            "WAITING",
            "STRATEGY_WAIT",
        ),
        ("TYPED_WAIT_NO_BUDGET_REFERENCE_PRICE_DRIFT", "WAITING", "STRATEGY_WAIT"),
        ("TYPED_WAIT_UNKNOWN_ZERO_ATR", "WAITING", "STRATEGY_WAIT"),
        (
            "TYPED_WAIT_WAIT_STRATEGY_PRODUCER_WAIT_CLOSED_MINUTE",
            "WAITING",
            "STRATEGY_WAIT",
        ),
        ("EXISTING_SYMBOL_POSITION", "WAITING", "STRATEGY_WAIT"),
        ("ADMISSION_BUDGET_UNAVAILABLE", "WAITING", "STRATEGY_WAIT"),
        ("STALE_CONTEXT", "WAITING", "STRATEGY_WAIT"),
        ("UNCLASSIFIED_ERROR", "BLOCKED", "BACKLOG_RETRY"),
        ("secret=do-not-display", "BLOCKED", "BACKLOG_RETRY"),
        (None, "OBSERVED", "SAMPLE_OBSERVED"),
    ],
)
def test_task_categories_are_not_risk_or_fill_inferences(
    monkeypatch, code, status, reason
):
    result, _ = sampled(
        monkeypatch, facts=(None, {"attempts": 2, "error_code": code}, False, [])
    )
    assert (result["status"], result["reason"]) == (status, reason)
    assert result["counts"]["orders"] == result["counts"]["filled"] == 0
    assert "secret=" not in str(result)


def test_only_expired_zero_attempt_without_receipt_is_missed(monkeypatch):
    rows = [(uuid4(), NOW - 100, NOW - 1, "STRUCTURE_SCAN")]
    result, _ = sampled(monkeypatch, rows=rows)
    assert result["reason"] == "SAMPLE_MISSED" and result["counts"]["missed"] == 1
    for facts, reason in [
        ((None, {"attempts": 1}, False, []), "SAMPLE_OBSERVED"),
        (
            ({"outcome": "EXPIRED", "reason": "expired"}, None, False, []),
            "TERMINAL_OR_NON_ENTRY",
        ),
        ((None, None, True, []), "SAMPLE_INVALID"),
    ]:
        result, _ = sampled(monkeypatch, rows=rows, facts=facts)
        assert result["reason"] == reason


def test_live_pending_and_empty_tv_are_legal_waits(monkeypatch):
    result, _ = sampled(monkeypatch)
    assert result["reason"] == "WAITING_ATTEMPT"
    assert result["counts"]["pending_live"] == 1
    result, _ = sampled(monkeypatch, rows=[])
    assert result["reason"] == "NO_RECENT_SIGNALS" and result["status"] == "WAITING"
    assert result["observed_at_ms"] == NOW


def test_event_end_is_not_an_entry_miss_and_unknown_receipt_is_not_green(monkeypatch):
    result, _ = sampled(monkeypatch, rows=[(uuid4(), NOW - 100, NOW - 1, "EVENT_END")])
    assert (
        result["reason"] == "TERMINAL_OR_NON_ENTRY"
        and result["counts"]["non_entry"] == 1
    )
    assert result["counts"]["missed"] == 0
    result, _ = sampled(monkeypatch, facts=({"outcome": "BROKEN"}, None, False, []))
    assert result["status"] == "UNKNOWN" and result["counts"] is None


@pytest.mark.parametrize(
    "proof,orders,reason",
    [
        (None, [], "SAMPLE_INVALID"),
        ("old", [], "SAMPLE_INVALID"),
        ("current", [], "ORDER_PENDING"),
        ("current", [{"status": "PREPARED", "filled_quantity": "0"}], "ORDER_PENDING"),
        (
            "current",
            [{"status": "UNKNOWN", "filled_quantity": "0"}],
            "ORDER_RECONCILIATION_REQUIRED",
        ),
        ("current", [{"status": "FILLED", "filled_quantity": "1"}], "SAMPLE_OBSERVED"),
    ],
)
def test_every_intent_receipt_requires_current_binding_even_before_orders(
    monkeypatch, proof, orders, reason
):
    selected = binding()
    identity, intent_id = uuid4(), uuid4()

    class EvidenceConnection(Connection):
        def execute(self, query, params=None):
            if "v2_execution_intent_dashboard" in query:
                assert params == (
                    intent_id,
                    identity,
                    selected.scope.account_id,
                    selected.instance_id,
                )
                return Rows(
                    []
                    if proof is None
                    else [(selected.binding_digest if proof == "current" else proof,)]
                )
            return super().execute(query, params)

    conn = EvidenceConnection([(identity, NOW - 100, NOW + 100, "STRUCTURE_SCAN")])
    monkeypatch.setattr(
        health,
        "_facts",
        lambda *args: (
            {"outcome": "INTENT", "intent_id": intent_id},
            None,
            False,
            orders,
        ),
    )
    result = health._source(
        conn,
        "s3",
        selected.scope,
        selected.instance_id,
        {"binding_digest": selected.binding_digest},
        NOW,
        {"from_ms": 0},
    )
    assert result["reason"] == reason


@pytest.mark.parametrize(
    "mode,route_status,reason",
    [
        ("OFF", "OBSERVED", "STRATEGY_INACTIVE"),
        ("SHADOW", "OBSERVED", "STRATEGY_INACTIVE"),
        ("DRAINING", "OBSERVED", "STRATEGY_INACTIVE"),
        ("ACTIVE", "WAITING", "ROUTE_INACTIVE"),
        ("ACTIVE", "BLOCKED", "ROUTE_INACTIVE"),
    ],
)
def test_control_waits_cannot_become_expired_sample_faults(
    monkeypatch, mode, route_status, reason
):
    monkeypatch.setattr(
        health, "_route", lambda *args: health._check(route_status, "route", NOW)
    )
    monkeypatch.setattr(
        health,
        "_strategy",
        lambda *args: health._check(
            "OBSERVED" if mode == "ACTIVE" else "WAITING", "strategy", NOW, mode=mode
        ),
    )
    monkeypatch.setattr(
        health,
        "_management",
        lambda *args: health._check("OBSERVED", "management", NOW),
    )
    monkeypatch.setattr(
        health,
        "_source",
        lambda *args: pytest.fail("inactive lane sampled for missed entries"),
    )
    result = health.execution_health(
        Connection(),
        context={"account_id": "current", "epoch": 1},
        tenant_id=str(uuid4()),
        instance="current",
        now_ms=NOW,
    )
    assert all(
        source["reason"] == reason and source["status"] == "WAITING"
        for source in result["sources"]
    )


def test_mixed_attempted_and_pending_sample_remains_waiting(monkeypatch):
    selected = binding()
    conn = Connection(
        [
            (uuid4(), NOW - 100, NOW + 100, "STRUCTURE_SCAN"),
            (uuid4(), NOW - 100, NOW + 100, "STRUCTURE_SCAN"),
        ]
    )
    iterator = iter([(None, {"attempts": 2}, False, []), (None, None, False, [])])
    monkeypatch.setattr(health, "_facts", lambda *args: next(iterator))
    result = health._source(
        conn, "s3", selected.scope, selected.instance_id, {}, NOW, {"from_ms": 0}
    )
    assert result["status"] == "WAITING" and result["counts"]["pending_live"] == 1
    assert result["counts"]["attempted"] == 1


@pytest.mark.parametrize(
    "received,expiry",
    [(NOW + 1, NOW + 10), (NOW, None), (NOW, True), (NOW, "2000100"), (NOW, {})],
)
def test_future_and_corrupt_signals_are_unknown(monkeypatch, received, expiry):
    result, _ = sampled(
        monkeypatch, rows=[(uuid4(), received, expiry, "STRUCTURE_SCAN")]
    )
    assert result["status"] == "UNKNOWN" and result["counts"] is None


def test_limit_precedes_fact_probes_and_truncation_has_no_history_count(monkeypatch):
    calls = []
    monkeypatch.setattr(
        health, "_facts", lambda *args: calls.append(args[1]) or (None, None, False, [])
    )
    conn = Connection(
        [(uuid4(), NOW - 1, NOW + 1, "STRUCTURE_SCAN") for _ in range(25)]
    )
    selected = binding()
    result = health._source(
        conn, "quant", selected.scope, selected.instance_id, {}, NOW, {"from_ms": 42}
    )
    assert len(calls) == 24 and result["truncated"] is True
    query, params = conn.queries[0]
    assert "ORDER BY received_at DESC LIMIT %s" in query
    assert params == ("quant", 42, 25)
    assert "count(" not in query.lower() and "join" not in query.lower()


def test_budget_expires_before_next_database_query(monkeypatch):
    clock = iter([0, 2])
    monkeypatch.setattr(health.time, "monotonic", lambda: next(clock))
    conn = Connection()
    budget = health._Budget(conn)
    result = health._optional(budget, NOW, lambda: budget.execute("SELECT 1"))
    assert result["reason"] == "OBSERVATION_TIMEOUT" and conn.queries == []


@pytest.mark.parametrize(
    "error",
    [
        psycopg.errors.UndefinedTable,
        psycopg.errors.InsufficientPrivilege,
        psycopg.errors.QueryCanceled,
    ],
)
def test_optional_read_degrades_without_exception_text(error):
    def fail():
        raise error("secret=private diagnostic")

    result = health._optional(health._Budget(Connection()), NOW, fail)
    assert result["status"] == "UNKNOWN" and "secret" not in str(result)


def management_row(**changes):
    scope = binding().scope
    key = StateKey(
        **asdict(scope), namespace="testnet-trading-daemon-v1", key="management-latest"
    )
    phases = {
        name: {
            "status": "CLEAR",
            "started_at_ms": NOW - 100,
            "finished_at_ms": NOW - 100,
        }
        for name in ("recovery", "protection", "exits")
    }
    row = [
        asdict(key),
        asdict(scope),
        1,
        "registry",
        "management-supervision-v1",
        "CLEAR",
        NOW - 200,
        NOW - 50,
        False,
        False,
        phases,
        True,
        True,
        True,
    ]
    for index, value in changes.items():
        row[int(index)] = value
    return row


@pytest.mark.parametrize(
    "index,value,reason",
    [
        (2, 2, "MANAGEMENT_BINDING_MISMATCH"),
        (3, "other", "MANAGEMENT_BINDING_MISMATCH"),
        (13, False, "MANAGEMENT_BINDING_MISMATCH"),
        (12, False, "MANAGEMENT_HISTORY_MISMATCH"),
        (6, NOW - 30001, "MANAGEMENT_STALE"),
        (6, NOW + 1, "MANAGEMENT_INVALID"),
        (7, NOW + 1, "MANAGEMENT_INVALID"),
        (6, True, "MANAGEMENT_INVALID"),
        (8, True, "MANAGEMENT_INVALID"),
        (11, False, "MANAGEMENT_INVALID"),
        (10, {}, "MANAGEMENT_INVALID"),
    ],
)
def test_management_requires_fresh_current_original_version(index, value, reason):
    row = management_row(**{str(index): value})
    result = health._management(
        Connection([row]),
        binding().scope,
        {"epoch": 1, "registry_id": "registry"},
        "tenant",
        NOW,
    )
    assert result["status"] == "UNKNOWN" and result["reason"] == reason


@pytest.mark.parametrize(
    "cycle,status,reason",
    [
        ("CLEAR", "OBSERVED", "MANAGEMENT_COMPLETED"),
        ("STARTED", "WAITING", "MANAGEMENT_IN_PROGRESS"),
        ("BLOCKED", "BLOCKED", "MANAGEMENT_BLOCKED"),
    ],
)
def test_management_started_is_not_clear_and_diagnostic_false_is_not_disabled(
    cycle, status, reason
):
    row = management_row(**{"5": cycle})
    result = health._management(
        Connection([row]),
        binding().scope,
        {"epoch": 1, "registry_id": "registry"},
        "tenant",
        NOW,
    )
    assert (result["status"], result["reason"]) == (status, reason)
