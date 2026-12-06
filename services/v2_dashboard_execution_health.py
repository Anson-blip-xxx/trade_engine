"""Bounded evidence for the selected typed consumer, never execution authority.

Call inside the dashboard's read-only repeatable-read transaction. Counts are
from at most 24 recent signals per source, not a queue census. Task counters do
not contain first-attempt time or route epoch: neither is inferred from them.
"""

import re
import time
from dataclasses import asdict
from decimal import Decimal

import psycopg
from psycopg.errors import QueryCanceled

from services.v2_dashboard_signals import SOURCES, _facts, consumers_for
from v2_core.account_risk import AccountScope
from v2_core.scheduling import (
    _TYPED_PLAIN_WAITS,
    _TYPED_WAIT_REASONS,
    EXPECTED_ADMISSION_WAITS,
    EXPECTED_CONTEXT_WAITS,
    TYPED_NO_SETUP_REASONS,
)
from v2_core.state import StateKey
from v2_core.strategy_registry import strategy_identifier

SAMPLE_LIMIT = 24
WINDOW_MS = 600000
MAX_AGE_MS = 60000
MANAGEMENT_MAX_AGE_MS = 30000
READ_BUDGET_MS = 1500
_NO_SETUP = {"TYPED_WAIT_NO_SETUP_" + r for r in TYPED_NO_SETUP_REASONS}
_EXPECTED_WAIT = (
    {
        f"TYPED_WAIT_{observation}_{reason}"
        for observation, (_, reasons) in _TYPED_WAIT_REASONS.items()
        for reason in reasons
    }
    | {"TYPED_WAIT_WAIT_" + reason for reason in _TYPED_PLAIN_WAITS}
    | EXPECTED_ADMISSION_WAITS
    | EXPECTED_CONTEXT_WAITS
)
_RISK = {
    "ACCOUNT_RISK_CAPACITY_UNAVAILABLE",
    "RISK_ACCOUNT_OVER_LIMIT",
    "RISK_COOLDOWN",
    "RISK_NOTIONAL_LIMIT",
    "RISK_POSITION_LIMIT",
    "RISK_SYMBOL_RESERVATION_HELD",
    "RISK_REFERENCE_EXCEEDS_RESERVATION",
}
_COUNTS = (
    "sampled",
    "attempted",
    "receipts",
    "orders",
    "filled",
    "market_wait",
    "no_setup",
    "missed",
    "unknown",
    "risk_rejected",
    "retry_error",
    "order_pending",
    "order_unknown",
    "order_rejected",
    "pending_live",
    "processing",
    "expected_wait",
    "non_entry",
    "ignored",
    "expired",
)


def _check(status, reason, now, **details):
    return {"status": status, "reason": reason, "observed_at_ms": now, **details}


class _Budget:
    def __init__(self, conn, deadline_monotonic=None):
        self.conn = conn
        maximum = time.monotonic() + READ_BUDGET_MS / 1000
        self.deadline = (
            maximum if deadline_monotonic is None else min(maximum, deadline_monotonic)
        )

    def execute(self, query, params=None):
        remaining = int((self.deadline - time.monotonic()) * 1000)
        if remaining <= 0:
            raise QueryCanceled("dashboard observation budget exhausted")
        self.conn.execute(
            "SELECT set_config('statement_timeout',%s,true),"
            "set_config('lock_timeout',%s,true)",
            (str(remaining) + "ms", str(min(75, remaining)) + "ms"),
        )
        return self.conn.execute(query, params)


def _optional(budget, now, action):
    try:
        with budget.conn.transaction():
            return action()
    except QueryCanceled:
        return _check("UNKNOWN", "OBSERVATION_TIMEOUT", now)
    except psycopg.Error:
        # The exception can contain SQL, identifiers or credentials. Do not
        # serialize it; the optional view may not yet be installed/granted.
        return _check("UNKNOWN", "OBSERVATION_UNAVAILABLE", now)
    except (ValueError, TypeError, KeyError, IndexError, OverflowError):
        return _check("UNKNOWN", "OBSERVATION_INVALID", now)


def _route(db, context, tenant, now):
    row = db.execute(
        "SELECT registry_id,account_id,epoch,phase,blockers,worker_present,binding_current "
        "FROM v2_execution_route_dashboard WHERE tenant_id=%s AND environment='SANDBOX'",
        (tenant,),
    ).fetchone()
    if row is None:
        return _check("UNKNOWN", "ROUTE_MISSING", now)
    if tuple(
        context.get(k)
        for k in ("registry_id", "account_id", "epoch", "phase", "blockers")
    ) != tuple(row[:5]):
        return _check("UNKNOWN", "ROUTE_CONTEXT_MISMATCH", now)
    phase, blockers = row[3:5]
    if type(context.get("epoch")) is not int or context["epoch"] < 1:
        return _check("UNKNOWN", "ROUTE_CONTEXT_MISMATCH", now)
    if (
        phase not in {"ACTIVE", "STARTING", "DRAINING", "BLOCKED", "STOPPED"}
        or type(blockers) is not list
    ):
        return _check("UNKNOWN", "ROUTE_INVALID", now)
    if (phase in {"ACTIVE", "STARTING", "DRAINING"}) != (row[5] is True):
        return _check("UNKNOWN", "ROUTE_INVALID", now)
    if row[6] is not True:
        return _check(
            "BLOCKED", "ROUTE_BINDING_MISMATCH", now, phase=phase, epoch=row[2]
        )
    status = "OBSERVED" if phase == "ACTIVE" else "WAITING"
    if phase in {"BLOCKED", "STOPPED"} or blockers:
        status = "BLOCKED"
    return _check(
        status,
        "ROUTE_" + ("BLOCKED" if blockers else phase),
        now,
        phase=phase,
        epoch=row[2],
    )


def _strategy(db, scope, instance, now):
    key = StateKey(**asdict(scope), namespace="strategy-deployment-v1", key=instance)
    row = db.execute(
        "SELECT scope,account_scope,instance_id,generation,version,mode,"
        "binding_digest,published_at_ms,history_matches "
        "FROM v2_execution_strategy_dashboard WHERE state_id=%s",
        (key.identity,),
    ).fetchone()
    if row is None:
        return _check("UNKNOWN", "STRATEGY_DEPLOYMENT_MISSING", now)
    if (
        row[0] != asdict(key)
        or row[1] != asdict(scope)
        or row[2] != instance
        or type(row[3]) is not int
        or not 1 <= row[3] <= 2**53 - 1
        or row[3] != row[4]
        or row[5] not in {"ACTIVE", "DRAINING", "OFF", "SHADOW"}
        or type(row[6]) is not str
        or re.fullmatch(r"[0-9a-f]{64}", row[6]) is None
        or row[7] is None
        or not 0 <= row[7] <= now
        or row[8] is not True
    ):
        return _check("UNKNOWN", "STRATEGY_DEPLOYMENT_INVALID", now)
    return _check(
        "OBSERVED" if row[5] == "ACTIVE" else "WAITING",
        "STRATEGY_" + row[5],
        now,
        instance_id=instance,
        generation=row[3],
        mode=row[5],
        published_at_ms=int(row[7]) + (row[7] % 1 != 0),
        binding_digest=row[6],
    )


def _management(db, scope, context, tenant, now):
    key = StateKey(
        **asdict(scope), namespace="testnet-trading-daemon-v1", key="management-latest"
    )
    row = db.execute(
        "SELECT scope,account_scope,epoch,registry_id,schema,cycle_status,started_at_ms,"
        "finished_at_ms,diagnostic_execution_authorized,entry_dispatch_enabled,phases,"
        "phase_shape_valid,history_matches,binding_matches "
        "FROM v2_execution_management_dashboard WHERE tenant_id=%s "
        "AND environment='SANDBOX' AND state_id=%s",
        (tenant, key.identity),
    ).fetchone()
    if row is None:
        return _check("UNKNOWN", "MANAGEMENT_MISSING", now)
    if (
        row[0] != asdict(key)
        or row[1] != asdict(scope)
        or row[2] != context["epoch"]
        or row[3] != context["registry_id"]
        or row[13] is not True
    ):
        return _check("UNKNOWN", "MANAGEMENT_BINDING_MISMATCH", now)
    if row[12] is not True:
        return _check("UNKNOWN", "MANAGEMENT_HISTORY_MISMATCH", now)
    status, started, finished, phases = row[5], row[6], row[7], row[10]
    if (
        row[4] != "management-supervision-v1"
        or row[8] is not False
        or row[9] is not False
        or status not in {"STARTED", "CLEAR", "BLOCKED", "STOPPED"}
        or type(started) is not int
        or not 0 <= started <= now
        or type(phases) is not dict
        or row[11] is not True
    ):
        return _check("UNKNOWN", "MANAGEMENT_INVALID", now)
    if now - started > MANAGEMENT_MAX_AGE_MS:
        return _check("UNKNOWN", "MANAGEMENT_STALE", now, evidence_at_ms=started)
    if status == "STARTED":
        return _check(
            "WAITING",
            "MANAGEMENT_IN_PROGRESS",
            now,
            cycle_status=status,
            evidence_at_ms=started,
        )
    if type(finished) is not int or not started <= finished <= now:
        return _check("UNKNOWN", "MANAGEMENT_INVALID", now)
    if status in {"BLOCKED", "STOPPED"}:
        return _check(
            "BLOCKED",
            "MANAGEMENT_BLOCKED",
            now,
            cycle_status=status,
            evidence_at_ms=finished,
        )
    previous = started
    for name in ("recovery", "protection", "exits"):
        phase = phases.get(name)
        if (
            type(phase) is not dict
            or phase.get("status") != "CLEAR"
            or type(phase.get("started_at_ms")) is not int
            or type(phase.get("finished_at_ms")) is not int
            or not previous
            <= phase["started_at_ms"]
            <= phase["finished_at_ms"]
            <= finished
        ):
            return _check("UNKNOWN", "MANAGEMENT_INVALID", now)
        previous = phase["finished_at_ms"]
    # execution_authorized=False is the diagnostic contract, not an entry switch.
    return _check(
        "OBSERVED",
        "MANAGEMENT_COMPLETED",
        now,
        cycle_status=status,
        evidence_at_ms=finished,
        phases={name: value["status"] for name, value in phases.items()},
    )


def _source(db, source, scope, instance, strategy, now, coverage):
    rows = db.execute(
        "SELECT signal_id,extract(epoch FROM received_at)*1000,"
        "snapshot->'expires_at_ms',snapshot->>'signal' FROM v2_inbound_signals "
        "WHERE environment='SANDBOX' AND source=%s "
        "AND received_at>=to_timestamp(%s::double precision/1000) "
        "ORDER BY received_at DESC LIMIT %s",
        (source, coverage["from_ms"], SAMPLE_LIMIT + 1),
    ).fetchall()
    counts = dict.fromkeys(_COUNTS, 0)
    counts["sampled"] = min(len(rows), SAMPLE_LIMIT)
    consumer = consumers_for(scope.account_id, (instance,))[0]
    for signal_id, received, expiry, kind in rows[:SAMPLE_LIMIT]:
        if (
            received is None
            or not coverage["from_ms"] <= int(received) <= now
            or type(expiry) is not int
            or not 0 <= expiry <= 2**53 - 1
            or type(kind) is not str
            or not kind
        ):
            counts["unknown"] += 1
            continue
        if kind == "EVENT_END":
            counts["non_entry"] += 1
            continue
        receipt, task, candidate, orders = _facts(
            db, signal_id, consumer, scope.account_id, instance
        )
        attempts = 0 if task is None else task.get("attempts")
        if type(attempts) is not int or attempts < 0:
            counts["unknown"] += 1
            continue
        counts["attempted"] += attempts > 0
        if receipt and receipt.get("outcome") not in {"INTENT", "IGNORED", "EXPIRED"}:
            counts["unknown"] += 1
            continue
        counts["receipts"] += receipt is not None
        if not receipt and task and task.get("lease_until_ms", 0) > now:
            counts["processing"] += 1
        if receipt and receipt["outcome"] == "INTENT":
            proof = db.execute(
                "SELECT binding_digest FROM v2_execution_intent_dashboard "
                "WHERE intent_id=%s AND signal_id=%s AND account_id=%s AND producer=%s",
                (receipt["intent_id"], signal_id, scope.account_id, instance),
            ).fetchone()
            if proof != (strategy["binding_digest"],):
                counts["unknown"] += 1
                continue
            if not orders:
                counts["order_pending"] += 1
        if orders:
            counts["orders"] += len(orders)
            counts["filled"] += sum(
                Decimal(order["filled_quantity"]) > 0 for order in orders
            )
            counts["order_pending"] += sum(
                order["status"] in {"PREPARED", "SUBMITTING"} for order in orders
            )
            counts["order_unknown"] += sum(
                order["status"] in {"UNKNOWN", "RECONCILIATION_REQUIRED"}
                for order in orders
            )
            counts["order_rejected"] += sum(
                order["status"] == "REJECTED" for order in orders
            )
        if receipt is not None:
            if receipt.get("reason") in _RISK:
                counts["risk_rejected"] += 1
            elif receipt.get("reason") in _NO_SETUP:
                counts["no_setup"] += 1
            elif receipt["outcome"] == "IGNORED":
                counts["ignored"] += 1
            elif receipt["outcome"] == "EXPIRED":
                counts["expired"] += 1
            continue
        code = task.get("error_code") if task else None
        if attempts and code in _NO_SETUP:
            counts["no_setup"] += 1
        elif attempts and code in {"CANDLE_ARCHIVE_STALE", "CANDLE_HISTORY_INCOMPLETE"}:
            counts["market_wait"] += 1
        elif attempts and code in _RISK:
            counts["risk_rejected"] += 1
        elif attempts and code in _EXPECTED_WAIT:
            counts["expected_wait"] += 1
        elif attempts and code:
            counts["retry_error"] += 1
        elif not attempts and not candidate and expiry <= now:
            counts["missed"] += 1
        elif not attempts and not candidate:
            counts["pending_live"] += 1
        # A candidate is evidence of evaluation even if the mutable task was
        # reset, but does not prove its first attempt preceded the original TTL.
        if candidate and not attempts:
            counts["unknown"] += 1
    if counts["missed"]:
        status, reason = "BLOCKED", "SAMPLE_MISSED"
    elif counts["order_rejected"]:
        status, reason = "BLOCKED", "ORDER_REJECTED"
    elif counts["order_unknown"]:
        status, reason = "UNKNOWN", "ORDER_RECONCILIATION_REQUIRED"
    elif counts["unknown"]:
        status, reason = "UNKNOWN", "SAMPLE_INVALID"
    elif counts["retry_error"]:
        status, reason = "BLOCKED", "BACKLOG_RETRY"
    elif counts["risk_rejected"]:
        status, reason = "WAITING", "RISK_REJECTED"
    elif counts["market_wait"]:
        status, reason = "WAITING", "MARKET_WAIT"
    elif counts["no_setup"]:
        status, reason = "WAITING", "NO_SETUP"
    elif counts["order_pending"]:
        status, reason = "WAITING", "ORDER_PENDING"
    elif counts["pending_live"] or counts["processing"]:
        status, reason = "WAITING", "WAITING_ATTEMPT"
    elif counts["expected_wait"]:
        status, reason = "WAITING", "STRATEGY_WAIT"
    elif counts["ignored"] or counts["expired"] or counts["non_entry"]:
        status, reason = "WAITING", "TERMINAL_OR_NON_ENTRY"
    elif not rows:
        status, reason = "WAITING", "NO_RECENT_SIGNALS"
    elif counts["attempted"] or counts["receipts"]:
        status, reason = "OBSERVED", "SAMPLE_OBSERVED"
    else:
        status, reason = "WAITING", "WAITING_ATTEMPT"
    return _check(
        status,
        reason,
        now,
        counts=None if status == "UNKNOWN" else counts,
        truncated=len(rows) > SAMPLE_LIMIT,
    )


def execution_health(
    conn, *, context, tenant_id, instance, now_ms=None, deadline_monotonic=None
):
    """Use the caller's context+observation deadline, capped at 1.5s from here."""
    now = time.time_ns() // 1000000 if now_ms is None else now_ms
    if type(now) is not int or not 0 <= now <= 2**53 - 1:
        raise ValueError("DASHBOARD_CLOCK_INVALID")
    result = {
        "schema": "execution-health-v1",
        "observed_at_ms": now,
        "max_age_ms": MAX_AGE_MS,
        "execution_account": context,
        "execution_authorized": False,
        "checks": {},
        "sources": [],
    }
    budget = _Budget(conn, deadline_monotonic)
    try:
        strategy_identifier(instance)
        if type(context) is not dict or not tenant_id:
            raise ValueError("scope missing")
        scope = AccountScope("BINANCE", context["account_id"], "SANDBOX", "FUTURES")
    except (ValueError, TypeError, KeyError):
        result["status"] = "UNKNOWN"
        result["checks"] = {
            name: _check("UNKNOWN", "EXECUTION_ACCOUNT_UNCONFIRMED", now)
            for name in ("route", "strategy", "management")
        }
        return result
    checks = result["checks"]
    checks["route"] = _optional(
        budget, now, lambda: _route(budget, context, tenant_id, now)
    )
    checks["strategy"] = _optional(
        budget, now, lambda: _strategy(budget, scope, instance, now)
    )
    checks["management"] = _optional(
        budget, now, lambda: _management(budget, scope, context, tenant_id, now)
    )
    strategy = checks["strategy"]
    coverage = {
        "window_ms": WINDOW_MS,
        "from_ms": max(0, now - WINDOW_MS, strategy.get("published_at_ms", 0)),
        "to_ms": now,
        "account_id": scope.account_id,
        "instance_id": instance,
        "generation": strategy.get("generation"),
        "route_epoch": context.get("epoch"),
        "scope": "CURRENT_CONSUMER_SAMPLE",
        "timeliness": "UNPROVEN",
        "route_epoch_attribution": "UNPROVEN",
    }
    for source in SOURCES:
        observed = _check("UNKNOWN", "STRATEGY_SCOPE_UNCONFIRMED", now)
        if strategy["status"] != "UNKNOWN" and checks["route"]["status"] != "UNKNOWN":
            if strategy.get("mode") != "ACTIVE":
                observed = _check("WAITING", "STRATEGY_INACTIVE", now)
            elif checks["route"]["status"] != "OBSERVED":
                observed = _check("WAITING", "ROUTE_INACTIVE", now)
            else:
                observed = _optional(
                    budget,
                    now,
                    lambda source=source: _source(
                        budget, source, scope, instance, strategy, now, coverage
                    ),
                )
        result["sources"].append(
            {
                "source": source,
                "counts": None,
                "limit": SAMPLE_LIMIT,
                "truncated": None,
                "coverage": dict(coverage),
                **observed,
            }
        )
    # The binding digest is an internal evidence equality value, not UI content.
    strategy.pop("binding_digest", None)
    statuses = {check["status"] for check in (*checks.values(), *result["sources"])}
    result["status"] = next(
        s for s in ("BLOCKED", "UNKNOWN", "WAITING", "OBSERVED") if s in statuses
    )
    return result
