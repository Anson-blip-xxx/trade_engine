"""Bounded read-only typed observations; never admission or health authority."""

import re
import time
from dataclasses import asdict

from v2_core.account_risk import AccountScope
from v2_core.scheduling import TYPED_NO_SETUP_REASONS
from v2_core.state import StateKey
from v2_core.strategy import StrategyScope
from v2_core.strategy_registry import strategy_identifier

SOURCES = ("tv_bridge", "s3", "quant")
LEGACY_PRODUCERS = ("s6", "s8")
_EXPECTED_WAITS = {
    "TYPED_WAIT_NO_SETUP_" + reason for reason in TYPED_NO_SETUP_REASONS
} | {
    "TYPED_WAIT_SIZING_REFUSED_REFERENCE_PRICE_DRIFT",
    "TYPED_WAIT_POSITION_WAIT_STRATEGY_FACTS_EXISTING_POSITION",
}


def registered_producers(conn, account, mode, instance):
    """No newest-row election, guessed consumer or legacy fallback in typed mode."""
    if mode != "TYPED_STRATEGY":
        return LEGACY_PRODUCERS, "LEGACY_SCOPE"
    if not account:
        return (), "EXECUTION_ACCOUNT_UNCONFIRMED"
    strategy_identifier(instance)
    scope = AccountScope("BINANCE", account, "SANDBOX", "FUTURES")
    key = StateKey(**asdict(scope), namespace="strategy-deployment-v1", key=instance)
    row = conn.execute(
        "SELECT scope,account_scope,instance_id,generation,version,mode,history_matches "
        "FROM v2_strategy_deployment_dashboard WHERE state_id=%s",
        (key.identity,),
    ).fetchone()
    if row is None:
        return (), "STRATEGY_DEPLOYMENT_MISSING"
    if (
        row[0] != asdict(key)
        or row[1] != asdict(scope)
        or row[2] != instance
        or type(row[3]) is not int
        or row[3] != row[4]
        or row[5] not in {"ACTIVE", "DRAINING", "OFF", "SHADOW"}
        or row[6] is not True
    ):
        return (), "STRATEGY_DEPLOYMENT_INVALID"
    return (instance,), "REGISTERED_DEPLOYMENT"


def consumers_for(account, producers):
    return (
        [
            StrategyScope("BINANCE", account, "SANDBOX", "FUTURES", p).consumer
            for p in producers
        ]
        if account
        else []
    )


def signal_state(*, receipt, task, candidate, orders, expiry_ms, now_ms, scoped):
    """Attempt, evaluation, terminal receipt and actual order are distinct facts."""
    base = {"status": "UNKNOWN", "reason": "STRATEGY_SCOPE_UNCONFIRMED"}
    if not scoped:
        return base
    if orders:
        # Orders are only reached through this consumer's INTENT receipt and
        # the exact current account/environment/producer's durable intent.
        return {"status": "ORDER", "reason": "DURABLE_ORDER", "orders": orders}
    if receipt:
        return {
            "status": "RECEIPT",
            "reason": receipt["reason"],
            "outcome": receipt["outcome"],
        }
    attempts = task.get("attempts", 0) if task else 0
    if type(expiry_ms) is not int:
        return {"status": "UNKNOWN", "reason": "SIGNAL_EXPIRY_UNAVAILABLE"}
    if now_ms >= expiry_ms:
        return {
            "status": "EXPIRED",
            "reason": "ATTEMPTED" if attempts else "NEVER_ATTEMPTED",
            "attempts": attempts,
        }
    if task and task.get("lease_until_ms", 0) > now_ms:
        return {"status": "PROCESSING", "reason": "ACTIVE_LEASE", "attempts": attempts}
    if candidate:
        return {
            "status": "CANDIDATE",
            "reason": "FROZEN_CANDIDATE_NOT_ORDER",
            "attempts": attempts,
        }
    if attempts:
        reason = task.get("error_code")
        if reason and (
            type(reason) is not str or not re.fullmatch(r"[A-Z0-9_]{1,128}", reason)
        ):
            reason = "UNCLASSIFIED_DIAGNOSTIC"
        if reason in _EXPECTED_WAITS:
            return {"status": "EVALUATED_WAIT", "reason": reason, "attempts": attempts}
        if reason:
            return {"status": "RETRY_ERROR", "reason": reason, "attempts": attempts}
        return {
            "status": "ATTEMPTED",
            "reason": "RESULT_NOT_RECORDED",
            "attempts": attempts,
        }
    return {"status": "UNCLAIMED", "reason": "NO_ATTEMPT_OBSERVED", "attempts": 0}


def _facts(conn, signal_id, consumer, account, producer):
    # The lower-bound + physical LIMIT precedes equality verification. This
    # avoids the consumer/history plan that previously blocked live receipts.
    row = conn.execute(
        "SELECT signal_id,outcome,reason,intent_id FROM v2_signal_receipts "
        "WHERE consumer=%s AND signal_id>=%s ORDER BY signal_id LIMIT 1",
        (consumer, signal_id),
    ).fetchone()
    receipt = None
    if row and str(row[0]) == str(signal_id):
        receipt = {"outcome": row[1], "reason": row[2], "intent_id": row[3]}
    task_row = conn.execute(
        "SELECT attempts,error_code,extract(epoch FROM lease_until)*1000 "
        "FROM v2_strategy_tasks WHERE consumer=%s AND signal_id=%s",
        (consumer, signal_id),
    ).fetchone()
    task = (
        None
        if task_row is None
        else {
            "attempts": task_row[0],
            "error_code": task_row[1],
            "lease_until_ms": int(task_row[2]) if task_row[2] is not None else 0,
        }
    )
    candidate = (
        conn.execute(
            "SELECT 1 FROM v2_strategy_entry_candidates WHERE consumer=%s AND signal_id=%s",
            (consumer, signal_id),
        ).fetchone()
        is not None
    )
    orders = []
    if receipt and receipt["outcome"] == "INTENT" and receipt["intent_id"]:
        orders = [
            {"status": r[0], "filled_quantity": str(r[1])}
            for r in conn.execute(
                "SELECT o.status,coalesce((SELECT sum(f.quantity) FROM v2_fills f "
                "WHERE f.order_id=o.order_id),0) FROM v2_trade_intents i "
                "JOIN v2_orders o ON o.episode_id=i.intent_id AND o.leg='OPEN' "
                "WHERE i.intent_id=%s AND i.signal_id=%s AND i.account_id=%s "
                "AND i.producer=%s AND i.environment='SANDBOX' AND i.exchange='BINANCE' "
                "AND i.product='FUTURES' ORDER BY o.order_id LIMIT 8",
                (receipt["intent_id"], signal_id, account, producer),
            ).fetchall()
        ]
    return receipt, task, candidate, orders


def observe_signals(conn, signals, *, account, producers, now_ms=None):
    """At most 24 physical inbox rows; exact PK lookups cannot scan history."""
    if len(signals) > 24 or len(producers) > 2:
        raise ValueError("DASHBOARD_SIGNAL_OBSERVATION_BOUND_REQUIRED")
    now = time.time_ns() // 1000000 if now_ms is None else now_ms
    consumers = consumers_for(account, producers)
    for signal in signals:
        observations = []
        for producer, consumer in zip(producers, consumers, strict=True):
            receipt, task, candidate, orders = _facts(
                conn, signal["id"], consumer, account, producer
            )
            expiry = signal.get("expires_at_ms")
            try:
                expiry = int(expiry) if expiry is not None else None
            except (ValueError, TypeError):
                expiry = None
            observations.append(
                {
                    "producer": producer,
                    **signal_state(
                        receipt=receipt,
                        task=task,
                        candidate=candidate,
                        orders=orders,
                        expiry_ms=expiry,
                        now_ms=now,
                        scoped=True,
                    ),
                }
            )
        signal["observations"] = observations or [
            signal_state(
                receipt=None,
                task=None,
                candidate=False,
                orders=[],
                expiry_ms=None,
                now_ms=now,
                scoped=False,
            )
        ]
    return signals


def bounded_funnel(conn, *, account, producers, limit=200):
    """Explicit recent-day cohort, not an unbounded whole-day receipt join."""
    if type(limit) is not int or not 1 <= limit <= 200 or len(producers) > 2:
        raise ValueError("DASHBOARD_FUNNEL_BOUND_REQUIRED")
    consumers = consumers_for(account, producers)
    if not consumers:
        return {"signal_funnel": [], "signal_funnel_status": "UNKNOWN_SCOPE"}
    result = []
    for source in SOURCES:
        rows = conn.execute(
            "WITH recent AS MATERIALIZED (SELECT signal_id,received_at FROM v2_inbound_signals "
            "WHERE environment='SANDBOX' AND source=%s AND received_at>="
            "date_trunc('day',statement_timestamp() AT TIME ZONE 'Asia/Shanghai') AT TIME ZONE 'Asia/Shanghai' "
            "ORDER BY received_at DESC LIMIT %s), cohort AS MATERIALIZED ("
            "SELECT * FROM recent ORDER BY received_at DESC LIMIT %s) "
            ", facts AS MATERIALIZED (SELECT s.signal_id,s.received_at,t.attempts,"
            "r.signal_id AS receipt_signal,r.outcome,r.intent_id FROM cohort s "
            "CROSS JOIN unnest(%s::text[]) cs(consumer) LEFT JOIN LATERAL "
            "(SELECT signal_id,outcome,intent_id FROM v2_signal_receipts WHERE consumer=cs.consumer "
            "AND signal_id>=s.signal_id ORDER BY signal_id LIMIT 1) r ON r.signal_id=s.signal_id "
            "LEFT JOIN LATERAL (SELECT attempts FROM v2_strategy_tasks "
            "WHERE consumer=cs.consumer AND signal_id=s.signal_id LIMIT 1) t ON true), "
            "matched AS MATERIALIZED (SELECT f.*,i.intent_id AS verified_intent,"
            "EXISTS(SELECT 1 FROM v2_orders o WHERE o.episode_id=i.intent_id AND o.leg='OPEN' "
            "AND EXISTS(SELECT 1 FROM v2_fills x WHERE x.order_id=o.order_id OFFSET 0) OFFSET 0) AS filled "
            "FROM facts f LEFT JOIN LATERAL (SELECT intent_id FROM v2_trade_intents i "
            "WHERE i.intent_id=f.intent_id AND f.outcome='INTENT' AND i.signal_id=f.signal_id "
            "AND i.exchange='BINANCE' AND i.account_id=%s AND i.environment='SANDBOX' "
            "AND i.product='FUTURES' AND i.producer=ANY(%s) LIMIT 1) i ON true) "
            "SELECT signal_id,min(received_at),bool_or(coalesce(attempts,0)>0),"
            "bool_or(receipt_signal IS NOT NULL),bool_or(verified_intent IS NOT NULL),"
            "bool_or(filled),(SELECT count(*)>%s FROM recent) FROM matched GROUP BY signal_id",
            (
                source,
                limit + 1,
                limit,
                consumers,
                account,
                list(producers),
                limit,
            ),
        ).fetchall()
        if not rows:
            continue
        result.append(
            {
                "source": source,
                "received": len(rows),
                "attempted": sum(bool(r[2]) for r in rows),
                "processed": sum(bool(r[3]) for r in rows),
                "intents": sum(bool(r[4]) for r in rows),
                "filled": sum(bool(r[5]) for r in rows),
                "truncated": rows[0][6],
                "from": min(r[1] for r in rows).isoformat(),
                "to": max(r[1] for r in rows).isoformat(),
            }
        )
    return {
        "signal_funnel": result,
        "signal_funnel_status": "BOUNDED_SAMPLE",
        "signal_funnel_limit_per_source": limit,
    }
