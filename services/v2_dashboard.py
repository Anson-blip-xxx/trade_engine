"""Read-only operator dashboard for the isolated V2 Testnet PostgreSQL schema."""

import json
import logging
import os
import re
import time
import traceback
from datetime import datetime
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import BoundedSemaphore
from urllib.parse import urlsplit
from uuid import uuid4
from zoneinfo import ZoneInfo

from psycopg.errors import QueryCanceled

from services.v2_dashboard_signals import (
    bounded_funnel,
    consumers_for,
    observe_signals,
    registered_producers,
)
from services.v2_performance_reporting import performance, signal_funnel
from v2_core.database import connection_factory
from v2_core.state import StateKey

_ZONE = ZoneInfo("Asia/Shanghai")
_ASSETS = Path(__file__).resolve().parent.parent / "web" / "v2_dashboard"
_TRADE = re.compile(r"^/api/trades/([0-9a-fA-F-]{36})$")
_LOG = logging.getLogger(__name__)


def _value(value):
    if isinstance(value, datetime):
        return value.astimezone(_ZONE).isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    return value


def _rows(cursor):
    keys = [column.name for column in cursor.description]
    return [dict(zip(keys, map(_value, row), strict=True)) for row in cursor.fetchall()]


class DashboardData:
    def __init__(
        self,
        connect,
        tenant_id=None,
        *,
        runtime_mode="UNKNOWN",
        typed_instance="causal-trend-v1",
    ):
        self.connect = connect
        self.tenant_id = tenant_id
        self.typed_instance = typed_instance
        # A deployment declaration, not a mode inferred from the newest row or
        # the management heartbeat (which is shared by several runtime modes).
        self.runtime_mode = (
            runtime_mode if runtime_mode in ("LEGACY", "TYPED_STRATEGY") else "UNKNOWN"
        )

    def _health(self, conn, context):
        observation = {
            "runtime_mode": self.runtime_mode,
            "status": "UNKNOWN",
            "reason": "RUNTIME_MODE_UNCONFIRMED",
            "execution_health": "UNKNOWN",
        }
        if self.runtime_mode == "UNKNOWN":
            return [], observation
        if not context or not context.get("account_id"):
            return [], dict(observation, reason="EXECUTION_ACCOUNT_UNCONFIRMED")
        scope = {
            "exchange": "BINANCE",
            "account_id": context["account_id"],
            "environment": "SANDBOX",
            "product": "FUTURES",
        }
        key = StateKey(
            **scope,
            namespace="trading-health-v1",
            key="typed-latest" if self.runtime_mode == "TYPED_STRATEGY" else "latest",
        )
        observation["source_key"] = key.key
        # Exact current checkpoint PK, no history scan or newest-row election.
        rows = _rows(
            conn.execute(
                "SELECT account_id,payload FROM v2_business_health_dashboard "
                "WHERE state_id=%s AND account_id=%s AND health_key=%s",
                (key.identity, scope["account_id"], key.key),
            )
        )
        if len(rows) != 1:
            return [], dict(observation, reason="HEALTH_EVIDENCE_MISSING")
        payload = rows[0]["payload"]
        if type(payload) is not dict or payload.get("account_scope") != scope:
            return [], dict(observation, reason="HEALTH_SCOPE_INVALID")
        expected_mode = payload.get("runtime_mode", "LEGACY")
        if expected_mode != self.runtime_mode:
            return [], dict(observation, reason="HEALTH_MODE_INVALID")
        stamp = payload.get("observed_at_ms")
        now = time.time_ns() // 1000000
        if type(stamp) is not int or not -5000 <= now - stamp <= 60000:
            return [], dict(observation, reason="HEALTH_EVIDENCE_STALE")
        if self.runtime_mode == "TYPED_STRATEGY":
            # typed-latest currently has account scope, not a route-generation
            # binding or typed queue coverage. Show its bounded business facts,
            # never certify the current execution lane as healthy from them.
            return rows, dict(
                observation,
                status="PARTIAL",
                reason="TYPED_ROUTE_AND_QUEUE_NOT_VERIFIED",
            )
        return rows, dict(observation, status="CURRENT", reason="CURRENT_OBSERVATION")

    def context(self, conn):
        if self.tenant_id is None:
            return (
                None  # Legacy offline report callers; deployed server requires tenant.
            )
        rows = _rows(
            conn.execute(
                """
            SELECT a.registry_id::text,a.account_id,COALESCE(n.alias,a.display_name) AS alias,
              r.epoch,r.phase,r.blockers
            FROM v2_execution_routes r JOIN v2_tenant_accounts a
              ON a.tenant_id=r.tenant_id AND a.registry_id=r.target_registry
            LEFT JOIN v2_account_aliases n ON n.tenant_id=a.tenant_id AND n.registry_id=a.registry_id
            WHERE r.tenant_id=%s AND r.environment='SANDBOX'
              AND a.environment='SANDBOX' AND a.exchange='BINANCE' AND a.product='FUTURES'
              AND r.phase IN ('ACTIVE','DRAINING','BLOCKED','STARTING','STOPPED')
        """,
                (self.tenant_id,),
            )
        )
        if len(rows) != 1:
            raise ValueError("NO_CONFIRMED_EXECUTION_ACCOUNT")
        return rows[0]

    def _producers(self, conn, account):
        return registered_producers(
            conn, account, self.runtime_mode, self.typed_instance
        )

    def execution_health(self):
        """Optional bounded diagnostics; never part of the trading overview read."""
        from services.v2_dashboard_execution_health import execution_health

        if self.runtime_mode != "TYPED_STRATEGY":
            return {
                "schema": "execution-health-v1",
                "observed_at_ms": time.time_ns() // 1000000,
                "execution_account": None,
                "status": "UNKNOWN",
                "reason": "TYPED_RUNTIME_NOT_CONFIRMED",
                "execution_authorized": False,
                "checks": {},
                "sources": [],
            }
        with self.connect() as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            conn.execute("SET LOCAL jit=off")
            conn.execute("SET LOCAL max_parallel_workers_per_gather=0")
            conn.execute("SET LOCAL statement_timeout='1500ms'")
            conn.execute("SET LOCAL lock_timeout='75ms'")
            deadline = time.monotonic() + 1.5
            context = self.context(conn)
            return execution_health(
                conn,
                context=context,
                tenant_id=self.tenant_id,
                instance=self.typed_instance,
                deadline_monotonic=deadline,
            )

    def _funnel(self, conn, account, producers=None):
        # Roll back only the optional query if it exceeds its budget.
        try:
            with conn.transaction():
                if self.runtime_mode == "TYPED_STRATEGY":
                    return bounded_funnel(
                        conn, account=account, producers=producers or ()
                    )
                rows = signal_funnel(conn, account)
        except QueryCanceled:
            return {"signal_funnel": [], "signal_funnel_status": "TIMEOUT"}
        return {
            "signal_funnel": [
                dict(
                    zip(
                        ("source", "received", "processed", "intents", "filled"),
                        row,
                        strict=True,
                    )
                )
                for row in rows
            ],
            "signal_funnel_status": "AVAILABLE",
        }

    def funnel(self):
        with self.connect() as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            conn.execute("SET LOCAL jit=off")
            conn.execute("SET LOCAL statement_timeout='3s'")
            context = self.context(conn)
            account = context["account_id"] if context else None
            producers, _ = self._producers(conn, account)
            result = self._funnel(conn, account, producers)
        return {
            "as_of": datetime.now(_ZONE).isoformat(),
            "execution_account": context,
            **result,
        }

    def overview(self, *, include_funnel=True):
        with self.connect() as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            conn.execute("SET LOCAL jit=off")
            conn.execute("SET LOCAL statement_timeout='2s'")
            context = self.context(conn)
            account = context["account_id"] if context else None
            producers, producer_status = self._producers(conn, account)
            reports = performance(conn, account, producers=producers)
            if self.runtime_mode == "TYPED_STRATEGY" and not producers:
                reports["summary"] = {name: None for name in reports["summary"]}
                reports["summary"]["data_status"] = "STRATEGY_SCOPE_UNKNOWN"
            funnel = (
                self._funnel(conn, account, producers)
                if include_funnel
                else {"signal_funnel": [], "signal_funnel_status": "DEFERRED"}
            )
            health, health_observation = self._health(conn, context)
            trades = _rows(
                conn.execute(
                    """
                WITH recent_intents AS MATERIALIZED (
                    SELECT i.* FROM v2_trade_intents i
                    WHERE i.environment='SANDBOX' AND i.product='FUTURES'
                      AND i.exchange='BINANCE' AND (%s::text IS NULL OR i.account_id=%s)
                      AND i.producer=ANY(%s)
                    ORDER BY i.created_at DESC,i.intent_id DESC LIMIT 100
                )
                SELECT i.intent_id::text AS id,i.created_at,i.producer,i.status,
                  i.payload->>'symbol' AS symbol,i.payload->>'side' AS side,
                  i.payload->>'quantity' AS planned_quantity,
                  e.snapshot->>'rationale' AS rationale,
                  e.snapshot->>'source' AS signal_source,
                  e.snapshot->'features'->'evaluation'->'market_plan'->>'event_type' AS event_type,
                  ep.status AS episode_status,
                  COALESCE(f.open_qty,0) AS open_qty,
                  COALESCE(f.close_qty,0) AS close_qty,
                  f.entry_price,f.exit_price,f.first_open_ms,f.last_close_ms,
                  o.net_pnl,o.return_pct,
                  st.evidence->>'net_pnl' AS settled_net_pnl,st.settled_at
                FROM recent_intents i
                JOIN v2_decision_evidence e ON e.evidence_ref=i.evidence_ref
                LEFT JOIN v2_episodes ep ON ep.episode_id=i.intent_id
                LEFT JOIN LATERAL (
                    SELECT SUM(x.quantity) FILTER (WHERE ord.leg='OPEN') AS open_qty,
                      SUM(x.quantity) FILTER (WHERE ord.leg='CLOSE') AS close_qty,
                      SUM(x.quantity*x.price) FILTER (WHERE ord.leg='OPEN') /
                        NULLIF(SUM(x.quantity) FILTER (WHERE ord.leg='OPEN'),0) AS entry_price,
                      SUM(x.quantity*x.price) FILTER (WHERE ord.leg='CLOSE') /
                        NULLIF(SUM(x.quantity) FILTER (WHERE ord.leg='CLOSE'),0) AS exit_price,
                      MIN(x.occurred_at_ms) FILTER (WHERE ord.leg='OPEN') AS first_open_ms,
                      MAX(x.occurred_at_ms) FILTER (WHERE ord.leg='CLOSE') AS last_close_ms
                    FROM v2_orders ord JOIN v2_fills x USING(order_id)
                    WHERE ord.episode_id=i.intent_id
                ) f ON TRUE
                LEFT JOIN LATERAL (
                    SELECT evidence,settled_at FROM v2_settlements
                    WHERE episode_id=i.intent_id ORDER BY revision DESC LIMIT 1
                ) st ON TRUE
                LEFT JOIN v2_directional_outcomes o ON o.episode_id=i.intent_id
                ORDER BY i.created_at DESC,i.intent_id DESC
            """,
                    (account, account, list(producers)),
                )
            )
            signals = _rows(
                conn.execute(
                    """
                WITH recent AS MATERIALIZED (
                  SELECT s.* FROM (VALUES ('tv_bridge'),('s3'),('quant')) sources(source)
                  CROSS JOIN LATERAL (
                    SELECT signal_id,source,received_at,snapshot FROM v2_inbound_signals
                    WHERE environment='SANDBOX' AND source=sources.source
                    ORDER BY received_at DESC LIMIT 24
                  ) s ORDER BY s.received_at DESC LIMIT 24
                )
                SELECT signal_id::text AS id,source,received_at,
                  (SELECT jsonb_agg(jsonb_build_object('consumer',r.consumer,'outcome',r.outcome,'reason',r.reason))
                   FROM v2_signal_receipts r WHERE r.signal_id=recent.signal_id
                   AND (%s::text IS NULL OR r.consumer=ANY(%s))) AS decisions,
                  snapshot->>'symbol' AS symbol,snapshot->>'signal' AS signal,
                  snapshot->>'observed_at' AS observed_at_ms,
                  snapshot->>'expires_at_ms' AS expires_at_ms,
                  snapshot->'features'->>'strength' AS strength
                FROM recent
                ORDER BY received_at DESC LIMIT 24
            """,
                    (
                        account or "UNCONFIRMED"
                        if self.runtime_mode == "TYPED_STRATEGY"
                        else account,
                        consumers_for(account, producers),
                    ),
                )
            )
            if self.runtime_mode == "TYPED_STRATEGY":
                try:
                    with conn.transaction():
                        signals = observe_signals(
                            conn, signals, account=account, producers=producers
                        )
                except QueryCanceled:
                    # Roll back the optional read only; don't erase confirmed
                    # trades or falsely label missing observations unclaimed.
                    for signal in signals:
                        signal["observations"] = [
                            {"status": "UNKNOWN", "reason": "OBSERVATION_TIMEOUT"}
                        ]
            settlements = _rows(
                conn.execute(
                    """
                SELECT s.episode_id::text AS id,s.settled_at,
                  s.evidence->>'net_pnl' AS net_pnl,i.payload->>'symbol' AS symbol
                FROM v2_settlements s JOIN v2_trade_intents i
                  ON i.intent_id=s.episode_id
                WHERE i.environment='SANDBOX' AND i.producer=ANY(%s)
                  AND i.exchange='BINANCE' AND i.product='FUTURES' AND (%s::text IS NULL OR i.account_id=%s)
                  AND s.revision=(SELECT max(x.revision) FROM v2_settlements x
                                  WHERE x.episode_id=s.episode_id)
                ORDER BY s.settled_at ASC
            """,
                    (list(producers), account, account),
                )
            )
        return {
            "as_of": datetime.now(_ZONE).isoformat(),
            "scope": "BINANCE · FUTURES · TESTNET",
            "execution_account": context,
            "signal_scope": "共享市场信号；消费结果、意图和成交仅统计当前执行账户",
            "strategy_observation": {
                "status": producer_status,
                "producers": list(producers),
            },
            "summary": reports["summary"],
            "daily": reports["daily"],
            **funnel,
            "trades": trades,
            "signals": signals,
            "settlements": settlements,
            "health": health,
            "health_observation": health_observation,
        }

    @staticmethod
    def consumers(account):
        from v2_core.strategy import StrategyScope

        return (
            [
                StrategyScope("BINANCE", account, "SANDBOX", "FUTURES", p).consumer
                for p in ("s6", "s8")
            ]
            if account
            else []
        )

    def trade(self, trade_id):
        with self.connect() as conn:
            conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
            context = self.context(conn)
            account = context["account_id"] if context else None
            producers, _ = self._producers(conn, account)
            cursor = conn.execute(
                """
                SELECT i.intent_id::text AS id,i.created_at,i.status,i.producer,
                  i.payload,e.snapshot,s.request_key AS signal_event_id,
                  s.source AS signal_source
                FROM v2_trade_intents i
                JOIN v2_decision_evidence e ON e.evidence_ref=i.evidence_ref
                LEFT JOIN v2_inbound_signals s ON s.signal_id=i.signal_id
                WHERE i.intent_id=%s::uuid AND i.environment='SANDBOX'
                  AND i.product='FUTURES' AND i.producer=ANY(%s)
                  AND i.exchange='BINANCE' AND (%s::text IS NULL OR i.account_id=%s)
            """,
                (trade_id, list(producers), account, account),
            )
            records = _rows(cursor)
            if not records:
                return None
            item = records[0]
            payload, snapshot = item.pop("payload") or {}, item.pop("snapshot") or {}
            evaluation = (snapshot.get("features") or {}).get("evaluation") or {}
            item["decision"] = {
                "symbol": payload.get("symbol"),
                "side": payload.get("side"),
                "planned_quantity": payload.get("quantity"),
                "rationale": snapshot.get("rationale"),
                "observed_at_ms": snapshot.get("observed_at"),
                "market_plan": evaluation.get("market_plan"),
                "sizing": evaluation.get("sizing"),
            }
            item["orders"] = _rows(
                conn.execute(
                    """
                SELECT order_id::text AS id,leg,status,quantity,
                  exchange_order_id,updated_at FROM v2_orders
                WHERE episode_id=%s::uuid ORDER BY updated_at,order_id
            """,
                    (trade_id,),
                )
            )
            item["fills"] = _rows(
                conn.execute(
                    """
                SELECT f.fill_key,o.leg,f.quantity,f.price,f.fee,
                  f.fee_currency,f.occurred_at_ms
                FROM v2_fills f JOIN v2_orders o USING(order_id)
                WHERE o.episode_id=%s::uuid ORDER BY f.occurred_at_ms,f.fill_key
            """,
                    (trade_id,),
                )
            )
            settled = _rows(
                conn.execute(
                    """
                SELECT revision,currency,evidence->>'net_pnl' AS net_pnl,
                  settled_at FROM v2_settlements WHERE episode_id=%s::uuid
                ORDER BY revision DESC LIMIT 1
            """,
                    (trade_id,),
                )
            )
            item["settlement"] = settled[0] if settled else None
            outcome = _rows(
                conn.execute(
                    """
                SELECT net_pnl,return_pct,quality_score,closing_price,
                  event_type,closed_at_ms FROM v2_directional_outcomes
                WHERE episode_id=%s::uuid
            """,
                    (trade_id,),
                )
            )
            item["outcome"] = outcome[0] if outcome else None
        return item


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 16
    _slots = BoundedSemaphore(8)

    def process_request(self, request, client_address):
        if not self._slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._slots.release()


class Handler(BaseHTTPRequestHandler):
    data = None
    _analytics_slots = BoundedSemaphore(2)
    _health_slots = BoundedSemaphore(2)

    def log_message(self, _format, *_args):
        pass

    def do_GET(self):
        path = urlsplit(self.path).path
        try:
            if path == "/api/overview":
                return self._json(200, self.data.overview(include_funnel=False))
            if path == "/api/execution-health":
                if not self._health_slots.acquire(blocking=False):
                    return self._json(503, {"error": "HEALTH_OBSERVATION_BUSY"})
                try:
                    return self._json(200, self.data.execution_health())
                finally:
                    self._health_slots.release()
            if path == "/api/signal-funnel":
                if not self._analytics_slots.acquire(blocking=False):
                    return self._json(503, {"error": "ANALYTICS_BUSY"})
                try:
                    return self._json(200, self.data.funnel())
                finally:
                    self._analytics_slots.release()
            match = _TRADE.fullmatch(path)
            if match:
                trade = self.data.trade(match.group(1))
                return (
                    self._json(200, trade)
                    if trade
                    else self._json(404, {"error": "NOT_FOUND"})
                )
            assets = {
                "/": ("index.html", "text/html; charset=utf-8"),
                "/app.css": ("app.css", "text/css; charset=utf-8"),
                "/app.js": ("app.js", "text/javascript; charset=utf-8"),
            }
            if path not in assets:
                return self._send(404, "text/plain", b"Not found")
            filename, mime = assets[path]
            return self._send(200, mime, (_ASSETS / filename).read_bytes())
        except Exception as exc:  # noqa: BLE001 - never log SQL, params or exception text
            sqlstate = getattr(exc, "sqlstate", None)
            frames = traceback.extract_tb(exc.__traceback__)
            _LOG.error(
                "dashboard_request_failed %s",
                json.dumps(
                    {
                        "request_id": uuid4().hex,
                        "route": path
                        if path
                        in {
                            "/api/overview",
                            "/api/signal-funnel",
                            "/api/execution-health",
                        }
                        else "trade_detail"
                        if _TRADE.fullmatch(path)
                        else "static",
                        "error_type": type(exc).__name__,
                        "sqlstate": sqlstate
                        if isinstance(sqlstate, str)
                        and re.fullmatch(r"[0-9A-Z]{5}", sqlstate)
                        else None,
                        "frames": [
                            {"function": frame.name, "line": frame.lineno}
                            for frame in frames[-5:]
                        ],
                    },
                    sort_keys=True,
                ),
            )
            return self._json(503, {"error": "DATA_UNAVAILABLE"})

    def _json(self, status, payload):
        return self._send(
            status,
            "application/json",
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(),
        )

    def _send(self, status, mime, body):
        self.send_response(status)
        self.send_header("Content-Type", mime)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header(
            "Content-Security-Policy",
            "default-src 'none'; script-src 'self'; style-src 'self'; "
            "connect-src 'self'; img-src 'self' data:; base-uri 'none'; "
            "frame-ancestors 'none'",
        )
        self.end_headers()
        self.wfile.write(body)


def main():
    connect = connection_factory(
        "dbname=trade_v2_testnet host=/var/run/postgresql port=55432 connect_timeout=2",
        schema="trade_v2",
        read_only=True,
    )
    Handler.data = DashboardData(
        connect,
        os.environ["V2_DASHBOARD_TENANT"],
        runtime_mode=os.environ.get("V2_CONTROLLER_WORKER_MODE", "UNKNOWN"),
        typed_instance=os.environ.get("V2_TYPED_INSTANCE", "causal-trend-v1"),
    )
    with _Server(("127.0.0.1", 19527), Handler) as server:
        server.serve_forever(poll_interval=0.25)


if __name__ == "__main__":
    main()
