"""Compact SQLite WAL ledger for Trade Engine V3.

Stores equity snapshots, rebalance events, executed orders, strategy state
(carry rank-hysteresis state + last rebalance timestamps), and engine controls.
Uses <10 MB/year — eliminating V2's 150+ GB PostgreSQL audit bloat.
"""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from typing import Any


SCHEMA_SQL = """
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;

CREATE TABLE IF NOT EXISTS kv_state (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS equity_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms INTEGER NOT NULL,
    wallet_balance REAL NOT NULL,
    margin_balance REAL NOT NULL,
    unrealized_pnl REAL NOT NULL,
    peak_equity REAL NOT NULL,
    drawdown_pct REAL NOT NULL,
    gross_exposure REAL NOT NULL,
    net_exposure REAL NOT NULL,
    open_positions INTEGER NOT NULL,
    risk_scale REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_eq_ts ON equity_snapshots(ts_ms);

CREATE TABLE IF NOT EXISTS orders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms INTEGER NOT NULL,
    client_order_id TEXT UNIQUE NOT NULL,
    exchange_order_id TEXT,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    order_type TEXT NOT NULL,
    reduce_only INTEGER NOT NULL DEFAULT 0,
    quantity REAL NOT NULL,
    ref_price REAL NOT NULL,
    avg_fill_price REAL,
    executed_qty REAL,
    notional_usdt REAL NOT NULL,
    status TEXT NOT NULL,
    reason TEXT NOT NULL,
    error TEXT
);
CREATE INDEX IF NOT EXISTS idx_ord_ts ON orders(ts_ms);

CREATE TABLE IF NOT EXISTS rebalance_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts_ms INTEGER NOT NULL,
    bar_time_ms INTEGER NOT NULL,
    carry_updated INTEGER NOT NULL,
    tsmom_updated INTEGER NOT NULL,
    equity REAL NOT NULL,
    drawdown_pct REAL NOT NULL,
    risk_scale REAL NOT NULL,
    orders_planned INTEGER NOT NULL,
    orders_filled INTEGER NOT NULL,
    orders_failed INTEGER NOT NULL,
    summary_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_reb_ts ON rebalance_runs(ts_ms);

CREATE TABLE IF NOT EXISTS income_events (
    tran_id TEXT NOT NULL,
    ts_ms INTEGER NOT NULL,
    symbol TEXT NOT NULL,
    income_type TEXT NOT NULL,
    income REAL NOT NULL,
    asset TEXT NOT NULL,
    trade_id TEXT,
    info TEXT,
    PRIMARY KEY (tran_id, income_type, asset)
);
CREATE INDEX IF NOT EXISTS idx_inc_ts ON income_events(ts_ms);
CREATE INDEX IF NOT EXISTS idx_inc_sym_type ON income_events(symbol, income_type, ts_ms);
"""


class Ledger:
    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.executescript(SCHEMA_SQL)
        self._migrate_income_table()
        self._conn.commit()

    def _migrate_income_table(self) -> None:
        """Upgrade legacy income_events(tran_id PRIMARY KEY) to composite PK
        so Binance REALIZED_PNL and COMMISSION sharing the same tranId do not collide.
        """
        row = self._conn.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='income_events'"
        ).fetchone()
        if not row or "PRIMARY KEY (tran_id, income_type, asset)" in (row["sql"] or ""):
            return
        with self._conn:
            self._conn.execute(
                """
                CREATE TABLE income_events_new (
                    tran_id TEXT NOT NULL,
                    ts_ms INTEGER NOT NULL,
                    symbol TEXT NOT NULL,
                    income_type TEXT NOT NULL,
                    income REAL NOT NULL,
                    asset TEXT NOT NULL,
                    trade_id TEXT,
                    info TEXT,
                    PRIMARY KEY (tran_id, income_type, asset)
                )
                """
            )
            self._conn.execute(
                """
                INSERT OR IGNORE INTO income_events_new
                SELECT tran_id, ts_ms, symbol, income_type, income, asset, trade_id, info
                FROM income_events
                """
            )
            self._conn.execute("DROP TABLE income_events")
            self._conn.execute("ALTER TABLE income_events_new RENAME TO income_events")
            self._conn.execute("CREATE INDEX IF NOT EXISTS idx_inc_ts ON income_events(ts_ms)")
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_inc_sym_type ON income_events(symbol, income_type, ts_ms)"
            )

    def close(self) -> None:
        self._conn.close()

    def get_kv(self, key: str, default: Any = None) -> Any:
        row = self._conn.execute(
            "SELECT value_json FROM kv_state WHERE key = ?", (key,)
        ).fetchone()
        if row is None:
            return default
        return json.loads(row["value_json"])

    def set_kv(self, key: str, value: Any) -> None:
        now = int(time.time() * 1000)
        self._conn.execute(
            """
            INSERT INTO kv_state(key, value_json, updated_at_ms)
            VALUES (?, ?, ?)
            ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json, updated_at_ms=excluded.updated_at_ms
            """,
            (key, json.dumps(value), now),
        )
        self._conn.commit()

    def is_paused(self) -> bool:
        return bool(self.get_kv("paused", False))

    def set_paused(self, paused: bool, reason: str = "") -> None:
        self.set_kv("paused", bool(paused))
        if reason:
            self.set_kv("pause_reason", reason)

    def get_peak_equity(self, current_equity: float) -> float:
        peak = float(self.get_kv("peak_equity", 0.0) or 0.0)
        if current_equity > peak:
            peak = current_equity
            self.set_kv("peak_equity", peak)
        return max(peak, current_equity, 1e-9)

    def record_equity(
        self,
        *,
        wallet_balance: float,
        margin_balance: float,
        unrealized_pnl: float,
        peak_equity: float,
        drawdown_pct: float,
        gross_exposure: float,
        net_exposure: float,
        open_positions: int,
        risk_scale: float,
        ts_ms: int | None = None,
    ) -> None:
        ts = ts_ms or int(time.time() * 1000)
        self._conn.execute(
            """
            INSERT INTO equity_snapshots(
                ts_ms, wallet_balance, margin_balance, unrealized_pnl,
                peak_equity, drawdown_pct, gross_exposure, net_exposure,
                open_positions, risk_scale
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ts,
                wallet_balance,
                margin_balance,
                unrealized_pnl,
                peak_equity,
                drawdown_pct,
                gross_exposure,
                net_exposure,
                open_positions,
                risk_scale,
            ),
        )
        self._conn.commit()

    def record_order(
        self,
        *,
        client_order_id: str,
        exchange_order_id: str | None,
        symbol: str,
        side: str,
        order_type: str,
        reduce_only: bool,
        quantity: float,
        ref_price: float,
        avg_fill_price: float | None,
        executed_qty: float | None,
        notional_usdt: float,
        status: str,
        reason: str,
        error: str | None = None,
        ts_ms: int | None = None,
    ) -> None:
        ts = ts_ms or int(time.time() * 1000)
        self._conn.execute(
            """
            INSERT OR REPLACE INTO orders(
                ts_ms, client_order_id, exchange_order_id, symbol, side, order_type,
                reduce_only, quantity, ref_price, avg_fill_price, executed_qty,
                notional_usdt, status, reason, error
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ts,
                client_order_id,
                exchange_order_id,
                symbol,
                side,
                order_type,
                1 if reduce_only else 0,
                quantity,
                ref_price,
                avg_fill_price,
                executed_qty,
                notional_usdt,
                status,
                reason,
                error,
            ),
        )
        self._conn.commit()

    def record_rebalance(
        self,
        *,
        bar_time_ms: int,
        carry_updated: bool,
        tsmom_updated: bool,
        equity: float,
        drawdown_pct: float,
        risk_scale: float,
        orders_planned: int,
        orders_filled: int,
        orders_failed: int,
        summary: dict[str, Any],
        ts_ms: int | None = None,
    ) -> None:
        ts = ts_ms or int(time.time() * 1000)
        self._conn.execute(
            """
            INSERT INTO rebalance_runs(
                ts_ms, bar_time_ms, carry_updated, tsmom_updated,
                equity, drawdown_pct, risk_scale,
                orders_planned, orders_filled, orders_failed, summary_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                ts,
                bar_time_ms,
                1 if carry_updated else 0,
                1 if tsmom_updated else 0,
                equity,
                drawdown_pct,
                risk_scale,
                orders_planned,
                orders_filled,
                orders_failed,
                json.dumps(summary),
            ),
        )
        self._conn.commit()

    def recent_equity(self, limit: int = 500) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM equity_snapshots ORDER BY ts_ms DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in reversed(rows)]

    def full_equity_downsampled(self, max_points: int = 360) -> list[dict[str, Any]]:
        """Return evenly downsampled equity curve across the entire ledger history."""
        total = int(self._conn.execute("SELECT COUNT(*) FROM equity_snapshots").fetchone()[0])
        if total <= max_points:
            rows = self._conn.execute(
                "SELECT * FROM equity_snapshots ORDER BY ts_ms ASC"
            ).fetchall()
            return [dict(r) for r in rows]
        step = max(1, total // max_points)
        rows = self._conn.execute(
            """
            SELECT * FROM (
                SELECT *, ROW_NUMBER() OVER (ORDER BY ts_ms ASC) AS rn
                FROM equity_snapshots
            ) WHERE rn = 1 OR rn = ? OR (rn % ? = 0)
            ORDER BY ts_ms ASC
            """,
            (total, step),
        ).fetchall()
        return [dict(r) for r in rows]

    def sync_cadence_gates(
        self,
        *,
        carry_rebal_hours: int,
        tsmom_rebal_hours: int,
        now_ms: int | None = None,
    ) -> dict[str, int]:
        """Track active rebalance cadences and reset a sleeve's gate counter when its cadence changes.

        Prevents stale historical updates from an older cadence (e.g. 12h TSMOM) from falsely
        satisfying the readiness gate after switching to a new cadence (e.g. 48h TSMOM).
        """
        now = now_ms if now_ms is not None else int(time.time() * 1000)
        result: dict[str, int] = {}
        for sleeve, col, target_h in (
            ("carry", "carry_updated", int(carry_rebal_hours)),
            ("tsmom", "tsmom_updated", int(tsmom_rebal_hours)),
        ):
            h_key = f"{sleeve}_rebal_hours_active"
            since_key = f"{sleeve}_gate_since_ms"
            prev_h = self.get_kv(h_key, None)
            prev_since = self.get_kv(since_key, None)

            if prev_h is not None:
                if int(prev_h) != target_h:
                    last_row = self._conn.execute(
                        f"SELECT MAX(ts_ms) FROM rebalance_runs WHERE {col} = 1"
                    ).fetchone()
                    last_ts = int(last_row[0]) if last_row and last_row[0] is not None else 0
                    since_ms = max(now, last_ts + 1)
                    self.set_kv(h_key, target_h)
                    self.set_kv(since_key, since_ms)
                else:
                    since_ms = int(prev_since or 0)
            else:
                # First initialization on a fresh or pre-existing DB: infer observed historical cadence
                rows = self._conn.execute(
                    f"SELECT ts_ms, bar_time_ms FROM rebalance_runs WHERE {col} = 1 ORDER BY bar_time_ms ASC"
                ).fetchall()
                diffs_h = [
                    (int(rows[i]["bar_time_ms"]) - int(rows[i - 1]["bar_time_ms"])) / 3_600_000.0
                    for i in range(1, len(rows))
                    if int(rows[i]["bar_time_ms"]) > int(rows[i - 1]["bar_time_ms"])
                ]
                if diffs_h:
                    diffs_h.sort()
                    median_h = diffs_h[len(diffs_h) // 2]
                    if abs(median_h - target_h) > 1.0:
                        last_ts = max(int(r["ts_ms"]) for r in rows)
                        since_ms = max(now, last_ts + 1)
                    else:
                        since_ms = 0
                else:
                    since_ms = 0
                self.set_kv(h_key, target_h)
                self.set_kv(since_key, since_ms)
            result[since_key] = since_ms
        return result

    def readiness_stats(self) -> dict[str, Any]:
        first_eq = self._conn.execute(
            "SELECT ts_ms, wallet_balance, margin_balance FROM equity_snapshots ORDER BY ts_ms ASC LIMIT 1"
        ).fetchone()
        latest_eq = self._conn.execute(
            "SELECT ts_ms, wallet_balance, margin_balance, drawdown_pct FROM equity_snapshots ORDER BY ts_ms DESC LIMIT 1"
        ).fetchone()
        max_dd_row = self._conn.execute(
            "SELECT MAX(drawdown_pct) AS max_dd FROM equity_snapshots"
        ).fetchone()
        carry_since = int(self.get_kv("carry_gate_since_ms", 0) or 0)
        tsmom_since = int(self.get_kv("tsmom_gate_since_ms", 0) or 0)
        reb_row = self._conn.execute(
            """
            SELECT
                COUNT(*) AS runs,
                COALESCE(SUM(CASE WHEN carry_updated = 1 AND ts_ms >= ? THEN 1 ELSE 0 END), 0) AS carry_updates,
                COALESCE(SUM(CASE WHEN tsmom_updated = 1 AND ts_ms >= ? THEN 1 ELSE 0 END), 0) AS tsmom_updates
            FROM rebalance_runs
            """,
            (carry_since, tsmom_since),
        ).fetchone()
        ord_row = self._conn.execute(
            """
            SELECT
                COUNT(*) AS total,
                SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed
            FROM orders
            WHERE error IS NULL OR error NOT LIKE '%-4005%'
            """
        ).fetchone()
        inc_row = self._conn.execute(
            """
            SELECT
                COALESCE(SUM(CASE WHEN income_type = 'FUNDING_FEE' THEN income ELSE 0 END), 0.0) AS funding_fee,
                COALESCE(SUM(CASE WHEN income_type = 'COMMISSION' THEN income ELSE 0 END), 0.0) AS commission
            FROM income_events
            WHERE asset = 'USDT'
            """
        ).fetchone()
        funding_fee = float(inc_row["funding_fee"] or 0.0) if inc_row else 0.0
        commission = float(inc_row["commission"] or 0.0) if inc_row else 0.0
        return {
            "first_equity_ts_ms": int(first_eq["ts_ms"]) if first_eq else None,
            "first_wallet_balance": float(first_eq["wallet_balance"]) if first_eq else 0.0,
            "first_margin_balance": float(first_eq["margin_balance"]) if first_eq else 0.0,
            "latest_wallet_balance": float(latest_eq["wallet_balance"]) if latest_eq else 0.0,
            "latest_margin_balance": float(latest_eq["margin_balance"]) if latest_eq else 0.0,
            "max_drawdown_pct": float(max_dd_row["max_dd"] or 0.0) * 100.0 if max_dd_row else 0.0,
            "carry_updates": int(reb_row["carry_updates"] or 0) if reb_row else 0,
            "tsmom_updates": int(reb_row["tsmom_updates"] or 0) if reb_row else 0,
            "carry_gate_since_ms": carry_since,
            "tsmom_gate_since_ms": tsmom_since,
            "carry_rebal_hours": int(self.get_kv("carry_rebal_hours_active", 48) or 48),
            "tsmom_rebal_hours": int(self.get_kv("tsmom_rebal_hours_active", 48) or 48),
            "orders_total_since_clean": int(ord_row["total"] or 0) if ord_row else 0,
            "orders_failed_since_clean": int(ord_row["failed"] or 0) if ord_row else 0,
            "funding_fee_total": round(funding_fee, 4),
            "commission_total": round(commission, 4),
            "net_carry_usdt": round(funding_fee + commission, 4),
        }

    def recent_orders(self, limit: int = 100) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM orders ORDER BY ts_ms DESC LIMIT ?", (limit,)
        ).fetchall()
        out = [dict(r) for r in rows]
        if not out:
            return out
        # Attach matched REALIZED_PNL & COMMISSION from exchange income_events within +/- 3000ms
        min_ts = min(int(r["ts_ms"]) for r in out) - 5000
        inc_rows = self._conn.execute(
            """
            SELECT ts_ms, symbol, income_type, income
            FROM income_events
            WHERE ts_ms >= ? AND income_type IN ('REALIZED_PNL', 'COMMISSION')
            ORDER BY ts_ms ASC
            """,
            (min_ts,),
        ).fetchall()
        # Match each income row to the nearest order of the same symbol within 4000ms
        pnl_by_oid: dict[int, float] = {}
        fee_by_oid: dict[int, float] = {}
        orders_by_sym: dict[str, list[dict[str, Any]]] = {}
        for o in out:
            orders_by_sym.setdefault(o["symbol"], []).append(o)
        for inc in inc_rows:
            cands = orders_by_sym.get(inc["symbol"])
            if not cands:
                continue
            best = min(cands, key=lambda o: abs(int(o["ts_ms"]) - int(inc["ts_ms"])))
            if abs(int(best["ts_ms"]) - int(inc["ts_ms"])) <= 4000:
                oid = int(best["id"])
                if inc["income_type"] == "REALIZED_PNL":
                    pnl_by_oid[oid] = pnl_by_oid.get(oid, 0.0) + float(inc["income"])
                elif inc["income_type"] == "COMMISSION":
                    fee_by_oid[oid] = fee_by_oid.get(oid, 0.0) + float(inc["income"])
        for o in out:
            oid = int(o["id"])
            o["realized_pnl"] = round(pnl_by_oid[oid], 6) if oid in pnl_by_oid else None
            o["commission"] = round(fee_by_oid[oid], 6) if oid in fee_by_oid else None
        return out

    def last_income_ts_ms(self) -> int | None:
        row = self._conn.execute("SELECT MAX(ts_ms) FROM income_events").fetchone()
        return int(row[0]) if row and row[0] is not None else None

    def first_equity_ts_ms(self) -> int | None:
        row = self._conn.execute("SELECT MIN(ts_ms) FROM equity_snapshots").fetchone()
        return int(row[0]) if row and row[0] is not None else None

    def upsert_income_events(self, events: list[dict[str, Any]]) -> int:
        if not events:
            return 0
        rows = []
        for idx, e in enumerate(events):
            tran_id = str(e.get("tranId") or f"{e.get('time')}_{e.get('symbol')}_{e.get('incomeType')}_{idx}")
            rows.append(
                (
                    tran_id,
                    int(e.get("time", 0)),
                    str(e.get("symbol", "")),
                    str(e.get("incomeType", "")),
                    float(e.get("income", 0.0)),
                    str(e.get("asset", "USDT")),
                    str(e.get("tradeId", "")),
                    str(e.get("info", "")),
                )
            )
        before = self._conn.total_changes
        self._conn.executemany(
            """
            INSERT OR IGNORE INTO income_events(
                tran_id, ts_ms, symbol, income_type, income, asset, trade_id, info
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            rows,
        )
        self._conn.commit()
        return self._conn.total_changes - before

    def pnl_summary(self) -> dict[str, Any]:
        rows = self._conn.execute(
            """
            SELECT income_type, COALESCE(SUM(income), 0.0) AS total, COUNT(*) AS cnt
            FROM income_events
            WHERE asset = 'USDT'
            GROUP BY income_type
            """
        ).fetchall()
        by_type = {r["income_type"]: (float(r["total"]), int(r["cnt"])) for r in rows}
        realized, realized_cnt = by_type.get("REALIZED_PNL", (0.0, 0))
        funding, funding_cnt = by_type.get("FUNDING_FEE", (0.0, 0))
        commission, comm_cnt = by_type.get("COMMISSION", (0.0, 0))

        # Per-symbol PnL & funding breakdown
        sym_rows = self._conn.execute(
            """
            SELECT
                symbol,
                COALESCE(SUM(CASE WHEN income_type = 'REALIZED_PNL' THEN income ELSE 0 END), 0.0) AS realized_pnl,
                COALESCE(SUM(CASE WHEN income_type = 'FUNDING_FEE' THEN income ELSE 0 END), 0.0) AS funding_fee,
                COALESCE(SUM(CASE WHEN income_type = 'COMMISSION' THEN income ELSE 0 END), 0.0) AS commission,
                SUM(CASE WHEN income_type = 'FUNDING_FEE' THEN 1 ELSE 0 END) AS funding_prints
            FROM income_events
            WHERE asset = 'USDT' AND symbol != ''
            GROUP BY symbol
            ORDER BY (
                COALESCE(SUM(CASE WHEN income_type = 'REALIZED_PNL' THEN income ELSE 0 END), 0.0)
                + COALESCE(SUM(CASE WHEN income_type = 'FUNDING_FEE' THEN income ELSE 0 END), 0.0)
                + COALESCE(SUM(CASE WHEN income_type = 'COMMISSION' THEN income ELSE 0 END), 0.0)
            ) DESC
            """
        ).fetchall()
        by_symbol = [
            {
                "symbol": r["symbol"],
                "realized_pnl": round(float(r["realized_pnl"]), 4),
                "funding_fee": round(float(r["funding_fee"]), 4),
                "commission": round(float(r["commission"]), 4),
                "net_realized": round(float(r["realized_pnl"]) + float(r["funding_fee"]) + float(r["commission"]), 4),
                "funding_prints": int(r["funding_prints"] or 0),
            }
            for r in sym_rows
        ]
        return {
            "realized_pnl": round(realized, 4),
            "realized_count": realized_cnt,
            "funding_fee": round(funding, 4),
            "funding_count": funding_cnt,
            "commission": round(commission, 4),
            "commission_count": comm_cnt,
            "net_realized_pnl": round(realized + funding + commission, 4),
            "by_symbol": by_symbol,
        }

    def recent_rebalances(self, limit: int = 30) -> list[dict[str, Any]]:
        rows = self._conn.execute(
            "SELECT * FROM rebalance_runs ORDER BY ts_ms DESC LIMIT ?", (limit,)
        ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["summary"] = json.loads(d.pop("summary_json"))
            out.append(d)
        return out
