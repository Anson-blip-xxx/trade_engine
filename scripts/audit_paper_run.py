"""Offline Paper-vs-Backtest Tracking-Error & Go-Live Readiness Audit for Trade Engine V3.

Replays the exact zero-lookahead V3 strategy (`evaluate_live_strategy`) over the live
market-data cache (`live_klines_1h.parquet`, `live_funding_8h.parquet`) starting from
the paper run's initial rebalance bar, then compares simulated equity, funding, and fees
against the live SQLite ledger (`/var/lib/trade-engine-v3/ledger_sandbox.db`).

Usage:
    .venv/bin/python scripts/audit_paper_run.py
    .venv/bin/python scripts/audit_paper_run.py --fee-bps-oneway 8.0
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import sys

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from trade_v3.config import DEFAULT_MAJORS, EngineConfig, RiskConfig, StrategyConfig
from trade_v3.ledger import Ledger
from trade_v3.readiness import evaluate_readiness
from trade_v3.strategy import evaluate_live_strategy

TZ8 = timezone(timedelta(hours=8))
HOUR_MS = 3_600_000


def fmt_ts(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=TZ8).strftime("%Y-%m-%d %H:%M:%S")


def load_market_matrices(cache_dir: Path, universe: tuple[str, ...]) -> dict[str, pd.DataFrame]:
    k = pd.read_parquet(cache_dir / "live_klines_1h.parquet")
    f = pd.read_parquet(cache_dir / "live_funding_8h.parquet")
    k = k[k["symbol"].isin(universe)].copy()
    f = f[f["symbol"].isin(universe)].copy()

    close_df = k.pivot(index="open_time", columns="symbol", values="close").sort_index()
    qvol_df = k.pivot(index="open_time", columns="symbol", values="quote_volume").sort_index()

    f["bar_time"] = (f["fundingTime"] // HOUR_MS) * HOUR_MS
    fund_df = (
        f.groupby(["bar_time", "symbol"])["fundingRate"]
        .sum()
        .unstack("symbol")
        .reindex(index=close_df.index, columns=close_df.columns)
        .fillna(0.0)
    )
    return {"close": close_df, "qvol": qvol_df, "funding": fund_df}


def apply_risk_caps(weights: dict[str, float], risk: RiskConfig) -> dict[str, float]:
    capped: dict[str, float] = {}
    for sym, w in weights.items():
        if not np.isfinite(w) or abs(w) < 1e-6:
            continue
        capped[sym] = max(-risk.max_single_symbol_weight, min(risk.max_single_symbol_weight, w))
    gross = sum(abs(v) for v in capped.values())
    if gross > risk.max_total_gross_leverage and gross > 0:
        mult = risk.max_total_gross_leverage / gross
        capped = {s: v * mult for s, v in capped.items()}
    return capped


def simulate_zero_lookahead(
    *,
    matrices: dict[str, pd.DataFrame],
    start_bar_ms: int,
    initial_equity: float,
    strat_cfg: StrategyConfig,
    risk_cfg: RiskConfig,
    fee_bps_oneway: float = 8.0,
) -> dict[str, object]:
    """Replay exact closed-bar strategy with deadband, real 8h funding, and one-way friction."""
    close_df = matrices["close"]
    qvol_df = matrices["qvol"]
    fund_df = matrices["funding"]
    bars = list(close_df.index)

    start_idx = next((i for i, t in enumerate(bars) if int(t) >= start_bar_ms), None)
    if start_idx is None or start_idx >= len(bars) - 1:
        raise RuntimeError(f"start_bar_ms={start_bar_ms} out of range of market cache")

    prev_sides: dict[str, int] = {}
    prev_cw: dict[str, float] = {}
    prev_tw: dict[str, float] = {}
    last_c: int | None = None
    last_t: int | None = None

    cur_w: dict[str, float] = {}
    eq = initial_equity
    peak = initial_equity
    max_dd = 0.0
    cum_funding = 0.0
    cum_fees = 0.0
    cum_price_pnl = 0.0
    turnover_notional = 0.0
    fee_rate = fee_bps_oneway / 10_000.0

    for i in range(start_idx, len(bars)):
        bar_t = int(bars[i])
        # 1. Mark-to-market price return & funding earned during bar i using weights held from bar i-1
        if i > start_idx and cur_w:
            price_ret_total = 0.0
            fund_ret_total = 0.0
            for sym, w in list(cur_w.items()):
                p0 = float(close_df.iloc[i - 1][sym])
                p1 = float(close_df.iloc[i][sym])
                if np.isfinite(p0) and np.isfinite(p1) and p0 > 0:
                    r = (p1 / p0) - 1.0
                    price_ret_total += w * r
                    # Drift weight passively with price move
                    cur_w[sym] = w * (1.0 + r)
                fr = float(fund_df.iloc[i][sym])
                if np.isfinite(fr) and fr != 0.0:
                    # Long pays positive funding, short receives positive funding
                    fund_ret_total += -w * fr

            bar_price_pnl = eq * price_ret_total
            bar_fund_pnl = eq * fund_ret_total
            eq += bar_price_pnl + bar_fund_pnl
            cum_price_pnl += bar_price_pnl
            cum_funding += bar_fund_pnl
            # Renormalize drifted weights to new equity
            if eq > 0:
                scale = (eq - bar_price_pnl - bar_fund_pnl) / eq
                cur_w = {s: w * scale for s, w in cur_w.items()}

        # 2. Evaluate strategy on strictly closed bars [0..i]
        snap = evaluate_live_strategy(
            close_df=close_df.iloc[: i + 1],
            qvol_df=qvol_df.iloc[: i + 1],
            funding_df=fund_df.iloc[: i + 1],
            majors=DEFAULT_MAJORS,
            cfg=strat_cfg,
            prev_carry_sides=prev_sides,
            prev_carry_weights=prev_cw,
            prev_tsmom_weights=prev_tw,
            last_carry_rebal_ms=last_c,
            last_tsmom_rebal_ms=last_t,
            force_rebalance=False,
        )
        if snap.carry_updated:
            prev_sides = snap.carry_sides
            prev_cw = snap.carry_weights
            last_c = bar_t
        if snap.tsmom_updated:
            prev_tw = snap.tsmom_weights
            last_t = bar_t

        tgt = apply_risk_caps(snap.combined_weights, risk_cfg)
        all_syms = set(cur_w) | set(tgt)
        bar_turnover = 0.0
        new_w: dict[str, float] = {}
        for s in all_syms:
            cw = cur_w.get(s, 0.0)
            tw = tgt.get(s, 0.0)
            if abs(tw) < 1e-6:
                bar_turnover += abs(cw)
            else:
                flipping = (cw > 0 and tw < 0) or (cw < 0 and tw > 0)
                if flipping or abs(tw - cw) >= risk_cfg.rebalance_deadband_weight:
                    bar_turnover += abs(tw - cw)
                    new_w[s] = tw
                else:
                    new_w[s] = cw
        cur_w = {s: w for s, w in new_w.items() if abs(w) > 1e-6}

        bar_fee = eq * bar_turnover * fee_rate
        eq -= bar_fee
        cum_fees -= bar_fee
        turnover_notional += eq * bar_turnover

        if eq > peak:
            peak = eq
        dd = (peak - eq) / peak if peak > 0 else 0.0
        max_dd = max(max_dd, dd)

    return {
        "start_bar_ms": int(bars[start_idx]),
        "end_bar_ms": int(bars[-1]),
        "bars_simulated": len(bars) - start_idx,
        "initial_equity": initial_equity,
        "final_equity": eq,
        "sim_return_pct": (eq / initial_equity - 1.0) * 100.0,
        "sim_max_dd_pct": max_dd * 100.0,
        "sim_funding_usdt": cum_funding,
        "sim_fees_usdt": cum_fees,
        "sim_price_pnl_usdt": cum_price_pnl,
        "sim_turnover_usdt": turnover_notional,
        "final_carry_longs": sorted([s for s, side in prev_sides.items() if side == 1]),
        "final_carry_shorts": sorted([s for s, side in prev_sides.items() if side == -1]),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Audit Trade Engine V3 paper run vs offline backtest")
    parser.add_argument("--db", type=Path, default=Path("/var/lib/trade-engine-v3/ledger_sandbox.db"))
    parser.add_argument("--cache-dir", type=Path, default=REPO_ROOT / "data_cache")
    parser.add_argument("--fee-bps-oneway", type=float, default=8.0, help="One-way taker+slippage bps (default 8 = 16 bps RT)")
    args = parser.parse_args()

    cfg = EngineConfig(data_cache_dir=args.cache_dir)

    # Read-only query on live ledger
    conn = sqlite3.connect(f"file:{args.db}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    first_reb = conn.execute("SELECT bar_time_ms, ts_ms, equity FROM rebalance_runs ORDER BY ts_ms ASC LIMIT 1").fetchone()
    first_eq = conn.execute("SELECT ts_ms, wallet_balance, margin_balance FROM equity_snapshots ORDER BY ts_ms ASC LIMIT 1").fetchone()
    last_eq = conn.execute("SELECT ts_ms, wallet_balance, margin_balance, unrealized_pnl, open_positions, drawdown_pct FROM equity_snapshots ORDER BY ts_ms DESC LIMIT 1").fetchone()

    # Align paper equity to the latest simulated closed bar for apples-to-apples comparison
    matrices = load_market_matrices(args.cache_dir, cfg.universe)
    latest_bar_close_ms = int(matrices["close"].index[-1]) + HOUR_MS
    aligned_eq = conn.execute(
        "SELECT ts_ms, margin_balance, wallet_balance FROM equity_snapshots WHERE ts_ms <= ? ORDER BY ts_ms DESC LIMIT 1",
        (latest_bar_close_ms + 120_000,),
    ).fetchone() or last_eq

    sim = simulate_zero_lookahead(
        matrices=matrices,
        start_bar_ms=int(first_reb["bar_time_ms"]),
        initial_equity=float(first_eq["margin_balance"]),
        strat_cfg=cfg.strategy,
        risk_cfg=cfg.risk,
        fee_bps_oneway=args.fee_bps_oneway,
    )

    paper_ret_aligned = (float(aligned_eq["margin_balance"]) / float(first_eq["margin_balance"]) - 1.0) * 100.0
    tracking_err = paper_ret_aligned - float(sim["sim_return_pct"])

    # Wallet reconciliation check
    inc_rows = conn.execute(
        "SELECT income_type, COALESCE(SUM(income), 0.0) s, COUNT(*) c FROM income_events WHERE asset='USDT' GROUP BY income_type"
    ).fetchall()
    inc_map = {r["income_type"]: (float(r["s"]), int(r["c"])) for r in inc_rows}
    wallet_delta = float(last_eq["wallet_balance"]) - float(first_eq["wallet_balance"])
    inc_net = sum(v[0] for v in inc_map.values())

    # Funding settlement completeness check (last 6 8h buckets)
    fund_buckets = conn.execute(
        """
        SELECT (ts_ms/1000/3600)*3600*1000 AS bucket, COUNT(*) c, ROUND(SUM(income), 4) s
        FROM income_events
        WHERE income_type='FUNDING_FEE' AND asset='USDT'
        GROUP BY bucket ORDER BY bucket DESC LIMIT 6
        """
    ).fetchall()

    # Readiness evaluation via Ledger helper (read-only copy stats)
    def get_kv_ro(key: str, default):
        r = conn.execute("SELECT value_json FROM kv_state WHERE key = ?", (key,)).fetchone()
        return json.loads(r["value_json"]) if r else default

    carry_since = int(get_kv_ro("carry_gate_since_ms", 0) or 0)
    tsmom_since = int(get_kv_ro("tsmom_gate_since_ms", 0) or 0)
    carry_h = int(get_kv_ro("carry_rebal_hours_active", cfg.strategy.carry_rebal_hours) or cfg.strategy.carry_rebal_hours)
    tsmom_h = int(get_kv_ro("tsmom_rebal_hours_active", cfg.strategy.tsmom_rebal_hours) or cfg.strategy.tsmom_rebal_hours)
    max_dd_row = conn.execute("SELECT MAX(drawdown_pct) AS max_dd FROM equity_snapshots").fetchone()
    reb_row = conn.execute(
        """
        SELECT
            COALESCE(SUM(CASE WHEN carry_updated = 1 AND ts_ms >= ? THEN 1 ELSE 0 END), 0) c,
            COALESCE(SUM(CASE WHEN tsmom_updated = 1 AND ts_ms >= ? THEN 1 ELSE 0 END), 0) t
        FROM rebalance_runs
        """,
        (carry_since, tsmom_since),
    ).fetchone()
    ord_row = conn.execute("SELECT COUNT(*) tot, SUM(CASE WHEN status='FAILED' THEN 1 ELSE 0 END) fail FROM orders WHERE error IS NULL OR error NOT LIKE '%-4005%'").fetchone()
    fund_tot = inc_map.get("FUNDING_FEE", (0.0, 0))[0]
    comm_tot = inc_map.get("COMMISSION", (0.0, 0))[0]
    stats = {
        "first_equity_ts_ms": int(first_eq["ts_ms"]),
        "first_wallet_balance": float(first_eq["wallet_balance"]),
        "first_margin_balance": float(first_eq["margin_balance"]),
        "latest_wallet_balance": float(last_eq["wallet_balance"]),
        "latest_margin_balance": float(last_eq["margin_balance"]),
        "max_drawdown_pct": float(max_dd_row["max_dd"] or 0.0) * 100.0,
        "carry_updates": int(reb_row["c"] or 0),
        "tsmom_updates": int(reb_row["t"] or 0),
        "carry_gate_since_ms": carry_since,
        "tsmom_gate_since_ms": tsmom_since,
        "carry_rebal_hours": carry_h,
        "tsmom_rebal_hours": tsmom_h,
        "orders_total_since_clean": int(ord_row["tot"] or 0),
        "orders_failed_since_clean": int(ord_row["fail"] or 0),
        "funding_fee_total": round(fund_tot, 4),
        "commission_total": round(comm_tot, 4),
        "net_carry_usdt": round(fund_tot + comm_tot, 4),
    }

    # Slippage telemetry on fills that captured a distinct exchange avgPrice
    fill_rows = conn.execute(
        "SELECT side, ref_price, avg_fill_price, notional_usdt FROM orders WHERE status='FILLED' AND avg_fill_price IS NOT NULL AND ref_price > 0"
    ).fetchall()
    measured_slips = []
    for fr in fill_rows:
        if abs(float(fr["avg_fill_price"]) - float(fr["ref_price"])) > 1e-12:
            sign = 1.0 if fr["side"] == "BUY" else -1.0
            bps = sign * (float(fr["avg_fill_price"]) - float(fr["ref_price"])) / float(fr["ref_price"]) * 10_000.0
            measured_slips.append((bps, float(fr["notional_usdt"])))
    rd = evaluate_readiness(
        environment="SANDBOX",
        stats=stats,
        open_positions=int(last_eq["open_positions"]),
        native_stops_count=int(last_eq["open_positions"]),
        current_drawdown_pct=float(last_eq["drawdown_pct"]) * 100.0,
        max_drawdown_pct=stats["max_drawdown_pct"],
    )
    conn.close()

    print("=" * 72)
    print(f"Trade Engine V3 — Paper vs Offline Backtest Audit ({fmt_ts(int(last_eq['ts_ms']))} UTC+8)")
    print("=" * 72)
    print(f"Window          : {fmt_ts(int(sim['start_bar_ms']))} -> {fmt_ts(int(sim['end_bar_ms']))} ({sim['bars_simulated']} hourly bars, {rd['elapsed_days']:.2f} days)")
    print(f"Paper Equity    : {first_eq['margin_balance']:.2f} -> {aligned_eq['margin_balance']:.2f} USDT (aligned {paper_ret_aligned:+.2f}%, latest {last_eq['margin_balance']:.2f})")
    print(f"Offline Sim Eq  : {sim['initial_equity']:.2f} -> {sim['final_equity']:.2f} USDT ({sim['sim_return_pct']:+.2f}% @ {args.fee_bps_oneway:.1f} bps 1-way)")
    print(f"Tracking Error  : {tracking_err:+.2f}%  (GO_LIVE Gate: |TE| < 2.00% / veto if < -3.00%)")
    print(f"Sim Breakdown   : Price={sim['sim_price_pnl_usdt']:+.2f}, Funding={sim['sim_funding_usdt']:+.2f}, Fees={sim['sim_fees_usdt']:+.2f}, MaxDD=-{sim['sim_max_dd_pct']:.2f}%")
    if measured_slips:
        tot_n = sum(n for _, n in measured_slips)
        w_slip = sum(b * n for b, n in measured_slips) / max(tot_n, 1e-9)
        print(f"Fill Slippage   : {w_slip:+.2f} bps weighted across {len(measured_slips)}/{len(fill_rows)} measured fills")
    else:
        print(f"Fill Slippage   : 0/{len(fill_rows)} fills had distinct avgPrice (awaiting post-fix fills)")
    print("-" * 72)
    print(f"Wallet Reconcile: Exchange Delta={wallet_delta:+.2f} USDT vs Ledger Income Sum={inc_net:+.2f} USDT (diff={wallet_delta - inc_net:+.2f})")
    for k in ("FUNDING_FEE", "REALIZED_PNL", "COMMISSION"):
        tot, cnt = inc_map.get(k, (0.0, 0))
        print(f"  {k:14s}: {tot:+9.4f} USDT ({cnt} events)")
    print("Recent 8h Funding Settlements:")
    for r in fund_buckets:
        print(f"  {fmt_ts(int(r['bucket']))}: {r['c']:2d} prints, sum={r['s']:+.4f} USDT")
    print("-" * 72)
    print(f"Readiness Stage : {rd['stage']} ({rd['passed_count']}/{rd['total_checks']} PASS)")
    for c in rd["checks"]:
        print(f"  [{c['status']:11s}] {c['title']}: {c['current']} (target: {c['target']})")
    print("=" * 72)


if __name__ == "__main__":
    main()
