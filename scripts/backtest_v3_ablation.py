"""Rigorous Zero-Lookahead Backtest & Sleeve/Factor Ablation Engine for Trade Engine V3.

Evaluates:
1. Exact Before-vs-After impact of the 2026-12-28 execution fix (min_target_weight=0.01 + flip deadband)
2. Full Sleeve Ablation (Carry Only vs TSMOM Only vs Combined V3 vs Stage 1 Canary 1.5x)
3. Carry Sub-Component Ablation:
   - Long Leg Only vs Short Leg Only
   - Individual factors: 7d funding, 7d funding/vol, 14d funding
   - Hysteresis & exit rules: exit_k=12 vs exit_k=8 vs funding-sign guard (exit if 7d funding flips wrong sign)
   - Rebalance cadence: 24h vs 48h vs 72h
4. TSMOM Sub-Component Ablation:
   - Long-Only vs Short-Only vs Long-Short
   - Short EMAs (48h,120h) vs Long EMAs (240h,480h,720h) vs All 5
   - Rebalance cadence: 12h vs 24h vs 48h
5. Regime Breakdown (Half-year / Quarterly / Monthly / 2026 OOS / Dec 14-28 Live Window)
6. Testnet (demo-fapi) vs Mainnet (fapi) comparison over the live paper window
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
import time

import numpy as np
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from trade_v3.config import DEFAULT_MAJORS, DEFAULT_UNIVERSE, RiskConfig, StrategyConfig
from trade_v3.strategy import (
    compute_carry_step,
    compute_liquid_mask,
    compute_realized_vol,
)

HOUR_MS = 3_600_000


def load_matrices(klines_path: Path, funding_path: Path, universe: tuple[str, ...] = DEFAULT_UNIVERSE) -> dict[str, pd.DataFrame]:
    k = pd.read_parquet(klines_path)
    f = pd.read_parquet(funding_path)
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


def precompute_features(matrices: dict[str, pd.DataFrame], cfg: StrategyConfig) -> dict[str, pd.DataFrame]:
    close_df = matrices["close"]
    qvol_df = matrices["qvol"]
    fund_df = matrices["funding"]

    vol_df = compute_realized_vol(close_df, cfg.vol_window_h).clip(lower=0.18)
    vol_tsmom = compute_realized_vol(close_df, cfg.vol_window_h).clip(lower=0.15)
    mask_df = compute_liquid_mask(qvol_df, close_df, cfg.min_24h_quote_volume, cfg.min_history_bars)

    f_short = fund_df.rolling(cfg.carry_short_window_h, min_periods=24).sum()
    f_long = fund_df.rolling(cfg.carry_long_window_h, min_periods=48).sum()

    def cross_z(df: pd.DataFrame) -> pd.DataFrame:
        masked = df.where(mask_df)
        mu = masked.mean(axis=1)
        sd = masked.std(axis=1).replace(0.0, np.nan)
        return masked.sub(mu, axis=0).div(sd + 1e-12, axis=0).fillna(0.0)

    z_f7 = cross_z(-f_short)
    z_f7v = cross_z(-f_short / vol_df)
    z_f14 = cross_z(-f_long)
    score_v3 = 0.50 * z_f7 + 0.25 * z_f7v + 0.25 * z_f14

    # Precompute TSMOM signals per horizon (exact match to compute_tsmom_latest)
    tsmom_sigs: dict[int, pd.DataFrame] = {}
    for h in (48, 120, 240, 480, 720):
        sig_cols = {}
        for sym in DEFAULT_MAJORS:
            if sym not in close_df.columns:
                continue
            c = close_df[sym]
            ef = c.ewm(span=max(12, h // 3), adjust=False).mean()
            es = c.ewm(span=h, adjust=False).mean()
            denom = c * (vol_tsmom[sym] / np.sqrt(8760.0)) * np.sqrt(h) + 1e-12
            sig_cols[sym] = np.tanh(((ef - es) / denom) * 0.9)
        tsmom_sigs[h] = pd.DataFrame(sig_cols, index=close_df.index)

    ret_df = close_df.pct_change(fill_method=None).fillna(0.0)

    return {
        "close": close_df,
        "vol": vol_df,
        "vol_tsmom": vol_tsmom,
        "mask": mask_df,
        "fund": fund_df,
        "f_short": f_short,
        "f_long": f_long,
        "z_f7": z_f7,
        "z_f7v": z_f7v,
        "z_f14": z_f14,
        "score_v3": score_v3,
        "tsmom_sigs": tsmom_sigs,
        "ret": ret_df,
    }


@dataclass
class SimSpec:
    name: str
    carry_gross: float = 2.0
    tsmom_gross: float = 0.9
    max_gross: float = 2.9
    carry_rebal_h: int = 48
    tsmom_rebal_h: int = 12
    enter_k: int = 5
    exit_k: int = 12
    carry_score_key: str = "score_v3"  # score_v3 | z_f7 | z_f7v | z_f14
    carry_leg: str = "BOTH"            # BOTH | LONG_ONLY | SHORT_ONLY
    carry_sign_guard: bool = False     # exit carry leg if 7d funding flips unfavorable sign
    tsmom_horizons: tuple[int, ...] = (48, 120, 240, 480, 720)
    tsmom_mode: str = "BOTH"           # BOTH | LONG_ONLY | SHORT_ONLY
    deadband: float = 0.03
    min_target_weight: float = 0.01    # 0.0 = pre-fix, 0.01 = post-fix
    flip_bypass_deadband: bool = False # True = pre-fix, False = post-fix
    fee_bps_oneway: float = 8.0        # 8 bps one-way = 16 bps roundtrip


def run_backtest(
    feats: dict[str, pd.DataFrame],
    spec: SimSpec,
    *,
    start_bar_ms: int | None = None,
    end_bar_ms: int | None = None,
    initial_equity: float = 5000.0,
) -> dict:
    close_df: pd.DataFrame = feats["close"]
    vol_df: pd.DataFrame = feats["vol"]
    vol_tsmom: pd.DataFrame = feats["vol_tsmom"]
    mask_df: pd.DataFrame = feats["mask"]
    fund_df: pd.DataFrame = feats["fund"]
    f_short_df: pd.DataFrame = feats["f_short"]
    score_df: pd.DataFrame = feats[spec.carry_score_key]
    ret_df: pd.DataFrame = feats["ret"]
    tsmom_sigs = feats["tsmom_sigs"]

    idx = close_df.index
    # Ensure minimum 336h history warmup before starting
    min_valid_pos = 336
    start_pos = min_valid_pos
    if start_bar_ms is not None:
        p = int(idx.searchsorted(start_bar_ms))
        start_pos = max(min_valid_pos, p)
    end_pos = len(idx)
    if end_bar_ms is not None:
        end_pos = min(len(idx), int(idx.searchsorted(end_bar_ms, side="right")))

    syms = list(close_df.columns)
    sym_to_i = {s: i for i, s in enumerate(syms)}
    n_syms = len(syms)
    majors_idx = [sym_to_i[m] for m in DEFAULT_MAJORS if m in sym_to_i]

    # Pre-aggregate TSMOM average signal matrix for chosen horizons
    if spec.tsmom_gross > 0 and spec.tsmom_horizons:
        avg_sig_df = sum(tsmom_sigs[h] for h in spec.tsmom_horizons) / len(spec.tsmom_horizons)
        avg_sig_arr = avg_sig_df.reindex(columns=syms).fillna(0.0).to_numpy()
    else:
        avg_sig_arr = np.zeros((len(idx), n_syms), dtype=np.float64)

    ret_arr = ret_df.to_numpy()
    fund_arr = fund_df.to_numpy()
    vol_ts_arr = vol_tsmom.fillna(np.nan).to_numpy()
    f_short_arr = f_short_df.fillna(0.0).to_numpy()
    close_notna_cum = close_df.notna().cumsum().to_numpy()

    prev_sides: dict[str, int] = {}
    carry_w = np.zeros(n_syms, dtype=np.float64)
    tsmom_w = np.zeros(n_syms, dtype=np.float64)
    cur_w = np.zeros(n_syms, dtype=np.float64)

    last_c_t: int | None = None
    last_t_t: int | None = None

    n_steps = end_pos - start_pos
    eq_series = np.empty(n_steps, dtype=np.float64)
    price_pnl_arr = np.zeros(n_steps, dtype=np.float64)
    fund_pnl_arr = np.zeros(n_steps, dtype=np.float64)
    fee_pnl_arr = np.zeros(n_steps, dtype=np.float64)
    gross_arr = np.zeros(n_steps, dtype=np.float64)

    eq = initial_equity
    fee_rate = spec.fee_bps_oneway / 10_000.0
    total_turnover = 0.0
    total_orders = 0
    total_flips = 0
    carry_swaps = 0

    for step, pos in enumerate(range(start_pos, end_pos)):
        bar_t = int(idx[pos])

        # 1. Accrue return & funding on bar `pos` from weights held after bar `pos - 1`
        if step > 0:
            r_vec = ret_arr[pos]
            f_vec = fund_arr[pos]
            p_ret = float(np.dot(cur_w, r_vec))
            f_ret = float(-np.dot(cur_w, f_vec))
            p_pnl = eq * p_ret
            f_pnl = eq * f_ret
            old_eq = eq
            eq = max(1e-6, eq + p_pnl + f_pnl)
            price_pnl_arr[step] = p_pnl
            fund_pnl_arr[step] = f_pnl
            # Passive weight drift
            cur_w = cur_w * (1.0 + r_vec) * (old_eq / eq)

        # 2. Check Carry rebalance schedule
        if spec.carry_gross > 0 and (
            last_c_t is None or (bar_t - last_c_t) >= spec.carry_rebal_h * HOUR_MS
        ):
            old_active = {s for s, v in prev_sides.items() if v != 0}
            new_sides, cw_dict = compute_carry_step(
                score_row=score_df.iloc[pos],
                valid_row=mask_df.iloc[pos],
                vol_row=vol_df.iloc[pos],
                prev_sides=prev_sides,
                enter_k=spec.enter_k,
                exit_k=spec.exit_k,
                gross_leverage=spec.carry_gross,
            )
            if spec.carry_sign_guard:
                # Exit long if 7d funding > 0 (paying funding); exit short if 7d funding < 0
                for s, side in list(new_sides.items()):
                    f7 = float(f_short_arr[pos, sym_to_i[s]])
                    if (side == 1 and f7 >= 0.0) or (side == -1 and f7 <= 0.0):
                        new_sides[s] = 0
                        cw_dict[s] = 0.0
                # Renormalize surviving legs to target leg gross
                for leg_side in (1, -1):
                    leg_syms = [s for s, v in new_sides.items() if v == leg_side]
                    if leg_syms:
                        s_abs = sum(abs(cw_dict[s]) for s in leg_syms)
                        if s_abs > 0:
                            scale_l = (spec.carry_gross / 2.0) / s_abs
                            for s in leg_syms:
                                cw_dict[s] *= scale_l
            if spec.carry_leg == "LONG_ONLY":
                for s in list(cw_dict):
                    if cw_dict[s] < 0:
                        cw_dict[s] = 0.0
            elif spec.carry_leg == "SHORT_ONLY":
                for s in list(cw_dict):
                    if cw_dict[s] > 0:
                        cw_dict[s] = 0.0

            new_active = {s for s, v in new_sides.items() if v != 0}
            if last_c_t is not None:
                carry_swaps += len(new_active - old_active)
            prev_sides = new_sides
            carry_w = np.array([cw_dict.get(s, 0.0) for s in syms], dtype=np.float64)
            last_c_t = bar_t

        # 3. Check TSMOM rebalance schedule
        if spec.tsmom_gross > 0 and (
            last_t_t is None or (bar_t - last_t_t) >= spec.tsmom_rebal_h * HOUR_MS
        ):
            active_m = [j for j in majors_idx if close_notna_cum[pos, j] >= 60]
            tw = np.zeros(n_syms, dtype=np.float64)
            if active_m:
                target_vol = 0.28 * spec.tsmom_gross
                inv_sq = 1.0 / np.sqrt(len(active_m))
                for j in active_m:
                    v = vol_ts_arr[pos, j]
                    if not np.isfinite(v) or v <= 0:
                        continue
                    sig = avg_sig_arr[pos, j]
                    if spec.tsmom_mode == "LONG_ONLY":
                        sig = max(0.0, sig)
                    elif spec.tsmom_mode == "SHORT_ONLY":
                        sig = min(0.0, sig)
                    w = sig * (target_vol / v) * inv_sq
                    tw[j] = float(np.clip(w, -0.45, 0.45))
                g = float(np.abs(tw).sum())
                if g > spec.tsmom_gross and g > 0:
                    tw *= spec.tsmom_gross / g
            tsmom_w = tw
            last_t_t = bar_t

        # 4. Combine & apply risk caps (single-symbol 0.50, total gross cap)
        tgt = np.clip(carry_w + tsmom_w, -0.50, 0.50)
        g_tot = float(np.abs(tgt).sum())
        if g_tot > spec.max_gross and g_tot > 0:
            tgt = tgt * (spec.max_gross / g_tot)

        # 5. Apply execution rules (min_target_weight snap + deadband + flip rule)
        if spec.min_target_weight > 0:
            tgt = np.where(np.abs(tgt) < spec.min_target_weight, 0.0, tgt)

        new_w = cur_w.copy()
        bar_to = 0.0
        for j in range(n_syms):
            cw = cur_w[j]
            tw_j = tgt[j]
            if abs(tw_j) < 1e-6:
                if abs(cw) > 1e-6:
                    bar_to += abs(cw)
                    new_w[j] = 0.0
                    total_orders += 1
                continue
            flipping = (cw > 1e-6 and tw_j < -1e-6) or (cw < -1e-6 and tw_j > 1e-6)
            should_trade = (abs(tw_j - cw) >= spec.deadband) or (spec.flip_bypass_deadband and flipping)
            if should_trade:
                bar_to += abs(tw_j - cw)
                new_w[j] = tw_j
                total_orders += 1
                if flipping:
                    total_flips += 1

        fee = eq * bar_to * fee_rate
        eq = max(1e-6, eq - fee)
        fee_pnl_arr[step] = -fee
        cur_w = new_w
        total_turnover += bar_to
        eq_series[step] = eq
        gross_arr[step] = float(np.abs(cur_w).sum())

    # Metrics
    ts_index = pd.to_datetime(idx[start_pos:end_pos], unit="ms", utc=True)
    eq_s = pd.Series(eq_series, index=ts_index)
    daily_eq = eq_s.resample("1D").last().dropna()
    daily_ret = daily_eq.pct_change().dropna()

    n_days = max(1.0, (ts_index[-1] - ts_index[0]).total_seconds() / 86400.0)
    tot_ret = (eq_s.iloc[-1] / initial_equity - 1.0)
    cagr = (eq_s.iloc[-1] / initial_equity) ** (365.0 / n_days) - 1.0
    roll_max = eq_s.cummax()
    dd_s = (roll_max - eq_s) / roll_max
    max_dd = float(dd_s.max())
    sharpe = float(daily_ret.mean() / (daily_ret.std() + 1e-12) * np.sqrt(365.0)) if len(daily_ret) > 2 else 0.0
    calmar = cagr / max_dd if max_dd > 1e-6 else 0.0

    monthly_eq = eq_s.resample("ME").last()
    monthly_ret = monthly_eq.pct_change().dropna()
    # Include first partial month
    if len(monthly_eq) >= 1:
        first_m = pd.Series([monthly_eq.iloc[0] / initial_equity - 1.0], index=[monthly_eq.index[0]])
        monthly_ret = pd.concat([first_m, monthly_ret])
    win_months = int((monthly_ret > 0).sum())
    tot_months = len(monthly_ret)

    return {
        "name": spec.name,
        "days": round(n_days, 1),
        "tot_ret_pct": round(tot_ret * 100, 2),
        "cagr_pct": round(cagr * 100, 2),
        "sharpe": round(sharpe, 2),
        "calmar": round(calmar, 2),
        "max_dd_pct": round(max_dd * 100, 2),
        "win_months": f"{win_months}/{tot_months}",
        "avg_gross": round(float(gross_arr.mean()), 2),
        "price_pnl": round(float(price_pnl_arr.sum()), 1),
        "fund_pnl": round(float(fund_pnl_arr.sum()), 1),
        "fee_pnl": round(float(fee_pnl_arr.sum()), 1),
        "ann_turnover": round(total_turnover / (n_days / 365.0), 1),
        "orders": total_orders,
        "flips": total_flips,
        "carry_swaps": carry_swaps,
        "eq_series": eq_s,
        "daily_ret": daily_ret,
        "monthly_ret": monthly_ret,
    }


def print_table(title: str, rows: list[dict]) -> None:
    print(f"\n{'=' * 116}")
    print(f"  {title}")
    print(f"{'=' * 116}")
    hdr = f"{'Strategy':34s} {'TotRet':>8s} {'CAGR':>8s} {'Sharpe':>6s} {'MaxDD':>7s} {'Calmar':>6s} {'WinM':>6s} {'Price$':>9s} {'Fund$':>8s} {'Fee$':>7s} {'Ord':>5s} {'Flip':>4s}"
    print(hdr)
    print("-" * 116)
    for r in rows:
        print(
            f"{r['name']:34s} {r['tot_ret_pct']:+7.1f}% {r['cagr_pct']:+7.1f}% {r['sharpe']:6.2f} "
            f"{-r['max_dd_pct']:6.1f}% {r['calmar']:6.2f} {r['win_months']:>6s} "
            f"{r['price_pnl']:+9.0f} {r['fund_pnl']:+8.0f} {r['fee_pnl']:+7.0f} {r['orders']:5d} {r['flips']:4d}"
        )


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--klines", type=Path, default=REPO_ROOT / "data_cache/mainnet_klines_1h.parquet")
    parser.add_argument("--funding", type=Path, default=REPO_ROOT / "data_cache/mainnet_funding_8h.parquet")
    parser.add_argument("--save-json", type=Path, default=None)
    args = parser.parse_args()

    t0 = time.time()
    matrices = load_matrices(args.klines, args.funding)
    cfg = StrategyConfig()
    feats = precompute_features(matrices, cfg)
    idx = matrices["close"].index
    print(
        f"Loaded {len(idx)} bars ({pd.to_datetime(idx[0], unit='ms', utc=True).strftime('%Y-%m-%d')} -> "
        f"{pd.to_datetime(idx[-1], unit='ms', utc=True).strftime('%Y-%m-%d')}), {matrices['close'].shape[1]} syms "
        f"in {time.time()-t0:.1f}s"
    )

    # 1. Core Portfolio & Before/After Fix Comparison (Full 2.5y)
    core_specs = [
        SimSpec("V3_Original (pre-fix)", min_target_weight=0.0, flip_bypass_deadband=True),
        SimSpec("V3_Modified (post-fix 12-28)", min_target_weight=0.01, flip_bypass_deadband=False),
        SimSpec("V3_Modified_2xFee (32bps RT)", min_target_weight=0.01, flip_bypass_deadband=False, fee_bps_oneway=16.0),
        SimSpec("V3_Modified_3xFee (48bps RT)", min_target_weight=0.01, flip_bypass_deadband=False, fee_bps_oneway=24.0),
        SimSpec("Stage1_Canary_1.5x (Modified)", carry_gross=1.0, tsmom_gross=0.5, max_gross=1.5),
        SimSpec("Sleeve1_Carry_Only (2.0x)", carry_gross=2.0, tsmom_gross=0.0, max_gross=2.0),
        SimSpec("Sleeve2_TSMOM_Only (0.9x)", carry_gross=0.0, tsmom_gross=0.9, max_gross=0.9),
        SimSpec("Sleeve2_TSMOM_Orig (pre-fix)", carry_gross=0.0, tsmom_gross=0.9, max_gross=0.9, min_target_weight=0.0, flip_bypass_deadband=True),
    ]
    core_res = [run_backtest(feats, s) for s in core_specs]
    print_table("1. FULL PERIOD (2024-07 -> 2026-12): BEFORE vs AFTER FIX & SLEEVE ABLATION (16 bps RT default)", core_res)

    # Daily correlation between Carry Only and TSMOM Only
    r_carry = core_res[5]["daily_ret"]
    r_tsmom = core_res[6]["daily_ret"]
    corr_all = float(r_carry.corr(r_tsmom))
    print(f"\nDaily return correlation (Carry Only vs TSMOM Only, full period): {corr_all:+.3f}")

    # 2. Carry Deep Factor & Leg Ablation
    carry_specs = [
        SimSpec("Carry_V3_Full (L+S, 48h, 5/12)", carry_gross=2.0, tsmom_gross=0.0, max_gross=2.0),
        SimSpec("Carry_Long_Leg_Only (1.0x)", carry_gross=2.0, tsmom_gross=0.0, max_gross=2.0, carry_leg="LONG_ONLY"),
        SimSpec("Carry_Short_Leg_Only (1.0x)", carry_gross=2.0, tsmom_gross=0.0, max_gross=2.0, carry_leg="SHORT_ONLY"),
        SimSpec("Carry_Factor_7dFund_Only", carry_gross=2.0, tsmom_gross=0.0, max_gross=2.0, carry_score_key="z_f7"),
        SimSpec("Carry_Factor_7dFund/Vol_Only", carry_gross=2.0, tsmom_gross=0.0, max_gross=2.0, carry_score_key="z_f7v"),
        SimSpec("Carry_Factor_14dFund_Only", carry_gross=2.0, tsmom_gross=0.0, max_gross=2.0, carry_score_key="z_f14"),
        SimSpec("Carry_TighterExit (5/8)", carry_gross=2.0, tsmom_gross=0.0, max_gross=2.0, exit_k=8),
        SimSpec("Carry_SignGuard (exit if f7 flips)", carry_gross=2.0, tsmom_gross=0.0, max_gross=2.0, carry_sign_guard=True),
        SimSpec("Carry_24h_Rebal", carry_gross=2.0, tsmom_gross=0.0, max_gross=2.0, carry_rebal_h=24),
        SimSpec("Carry_72h_Rebal", carry_gross=2.0, tsmom_gross=0.0, max_gross=2.0, carry_rebal_h=72),
    ]
    carry_res = [run_backtest(feats, s) for s in carry_specs]
    print_table("2. CARRY SLEEVE FACTOR & LEG ABLATION (2024-07 -> 2026-12)", carry_res)

    # 3. TSMOM Deep Sub-Component Ablation
    tsmom_specs = [
        SimSpec("TSMOM_V3_Full (12h, 5 EMAs)", carry_gross=0.0, tsmom_gross=0.9, max_gross=0.9),
        SimSpec("TSMOM_Long_Only", carry_gross=0.0, tsmom_gross=0.9, max_gross=0.9, tsmom_mode="LONG_ONLY"),
        SimSpec("TSMOM_Short_Only", carry_gross=0.0, tsmom_gross=0.9, max_gross=0.9, tsmom_mode="SHORT_ONLY"),
        SimSpec("TSMOM_Fast_EMAs (48h,120h)", carry_gross=0.0, tsmom_gross=0.9, max_gross=0.9, tsmom_horizons=(48, 120)),
        SimSpec("TSMOM_Slow_EMAs (240h,480h,720h)", carry_gross=0.0, tsmom_gross=0.9, max_gross=0.9, tsmom_horizons=(240, 480, 720)),
        SimSpec("TSMOM_24h_Rebal", carry_gross=0.0, tsmom_gross=0.9, max_gross=0.9, tsmom_rebal_h=24),
        SimSpec("TSMOM_48h_Rebal", carry_gross=0.0, tsmom_gross=0.9, max_gross=0.9, tsmom_rebal_h=48),
    ]
    tsmom_res = [run_backtest(feats, s) for s in tsmom_specs]
    print_table("3. TSMOM SLEEVE SUB-COMPONENT ABLATION (2024-07 -> 2026-12)", tsmom_res)

    # 4. Regime / Sub-Period Breakdown (H2 2024, H1 2025, H2 2025, H1 2026, H2 2026, Live Paper Dec 14-28)
    periods = [
        ("2024-H2 (2024-07 ~ 2024-12)", "2024-07-01", "2024-12-31"),
        ("2025-H1 (2025-01 ~ 2025-06)", "2025-01-01", "2025-06-30"),
        ("2025-H2 (2025-07 ~ 2025-12)", "2025-07-01", "2025-12-31"),
        ("2026-H1 (2026-01 ~ 2026-06)", "2026-01-01", "2026-06-30"),
        ("2026-H2 (2026-07 ~ 2026-12)", "2026-07-01", "2026-12-28"),
        ("Recent 90d (2026-09-29 ~ 12-28)", "2026-09-29", "2026-12-28"),
        ("Live Paper (2026-12-14 ~ 12-28)", "2026-12-14", "2026-12-28"),
    ]
    print(f"\n{'=' * 116}")
    print("  4. REGIME / SUB-PERIOD BREAKDOWN (Mainnet 16 bps RT)")
    print(f"{'=' * 116}")
    print(f"{'Period':32s} | {'V3_Mod Ret':>10s} {'Shrp':>5s} {'DD':>6s} | {'Carry Ret':>10s} {'Shrp':>5s} {'Fund$':>7s} | {'TSMOM Ret':>10s} {'Shrp':>5s} | {'Corr':>5s}")
    print("-" * 116)
    regime_summary = []
    for label, d0, d1 in periods:
        t_start = int(datetime.strptime(d0, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000)
        t_end = int(datetime.strptime(d1, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp() * 1000) + 86_400_000 - 1
        r_v3 = run_backtest(feats, core_specs[1], start_bar_ms=t_start, end_bar_ms=t_end)
        r_c = run_backtest(feats, core_specs[5], start_bar_ms=t_start, end_bar_ms=t_end)
        r_t = run_backtest(feats, core_specs[6], start_bar_ms=t_start, end_bar_ms=t_end)
        corr_p = float(r_c["daily_ret"].corr(r_t["daily_ret"])) if len(r_c["daily_ret"]) > 3 else 0.0
        print(
            f"{label:32s} | {r_v3['tot_ret_pct']:+9.1f}% {r_v3['sharpe']:5.2f} {-r_v3['max_dd_pct']:5.1f}% | "
            f"{r_c['tot_ret_pct']:+9.1f}% {r_c['sharpe']:5.2f} {r_c['fund_pnl']:+7.0f} | "
            f"{r_t['tot_ret_pct']:+9.1f}% {r_t['sharpe']:5.2f} | {corr_p:+5.2f}"
        )
        regime_summary.append({
            "period": label,
            "v3_ret": r_v3["tot_ret_pct"], "v3_sharpe": r_v3["sharpe"], "v3_dd": r_v3["max_dd_pct"],
            "carry_ret": r_c["tot_ret_pct"], "carry_sharpe": r_c["sharpe"], "carry_fund": r_c["fund_pnl"],
            "tsmom_ret": r_t["tot_ret_pct"], "tsmom_sharpe": r_t["sharpe"], "corr": round(corr_p, 2),
        })

    # 5. Monthly return comparison for 2026 (full OOS year)
    print(f"\n{'=' * 78}")
    print("  5. MONTHLY RETURNS (2026 OOS): V3_Modified vs Carry_Only vs TSMOM_Only")
    print(f"{'=' * 78}")
    m_v3 = core_res[1]["monthly_ret"]
    m_c = core_res[5]["monthly_ret"]
    m_t = core_res[6]["monthly_ret"]
    m_orig = core_res[0]["monthly_ret"]
    print(f"{'Month':10s} {'V3_Orig':>10s} {'V3_Mod':>10s} {'Diff':>8s} {'Carry':>10s} {'TSMOM':>10s}")
    print("-" * 78)
    for dt in m_v3.index:
        if dt.year >= 2026:
            v_o = float(m_orig.get(dt, 0.0)) * 100
            v_m = float(m_v3.get(dt, 0.0)) * 100
            v_c = float(m_c.get(dt, 0.0)) * 100
            v_t = float(m_t.get(dt, 0.0)) * 100
            print(f"{dt.strftime('%Y-%m'):10s} {v_o:+9.2f}% {v_m:+9.2f}% {v_m - v_o:+7.2f}% {v_c:+9.2f}% {v_t:+9.2f}%")

    # 6. Check Testnet vs Mainnet divergence on Dec 14-28 live paper window
    demo_k = REPO_ROOT / "data_cache/live_klines_1h.parquet"
    demo_f = REPO_ROOT / "data_cache/live_funding_8h.parquet"
    if demo_k.is_file() and demo_f.is_file():
        print(f"\n{'=' * 90}")
        print("  6. TESTNET (demo-fapi) vs MAINNET (fapi) ON LIVE PAPER WINDOW (2026-12-14 -> 12-28)")
        print(f"{'=' * 90}")
        demo_m = load_matrices(demo_k, demo_f)
        demo_feats = precompute_features(demo_m, cfg)
        t_paper = 1797213600000  # 2026-12-14 02:00 UTC = 10:00 UTC+8
        for label, f_obj in [("Mainnet (fapi)", feats), ("Testnet (demo-fapi)", demo_feats)]:
            ro = run_backtest(f_obj, core_specs[0], start_bar_ms=t_paper)
            rm = run_backtest(f_obj, core_specs[1], start_bar_ms=t_paper)
            rc = run_backtest(f_obj, core_specs[5], start_bar_ms=t_paper)
            rt = run_backtest(f_obj, core_specs[6], start_bar_ms=t_paper)
            print(
                f"{label:20s} | V3_Orig: {ro['tot_ret_pct']:+6.2f}% ({ro['orders']} ord, {ro['flips']} flip) "
                f"| V3_Mod: {rm['tot_ret_pct']:+6.2f}% ({rm['orders']} ord, {rm['flips']} flip) "
                f"| Carry: {rc['tot_ret_pct']:+6.2f}% (F=${rc['fund_pnl']:+.1f}) | TSMOM: {rt['tot_ret_pct']:+6.2f}%"
            )

    if args.save_json:
        def strip_series(r: dict) -> dict:
            return {k: v for k, v in r.items() if k not in ("eq_series", "daily_ret", "monthly_ret")}
        out = {
            "core": [strip_series(r) for r in core_res],
            "carry": [strip_series(r) for r in carry_res],
            "tsmom": [strip_series(r) for r in tsmom_res],
            "regimes": regime_summary,
            "corr_all": round(corr_all, 3),
        }
        args.save_json.write_text(json.dumps(out, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
