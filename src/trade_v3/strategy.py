"""Pure, deterministic V3 Alpha Engine — shared 1:1 between backtester and live runtime.

Zero I/O, zero wall clock, zero exchange coupling.

Two orthogonal, empirically validated sleeves (daily return correlation ~0.13):
1. Multi-Horizon Funding Carry (Dollar-Neutral Cross-Sectional, 48h rebalance with rank hysteresis):
   - Score = 0.50 * z(-7d_funding) + 0.25 * z(-7d_funding / vol) + 0.25 * z(-14d_funding)
   - Enters Top-K most negative funding (Long) and Bottom-K most positive funding (Short)
   - Holds positions until rank exits top/bottom exit_k (hysteresis crushes fee churn)
   - Inverse-volatility weighted within each leg (dollar-neutral!)
2. Top-7 Majors Volatility-Targeted Trend Following (TSMOM, 12h rebalance):
   - Multi-horizon EMA crossover (48h, 120h, 240h, 480h, 720h) normalized by realized volatility
   - Captures strong directional bull/bear trends when funding dispersion compresses
"""

from __future__ import annotations

from dataclasses import dataclass, field
import numpy as np
import pandas as pd

from trade_v3.config import StrategyConfig


@dataclass
class StrategySnapshot:
    bar_time_ms: int
    carry_updated: bool
    tsmom_updated: bool
    carry_sides: dict[str, int]        # persisted hysteresis state: symbol -> {-1, 0, +1}
    carry_weights: dict[str, float]
    tsmom_weights: dict[str, float]
    combined_weights: dict[str, float]
    diagnostics: dict[str, object] = field(default_factory=dict)


def compute_realized_vol(close_df: pd.DataFrame, window: int = 168) -> pd.DataFrame:
    ret = close_df.pct_change(fill_method=None)
    return ret.rolling(window, min_periods=max(24, window // 3)).std() * np.sqrt(8760.0)


def compute_liquid_mask(
    qvol_df: pd.DataFrame,
    close_df: pd.DataFrame,
    min_24h_vol: float,
    min_bars: int,
) -> pd.DataFrame:
    vol24 = qvol_df.rolling(24, min_periods=12).sum()
    age = close_df.notna().cumsum()
    return (vol24 >= min_24h_vol) & (age >= min_bars)


def compute_carry_step(
    *,
    score_row: pd.Series,
    valid_row: pd.Series,
    vol_row: pd.Series,
    prev_sides: dict[str, int],
    enter_k: int,
    exit_k: int,
    gross_leverage: float,
) -> tuple[dict[str, int], dict[str, float]]:
    """Single-step deterministic rank-hysteresis Carry update."""
    syms = list(score_row.index)
    valid_syms = [
        s for s in syms
        if bool(valid_row.get(s, False))
        and np.isfinite(score_row[s])
        and np.isfinite(vol_row[s])
        and float(vol_row[s]) > 0
    ]
    n_val = len(valid_syms)
    if n_val < max(enter_k * 2, 10) or gross_leverage <= 0:
        return {s: 0 for s in syms}, {s: 0.0 for s in syms}

    # Sort descending by score (tie-break deterministically by symbol name)
    ordered = sorted(valid_syms, key=lambda s: (-float(score_row[s]), s))
    rank_hi = {s: idx + 1 for idx, s in enumerate(ordered)}
    rank_lo = {s: n_val - idx for idx, s in enumerate(ordered)}
    valid_set = set(valid_syms)

    new_sides: dict[str, int] = {}
    for s in syms:
        cur = int(prev_sides.get(s, 0))
        if s not in valid_set:
            new_sides[s] = 0
        elif cur == 1 and rank_hi[s] > exit_k:
            new_sides[s] = 0
        elif cur == -1 and rank_lo[s] > exit_k:
            new_sides[s] = 0
        else:
            new_sides[s] = cur

    # Fill longs up to enter_k from top ranks
    long_cnt = sum(1 for v in new_sides.values() if v == 1)
    for s in ordered:
        if long_cnt >= enter_k:
            break
        if new_sides[s] == 0 and rank_hi[s] <= enter_k:
            new_sides[s] = 1
            long_cnt += 1

    # Fill shorts up to enter_k from bottom ranks
    short_cnt = sum(1 for v in new_sides.values() if v == -1)
    for s in reversed(ordered):
        if short_cnt >= enter_k:
            break
        if new_sides[s] == 0 and rank_lo[s] <= enter_k:
            new_sides[s] = -1
            short_cnt += 1

    # Inverse-volatility weighting within each leg
    weights = {s: 0.0 for s in syms}
    long_syms = [s for s in syms if new_sides[s] == 1]
    short_syms = [s for s in syms if new_sides[s] == -1]

    if long_syms:
        inv_l = {s: 1.0 / float(np.clip(vol_row[s], 0.20, 5.0)) for s in long_syms}
        tot_l = sum(inv_l.values())
        for s, iv in inv_l.items():
            weights[s] += (iv / tot_l) * (gross_leverage / 2.0)

    if short_syms:
        inv_s = {s: 1.0 / float(np.clip(vol_row[s], 0.20, 5.0)) for s in short_syms}
        tot_s = sum(inv_s.values())
        for s, iv in inv_s.items():
            weights[s] -= (iv / tot_s) * (gross_leverage / 2.0)

    return new_sides, weights


def compute_tsmom_latest(
    *,
    close_df: pd.DataFrame,
    vol_df: pd.DataFrame,
    majors: tuple[str, ...],
    cfg: StrategyConfig,
) -> dict[str, float]:
    """Latest-bar Top-7 Majors volatility-targeted multi-horizon trend weights."""
    weights = {s: 0.0 for s in close_df.columns}
    if cfg.tsmom_gross_leverage <= 0:
        return weights

    active = [m for m in majors if m in close_df.columns and close_df[m].notna().sum() >= 60]
    if not active:
        return weights

    target_vol = 0.28 * cfg.tsmom_gross_leverage
    raw_w: dict[str, float] = {}
    for sym in active:
        c = close_df[sym].dropna()
        v_series = vol_df[sym].reindex(c.index).clip(lower=0.15)
        if len(c) < 60 or not np.isfinite(v_series.iloc[-1]):
            continue
        sig_sum = 0.0
        for h in cfg.tsmom_horizons:
            ef = c.ewm(span=max(12, h // 3), adjust=False).mean().iloc[-1]
            es = c.ewm(span=h, adjust=False).mean().iloc[-1]
            denom = float(c.iloc[-1]) * (float(v_series.iloc[-1]) / np.sqrt(8760.0)) * np.sqrt(h) + 1e-12
            sig_sum += float(np.tanh(((ef - es) / denom) * 0.9))
        sig = sig_sum / len(cfg.tsmom_horizons)
        w = sig * (target_vol / float(v_series.iloc[-1])) / np.sqrt(len(active))
        raw_w[sym] = float(np.clip(w, -cfg.tsmom_max_single_weight, cfg.tsmom_max_single_weight))

    gross = sum(abs(x) for x in raw_w.values())
    scale = min(1.0, cfg.tsmom_gross_leverage / gross) if gross > 0 else 1.0
    for sym, val in raw_w.items():
        weights[sym] = val * scale
    return weights


def evaluate_live_strategy(
    *,
    close_df: pd.DataFrame,
    qvol_df: pd.DataFrame,
    funding_df: pd.DataFrame,
    majors: tuple[str, ...],
    cfg: StrategyConfig,
    prev_carry_sides: dict[str, int],
    prev_carry_weights: dict[str, float],
    prev_tsmom_weights: dict[str, float],
    last_carry_rebal_ms: int | None,
    last_tsmom_rebal_ms: int | None,
    force_rebalance: bool = False,
) -> StrategySnapshot:
    """Compute latest target weights from strictly closed bars.

    Respects sleeve rebalance cadences (Carry: 48h, TSMOM: 12h) to eliminate fee churn.
    """
    bar_time_ms = int(close_df.index[-1])
    vol_df = compute_realized_vol(close_df, cfg.vol_window_h).clip(lower=0.18)
    mask_df = compute_liquid_mask(qvol_df, close_df, cfg.min_24h_quote_volume, cfg.min_history_bars)

    carry_due = (
        force_rebalance
        or last_carry_rebal_ms is None
        or (bar_time_ms - last_carry_rebal_ms) >= cfg.carry_rebal_hours * 3_600_000
    )
    tsmom_due = (
        force_rebalance
        or last_tsmom_rebal_ms is None
        or (bar_time_ms - last_tsmom_rebal_ms) >= cfg.tsmom_rebal_hours * 3_600_000
    )

    if carry_due:
        f_short = funding_df.rolling(cfg.carry_short_window_h, min_periods=24).sum()
        f_long = funding_df.rolling(cfg.carry_long_window_h, min_periods=48).sum()

        def z_last(df: pd.DataFrame) -> pd.Series:
            s = df.iloc[-1].where(mask_df.iloc[-1])
            std = float(s.std())
            if not np.isfinite(std) or std <= 1e-12:
                return pd.Series(0.0, index=s.index)
            return (s - float(s.mean())) / (std + 1e-12)

        score_last = (
            0.50 * z_last(-f_short)
            + 0.25 * z_last(-f_short / vol_df)
            + 0.25 * z_last(-f_long)
        )
        carry_sides, carry_weights = compute_carry_step(
            score_row=score_last,
            valid_row=mask_df.iloc[-1],
            vol_row=vol_df.iloc[-1],
            prev_sides=prev_carry_sides,
            enter_k=cfg.carry_enter_k,
            exit_k=cfg.carry_exit_k,
            gross_leverage=cfg.carry_gross_leverage,
        )
    else:
        carry_sides = dict(prev_carry_sides)
        carry_weights = {s: float(prev_carry_weights.get(s, 0.0)) for s in close_df.columns}

    if tsmom_due:
        tsmom_weights = compute_tsmom_latest(
            close_df=close_df,
            vol_df=vol_df,
            majors=majors,
            cfg=cfg,
        )
    else:
        tsmom_weights = {s: float(prev_tsmom_weights.get(s, 0.0)) for s in close_df.columns}

    all_syms = sorted(set(close_df.columns) | set(carry_weights) | set(tsmom_weights))
    combined = {
        s: float(carry_weights.get(s, 0.0)) + float(tsmom_weights.get(s, 0.0))
        for s in all_syms
    }

    return StrategySnapshot(
        bar_time_ms=bar_time_ms,
        carry_updated=carry_due,
        tsmom_updated=tsmom_due,
        carry_sides=carry_sides,
        carry_weights={k: round(v, 6) for k, v in carry_weights.items() if abs(v) > 1e-6},
        tsmom_weights={k: round(v, 6) for k, v in tsmom_weights.items() if abs(v) > 1e-6},
        combined_weights={k: round(v, 6) for k, v in combined.items() if abs(v) > 1e-6},
        diagnostics={
            "liquid_symbols": int(mask_df.iloc[-1].sum()),
            "carry_longs": sorted([s for s, side in carry_sides.items() if side == 1]),
            "carry_shorts": sorted([s for s, side in carry_sides.items() if side == -1]),
            "carry_gross": round(sum(abs(v) for v in carry_weights.values()), 3),
            "tsmom_gross": round(sum(abs(v) for v in tsmom_weights.values()), 3),
        },
    )
