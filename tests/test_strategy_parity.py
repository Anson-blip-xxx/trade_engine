"""Verify 1:1 mathematical parity between live V3 strategy.py and backtest research engine."""

from __future__ import annotations

from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

RESEARCH_DIR = Path(__file__).resolve().parents[1] / "research"
if not RESEARCH_DIR.is_dir():
    pytest.skip("research/ backtest directory not present in this deployment", allow_module_level=True)
sys.path.insert(0, str(RESEARCH_DIR))

from final_validation import build_v3_strategy_weights
from strategy_research import load_data
from trade_v3.config import DEFAULT_MAJORS, StrategyConfig
from trade_v3.strategy import evaluate_live_strategy


def test_live_strategy_matches_backtest_exact():
    data = load_data(core_only=True)
    # Use a 900-bar slice (~37.5 days) for fast exact parity verification
    sl = slice(1000, 1900)
    sub = {
        "close": data["close"].iloc[sl],
        "qvol": data["qvol"].iloc[sl],
        "funding": data["funding"].iloc[sl],
    }

    w_tot, w_carry_bt, w_tsmom_bt = build_v3_strategy_weights(
        sub,
        carry_gross=2.0,
        tsmom_gross=0.9,
        max_total_gross=5.0,  # uncapped for sleeve-level comparison
        carry_rebal_h=48,
        tsmom_rebal_h=12,
        enter_k=5,
        exit_k=12,
    )

    cfg = StrategyConfig(
        carry_gross_leverage=2.0,
        tsmom_gross_leverage=0.9,
        carry_rebal_hours=48,
        tsmom_rebal_hours=12,
        carry_enter_k=5,
        carry_exit_k=12,
    )

    # Step live strategy bar-by-bar on the last 100 bars matching the backtest schedule
    prev_sides: dict[str, int] = {}
    prev_cw: dict[str, float] = {}
    prev_tw: dict[str, float] = {}
    last_c = None
    last_t = None

    # Replay from bar 0 of sub at every 48h/12h schedule boundary to build identical hysteresis state
    for idx in range(0, len(sub["close"]), 12):
        # Match backtest's exact modulo schedule
        bar_slice = slice(0, idx + 1)
        snap = evaluate_live_strategy(
            close_df=sub["close"].iloc[bar_slice],
            qvol_df=sub["qvol"].iloc[bar_slice],
            funding_df=sub["funding"].iloc[bar_slice],
            majors=DEFAULT_MAJORS,
            cfg=cfg,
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
            last_c = snap.bar_time_ms
        if snap.tsmom_updated:
            prev_tw = snap.tsmom_weights
            last_t = snap.bar_time_ms

    # Compare final evaluated bar against backtest row at idx
    final_idx = ((len(sub["close"]) - 1) // 12) * 12
    bt_carry_row = w_carry_bt.iloc[final_idx]
    bt_tsmom_row = w_tsmom_bt.iloc[final_idx]

    for sym in sub["close"].columns:
        assert abs(prev_cw.get(sym, 0.0) - float(bt_carry_row[sym])) < 1e-4, f"Carry mismatch on {sym}"
        assert abs(prev_tw.get(sym, 0.0) - float(bt_tsmom_row[sym])) < 1e-4, f"TSMOM mismatch on {sym}"
    # Carry sleeve must be dollar-neutral (sum ~ 0) and gross ~ 2.0
    assert abs(sum(prev_cw.values())) < 1e-3
    assert abs(sum(abs(v) for v in prev_cw.values()) - 2.0) < 1e-3
