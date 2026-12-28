"""Unit tests for V3 Risk Governor, sizing, rounding, and catastrophic stops."""

from __future__ import annotations

from decimal import Decimal

from trade_v3.binance_client import SymbolRules
from trade_v3.config import RiskConfig
from trade_v3.risk import catastrophic_stop_price, compute_drawdown_scale, plan_rebalance_orders


def _rules() -> dict[str, SymbolRules]:
    return {
        "BTCUSDT": SymbolRules("BTCUSDT", Decimal("0.1"), Decimal("0.001"), Decimal("0.001"), Decimal("1000"), Decimal("100")),
        "ETHUSDT": SymbolRules("ETHUSDT", Decimal("0.01"), Decimal("0.001"), Decimal("0.001"), Decimal("10000"), Decimal("20")),
        "SOLUSDT": SymbolRules("SOLUSDT", Decimal("0.01"), Decimal("0.1"), Decimal("0.1"), Decimal("100000"), Decimal("5")),
        "DOGEUSDT": SymbolRules("DOGEUSDT", Decimal("0.00001"), Decimal("1"), Decimal("1"), Decimal("10000000"), Decimal("5")),
    }


def test_drawdown_governor_tiers():
    cfg = RiskConfig()
    dd, scale, halt = compute_drawdown_scale(2000.0, 2000.0, cfg)
    assert dd == 0.0 and scale == 1.0 and not halt

    dd, scale, halt = compute_drawdown_scale(1400.0, 2000.0, cfg)  # 30% DD
    assert abs(dd - 0.30) < 1e-9 and scale == cfg.dd_tier1_scale and not halt

    dd, scale, halt = compute_drawdown_scale(1000.0, 2000.0, cfg)  # 50% DD
    assert abs(dd - 0.50) < 1e-9 and scale == cfg.dd_tier2_scale and not halt

    dd, scale, halt = compute_drawdown_scale(550.0, 2000.0, cfg)   # 72.5% DD
    assert halt is True and scale == 0.0


def test_gross_cap_reduce_first_and_deadband():
    cfg = RiskConfig(max_total_gross_leverage=2.0, max_single_symbol_weight=0.6, rebalance_deadband_weight=0.05)
    rules = _rules()
    prices = {"BTCUSDT": 100000.0, "ETHUSDT": 3000.0, "SOLUSDT": 200.0, "DOGEUSDT": 0.2}
    # Current: long SOL (0.5 weight), short DOGE (-0.5 weight)
    current = {"SOLUSDT": 5.0, "DOGEUSDT": -5000.0}
    # Target: close SOL, hold DOGE within deadband (-0.52), open BTC long (1.2 -> capped), ETH short (-1.2 -> capped)
    targets = {"DOGEUSDT": -0.52, "BTCUSDT": 1.2, "ETHUSDT": -1.2}

    dec = plan_rebalance_orders(
        equity=2000.0,
        peak_equity=2000.0,
        raw_target_weights=targets,
        current_positions=current,
        mark_prices=prices,
        rules=rules,
        cfg=cfg,
    )
    assert sum(abs(v) for v in dec.capped_weights.values()) <= 2.0 + 1e-9
    # DOGE should be skipped due to deadband (| -0.52 - (-0.50) | < 0.05)
    order_syms = [o.symbol for o in dec.orders]
    assert "DOGEUSDT" not in order_syms
    # First order MUST be reduce_only SOL close
    assert dec.orders[0].symbol == "SOLUSDT"
    assert dec.orders[0].reduce_only is True
    assert dec.orders[0].side == "SELL"
    assert dec.orders[0].quantity == Decimal("5")


def test_catastrophic_stop_rounding():
    rule = _rules()["ETHUSDT"]
    side, px = catastrophic_stop_price(entry_price=3000.0, position_qty=1.5, stop_pct=0.18, rule=rule)
    assert side == "SELL" and px == Decimal("2460")
    side, px = catastrophic_stop_price(entry_price=3000.0, position_qty=-1.5, stop_pct=0.18, rule=rule)
    assert side == "BUY" and px == Decimal("3540")


def test_dust_target_snaps_to_close_and_blocks_micro_flip():
    cfg = RiskConfig(rebalance_deadband_weight=0.03, min_target_weight=0.01, min_order_notional_usdt=10.0)
    rules = _rules()
    prices = {"BTCUSDT": 100000.0, "ETHUSDT": 3000.0, "SOLUSDT": 200.0, "DOGEUSDT": 0.2}
    # SOL has a tiny $0.40 dust short while target is +0.2% ($10 < 1% min_target_weight) -> must CLOSE_EXIT, not FLIP
    # ETH has +1.2% long and target flips to -1.2% short (delta=2.4% < 3% deadband) -> must NOT micro-flip
    # BTC has +2.0% long ($100) and target is +0.8% ($40 < $100 BTC minNotional) -> must CLOSE_EXIT
    current = {"SOLUSDT": -0.2, "ETHUSDT": 0.02, "BTCUSDT": 0.001}
    targets = {"SOLUSDT": 0.002, "ETHUSDT": -0.012, "BTCUSDT": 0.008}

    dec = plan_rebalance_orders(
        equity=5000.0,
        peak_equity=5000.0,
        raw_target_weights=targets,
        current_positions=current,
        mark_prices=prices,
        rules=rules,
        cfg=cfg,
    )
    by_sym = {o.symbol: o for o in dec.orders}
    assert "SOLUSDT" in by_sym
    assert by_sym["SOLUSDT"].reason == "CLOSE_EXIT"
    assert by_sym["SOLUSDT"].reduce_only is True
    assert by_sym["SOLUSDT"].side == "BUY"
    assert by_sym["SOLUSDT"].quantity == Decimal("0.2")

    assert "BTCUSDT" in by_sym
    assert by_sym["BTCUSDT"].reason == "CLOSE_EXIT"
    assert by_sym["BTCUSDT"].reduce_only is True

    # ETH small flip delta (2.4% < 3.0% deadband) is suppressed
    assert "ETHUSDT" not in by_sym
