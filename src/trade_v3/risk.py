"""Portfolio Risk Governor, Order Sizer & Catastrophic Stop Calculator.

Enforces hard, non-negotiable safety invariants:
1. Automated Drawdown Governor (scales risk down smoothly at 25%/45% DD; halts & flattens at 70% DD)
2. Hard single-symbol weight cap & total gross leverage cap
3. Rebalance deadband (prevents fee-churn on small drift)
4. Exact Binance stepSize / minQty / minNotional rounding
5. Catastrophic exchange-native stop price calculation
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import math

from trade_v3.binance_client import SymbolRules
from trade_v3.config import RiskConfig


@dataclass(frozen=True)
class PlannedOrder:
    symbol: str
    side: str          # BUY or SELL
    quantity: Decimal
    ref_price: float
    notional_usdt: float
    reduce_only: bool
    reason: str
    target_weight: float
    current_weight: float


@dataclass(frozen=True)
class RiskDecision:
    drawdown_pct: float
    risk_scale: float
    halt_triggered: bool
    capped_weights: dict[str, float]
    orders: list[PlannedOrder]


def compute_drawdown_scale(equity: float, peak_equity: float, cfg: RiskConfig) -> tuple[float, float, bool]:
    """Returns (drawdown_pct_positive, risk_scale, halt_triggered)."""
    if peak_equity <= 0 or equity <= 0:
        return 1.0, 0.0, True
    dd = max(0.0, (peak_equity - equity) / peak_equity)
    if dd >= cfg.dd_halt_pct:
        return dd, 0.0, True
    if dd >= cfg.dd_tier2_pct:
        return dd, cfg.dd_tier2_scale, False
    if dd >= cfg.dd_tier1_pct:
        return dd, cfg.dd_tier1_scale, False
    return dd, 1.0, False


def plan_rebalance_orders(
    *,
    equity: float,
    peak_equity: float,
    raw_target_weights: dict[str, float],
    current_positions: dict[str, float],  # signed base quantity
    mark_prices: dict[str, float],
    rules: dict[str, SymbolRules],
    cfg: RiskConfig,
    flatten_all: bool = False,
) -> RiskDecision:
    dd, scale, halt = compute_drawdown_scale(equity, peak_equity, cfg)
    if flatten_all or halt or equity <= 0:
        capped: dict[str, float] = {}
    else:
        # 1. Apply drawdown risk scale & per-symbol weight cap
        capped = {}
        for sym, w in raw_target_weights.items():
            if not math.isfinite(w) or abs(w) < 1e-6:
                continue
            ws = max(-cfg.max_single_symbol_weight, min(cfg.max_single_symbol_weight, w * scale))
            capped[sym] = ws
        # 2. Enforce total gross leverage cap
        gross = sum(abs(v) for v in capped.values())
        if gross > cfg.max_total_gross_leverage and gross > 0:
            mult = cfg.max_total_gross_leverage / gross
            capped = {s: v * mult for s, v in capped.items()}

    # 3. Compute delta orders against LIVE exchange positions (including symbols to close!)
    all_symbols = sorted(set(capped.keys()) | set(current_positions.keys()))
    orders: list[PlannedOrder] = []

    for sym in all_symbols:
        px = mark_prices.get(sym, 0.0)
        rule = rules.get(sym)
        if px <= 0 or rule is None:
            continue

        cur_qty = float(current_positions.get(sym, 0.0))
        cur_w = (cur_qty * px) / equity if equity > 0 else 0.0
        tgt_w = float(capped.get(sym, 0.0))
        min_notional = max(float(rule.min_notional), cfg.min_order_notional_usdt)

        # Snap tiny/untradable target weights (e.g. near-zero TSMOM noise) to 0.0
        # so we cleanly exit instead of creating sub-minNotional dust or micro-flips.
        if abs(tgt_w) > 0 and (
            abs(tgt_w) < cfg.min_target_weight
            or abs(tgt_w) * equity < min_notional
        ):
            tgt_w = 0.0

        # Closing an existing position completely -> always execute (bypass deadband!)
        if abs(tgt_w) < 1e-6 and abs(cur_qty) > 0:
            q_close = rule.round_qty(abs(cur_qty))
            if q_close >= rule.min_qty and q_close > 0:
                orders.append(
                    PlannedOrder(
                        symbol=sym,
                        side="SELL" if cur_qty > 0 else "BUY",
                        quantity=q_close,
                        ref_price=px,
                        notional_usdt=float(q_close) * px,
                        reduce_only=True,
                        reason="FLATTEN" if (flatten_all or halt) else "CLOSE_EXIT",
                        target_weight=0.0,
                        current_weight=cur_w,
                    )
                )
            continue

        # Deadband check for non-zero target (applies to small flips around zero too!)
        flipping = (cur_qty > 0 and tgt_w < 0) or (cur_qty < 0 and tgt_w > 0)
        if abs(tgt_w - cur_w) < cfg.rebalance_deadband_weight:
            continue

        tgt_qty = (tgt_w * equity) / px
        delta_qty = tgt_qty - cur_qty
        delta_notional = abs(delta_qty) * px
        if delta_notional < min_notional:
            continue

        q_order = rule.round_qty(abs(delta_qty))
        if q_order < rule.min_qty or q_order <= 0:
            continue
        if float(q_order) * px < float(rule.min_notional):
            continue

        side = "BUY" if delta_qty > 0 else "SELL"
        # Pure reduction if same sign and moving strictly toward zero
        reduce_only = (
            (cur_qty > 0 and delta_qty < 0 and tgt_qty >= 0)
            or (cur_qty < 0 and delta_qty > 0 and tgt_qty <= 0)
        )
        # Split automatically if quantity exceeds Binance MARKET_LOT_SIZE max_qty
        rem = q_order
        cap = rule.round_qty(float(rule.max_qty)) if rule.max_qty > 0 else q_order
        if cap < rule.min_qty or cap <= 0:
            cap = q_order
        while rem >= rule.min_qty and rem > 0:
            chunk = min(rem, cap)
            chunk = rule.round_qty(float(chunk))
            if chunk < rule.min_qty or chunk <= 0:
                break
            if float(chunk) * px < float(rule.min_notional) and not reduce_only:
                break
            orders.append(
                PlannedOrder(
                    symbol=sym,
                    side=side,
                    quantity=chunk,
                    ref_price=px,
                    notional_usdt=float(chunk) * px,
                    reduce_only=reduce_only,
                    reason="REDUCE" if reduce_only else ("FLIP" if flipping else "REBALANCE"),
                    target_weight=tgt_w,
                    current_weight=cur_w,
                )
            )
            rem -= chunk

    # Execute reductions/closes BEFORE new opens so margin is freed first!
    orders.sort(key=lambda o: (0 if o.reduce_only else 1, -o.notional_usdt))

    return RiskDecision(
        drawdown_pct=dd,
        risk_scale=scale,
        halt_triggered=halt,
        capped_weights=capped,
        orders=orders,
    )


def catastrophic_stop_price(
    *,
    entry_price: float,
    position_qty: float,
    stop_pct: float,
    rule: SymbolRules,
) -> tuple[str, Decimal]:
    """Returns (stop_side, rounded_trigger_price) for an exchange-native STOP_MARKET safety net."""
    if position_qty > 0:
        raw = entry_price * (1.0 - stop_pct)
        return "SELL", rule.round_price(max(raw, float(rule.tick_size)))
    raw = entry_price * (1.0 + stop_pct)
    return "BUY", rule.round_price(raw)
