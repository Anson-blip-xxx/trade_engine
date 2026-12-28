"""Exchange-truth Portfolio Execution & Catastrophic Protection Reconciler.

Design principle:
- Binance live account & positions are the single source of truth.
- No multi-stage queue contention, no 90s proof-commit expiration maze.
- Every rebalance computes exact deltas from live exchange state, executes
  reductions before opens, and ensures every open position has an exchange-native
  STOP_MARKET catastrophic stop order (via /fapi/v1/algoOrder).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import hashlib
import logging
import time
from typing import Any

from trade_v3.binance_client import BinanceAPIError, BinanceFuturesClient
from trade_v3.config import EngineConfig
from trade_v3.ledger import Ledger
from trade_v3.market_data import MarketDataStore
from trade_v3.notifier import TelegramNotifier
from trade_v3.risk import catastrophic_stop_price, plan_rebalance_orders
from trade_v3.strategy import StrategySnapshot, evaluate_live_strategy

log = logging.getLogger("trade_v3.execution")


@dataclass
class AccountSnapshot:
    wallet_balance: float
    margin_balance: float
    unrealized_pnl: float
    positions: dict[str, dict[str, Any]]  # symbol -> raw position info


class PortfolioExecutor:
    def __init__(
        self,
        *,
        config: EngineConfig,
        client: BinanceFuturesClient,
        market_data: MarketDataStore,
        ledger: Ledger,
        notifier: TelegramNotifier,
    ) -> None:
        self.cfg = config
        self.client = client
        self.market = market_data
        self.ledger = ledger
        self.notifier = notifier
        self._configured_symbols: set[str] = set()
        self.last_account: AccountSnapshot | None = None
        self.last_strategy: StrategySnapshot | None = None
        self.last_health_ms: int = 0
        self.last_native_stops_count: int | None = None
        self._last_income_sync_ms: int = 0
        self._rebalance_lock = asyncio.Lock()
        self.ledger.sync_cadence_gates(
            carry_rebal_hours=config.strategy.carry_rebal_hours,
            tsmom_rebal_hours=config.strategy.tsmom_rebal_hours,
        )

    async def fetch_account_snapshot(self) -> AccountSnapshot:
        acct, raw_positions = await asyncio.gather(
            self.client.get_account(),
            self.client.get_positions(),
        )
        wallet = float(acct.get("totalWalletBalance", 0.0))
        margin = float(acct.get("totalMarginBalance", wallet))
        upnl = float(acct.get("totalUnrealizedProfit", 0.0))
        acct_lev = {
            p.get("symbol"): int(float(p.get("leverage", 0) or 0))
            for p in acct.get("positions", [])
            if p.get("symbol") and p.get("leverage")
        }
        pos_map: dict[str, dict[str, Any]] = {}
        for p in raw_positions:
            amt = float(p.get("positionAmt", 0.0))
            if abs(amt) <= 0:
                continue
            sym = p["symbol"]
            pos_map[sym] = {
                "symbol": sym,
                "qty": amt,
                "entry_price": float(p.get("entryPrice", 0.0)),
                "mark_price": float(p.get("markPrice", 0.0)),
                "unrealized_pnl": float(p.get("unRealizedProfit", 0.0)),
                "notional": abs(amt) * float(p.get("markPrice", 0.0)),
                "leverage": int(float(p.get("leverage") or acct_lev.get(sym) or self.cfg.risk.exchange_leverage)),
            }
        snap = AccountSnapshot(
            wallet_balance=wallet,
            margin_balance=margin,
            unrealized_pnl=upnl,
            positions=pos_map,
        )
        self.last_account = snap
        self.last_health_ms = int(time.time() * 1000)
        return snap

    async def _ensure_symbol_settings(self, symbol: str) -> None:
        if symbol in self._configured_symbols:
            return
        await self.client.set_margin_type(symbol, self.cfg.risk.margin_type)
        await self.client.set_leverage(symbol, self.cfg.risk.exchange_leverage)
        self._configured_symbols.add(symbol)

    @staticmethod
    def _client_id(prefix: str, symbol: str, bar_ms: int, side: str) -> str:
        raw = f"{prefix}:{symbol}:{bar_ms}:{side}:{int(time.time())}"
        h = hashlib.sha256(raw.encode()).hexdigest()[:24]
        return f"v3{h}"

    async def sync_catastrophic_stops(self, snap: AccountSnapshot) -> None:
        """Ensure every open position has an active exchange-native STOP_MARKET safety stop,
        and cancel stale V3 stops on symbols that are now flat.
        """
        if not self.cfg.risk.enable_native_stops or self.cfg.dry_run:
            return
        open_algos = await self.client.get_open_algo_orders()
        by_sym: dict[str, list[dict[str, Any]]] = {}
        for o in open_algos:
            sym = o.get("symbol", "")
            by_sym.setdefault(sym, []).append(o)

        # 1. Cancel stale stops for symbols with no open position
        for sym, orders in by_sym.items():
            if sym not in snap.positions:
                for o in orders:
                    cid = str(o.get("clientAlgoId", ""))
                    if cid.startswith("v3") or cid.startswith("v2"):
                        aid = o.get("algoId")
                        if aid is not None:
                            await self.client.cancel_algo_order(sym, aid)

        # 2. Ensure each open position has a valid catastrophic stop
        for sym, pos in snap.positions.items():
            rule = self.client.rules.get(sym)
            if rule is None or pos["entry_price"] <= 0:
                continue
            stop_side, target_trigger = catastrophic_stop_price(
                entry_price=pos["entry_price"],
                position_qty=pos["qty"],
                stop_pct=self.cfg.risk.catastrophic_stop_pct,
                rule=rule,
            )
            # Check if an existing stop on the right side is already within 2% of desired trigger
            existing = by_sym.get(sym, [])
            valid_found = False
            for o in existing:
                otype = o.get("orderType") or o.get("type")
                if o.get("side") == stop_side and otype == "STOP_MARKET":
                    cur_trig = float(o.get("triggerPrice", 0.0) or 0.0)
                    if cur_trig > 0 and abs(cur_trig - float(target_trigger)) / float(target_trigger) < 0.03:
                        valid_found = True
                        break
            if valid_found:
                continue

            # Cancel mismatched old stops for this symbol and place fresh catastrophic stop
            for o in existing:
                aid = o.get("algoId")
                if aid is not None:
                    await self.client.cancel_algo_order(sym, aid)
            try:
                await self.client.place_stop_market_close(
                    symbol=sym,
                    side=stop_side,
                    trigger_price=target_trigger,
                    client_algo_id=self._client_id("sl", sym, int(time.time()), stop_side),
                )
                log.info("Placed native catastrophic stop %s %s @ %s", sym, stop_side, target_trigger)
            except BinanceAPIError as exc:
                log.warning("Failed native stop for %s @ %s: %s", sym, target_trigger, exc)
        post_algos = await self.client.get_open_algo_orders()
        covered_syms = {
            o.get("symbol")
            for o in post_algos
            if (o.get("orderType") or o.get("type")) == "STOP_MARKET"
            and o.get("symbol") in snap.positions
        }
        self.last_native_stops_count = len(covered_syms)

    async def sync_income_history(self, *, force: bool = False) -> int:
        """Incrementally pull REALIZED_PNL, COMMISSION, and FUNDING_FEE from Binance /fapi/v1/income.

        Uses a 15-minute overlap lookback so delayed same-millisecond settlement rows
        (e.g. 00:00/08:00/16:00 funding across 15 symbols, or paired REALIZED_PNL + COMMISSION)
        are never permanently skipped. Deduplication is handled by composite PK in SQLite.
        """
        if not hasattr(self.client, "get_income"):
            return 0
        now_ms = int(time.time() * 1000)
        needs_backfill = not bool(self.ledger.get_kv("income_backfill_v2_done", False))
        if not force and not needs_backfill and (now_ms - self._last_income_sync_ms) < 300_000:
            return 0

        first_eq = self.ledger.first_equity_ts_ms()
        earliest = (first_eq - 5_000) if first_eq is not None else (now_ms - 86_400_000)
        last_ts = self.ledger.last_income_ts_ms()
        if needs_backfill or last_ts is None:
            cur = earliest
        else:
            # 15-minute overlap window prevents missing delayed same-timestamp rows
            cur = max(earliest, last_ts - 900_000)

        total_saved = 0
        try:
            for _ in range(20):
                batch = await self.client.get_income(start_time=cur, limit=1000)
                if not batch:
                    break
                total_saved += self.ledger.upsert_income_events(batch)
                max_t = max(int(e.get("time", 0)) for e in batch)
                if len(batch) < 1000:
                    break
                cur = max_t if max_t > cur else (max_t + 1)
            self._last_income_sync_ms = now_ms
            if needs_backfill:
                self.ledger.set_kv("income_backfill_v2_done", True)
            if total_saved > 0:
                log.info("Synced %d new income events (PnL / Funding / Fees)", total_saved)
        except Exception as exc:
            log.warning("sync_income_history error: %s", exc)
        return total_saved

    async def run_health_check(self) -> AccountSnapshot:
        """Fast 60s health check: update equity curve, monitor drawdown circuit breaker, verify stops."""
        snap = await self.fetch_account_snapshot()
        equity = snap.margin_balance
        peak = self.ledger.get_peak_equity(equity)
        gross = sum(p["notional"] for p in snap.positions.values()) / equity if equity > 0 else 0.0
        net = sum(p["qty"] * p["mark_price"] for p in snap.positions.values()) / equity if equity > 0 else 0.0

        from trade_v3.risk import compute_drawdown_scale
        dd, scale, halt = compute_drawdown_scale(equity, peak, self.cfg.risk)

        self.ledger.record_equity(
            wallet_balance=snap.wallet_balance,
            margin_balance=snap.margin_balance,
            unrealized_pnl=snap.unrealized_pnl,
            peak_equity=peak,
            drawdown_pct=dd,
            gross_exposure=gross,
            net_exposure=net,
            open_positions=len(snap.positions),
            risk_scale=scale,
        )

        if halt and not self.ledger.is_paused() and snap.positions:
            log.error("HARD DRAWDOWN HALT TRIGGERED (DD=%.2f%%)! Flattening all positions.", dd * 100)
            await self.flatten_all(reason=f"DD_HALT_{dd*100:.1f}pct")
            self.ledger.set_paused(True, reason=f"DD_HALT_{dd*100:.1f}pct")
            await self.notifier.send(
                f"🚨 <b>Trade Engine V3 HARD HALT</b>\n"
                f"Env: <code>{self.cfg.environment}</code>\n"
                f"Equity: <b>{equity:.2f} USDT</b> (Peak: {peak:.2f})\n"
                f"Drawdown: <b>-{dd*100:.2f}%</b> >= {self.cfg.risk.dd_halt_pct*100:.0f}%\n"
                f"All positions flattened & engine paused."
            )
        else:
            await self.sync_catastrophic_stops(snap)
        await self.sync_income_history(force=False)
        return snap

    async def flatten_all(self, reason: str = "MANUAL_FLATTEN") -> dict[str, Any]:
        async with self._rebalance_lock:
            snap = await self.fetch_account_snapshot()
            mark_prices = await self.client.get_mark_prices()
            cur_pos = {s: p["qty"] for s, p in snap.positions.items()}
            peak = self.ledger.get_peak_equity(snap.margin_balance)
            decision = plan_rebalance_orders(
                equity=snap.margin_balance,
                peak_equity=peak,
                raw_target_weights={},
                current_positions=cur_pos,
                mark_prices=mark_prices,
                rules=self.client.rules,
                cfg=self.cfg.risk,
                flatten_all=True,
            )
            filled, failed = await self._execute_orders(decision.orders, bar_time_ms=int(time.time() * 1000))
            new_snap = await self.fetch_account_snapshot()
            await self.sync_catastrophic_stops(new_snap)
            return {"reason": reason, "planned": len(decision.orders), "filled": filled, "failed": failed}

    async def run_rebalance_cycle(self, *, force_rebalance: bool = False) -> dict[str, Any]:
        """Full closed-bar sync -> alpha evaluation -> risk sizing -> order execution -> stop sync."""
        async with self._rebalance_lock:
            if self.ledger.is_paused():
                log.info("Engine is paused; skipping rebalance.")
                return {"status": "PAUSED"}

            bar_time_ms = await self.market.sync_latest()
            matrices = self.market.to_matrices()

            prev_sides = self.ledger.get_kv("carry_sides", {})
            prev_carry_w = self.ledger.get_kv("carry_weights", {})
            prev_tsmom_w = self.ledger.get_kv("tsmom_weights", {})
            last_carry_ms = self.ledger.get_kv("last_carry_rebal_ms", None)
            last_tsmom_ms = self.ledger.get_kv("last_tsmom_rebal_ms", None)

            strat_snap = evaluate_live_strategy(
                close_df=matrices["close"],
                qvol_df=matrices["qvol"],
                funding_df=matrices["funding"],
                majors=self.cfg.majors,
                cfg=self.cfg.strategy,
                prev_carry_sides=prev_sides,
                prev_carry_weights=prev_carry_w,
                prev_tsmom_weights=prev_tsmom_w,
                last_carry_rebal_ms=last_carry_ms,
                last_tsmom_rebal_ms=last_tsmom_ms,
                force_rebalance=force_rebalance,
            )
            self.last_strategy = strat_snap

            # Persist updated sleeve state cleanly
            if strat_snap.carry_updated:
                self.ledger.set_kv("carry_sides", strat_snap.carry_sides)
                self.ledger.set_kv("carry_weights", strat_snap.carry_weights)
                self.ledger.set_kv("last_carry_rebal_ms", bar_time_ms)
            if strat_snap.tsmom_updated:
                self.ledger.set_kv("tsmom_weights", strat_snap.tsmom_weights)
                self.ledger.set_kv("last_tsmom_rebal_ms", bar_time_ms)
            self.ledger.set_kv("target_weights", strat_snap.combined_weights)
            self.ledger.set_kv("strategy_diagnostics", strat_snap.diagnostics)

            snap = await self.fetch_account_snapshot()
            mark_prices = await self.client.get_mark_prices()
            cur_pos = {s: p["qty"] for s, p in snap.positions.items()}
            equity = snap.margin_balance
            peak = self.ledger.get_peak_equity(equity)

            decision = plan_rebalance_orders(
                equity=equity,
                peak_equity=peak,
                raw_target_weights=strat_snap.combined_weights,
                current_positions=cur_pos,
                mark_prices=mark_prices,
                rules=self.client.rules,
                cfg=self.cfg.risk,
            )

            filled, failed = await self._execute_orders(decision.orders, bar_time_ms=bar_time_ms)

            # Refresh positions after execution & sync catastrophic native stops
            post_snap = await self.fetch_account_snapshot()
            await self.sync_catastrophic_stops(post_snap)
            if filled > 0:
                await self.sync_income_history(force=True)

            summary = {
                "bar_time_ms": bar_time_ms,
                "carry_updated": strat_snap.carry_updated,
                "tsmom_updated": strat_snap.tsmom_updated,
                "equity": round(post_snap.margin_balance, 2),
                "drawdown_pct": round(decision.drawdown_pct * 100, 2),
                "risk_scale": decision.risk_scale,
                "open_positions": len(post_snap.positions),
                "planned": len(decision.orders),
                "filled": filled,
                "failed": failed,
                "diagnostics": strat_snap.diagnostics,
            }
            self.ledger.record_rebalance(
                bar_time_ms=bar_time_ms,
                carry_updated=strat_snap.carry_updated,
                tsmom_updated=strat_snap.tsmom_updated,
                equity=post_snap.margin_balance,
                drawdown_pct=decision.drawdown_pct,
                risk_scale=decision.risk_scale,
                orders_planned=len(decision.orders),
                orders_filled=filled,
                orders_failed=failed,
                summary=summary,
            )
            log.info("Rebalance complete: %s", summary)

            if filled > 0 or failed > 0 or strat_snap.carry_updated:
                await self.notifier.send(
                    f"⚡ <b>V3 Rebalance ({self.cfg.environment})</b>\n"
                    f"Equity: <b>{post_snap.margin_balance:.2f} USDT</b> (DD: -{decision.drawdown_pct*100:.2f}%)\n"
                    f"Sleeves: Carry={'UPD' if strat_snap.carry_updated else 'hold'}, TSMOM={'UPD' if strat_snap.tsmom_updated else 'hold'}\n"
                    f"Orders: <b>{filled}</b> filled / {failed} failed (planned {len(decision.orders)})\n"
                    f"Open Positions: {len(post_snap.positions)} | Carry L: {', '.join(strat_snap.diagnostics.get('carry_longs', []))}\n"
                    f"Carry S: {', '.join(strat_snap.diagnostics.get('carry_shorts', []))}"
                )
            return summary

    async def _execute_orders(self, orders: list, *, bar_time_ms: int) -> tuple[int, int]:
        filled = 0
        failed = 0
        for idx, order in enumerate(orders):
            cid = self._client_id(f"ord{idx}", order.symbol, bar_time_ms, order.side)
            if self.cfg.dry_run:
                self.ledger.record_order(
                    client_order_id=cid,
                    exchange_order_id="DRY_RUN",
                    symbol=order.symbol,
                    side=order.side,
                    order_type="MARKET",
                    reduce_only=order.reduce_only,
                    quantity=float(order.quantity),
                    ref_price=order.ref_price,
                    avg_fill_price=order.ref_price,
                    executed_qty=float(order.quantity),
                    notional_usdt=order.notional_usdt,
                    status="DRY_RUN",
                    reason=order.reason,
                )
                filled += 1
                continue

            try:
                if not order.reduce_only:
                    await self._ensure_symbol_settings(order.symbol)
                res = await self.client.place_market_order(
                    symbol=order.symbol,
                    side=order.side,
                    quantity=order.quantity,
                    client_order_id=cid,
                    reduce_only=order.reduce_only,
                )
                status = str(res.get("status", "UNKNOWN"))
                avg_px = float(res.get("avgPrice", 0.0) or 0.0)
                exec_qty = float(res.get("executedQty", 0.0) or 0.0)
                order_id = res.get("orderId")
                # Binance MARKET orders often return avgPrice="0.00000" synchronously;
                # query the settled order so ledger & slippage telemetry capture true fills.
                if (avg_px <= 0 or exec_qty <= 0 or status == "NEW") and hasattr(self.client, "get_order"):
                    for delay in (0.15, 0.35):
                        await asyncio.sleep(delay)
                        try:
                            queried = await self.client.get_order(
                                symbol=order.symbol,
                                order_id=order_id,
                                client_order_id=cid,
                            )
                            q_avg = float(queried.get("avgPrice", 0.0) or 0.0)
                            q_qty = float(queried.get("executedQty", 0.0) or 0.0)
                            if q_avg > 0:
                                avg_px = q_avg
                            if q_qty > 0:
                                exec_qty = q_qty
                            status = str(queried.get("status", status))
                            if avg_px > 0 and exec_qty > 0:
                                break
                        except Exception as q_exc:
                            log.debug("get_order fill lookup %s %s: %s", order.symbol, cid, q_exc)
                if avg_px <= 0:
                    avg_px = order.ref_price
                self.ledger.record_order(
                    client_order_id=cid,
                    exchange_order_id=str(order_id or ""),
                    symbol=order.symbol,
                    side=order.side,
                    order_type="MARKET",
                    reduce_only=order.reduce_only,
                    quantity=float(order.quantity),
                    ref_price=order.ref_price,
                    avg_fill_price=avg_px,
                    executed_qty=exec_qty,
                    notional_usdt=exec_qty * avg_px if exec_qty > 0 else order.notional_usdt,
                    status=status,
                    reason=order.reason,
                )
                slip_bps = (
                    (1.0 if order.side == "BUY" else -1.0)
                    * (avg_px - order.ref_price)
                    / order.ref_price
                    * 10_000.0
                    if order.ref_price > 0
                    else 0.0
                )
                log.info(
                    "ORDER %s %s %s qty=%s @ %.6f (ref=%.6f slip=%+.1fbps %s -> %s)",
                    order.reason, order.symbol, order.side, order.quantity, avg_px, order.ref_price, slip_bps, status, order_id
                )
                filled += 1
            except Exception as exc:
                failed += 1
                self.ledger.record_order(
                    client_order_id=cid,
                    exchange_order_id=None,
                    symbol=order.symbol,
                    side=order.side,
                    order_type="MARKET",
                    reduce_only=order.reduce_only,
                    quantity=float(order.quantity),
                    ref_price=order.ref_price,
                    avg_fill_price=None,
                    executed_qty=0.0,
                    notional_usdt=order.notional_usdt,
                    status="FAILED",
                    reason=order.reason,
                    error=str(exc)[:300],
                )
                log.error("ORDER FAILED %s %s %s: %s", order.symbol, order.side, order.quantity, exc)
            await asyncio.sleep(0.12)
        return filled, failed
