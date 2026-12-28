"""End-to-end async mock exchange tests for PortfolioExecutor (rebalance, stops, DD halt)."""

from __future__ import annotations

import asyncio
from decimal import Decimal
from pathlib import Path

import pandas as pd

from trade_v3.binance_client import SymbolRules
from trade_v3.config import EngineConfig
from trade_v3.execution import PortfolioExecutor
from trade_v3.ledger import Ledger
from trade_v3.notifier import TelegramNotifier


class MockBinanceClient:
    def __init__(self) -> None:
        self._time_offset_ms = 0
        self.wallet = 2000.0
        self.positions: dict[str, float] = {"ONGUSDT": 500.0}  # Legacy V2 leftover position to auto-clean!
        self.prices = {
            "ONGUSDT": 0.30,
            "BTCUSDT": 100000.0,
            "ETHUSDT": 3000.0,
            "SOLUSDT": 200.0,
        }
        self.rules = {
            "ONGUSDT": SymbolRules("ONGUSDT", Decimal("0.0001"), Decimal("1"), Decimal("1"), Decimal("1000000"), Decimal("5")),
            "BTCUSDT": SymbolRules("BTCUSDT", Decimal("0.1"), Decimal("0.001"), Decimal("0.001"), Decimal("1000"), Decimal("100")),
            "ETHUSDT": SymbolRules("ETHUSDT", Decimal("0.01"), Decimal("0.001"), Decimal("0.001"), Decimal("10000"), Decimal("20")),
            "SOLUSDT": SymbolRules("SOLUSDT", Decimal("0.01"), Decimal("0.1"), Decimal("0.1"), Decimal("100000"), Decimal("5")),
        }
        self.placed_orders: list[dict] = []
        self.algo_orders: list[dict] = []
        self._oid = 1

    async def get_account(self):
        return {
            "totalWalletBalance": str(self.wallet),
            "totalMarginBalance": str(self.wallet),
            "totalUnrealizedProfit": "0.0",
        }

    async def get_positions(self):
        return [
            {
                "symbol": s,
                "positionAmt": str(q),
                "entryPrice": str(self.prices[s]),
                "markPrice": str(self.prices[s]),
                "unRealizedProfit": "0.0",
                "leverage": "5",
            }
            for s, q in self.positions.items()
            if abs(q) > 0
        ]

    async def get_mark_prices(self):
        return dict(self.prices)

    async def set_margin_type(self, symbol: str, margin_type: str = "CROSSED"):
        pass

    async def set_leverage(self, symbol: str, leverage: int):
        pass

    async def place_market_order(self, *, symbol: str, side: str, quantity: Decimal, client_order_id: str, reduce_only: bool = False):
        self._oid += 1
        delta = float(quantity) if side == "BUY" else -float(quantity)
        self.positions[symbol] = self.positions.get(symbol, 0.0) + delta
        if abs(self.positions[symbol]) < 1e-9:
            self.positions.pop(symbol, None)
        rec = {
            "orderId": self._oid,
            "symbol": symbol,
            "side": side,
            "status": "FILLED",
            "avgPrice": str(self.prices[symbol]),
            "executedQty": str(quantity),
            "reduceOnly": reduce_only,
        }
        self.placed_orders.append(rec)
        return rec

    async def get_open_algo_orders(self, symbol=None):
        return [o for o in self.algo_orders if symbol is None or o["symbol"] == symbol]

    async def cancel_algo_order(self, symbol: str, algo_id):
        self.algo_orders = [o for o in self.algo_orders if o["algoId"] != algo_id]

    async def place_stop_market_close(self, *, symbol: str, side: str, trigger_price: Decimal, client_algo_id: str):
        self._oid += 1
        rec = {
            "algoId": self._oid,
            "symbol": symbol,
            "side": side,
            "type": "STOP_MARKET",
            "triggerPrice": str(trigger_price),
            "clientAlgoId": client_algo_id,
        }
        self.algo_orders.append(rec)
        return rec


class StubMarketData:
    async def sync_latest(self) -> int:
        return 1797200000000

    def to_matrices(self):
        # Minimal 400-bar synthetic trend so BTC/ETH/SOL TSMOM produces non-zero targets
        idx = [1797200000000 - (399 - i) * 3_600_000 for i in range(400)]
        close = pd.DataFrame(
            {
                "BTCUSDT": [80000.0 + i * 50.0 for i in range(400)],
                "ETHUSDT": [3500.0 - i * 1.5 for i in range(400)],
                "SOLUSDT": [180.0 + i * 0.1 for i in range(400)],
            },
            index=idx,
        )
        qvol = pd.DataFrame({c: [5e7] * 400 for c in close.columns}, index=idx)
        fund = pd.DataFrame({c: [0.0001] * 400 for c in close.columns}, index=idx)
        return {"close": close, "qvol": qvol, "funding": fund}


def test_rebalance_cleans_legacy_positions_and_places_stops(tmp_path: Path):
    async def _run():
        cfg = EngineConfig(
            environment="SANDBOX",
            state_dir=tmp_path,
            majors=("BTCUSDT", "ETHUSDT", "SOLUSDT"),
            universe=("BTCUSDT", "ETHUSDT", "SOLUSDT"),
        )
        client = MockBinanceClient()
        ledger = Ledger(tmp_path / "test.db")
        executor = PortfolioExecutor(
            config=cfg,
            client=client,  # type: ignore[arg-type]
            market_data=StubMarketData(),  # type: ignore[arg-type]
            ledger=ledger,
            notifier=TelegramNotifier(None, enabled=False),
        )

        summary = await executor.run_rebalance_cycle(force_rebalance=True)
        assert summary["failed"] == 0
        assert summary["filled"] >= 2
        # Legacy ONGUSDT position must have been closed cleanly!
        assert "ONGUSDT" not in client.positions
        # Every remaining open position must have an active native STOP_MARKET protection order!
        stop_syms = {o["symbol"] for o in client.algo_orders}
        assert stop_syms == set(client.positions.keys())

        # Now simulate catastrophic 75% drawdown -> health check MUST flatten all & pause!
        client.wallet = 450.0
        await executor.run_health_check()
        assert ledger.is_paused() is True
        assert len(client.positions) == 0
        assert len(client.algo_orders) == 0
        ledger.close()

    asyncio.run(_run())


def test_income_sync_overlap_and_composite_pk_migration(tmp_path: Path):
    import sqlite3

    db_path = tmp_path / "legacy.db"
    # Create a legacy schema with single-column tran_id PRIMARY KEY
    conn = sqlite3.connect(str(db_path))
    conn.executescript(
        """
        CREATE TABLE income_events (
            tran_id TEXT PRIMARY KEY,
            ts_ms INTEGER NOT NULL,
            symbol TEXT NOT NULL,
            income_type TEXT NOT NULL,
            income REAL NOT NULL,
            asset TEXT NOT NULL,
            trade_id TEXT,
            info TEXT
        );
        INSERT INTO income_events VALUES
            ('90161112598177', 1797303615000, 'TRXUSDT', 'REALIZED_PNL', -2.2, 'USDT', '112598177', '112598177');
        """
    )
    conn.commit()
    conn.close()

    # Opening Ledger must transparently migrate to composite PK without losing rows
    ledger = Ledger(db_path)
    ledger.record_equity(
        wallet_balance=5000.0,
        margin_balance=5000.0,
        unrealized_pnl=0.0,
        peak_equity=5000.0,
        drawdown_pct=0.0,
        gross_exposure=2.0,
        net_exposure=0.0,
        open_positions=10,
        risk_scale=1.0,
        ts_ms=1797300000000,
    )

    # Same tranId for COMMISSION + REALIZED_PNL must BOTH persist
    inserted = ledger.upsert_income_events(
        [
            {"tranId": "90161112598177", "time": 1797303615000, "symbol": "TRXUSDT", "incomeType": "REALIZED_PNL", "income": "-2.2", "asset": "USDT"},
            {"tranId": "90161112598177", "time": 1797303615000, "symbol": "TRXUSDT", "incomeType": "COMMISSION", "income": "-0.08", "asset": "USDT"},
        ]
    )
    assert inserted == 1  # Only the new COMMISSION row was inserted
    summary = ledger.pnl_summary()
    assert abs(summary["realized_pnl"] - (-2.2)) < 1e-6
    assert abs(summary["commission"] - (-0.08)) < 1e-6

    # Now test delayed same-timestamp funding settlement caught via overlap window
    class IncomeMockClient(MockBinanceClient):
        def __init__(self) -> None:
            super().__init__()
            self.call_count = 0
            self.events = [
                {"tranId": "f1", "time": 1797724800000, "symbol": "BTCUSDT", "incomeType": "FUNDING_FEE", "income": "0.10", "asset": "USDT"},
            ]

        async def get_income(self, *, start_time=None, end_time=None, income_type=None, limit=1000):
            self.call_count += 1
            return [e for e in self.events if start_time is None or int(e["time"]) >= start_time]

    async def _run():
        client = IncomeMockClient()
        cfg = EngineConfig(environment="SANDBOX", state_dir=tmp_path)
        executor = PortfolioExecutor(
            config=cfg,
            client=client,  # type: ignore[arg-type]
            market_data=StubMarketData(),  # type: ignore[arg-type]
            ledger=ledger,
            notifier=TelegramNotifier(None, enabled=False),
        )
        # First sync sees only 1 funding print at 08:00:00.000
        saved1 = await executor.sync_income_history(force=True)
        assert saved1 == 1
        assert ledger.get_kv("income_backfill_v2_done") is True

        # Second funding print arrives 3 seconds later with the EXACT SAME 08:00:00.000 timestamp
        client.events.append(
            {"tranId": "f2", "time": 1797724800000, "symbol": "ETHUSDT", "incomeType": "FUNDING_FEE", "income": "0.25", "asset": "USDT"}
        )
        saved2 = await executor.sync_income_history(force=True)
        assert saved2 == 1
        s2 = ledger.pnl_summary()
        assert abs(s2["funding_fee"] - 0.35) < 1e-6
        assert s2["funding_count"] == 2

    asyncio.run(_run())
    ledger.close()


def test_order_avg_price_fallback_and_readiness_net_carry(tmp_path: Path, monkeypatch):
    from trade_v3.readiness import evaluate_readiness

    class ZeroAvgClient(MockBinanceClient):
        async def place_market_order(self, *, symbol, side, quantity, client_order_id, reduce_only=False):
            rec = await super().place_market_order(
                symbol=symbol, side=side, quantity=quantity, client_order_id=client_order_id, reduce_only=reduce_only
            )
            # Simulate Binance returning avgPrice=0.00000 synchronously
            rec["avgPrice"] = "0.00000"
            rec["status"] = "NEW"
            return rec

        async def get_order(self, *, symbol, order_id=None, client_order_id=None):
            # Settled fill with +5 bps slippage vs mark
            px = self.prices[symbol] * 1.0005
            return {
                "orderId": order_id,
                "symbol": symbol,
                "status": "FILLED",
                "avgPrice": f"{px:.4f}",
                "executedQty": "500",
            }

    async def _run():
        client = ZeroAvgClient()
        cfg = EngineConfig(
            environment="SANDBOX",
            state_dir=tmp_path,
            majors=("BTCUSDT", "ETHUSDT", "SOLUSDT"),
            universe=("BTCUSDT", "ETHUSDT", "SOLUSDT"),
        )
        ledger = Ledger(tmp_path / "fill.db")
        executor = PortfolioExecutor(
            config=cfg,
            client=client,  # type: ignore[arg-type]
            market_data=StubMarketData(),  # type: ignore[arg-type]
            ledger=ledger,
            notifier=TelegramNotifier(None, enabled=False),
        )
        await executor.run_rebalance_cycle(force_rebalance=True)
        orders = ledger.recent_orders(10)
        assert orders
        # Every order should have queried true avgPrice != ref_price
        for o in orders:
            assert o["status"] == "FILLED"
            assert abs(o["avg_fill_price"] - o["ref_price"]) > 0
        ledger.close()

    asyncio.run(_run())

    # Readiness Gate #7: positive net funding carry passes even if wallet_delta < 0 from TSMOM realized losses
    rd = evaluate_readiness(
        environment="SANDBOX",
        stats={
            "first_equity_ts_ms": 1_700_000_000_000,
            "first_wallet_balance": 5000.0,
            "latest_wallet_balance": 4950.0,
            "first_margin_balance": 5000.0,
            "latest_margin_balance": 4700.0,
            "carry_updates": 7,
            "tsmom_updates": 28,
            "orders_total_since_clean": 50,
            "orders_failed_since_clean": 0,
            "funding_fee_total": 60.0,
            "commission_total": -7.0,
            "net_carry_usdt": 53.0,
        },
        open_positions=10,
        native_stops_count=10,
        current_drawdown_pct=6.0,
        max_drawdown_pct=7.5,
        now_ms=1_700_000_000_000 + 14 * 86_400_000,
    )
    gate7 = {c["key"]: c for c in rd["checks"]}["funding_carry"]
    assert gate7["status"] == "PASS"
    assert rd["ready_for_live"] is True

    # Env overrides for Stage 1 Canary Live half-leverage profile
    monkeypatch.setenv("V3_CARRY_GROSS", "1.0")
    monkeypatch.setenv("V3_TSMOM_GROSS", "0.5")
    monkeypatch.setenv("V3_MAX_GROSS", "1.5")
    canary_cfg = EngineConfig.from_env()
    assert canary_cfg.strategy.carry_gross_leverage == 1.0
    assert canary_cfg.strategy.tsmom_gross_leverage == 0.5
    assert canary_cfg.risk.max_total_gross_leverage == 1.5


def test_cadence_change_resets_readiness_cycle_counter(tmp_path: Path):
    from trade_v3.readiness import evaluate_readiness

    ledger = Ledger(tmp_path / "cadence.db")
    base_ms = 1_797_200_000_000
    hour_ms = 3_600_000

    # Populate 14d history: Carry every 48h (8 updates) + old TSMOM every 12h (28 updates)
    ledger.record_equity(
        wallet_balance=5000.0,
        margin_balance=5000.0,
        unrealized_pnl=0.0,
        peak_equity=5000.0,
        drawdown_pct=0.0,
        gross_exposure=2.0,
        net_exposure=0.0,
        open_positions=10,
        risk_scale=1.0,
        ts_ms=base_ms,
    )
    for step in range(28):
        bar_t = base_ms + step * 12 * hour_ms
        ledger.record_rebalance(
            bar_time_ms=bar_t,
            carry_updated=(step % 4 == 0),
            tsmom_updated=True,
            equity=5000.0,
            drawdown_pct=0.0,
            risk_scale=1.0,
            orders_planned=0,
            orders_filled=0,
            orders_failed=0,
            summary={},
            ts_ms=bar_t + 15_000,
        )

    switch_now = base_ms + 28 * 12 * hour_ms
    # Switching TSMOM from 12h -> 48h while keeping Carry at 48h must reset ONLY TSMOM count to 0
    ledger.sync_cadence_gates(carry_rebal_hours=48, tsmom_rebal_hours=48, now_ms=switch_now)
    stats = ledger.readiness_stats()
    assert stats["carry_updates"] == 7  # unchanged 48h cadence preserved
    assert stats["tsmom_updates"] == 0  # old 12h updates excluded!
    assert stats["tsmom_gate_since_ms"] >= switch_now

    rd = evaluate_readiness(
        environment="SANDBOX",
        stats=stats,
        open_positions=10,
        native_stops_count=10,
        current_drawdown_pct=1.0,
        max_drawdown_pct=5.0,
        now_ms=switch_now,
    )
    checks = {c["key"]: c for c in rd["checks"]}
    assert checks["carry_cycles"]["status"] == "PASS"
    assert checks["tsmom_cycles"]["status"] == "IN_PROGRESS"
    assert checks["tsmom_cycles"]["target"] == "≥ 7 次"
    assert rd["ready_for_live"] is False

    # Record 7 new 48h TSMOM updates after the switch -> must now PASS
    for k in range(7):
        t_new = switch_now + (k + 1) * 48 * hour_ms
        ledger.record_rebalance(
            bar_time_ms=t_new,
            carry_updated=True,
            tsmom_updated=True,
            equity=5000.0,
            drawdown_pct=0.0,
            risk_scale=1.0,
            orders_planned=0,
            orders_filled=0,
            orders_failed=0,
            summary={},
            ts_ms=t_new + 15_000,
        )
    stats2 = ledger.readiness_stats()
    assert stats2["tsmom_updates"] == 7

    # Future cadence change (48h -> 24h) must also auto-reset to 0 with target >= 14
    later_ms = switch_now + 10 * 48 * hour_ms
    ledger.sync_cadence_gates(carry_rebal_hours=48, tsmom_rebal_hours=24, now_ms=later_ms)
    stats3 = ledger.readiness_stats()
    assert stats3["tsmom_updates"] == 0
    rd3 = evaluate_readiness(
        environment="SANDBOX",
        stats=stats3,
        open_positions=10,
        native_stops_count=10,
        current_drawdown_pct=1.0,
        max_drawdown_pct=5.0,
        now_ms=later_ms,
    )
    assert {c["key"]: c for c in rd3["checks"]}["tsmom_cycles"]["target"] == "≥ 14 次"
    ledger.close()
