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
