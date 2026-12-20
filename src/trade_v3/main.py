"""Single-process asyncio orchestrator for Trade Engine V3.

Runs:
1. Hourly closed-bar strategy sync & rebalance loop (Carry 48h / TSMOM 12h)
2. 60-second health, equity snapshot, drawdown governor, and native stop audit loop
3. Lightweight FastAPI monitoring & control dashboard
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
import time

import uvicorn

from trade_v3.binance_client import BinanceFuturesClient
from trade_v3.config import EngineConfig
from trade_v3.credentials import load_exchange_credentials, load_telegram_credentials
from trade_v3.dashboard import create_app
from trade_v3.execution import PortfolioExecutor
from trade_v3.ledger import Ledger
from trade_v3.market_data import HOUR_MS, MarketDataStore
from trade_v3.notifier import TelegramNotifier

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("trade_v3.main")


async def run_engine(cfg: EngineConfig) -> None:
    log.info(
        "Starting Trade Engine V3 (env=%s dry_run=%s account=%s universe=%d)",
        cfg.environment, cfg.dry_run, cfg.account_id, len(cfg.universe),
    )

    creds = load_exchange_credentials(
        environment=cfg.environment,
        account_id=cfg.account_id,
        pg_dsn=cfg.pg_dsn,
    )
    tg_creds = load_telegram_credentials() if cfg.enable_telegram else None
    notifier = TelegramNotifier(tg_creds, enabled=cfg.enable_telegram)
    ledger = Ledger(cfg.db_path)

    client = BinanceFuturesClient(
        base_url=cfg.rest_base_url,
        public_base_url=cfg.public_market_base_url,
        credentials=creds,
    )
    await client.start()

    market = MarketDataStore(
        client=client,
        universe=cfg.universe,
        cache_dir=cfg.data_cache_dir,
    )
    market.load_seed_cache()

    executor = PortfolioExecutor(
        config=cfg,
        client=client,
        market_data=market,
        ledger=ledger,
        notifier=notifier,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    # Initial health check + startup rebalance (if never rebalanced or due)
    try:
        snap = await executor.run_health_check()
        await notifier.send(
            f"🚀 <b>Trade Engine V3 Started</b>\n"
            f"Env: <code>{cfg.environment}</code> | Equity: <b>{snap.margin_balance:.2f} USDT</b>\n"
            f"Open Positions: {len(snap.positions)} | Strategy: Carry(48h)+MajorsTSMOM(12h)"
        )
        await executor.run_rebalance_cycle(force_rebalance=False)
    except Exception as exc:
        log.exception("Startup cycle error: %s", exc)

    # FastAPI dashboard server
    app = create_app(executor)
    uv_cfg = uvicorn.Config(
        app,
        host=cfg.dashboard_host,
        port=cfg.dashboard_port,
        log_level="warning",
    )
    server = uvicorn.Server(uv_cfg)
    server_task = asyncio.create_task(server.serve())

    async def health_loop() -> None:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=cfg.health_poll_seconds)
                break
            except asyncio.TimeoutError:
                pass
            try:
                await executor.run_health_check()
            except Exception as exc:
                log.exception("Health loop error: %s", exc)

    async def hourly_bar_loop() -> None:
        last_bar_handled = int(time.time() * 1000) // HOUR_MS * HOUR_MS - HOUR_MS
        while not stop_event.is_set():
            now_ms = int(time.time() * 1000) + client._time_offset_ms
            # Wake up 15 seconds after the next 1h bar closes
            next_close_ms = (now_ms // HOUR_MS + 1) * HOUR_MS + 15_000
            sleep_sec = max(5.0, (next_close_ms - now_ms) / 1000.0)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=sleep_sec)
                break
            except asyncio.TimeoutError:
                pass
            cur_closed_bar = ((int(time.time() * 1000) + client._time_offset_ms) // HOUR_MS - 1) * HOUR_MS
            if cur_closed_bar <= last_bar_handled:
                continue
            try:
                await client.sync_time()
                await executor.run_rebalance_cycle(force_rebalance=False)
                last_bar_handled = cur_closed_bar
            except Exception as exc:
                log.exception("Hourly rebalance loop error: %s", exc)

    h_task = asyncio.create_task(health_loop())
    b_task = asyncio.create_task(hourly_bar_loop())

    await stop_event.wait()
    log.info("Shutting down Trade Engine V3 gracefully...")
    server.should_exit = True
    for t in (h_task, b_task):
        t.cancel()
    await asyncio.gather(h_task, b_task, server_task, return_exceptions=True)
    await client.close()
    ledger.close()
    log.info("Shutdown complete.")


def main() -> None:
    cfg = EngineConfig.from_env()
    asyncio.run(run_engine(cfg))


if __name__ == "__main__":
    main()
