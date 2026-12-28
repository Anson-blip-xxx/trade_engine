# Trade Engine V3 — Lightweight Autonomous Quantitative Futures Engine

A clean-slate, low-latency, exchange-truth quantitative trading system for Binance USDT-M Perpetual Futures. Replaces the legacy 200-module V2 architecture with **10 focused Python modules**, sub-2% CPU usage, compact SQLite WAL storage (<10 MB/year), and a rigorously validated dual-sleeve alpha portfolio.

## Strategy Architecture (Empirically Validated Over 2.5 Years, 2024-07 to 2026-12)

Shared 1:1 between [strategy.py](src/trade_v3/strategy.py) and [final_validation.py](research/final_validation.py) (verified via `tests/test_strategy_parity.py`):

1. **Sleeve 1 — Multi-Horizon Cross-Sectional Funding Carry (Dollar-Neutral, 2.0x Gross, 48h Rebalance)**
   - Universe: 35 high-liquidity Binance USDT-M perpetuals (24h quote volume >= 20M USDT).
   - Score: `0.50 * z(-7d_funding) + 0.25 * z(-7d_funding / vol) + 0.25 * z(-14d_funding)`.
   - Selection: Rank-hysteresis (`enter_k = 5`, `exit_k = 12`) — goes **Long** the 5 most negative funding contracts and **Short** the 5 most positive funding contracts, holding until rank exits top/bottom 12 to crush turnover & fees.
   - Weighting: Inverse realized volatility (168h) within each leg (dollar-neutral).

2. **Sleeve 2 — Top-7 Majors Volatility-Targeted Trend Following (TSMOM, 0.9x Gross, 48h Rebalance)**
   - Assets: `BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `BNBUSDT`, `XRPUSDT`, `TRXUSDT`, `LTCUSDT`.
   - Signal: Multi-horizon EMA crossover (`48h, 120h, 240h, 480h, 720h`) normalized by realized volatility and bounded via `tanh`.
   - Low daily return correlation (`~0.13`) with Sleeve 1; provides strong directional alpha during bear/bull trends when funding dispersion compresses.

### Backtest Summary (Zero-Lookahead, 16 bps Roundtrip Taker+Slippage + Real 8h Funding)
- **Baseline (`V3_Balanced_2.2x_48h`)**: +322.5% total return (+82.5% CAGR), **Sharpe 2.10**, **Calmar 4.56**, MaxDD **-18.1%**, IS Sharpe **2.17** / OOS Sharpe **1.91** (21/29 positive months).
- **Production Profile (`2.9x max gross`: 2.0x Carry 48h + 0.9x Majors TSMOM 48h)**: ~98–105% CAGR, Sharpe ~1.89, Calmar ~4.21, ~24% MaxDD, positive across 2x (32 bps) and 3x (48 bps) friction stress tests.

## Risk & Safety Controls ([risk.py](src/trade_v3/risk.py))
- **Gross & Single-Symbol Caps**: Max 2.9x gross portfolio exposure, max 50% per symbol, 5x cross-margin on Binance.
- **Automated Drawdown Governor**:
  - DD >= 25% -> scales exposure to 70%
  - DD >= 45% -> scales exposure to 40%
  - DD >= 70% -> hard circuit breaker (flattens all positions, pauses engine, sends urgent Telegram alert)
- **Exchange-Native Catastrophic Stops**: Every open position automatically receives an exchange-native `STOP_MARKET` close order (`MARK_PRICE`, 18% away from entry) via `/fapi/v1/algoOrder` to prevent single-coin flash-crash liquidation.
- **Auto Chunking**: Automatically splits orders exceeding Binance `MARKET_LOT_SIZE.maxQty`.

## Operations

- **Service**: `sudo systemctl status trade-v3.service`
- **Logs**: `journalctl -u trade-v3.service -f`
- **Dashboard**: `http://127.0.0.1:18090` (equity curve, live exchange positions, sleeve weights, orders, Pause / Resume / Rebalance / Flatten controls)
- **Ledger DB**: `/var/lib/trade-engine-v3/ledger_sandbox.db` (SQLite WAL)
- **Tests**: `cd /home/ubuntu/trade_engine_v3 && .venv/bin/pytest -v`

## Switching from SANDBOX (Testnet) to LIVE (2,000 USDT)

V3 defaults safely to `SANDBOX` (`demo-fapi.binance.com`). When you are ready to go live after observing Testnet stability:
1. Verify your LIVE Binance Futures API key has Futures trading enabled (NO withdrawal permission) and is enrolled in `trade_v2.v2_tenant_accounts` (or supply via systemd encrypted credential).
2. Ensure Binance Futures account is in **One-Way Mode** (`positionSide=BOTH`) and funded with ~2,000 USDT.
3. Update `/etc/systemd/system/trade-v3.service`:
   - `Environment=V3_ENV=LIVE`
   - `Environment=V3_LIVE_ACK=CONFIRM_LIVE_TRADING`
   - `Environment=V3_ACCOUNT_ID=registered-5be8e04a-7a8f-56d4-9bca-b5a0a3515b8b`
4. `sudo systemctl daemon-reload && sudo systemctl restart trade-v3.service`
