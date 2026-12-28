"""Centralized, explicit configuration for Trade Engine V3.

Defaults to SANDBOX (Binance Futures Demo: demo-fapi.binance.com).
Switching to LIVE requires explicit V3_ENV=LIVE and V3_LIVE_ACK=CONFIRM_LIVE_TRADING.
"""

from __future__ import annotations

import os
from pathlib import Path
from pydantic import BaseModel, Field, field_validator


DEFAULT_UNIVERSE: tuple[str, ...] = (
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    "BNBUSDT",
    "XRPUSDT",
    "DOGEUSDT",
    "ADAUSDT",
    "AVAXUSDT",
    "LINKUSDT",
    "SUIUSDT",
    "LTCUSDT",
    "BCHUSDT",
    "DOTUSDT",
    "UNIUSDT",
    "AAVEUSDT",
    "NEARUSDT",
    "ATOMUSDT",
    "ARBUSDT",
    "OPUSDT",
    "FILUSDT",
    "ETCUSDT",
    "APTUSDT",
    "INJUSDT",
    "TRXUSDT",
    "TONUSDT",
    "1000PEPEUSDT",
    "1000SHIBUSDT",
    "1000BONKUSDT",
    "WIFUSDT",
    "ENAUSDT",
    "TIAUSDT",
    "SEIUSDT",
    "FETUSDT",
    "RENDERUSDT",
    "ONDOUSDT",
)

DEFAULT_MAJORS: tuple[str, ...] = (
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    "BNBUSDT",
    "XRPUSDT",
    "TRXUSDT",
    "LTCUSDT",
)


class StrategyConfig(BaseModel):
    """Validated V3 production alpha parameters (Multi-Horizon Carry + Majors TSMOM)."""

    # Sleeve 1: Cross-Sectional Multi-Horizon Funding Carry (Dollar-Neutral)
    carry_gross_leverage: float = 2.0
    carry_enter_k: int = 5
    carry_exit_k: int = 12
    carry_rebal_hours: int = 48
    carry_short_window_h: int = 168   # 7 days
    carry_long_window_h: int = 336    # 14 days

    # Sleeve 2: Top-7 Majors Volatility-Targeted Trend Following (TSMOM)
    tsmom_gross_leverage: float = 0.9
    tsmom_rebal_hours: int = 48
    tsmom_horizons: tuple[int, ...] = (48, 120, 240, 480, 720)
    tsmom_max_single_weight: float = 0.45

    # Common filters
    vol_window_h: int = 168
    min_24h_quote_volume: float = 20_000_000.0
    min_history_bars: int = 336


class RiskConfig(BaseModel):
    """Portfolio risk limits & automated drawdown governor."""

    max_total_gross_leverage: float = 2.9
    max_single_symbol_weight: float = 0.50
    exchange_leverage: int = 5  # Set 5x on exchange for margin efficiency (actual gross <= 2.9x)
    margin_type: str = "CROSSED"  # Cross margin supports long/short portfolio margin offsetting!

    rebalance_deadband_weight: float = 0.03  # Skip tiny rebalances < 3% of equity
    min_target_weight: float = 0.01          # Snap sub-1% (or sub-minNotional) targets to 0 to prevent micro-flips/dust
    min_order_notional_usdt: float = 10.0

    # Catastrophic exchange-native STOP_MARKET safety net on every open position
    catastrophic_stop_pct: float = 0.18  # 18% emergency stop prevents single-coin wipeout/liquidation
    enable_native_stops: bool = True

    # Drawdown governor (user max acceptable DD = 80%; hard halt at 70% for safety margin)
    dd_tier1_pct: float = 0.25   # >=25% DD -> scale risk to 0.70x
    dd_tier1_scale: float = 0.70
    dd_tier2_pct: float = 0.45   # >=45% DD -> scale risk to 0.40x
    dd_tier2_scale: float = 0.40
    dd_halt_pct: float = 0.70    # >=70% DD -> flatten all & pause engine


class EngineConfig(BaseModel):
    environment: str = "SANDBOX"  # SANDBOX | LIVE
    live_ack: str = ""
    dry_run: bool = False  # If True, compute orders & log without sending to Binance

    # Account identity (matches trade_v2.v2_tenant_accounts for encrypted vault reuse)
    account_id: str = "registered-4f739df3-4d35-5e60-87fb-7daa9f3e6387"
    pg_dsn: str = "postgresql:///trade_v2_testnet?host=/var/run/postgresql&port=55432"

    # Paths
    state_dir: Path = Path("/var/lib/trade-engine-v3")
    data_cache_dir: Path = Path(__file__).resolve().parents[2] / "data_cache"

    # Universe & Strategy & Risk
    universe: tuple[str, ...] = DEFAULT_UNIVERSE
    majors: tuple[str, ...] = DEFAULT_MAJORS
    strategy: StrategyConfig = Field(default_factory=StrategyConfig)
    risk: RiskConfig = Field(default_factory=RiskConfig)

    # Runtime loops & Dashboard
    health_poll_seconds: int = 60
    dashboard_host: str = "127.0.0.1"
    dashboard_port: int = 18090
    enable_telegram: bool = True

    @field_validator("environment")
    @classmethod
    def check_env(cls, v: str) -> str:
        v = v.upper().strip()
        if v not in {"SANDBOX", "LIVE"}:
            raise ValueError("environment must be SANDBOX or LIVE")
        return v

    @property
    def rest_base_url(self) -> str:
        if self.environment == "LIVE":
            if self.live_ack != "CONFIRM_LIVE_TRADING":
                raise RuntimeError("LIVE mode requires V3_LIVE_ACK=CONFIRM_LIVE_TRADING")
            return "https://fapi.binance.com"
        return "https://demo-fapi.binance.com"

    @property
    def public_market_base_url(self) -> str:
        # Match active venue (demo-fapi for SANDBOX, fapi for LIVE) so klines,
        # funding, and execution share identical rate limits and prices.
        return self.rest_base_url

    @property
    def db_path(self) -> Path:
        return self.state_dir / f"ledger_{self.environment.lower()}.db"

    @classmethod
    def from_env(cls) -> "EngineConfig":
        env = os.environ.get("V3_ENV", "SANDBOX").upper()
        strat_kwargs: dict[str, float] = {}
        if os.environ.get("V3_CARRY_GROSS"):
            strat_kwargs["carry_gross_leverage"] = float(os.environ["V3_CARRY_GROSS"])
        if os.environ.get("V3_TSMOM_GROSS"):
            strat_kwargs["tsmom_gross_leverage"] = float(os.environ["V3_TSMOM_GROSS"])
        if os.environ.get("V3_TSMOM_REBAL_HOURS"):
            strat_kwargs["tsmom_rebal_hours"] = int(os.environ["V3_TSMOM_REBAL_HOURS"])
        risk_kwargs: dict[str, float] = {}
        if os.environ.get("V3_MAX_GROSS"):
            risk_kwargs["max_total_gross_leverage"] = float(os.environ["V3_MAX_GROSS"])
        if os.environ.get("V3_MIN_TARGET_WEIGHT"):
            risk_kwargs["min_target_weight"] = float(os.environ["V3_MIN_TARGET_WEIGHT"])
        return cls(
            environment=env,
            live_ack=os.environ.get("V3_LIVE_ACK", ""),
            dry_run=os.environ.get("V3_DRY_RUN", "false").lower() == "true",
            account_id=os.environ.get(
                "V3_ACCOUNT_ID",
                "registered-4f739df3-4d35-5e60-87fb-7daa9f3e6387",
            ),
            pg_dsn=os.environ.get(
                "V3_PG_DSN",
                "postgresql:///trade_v2_testnet?host=/var/run/postgresql&port=55432",
            ),
            state_dir=Path(os.environ.get("V3_STATE_DIR", "/var/lib/trade-engine-v3")),
            data_cache_dir=Path(
                os.environ.get(
                    "V3_DATA_CACHE_DIR",
                    str(Path(__file__).resolve().parents[2] / "data_cache"),
                )
            ),
            strategy=StrategyConfig(**strat_kwargs),
            risk=RiskConfig(**risk_kwargs),
            dashboard_host=os.environ.get("V3_DASHBOARD_HOST", "127.0.0.1"),
            dashboard_port=int(os.environ.get("V3_DASHBOARD_PORT", "18090")),
            enable_telegram=os.environ.get("V3_ENABLE_TELEGRAM", "true").lower() == "true",
        )
