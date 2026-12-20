"""Lightweight rolling 1h OHLCV & 8h funding market-data manager.

Bootstraps from existing parquet cache (or fetches cleanly with rate pacing),
then incrementally tops up only the newest closed bars once per hour (~35 lightweight calls).
Uses <1% CPU and <50 MB RAM.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
import time

import pandas as pd

from trade_v3.binance_client import BinanceFuturesClient

log = logging.getLogger("trade_v3.market_data")

HOUR_MS = 3_600_000


class MarketDataStore:
    def __init__(
        self,
        *,
        client: BinanceFuturesClient,
        universe: tuple[str, ...],
        cache_dir: Path,
        keep_hours: int = 1200,  # ~50 days rolling window in memory (ample for 720h EMA + 336h funding)
    ) -> None:
        self.client = client
        self.universe = tuple(universe)
        self.cache_dir = cache_dir
        self.keep_hours = keep_hours
        self.klines_path = cache_dir / "live_klines_1h.parquet"
        self.funding_path = cache_dir / "live_funding_8h.parquet"
        self.klines: pd.DataFrame = pd.DataFrame()
        self.funding: pd.DataFrame = pd.DataFrame()

    def load_seed_cache(self) -> None:
        """Load rolling cache (or bootstrap from research parquet cache if live cache doesn't exist yet)."""
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        for live_p, seed_p, attr in (
            (self.klines_path, self.cache_dir / "klines_1h.parquet", "klines"),
            (self.funding_path, self.cache_dir / "funding_8h.parquet", "funding"),
        ):
            src = live_p if live_p.is_file() else (seed_p if seed_p.is_file() else None)
            if src is not None:
                df = pd.read_parquet(src)
                df = df[df["symbol"].isin(self.universe)].copy()
                t_col = "open_time" if attr == "klines" else "fundingTime"
                if not df.empty:
                    cutoff = int(df[t_col].max()) - self.keep_hours * HOUR_MS
                    df = df[df[t_col] >= cutoff].reset_index(drop=True)
                setattr(self, attr, df)
                log.info("Loaded %s seed rows from %s (%d symbols)", len(df), src.name, df["symbol"].nunique() if not df.empty else 0)

    def _save_cache(self) -> None:
        if not self.klines.empty:
            self.klines.to_parquet(self.klines_path, index=False)
        if not self.funding.empty:
            self.funding.to_parquet(self.funding_path, index=False)

    async def sync_latest(self) -> int:
        """Incrementally fetch latest closed 1h klines and 8h funding rates for all universe symbols.

        Returns the latest closed 1h bar open_time (ms).
        """
        now_ms = int(time.time() * 1000) + self.client._time_offset_ms
        # Latest CLOSED 1h bar open_time is floor(now_ms, 1h) - 1h
        latest_closed_open_ms = (now_ms // HOUR_MS - 1) * HOUR_MS
        latest_closed_end_ms = latest_closed_open_ms + HOUR_MS - 1
        default_start_ms = latest_closed_open_ms - self.keep_hours * HOUR_MS

        # Determine per-symbol high water marks
        last_k: dict[str, int] = {}
        if not self.klines.empty:
            last_k = self.klines.groupby("symbol")["open_time"].max().to_dict()
        last_f: dict[str, int] = {}
        if not self.funding.empty:
            last_f = self.funding.groupby("symbol")["fundingTime"].max().to_dict()

        new_k_dfs: list[pd.DataFrame] = []
        new_f_dfs: list[pd.DataFrame] = []

        # Paced cleanly (concurrency=4, tiny sleep) so we never approach Binance rate limits
        sem = asyncio.Semaphore(4)

        async def fetch_one(sym: str) -> None:
            k_start = last_k.get(sym, default_start_ms)
            # Only fetch if behind latest_closed_open_ms
            if k_start < latest_closed_open_ms:
                cur = k_start + HOUR_MS if sym in last_k else default_start_ms
                rows = []
                while cur <= latest_closed_open_ms:
                    async with sem:
                        batch = await self.client.get_klines(
                            sym,
                            interval="1h",
                            limit=1000,
                            start_time=cur,
                            end_time=latest_closed_end_ms,
                            use_public_host=True,
                        )
                    await asyncio.sleep(0.08)
                    if not batch:
                        break
                    rows.extend(batch)
                    last_open = int(batch[-1][0])
                    if last_open <= cur or len(batch) < 1000:
                        break
                    cur = last_open + HOUR_MS
                if rows:
                    df = pd.DataFrame(
                        rows,
                        columns=[
                            "open_time", "open", "high", "low", "close", "volume",
                            "close_time", "quote_volume", "trades",
                            "taker_buy_base", "taker_buy_quote", "ignore",
                        ],
                    ).drop(columns=["ignore"])
                    for c in ("open", "high", "low", "close", "volume", "quote_volume", "taker_buy_base", "taker_buy_quote"):
                        df[c] = df[c].astype("float64")
                    df["open_time"] = df["open_time"].astype("int64")
                    df["close_time"] = df["close_time"].astype("int64")
                    df["trades"] = df["trades"].astype("int64")
                    df["symbol"] = sym
                    # Strictly exclude unclosed bar
                    df = df[df["open_time"] <= latest_closed_open_ms]
                    if not df.empty:
                        new_k_dfs.append(df)

            f_start = last_f.get(sym, default_start_ms)
            if f_start < latest_closed_end_ms - 4 * HOUR_MS:
                cur_f = f_start + 1 if sym in last_f else default_start_ms
                f_rows = []
                while cur_f < latest_closed_end_ms:
                    async with sem:
                        f_batch = await self.client.get_funding_rates(
                            sym,
                            limit=1000,
                            start_time=cur_f,
                            end_time=latest_closed_end_ms,
                            use_public_host=True,
                        )
                    await asyncio.sleep(0.08)
                    if not f_batch:
                        break
                    f_rows.extend(f_batch)
                    last_ft = int(f_batch[-1]["fundingTime"])
                    if last_ft <= cur_f or len(f_batch) < 1000:
                        break
                    cur_f = last_ft + 1
                if f_rows:
                    fdf = pd.DataFrame(f_rows)[["symbol", "fundingTime", "fundingRate"]]
                    fdf["fundingTime"] = fdf["fundingTime"].astype("int64")
                    fdf["fundingRate"] = fdf["fundingRate"].astype("float64")
                    new_f_dfs.append(fdf)

        results = await asyncio.gather(*(fetch_one(s) for s in self.universe), return_exceptions=True)
        errs = [r for r in results if isinstance(r, Exception)]
        if errs:
            log.warning("Market sync had %d symbol errors (first: %s)", len(errs), errs[0])

        cutoff = latest_closed_open_ms - self.keep_hours * HOUR_MS
        if new_k_dfs:
            combined_k = pd.concat([self.klines] + new_k_dfs, ignore_index=True) if not self.klines.empty else pd.concat(new_k_dfs, ignore_index=True)
            self.klines = (
                combined_k[combined_k["open_time"] >= cutoff]
                .drop_duplicates(subset=["symbol", "open_time"], keep="last")
                .sort_values(["symbol", "open_time"])
                .reset_index(drop=True)
            )
        if new_f_dfs:
            combined_f = pd.concat([self.funding] + new_f_dfs, ignore_index=True) if not self.funding.empty else pd.concat(new_f_dfs, ignore_index=True)
            self.funding = (
                combined_f[combined_f["fundingTime"] >= cutoff]
                .drop_duplicates(subset=["symbol", "fundingTime"], keep="last")
                .sort_values(["symbol", "fundingTime"])
                .reset_index(drop=True)
            )

        self._save_cache()
        log.info(
            "Market data synced to bar %d: klines=%d rows (%d syms), funding=%d rows",
            latest_closed_open_ms,
            len(self.klines),
            self.klines["symbol"].nunique() if not self.klines.empty else 0,
            len(self.funding),
        )
        return latest_closed_open_ms

    def to_matrices(self) -> dict[str, pd.DataFrame]:
        """Build aligned (time x symbol) DataFrames for the pure strategy engine."""
        if self.klines.empty:
            raise RuntimeError("No kline data loaded")
        close_df = self.klines.pivot(index="open_time", columns="symbol", values="close").sort_index()
        qvol_df = self.klines.pivot(index="open_time", columns="symbol", values="quote_volume").sort_index()

        if self.funding.empty:
            fund_df = pd.DataFrame(0.0, index=close_df.index, columns=close_df.columns)
        else:
            f = self.funding.copy()
            f["bar_time"] = (f["fundingTime"] // HOUR_MS) * HOUR_MS
            fund_df = (
                f.groupby(["bar_time", "symbol"])["fundingRate"]
                .sum()
                .unstack("symbol")
                .reindex(index=close_df.index, columns=close_df.columns)
                .fillna(0.0)
            )

        return {"close": close_df, "qvol": qvol_df, "funding": fund_df}
