"""Download 2.5-year Binance USDT-M Mainnet 1h klines & 8h funding rates for the V3 universe.

Saves cleanly to data_cache/mainnet_klines_1h.parquet and data_cache/mainnet_funding_8h.parquet
(gitignored) with automatic X-MBX-USED-WEIGHT-1M rate-limit pacing.
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
from pathlib import Path
import sys
import time

import aiohttp
import pandas as pd

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from trade_v3.config import DEFAULT_UNIVERSE

BASE_URL = "https://fapi.binance.com"
HOUR_MS = 3_600_000


class RateAwareFetcher:
    def __init__(self, max_weight_per_min: int = 1800) -> None:
        self.max_weight = max_weight_per_min
        self.used_weight = 0
        self.lock = asyncio.Lock()
        self.sem = asyncio.Semaphore(8)

    async def get_json(self, session: aiohttp.ClientSession, path: str, params: dict) -> list:
        url = f"{BASE_URL}{path}"
        for attempt in range(5):
            async with self.lock:
                if self.used_weight >= self.max_weight:
                    # Wait until next minute boundary + small buffer
                    sleep_s = max(2.0, 61.0 - (time.time() % 60.0))
                    print(f"[rate-limit] used_weight={self.used_weight}, sleeping {sleep_s:.1f}s...", flush=True)
                    await asyncio.sleep(sleep_s)
                    self.used_weight = 0
            async with self.sem:
                try:
                    async with session.get(url, params=params) as resp:
                        w = resp.headers.get("X-MBX-USED-WEIGHT-1M")
                        if w and w.isdigit():
                            self.used_weight = int(w)
                        if resp.status == 429 or resp.status == 418:
                            retry_after = float(resp.headers.get("Retry-After", "15"))
                            print(f"[HTTP {resp.status}] backoff {retry_after}s...", flush=True)
                            await asyncio.sleep(retry_after)
                            continue
                        if resp.status >= 400:
                            txt = await resp.text()
                            raise RuntimeError(f"HTTP {resp.status} {path} {params}: {txt[:200]}")
                        return await resp.json(content_type=None)
                except Exception as exc:
                    if attempt == 4:
                        raise
                    await asyncio.sleep(1.5 * (attempt + 1))
        return []


async def fetch_symbol_klines(
    fetcher: RateAwareFetcher,
    session: aiohttp.ClientSession,
    symbol: str,
    start_ms: int,
    end_ms: int,
) -> pd.DataFrame:
    cur = start_ms
    rows: list[list] = []
    while cur < end_ms:
        batch = await fetcher.get_json(
            session,
            "/fapi/v1/klines",
            {"symbol": symbol, "interval": "1h", "startTime": cur, "endTime": end_ms, "limit": 1500},
        )
        if not batch:
            break
        rows.extend(batch)
        last_open = int(batch[-1][0])
        if last_open <= cur or len(batch) < 1500:
            break
        cur = last_open + HOUR_MS
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(
        rows,
        columns=[
            "open_time", "open", "high", "low", "close", "volume",
            "close_time", "quote_volume", "trades",
            "taker_buy_base", "taker_buy_quote", "ignore",
        ],
    )[["open_time", "open", "high", "low", "close", "volume", "quote_volume"]]
    df["open_time"] = df["open_time"].astype("int64")
    for c in ("open", "high", "low", "close", "volume", "quote_volume"):
        df[c] = df[c].astype("float64")
    df["symbol"] = symbol
    return df.drop_duplicates(subset=["open_time"], keep="last")


async def fetch_symbol_funding(
    fetcher: RateAwareFetcher,
    session: aiohttp.ClientSession,
    symbol: str,
    start_ms: int,
    end_ms: int,
) -> pd.DataFrame:
    cur = start_ms
    rows: list[dict] = []
    while cur < end_ms:
        batch = await fetcher.get_json(
            session,
            "/fapi/v1/fundingRate",
            {"symbol": symbol, "startTime": cur, "endTime": end_ms, "limit": 1000},
        )
        if not batch:
            break
        rows.extend(batch)
        last_t = int(batch[-1]["fundingTime"])
        if last_t <= cur or len(batch) < 1000:
            break
        cur = last_t + 1
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)[["symbol", "fundingTime", "fundingRate"]]
    df["fundingTime"] = df["fundingTime"].astype("int64")
    df["fundingRate"] = df["fundingRate"].astype("float64")
    return df.drop_duplicates(subset=["fundingTime"], keep="last")


async def main_async(start_date: str, out_dir: Path) -> None:
    start_dt = datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    start_ms = int(start_dt.timestamp() * 1000)
    end_ms = (int(time.time() * 1000) // HOUR_MS) * HOUR_MS - 1

    print(f"Downloading {len(DEFAULT_UNIVERSE)} symbols from {start_date} UTC to now...", flush=True)
    fetcher = RateAwareFetcher(max_weight_per_min=1900)
    timeout = aiohttp.ClientTimeout(total=20)
    connector = aiohttp.TCPConnector(limit=16)

    k_dfs: list[pd.DataFrame] = []
    f_dfs: list[pd.DataFrame] = []
    t0 = time.time()

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        # Process in batches of 7 symbols so progress prints cleanly
        syms = list(DEFAULT_UNIVERSE)
        for i in range(0, len(syms), 7):
            chunk = syms[i : i + 7]
            k_res = await asyncio.gather(*(fetch_symbol_klines(fetcher, session, s, start_ms, end_ms) for s in chunk))
            f_res = await asyncio.gather(*(fetch_symbol_funding(fetcher, session, s, start_ms, end_ms) for s in chunk))
            k_dfs.extend(df for df in k_res if not df.empty)
            f_dfs.extend(df for df in f_res if not df.empty)
            print(
                f"  Done {min(i + len(chunk), len(syms))}/{len(syms)} symbols "
                f"({time.time() - t0:.1f}s, weight={fetcher.used_weight})",
                flush=True,
            )

    out_dir.mkdir(parents=True, exist_ok=True)
    k_all = pd.concat(k_dfs, ignore_index=True).sort_values(["symbol", "open_time"]).reset_index(drop=True)
    f_all = pd.concat(f_dfs, ignore_index=True).sort_values(["symbol", "fundingTime"]).reset_index(drop=True)

    k_path = out_dir / "mainnet_klines_1h.parquet"
    f_path = out_dir / "mainnet_funding_8h.parquet"
    k_all.to_parquet(k_path, index=False)
    f_all.to_parquet(f_path, index=False)
    print(f"Saved {len(k_all):,} kline rows ({k_all['symbol'].nunique()} syms) -> {k_path}", flush=True)
    print(f"Saved {len(f_all):,} funding rows ({f_all['symbol'].nunique()} syms) -> {f_path}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", default="2024-07-01")
    parser.add_argument("--out-dir", type=Path, default=REPO_ROOT / "data_cache")
    args = parser.parse_args()
    asyncio.run(main_async(args.start, args.out_dir))
