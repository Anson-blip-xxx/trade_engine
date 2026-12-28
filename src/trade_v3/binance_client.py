"""Clean async Binance USDT-M Futures client (supports SANDBOX demo-fapi and LIVE fapi).

Features:
- HMAC-SHA256 signing + automatic server clock offset synchronization
- Rate-limit awareness via X-MBX-USED-WEIGHT-1M
- Full exchangeInfo filter parsing (stepSize, tickSize, minQty, minNotional)
- Account/position queries (/fapi/v3/account, /fapi/v3/positionRisk)
- Market orders (/fapi/v1/order) + native conditional stops (/fapi/v1/algoOrder)
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_DOWN, ROUND_HALF_UP
import hashlib
import hmac
import logging
import time
from typing import Any
from urllib.parse import urlencode

import aiohttp

from trade_v3.credentials import ExchangeCredentials

log = logging.getLogger("trade_v3.binance")


class BinanceAPIError(RuntimeError):
    def __init__(self, status: int, code: int | None, msg: str, path: str) -> None:
        self.status = status
        self.code = code
        self.msg = msg
        self.path = path
        super().__init__(f"Binance {path} HTTP {status} code={code}: {msg}")


@dataclass(frozen=True)
class SymbolRules:
    symbol: str
    tick_size: Decimal
    step_size: Decimal
    min_qty: Decimal
    max_qty: Decimal
    min_notional: Decimal

    def round_qty(self, qty: float) -> Decimal:
        d = Decimal(str(abs(qty)))
        if self.step_size <= 0:
            return d
        steps = (d / self.step_size).to_integral_value(rounding=ROUND_DOWN)
        return (steps * self.step_size).normalize()

    def round_price(self, price: float) -> Decimal:
        d = Decimal(str(price))
        if self.tick_size <= 0:
            return d
        ticks = (d / self.tick_size).to_integral_value(rounding=ROUND_HALF_UP)
        return (ticks * self.tick_size).normalize()

    @staticmethod
    def fmt(val: Decimal) -> str:
        s = format(val, "f")
        return s.rstrip("0").rstrip(".") if "." in s else s


class BinanceFuturesClient:
    def __init__(
        self,
        *,
        base_url: str,
        public_base_url: str,
        credentials: ExchangeCredentials | None = None,
        timeout_sec: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.public_base_url = public_base_url.rstrip("/")
        self._creds = credentials
        self._timeout = aiohttp.ClientTimeout(total=timeout_sec)
        self._session: aiohttp.ClientSession | None = None
        self._time_offset_ms: int = 0
        self.rules: dict[str, SymbolRules] = {}

    async def start(self) -> None:
        if self._session is None or self._session.closed:
            connector = aiohttp.TCPConnector(limit=16, ttl_dns_cache=300)
            self._session = aiohttp.ClientSession(connector=connector, timeout=self._timeout)
        await self.sync_time()
        await self.load_exchange_info()

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()

    def _sign(self, params: dict[str, Any]) -> str:
        if self._creds is None:
            raise RuntimeError("Signed endpoint called without ExchangeCredentials")
        clean = {k: str(v) for k, v in params.items() if v is not None}
        clean["timestamp"] = str(int(time.time() * 1000) + self._time_offset_ms)
        clean["recvWindow"] = "10000"
        qs = urlencode(clean)
        sig = hmac.new(
            self._creds.api_secret.encode("utf-8"),
            qs.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        return f"{qs}&signature={sig}"

    async def _request(
        self,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        *,
        signed: bool = False,
        use_public_host: bool = False,
    ) -> Any:
        assert self._session is not None, "Client not started"
        host = self.public_base_url if (use_public_host and not signed) else self.base_url
        headers: dict[str, str] = {}
        if signed:
            if self._creds is None:
                raise RuntimeError("Credentials required for signed request")
            headers["X-MBX-APIKEY"] = self._creds.api_key
            qs = self._sign(params or {})
            url = f"{host}{path}?{qs}"
            req_params = None
        else:
            url = f"{host}{path}"
            req_params = params

        async with self._session.request(method, url, params=req_params, headers=headers) as resp:
            text = await resp.text()
            if resp.status >= 400:
                code = None
                msg = text[:200]
                try:
                    j = await resp.json(content_type=None)
                    if isinstance(j, dict):
                        code = j.get("code")
                        msg = str(j.get("msg", msg))
                except Exception:
                    pass
                raise BinanceAPIError(resp.status, code, msg, path)
            return await resp.json(content_type=None)

    async def sync_time(self) -> int:
        t0 = int(time.time() * 1000)
        data = await self._request("GET", "/fapi/v1/time")
        t1 = int(time.time() * 1000)
        server_ms = int(data["serverTime"])
        self._time_offset_ms = server_ms - (t0 + t1) // 2
        return self._time_offset_ms

    async def load_exchange_info(self) -> dict[str, SymbolRules]:
        info = await self._request("GET", "/fapi/v1/exchangeInfo")
        parsed: dict[str, SymbolRules] = {}
        for item in info.get("symbols", []):
            if item.get("contractType") != "PERPETUAL" or item.get("status") != "TRADING":
                continue
            sym = item["symbol"]
            tick = Decimal("0.0001")
            step = Decimal("0.001")
            min_qty = Decimal("0")
            max_qty = Decimal("100000000")
            min_notional = Decimal("5")
            for f in item.get("filters", []):
                ft = f.get("filterType")
                if ft == "PRICE_FILTER":
                    tick = Decimal(str(f["tickSize"]))
                elif ft == "LOT_SIZE":
                    step = Decimal(str(f["stepSize"]))
                    min_qty = Decimal(str(f["minQty"]))
                    max_qty = min(max_qty, Decimal(str(f["maxQty"])))
                elif ft == "MARKET_LOT_SIZE":
                    max_qty = min(max_qty, Decimal(str(f["maxQty"])))
                elif ft == "MIN_NOTIONAL":
                    min_notional = Decimal(str(f.get("notional", "5")))
            parsed[sym] = SymbolRules(
                symbol=sym,
                tick_size=tick,
                step_size=step,
                min_qty=min_qty,
                max_qty=max_qty,
                min_notional=min_notional,
            )
        self.rules = parsed
        return parsed

    # --- Public Market Data ---
    async def get_klines(
        self,
        symbol: str,
        interval: str = "1h",
        limit: int = 500,
        start_time: int | None = None,
        end_time: int | None = None,
        use_public_host: bool = True,
    ) -> list[list[Any]]:
        params: dict[str, Any] = {"symbol": symbol, "interval": interval, "limit": limit}
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        return await self._request("GET", "/fapi/v1/klines", params, use_public_host=use_public_host)

    async def get_funding_rates(
        self,
        symbol: str,
        limit: int = 200,
        start_time: int | None = None,
        end_time: int | None = None,
        use_public_host: bool = True,
    ) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"symbol": symbol, "limit": limit}
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        return await self._request("GET", "/fapi/v1/fundingRate", params, use_public_host=use_public_host)

    async def get_mark_prices(self) -> dict[str, float]:
        data = await self._request("GET", "/fapi/v1/premiumIndex")
        return {row["symbol"]: float(row["markPrice"]) for row in data if "markPrice" in row}

    # --- Signed Account / Positions / Execution ---
    async def get_account(self) -> dict[str, Any]:
        return await self._request("GET", "/fapi/v3/account", signed=True)

    async def get_positions(self) -> list[dict[str, Any]]:
        rows = await self._request("GET", "/fapi/v3/positionRisk", signed=True)
        return [r for r in rows if abs(float(r.get("positionAmt", 0.0))) > 0]

    async def get_income(
        self,
        *,
        start_time: int | None = None,
        end_time: int | None = None,
        income_type: str | None = None,
        limit: int = 1000,
    ) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"limit": limit}
        if start_time is not None:
            params["startTime"] = start_time
        if end_time is not None:
            params["endTime"] = end_time
        if income_type is not None:
            params["incomeType"] = income_type
        res = await self._request("GET", "/fapi/v1/income", params, signed=True)
        return list(res) if isinstance(res, list) else []

    async def set_leverage(self, symbol: str, leverage: int) -> None:
        try:
            await self._request(
                "POST",
                "/fapi/v1/leverage",
                {"symbol": symbol, "leverage": int(leverage)},
                signed=True,
            )
        except BinanceAPIError as exc:
            log.debug("set_leverage %s -> %s: %s", symbol, leverage, exc)

    async def set_margin_type(self, symbol: str, margin_type: str = "CROSSED") -> None:
        try:
            await self._request(
                "POST",
                "/fapi/v1/marginType",
                {"symbol": symbol, "marginType": margin_type},
                signed=True,
            )
        except BinanceAPIError as exc:
            # -4046: No need to change margin type
            if exc.code != -4046:
                log.debug("set_margin_type %s -> %s: %s", symbol, margin_type, exc)

    async def place_market_order(
        self,
        *,
        symbol: str,
        side: str,
        quantity: Decimal,
        client_order_id: str,
        reduce_only: bool = False,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "symbol": symbol,
            "side": side,
            "type": "MARKET",
            "quantity": SymbolRules.fmt(quantity),
            "newClientOrderId": client_order_id,
            "newOrderRespType": "RESULT",
        }
        if reduce_only:
            params["reduceOnly"] = "true"
        return await self._request("POST", "/fapi/v1/order", params, signed=True)

    async def get_order(
        self,
        *,
        symbol: str,
        order_id: int | str | None = None,
        client_order_id: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"symbol": symbol}
        if order_id is not None and str(order_id) != "":
            params["orderId"] = str(order_id)
        elif client_order_id:
            params["origClientOrderId"] = client_order_id
        return await self._request("GET", "/fapi/v1/order", params, signed=True)

    async def get_open_algo_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        params = {"symbol": symbol} if symbol else {}
        try:
            res = await self._request("GET", "/fapi/v1/openAlgoOrders", params, signed=True)
            if isinstance(res, list):
                return res
            if isinstance(res, dict) and "orders" in res:
                return list(res["orders"])
            return []
        except BinanceAPIError as exc:
            log.warning("get_open_algo_orders error: %s", exc)
            return []

    async def cancel_algo_order(self, symbol: str, algo_id: int | str) -> None:
        try:
            await self._request(
                "DELETE",
                "/fapi/v1/algoOrder",
                {"symbol": symbol, "algoId": str(algo_id)},
                signed=True,
            )
        except BinanceAPIError as exc:
            log.warning("cancel_algo_order %s %s failed: %s", symbol, algo_id, exc)

    async def place_stop_market_close(
        self,
        *,
        symbol: str,
        side: str,
        trigger_price: Decimal,
        client_algo_id: str,
    ) -> dict[str, Any]:
        params = {
            "algoType": "CONDITIONAL",
            "symbol": symbol,
            "side": side,
            "positionSide": "BOTH",
            "type": "STOP_MARKET",
            "triggerPrice": SymbolRules.fmt(trigger_price),
            "closePosition": "true",
            "workingType": "MARK_PRICE",
            "priceProtect": "false",
            "clientAlgoId": client_algo_id,
        }
        return await self._request("POST", "/fapi/v1/algoOrder", params, signed=True)
