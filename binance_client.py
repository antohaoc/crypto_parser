"""Async public Binance Spot & USDⓈ-M Futures API client (no API keys needed)."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Set

import aiohttp

logger = logging.getLogger(__name__)

SPOT_EXCHANGE_INFO_URLS = (
    "https://data-api.binance.vision/api/v3/exchangeInfo",
    "https://api.binance.com/api/v3/exchangeInfo",
)
FUTURES_BASE_URL = "https://fapi.binance.com"


@dataclass(frozen=True)
class FuturesSymbolInfo:
    symbol: str
    base_asset: str
    quote_asset: str
    status: str
    tick_size: float
    price_precision: int


@dataclass(frozen=True)
class Kline:
    open_time_ms: int
    open: float
    high: float
    low: float
    close: float
    volume: float
    close_time_ms: int


@dataclass(frozen=True)
class PremiumIndex:
    symbol: str
    mark_price: float
    index_price: float
    last_funding_rate: float
    next_funding_time_ms: int


class BinanceClient:
    """Public Binance market data client with cached exchangeInfo and retries."""

    def __init__(
        self,
        refresh_hours: float = 6.0,
        timeout_sec: float = 15.0,
        max_retries: int = 3,
    ) -> None:
        self.refresh_sec = refresh_hours * 3600.0
        self.timeout_sec = timeout_sec
        self.max_retries = max_retries
        self._session: Optional[aiohttp.ClientSession] = None

        self.spot_symbols: Set[str] = set()
        self.futures_symbols: Dict[str, FuturesSymbolInfo] = {}
        self._last_refresh_ts: float = 0.0

    async def __aenter__(self) -> "BinanceClient":
        await self.start()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    async def start(self) -> None:
        if self._session is None or self._session.closed:
            timeout = aiohttp.ClientTimeout(total=self.timeout_sec)
            self._session = aiohttp.ClientSession(timeout=timeout)

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def _get_json(self, url: str, params: Optional[Dict[str, Any]] = None) -> Any:
        await self.start()
        assert self._session is not None
        last_err: Optional[Exception] = None
        for attempt in range(1, self.max_retries + 1):
            try:
                async with self._session.get(url, params=params) as resp:
                    if resp.status == 200:
                        return await resp.json()
                    text = await resp.text()
                    if resp.status in (429, 418, 500, 502, 503, 504):
                        last_err = RuntimeError(f"HTTP {resp.status} from {url}: {text[:200]}")
                    else:
                        raise RuntimeError(f"HTTP {resp.status} from {url}: {text[:200]}")
            except (aiohttp.ClientError, asyncio.TimeoutError) as err:
                last_err = err
            if attempt < self.max_retries:
                backoff = min(8.0, 0.8 * (2 ** (attempt - 1)))
                logger.warning("Binance request retry %d/%d (%s): %s", attempt, self.max_retries, url, last_err)
                await asyncio.sleep(backoff)
        raise RuntimeError(f"Binance API request failed after {self.max_retries} attempts: {last_err}")

    async def refresh_exchange_info(self, force: bool = False) -> None:
        """Fetch and cache Binance Spot and USDⓈ-M Futures symbol metadata."""
        now = time.monotonic()
        if not force and self._last_refresh_ts and (now - self._last_refresh_ts) < self.refresh_sec:
            return

        spot_loaded = False
        for url in SPOT_EXCHANGE_INFO_URLS:
            try:
                data = await self._get_json(url)
                self.spot_symbols = {
                    s["symbol"].upper()
                    for s in data.get("symbols", [])
                    if s.get("quoteAsset") == "USDT" and s.get("status") == "TRADING"
                }
                spot_loaded = True
                break
            except Exception as exc:
                logger.warning("Failed to load Spot exchangeInfo from %s: %s", url, exc)

        fut_loaded = False
        try:
            fdata = await self._get_json(f"{FUTURES_BASE_URL}/fapi/v1/exchangeInfo")
            parsed: Dict[str, FuturesSymbolInfo] = {}
            for s in fdata.get("symbols", []):
                if s.get("quoteAsset") != "USDT" or s.get("contractType") != "PERPETUAL":
                    continue
                if s.get("status") != "TRADING":
                    continue
                tick_size = 0.0
                for flt in s.get("filters", []):
                    if flt.get("filterType") == "PRICE_FILTER":
                        tick_size = float(flt.get("tickSize", 0) or 0)
                        break
                sym = s["symbol"].upper()
                parsed[sym] = FuturesSymbolInfo(
                    symbol=sym,
                    base_asset=s.get("baseAsset", "").upper(),
                    quote_asset="USDT",
                    status=s.get("status", ""),
                    tick_size=tick_size,
                    price_precision=int(s.get("pricePrecision", 4)),
                )
            self.futures_symbols = parsed
            fut_loaded = True
        except Exception as exc:
            logger.warning("Failed to load Futures exchangeInfo: %s", exc)

        if spot_loaded or fut_loaded:
            self._last_refresh_ts = now
            logger.info(
                "Binance exchangeInfo cached: %d Spot USDT pairs, %d Futures USDT.P perpetuals",
                len(self.spot_symbols),
                len(self.futures_symbols),
            )

    def resolve_futures_pair(self, symbol: str) -> Optional[str]:
        """Resolve an alert symbol (e.g. 'PEPE' or 'BTC') to its Binance USDT.P pair."""
        sym = symbol.upper().removesuffix("USDT")
        if not self.futures_symbols:
            return f"{sym}USDT"
        for candidate in (f"{sym}USDT", f"1000{sym}USDT"):
            if candidate in self.futures_symbols:
                return candidate
        return None

    def has_binance_futures(self, symbol: str) -> bool:
        return self.resolve_futures_pair(symbol) is not None

    def has_binance_spot(self, symbol: str) -> bool:
        sym = symbol.upper().removesuffix("USDT")
        candidates = [f"{sym}USDT"]
        if sym.startswith("1000") and len(sym) > 4:
            candidates.append(f"{sym[4:]}USDT")
        return any(c in self.spot_symbols for c in candidates)

    def round_price(self, pair: str, price: float) -> float:
        info = self.futures_symbols.get(pair.upper())
        if not info:
            return round(price, 6)
        if info.tick_size and info.tick_size > 0:
            steps = round(price / info.tick_size)
            decimals = max(0, int(round(-math.log10(info.tick_size)))) if info.tick_size < 1 else 0
            return round(steps * info.tick_size, decimals)
        return round(price, info.price_precision)

    async def get_1m_klines(
        self,
        pair: str,
        start_time_ms: int,
        end_time_ms: Optional[int] = None,
        limit: int = 500,
    ) -> List[Kline]:
        """Fetch official Binance USDⓈ-M Futures 1m klines."""
        params: Dict[str, Any] = {
            "symbol": pair.upper(),
            "interval": "1m",
            "startTime": int(start_time_ms),
            "limit": min(1500, max(1, limit)),
        }
        if end_time_ms is not None:
            params["endTime"] = int(end_time_ms)
        raw = await self._get_json(f"{FUTURES_BASE_URL}/fapi/v1/klines", params=params)
        return [
            Kline(
                open_time_ms=int(row[0]),
                open=float(row[1]),
                high=float(row[2]),
                low=float(row[3]),
                close=float(row[4]),
                volume=float(row[5]),
                close_time_ms=int(row[6]),
            )
            for row in raw
        ]

    async def get_premium_index(self, pair: str) -> Optional[PremiumIndex]:
        """Fetch live mark price and current funding rate for a USDT.P pair."""
        try:
            data = await self._get_json(
                f"{FUTURES_BASE_URL}/fapi/v1/premiumIndex",
                params={"symbol": pair.upper()},
            )
            return PremiumIndex(
                symbol=data["symbol"].upper(),
                mark_price=float(data["markPrice"]),
                index_price=float(data["indexPrice"]),
                last_funding_rate=float(data["lastFundingRate"]),
                next_funding_time_ms=int(data["nextFundingTime"]),
            )
        except Exception as exc:
            logger.warning("Failed to fetch premiumIndex for %s: %s", pair, exc)
            return None
