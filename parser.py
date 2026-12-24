"""Parser and 10-minute deduplicator for Data | CryptoAttack #CEXTrack alerts."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Dict, Optional, Tuple

_MD_LINK_RE = re.compile(r"\[([^\]]+)\]\([^)]+\)")

LINE1_RE = re.compile(
    r"#([A-Za-z0-9_]+)\s+(buying|selling|activity)\s+[^\d]*([\d,\.]+)([KMB])?\s+(?:USDT|USDC|USD)\s+in\s+(\d+)\s*(min|sec|h)\s*(?:\(([\d,\.]+)%\))?\s*on\s+(.+)",
    re.IGNORECASE,
)
PRICE_RE = re.compile(r"P:\s*([\d,\.]+)\s*.*?\(([+-]?[\d,\.]+)%\)")
VOL24_RE = re.compile(r"Vol 24h:\s*([\d,\.]+)([KMB])?\s*(?:USDT|USDC|USD)", re.IGNORECASE)
LAST_RE = re.compile(r"Last\s+([\d,\.]+)\s*(min|h|d|m|s)\s*ago", re.IGNORECASE)


def flatten_telegram_text(text: Any) -> str:
    """Flatten Telegram Desktop JSON export text field (str or list of text entities)."""
    if isinstance(text, str):
        return text
    if isinstance(text, list):
        parts = []
        for item in text:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict):
                parts.append(str(item.get("text", "")))
        return "".join(parts)
    return ""


def _parse_num(raw: str, unit: Optional[str] = None) -> float:
    val = float(raw.replace(",", "."))
    if unit:
        u = unit.upper()
        if u == "K":
            val *= 1e3
        elif u == "M":
            val *= 1e6
        elif u == "B":
            val *= 1e9
    return val


def _clean_exchange(raw: str) -> str:
    cleaned = _MD_LINK_RE.sub(r"\1", raw).strip()
    return cleaned.rstrip(".,;:")


@dataclass
class CexTrackSignal:
    symbol: str
    pair: str
    side: str  # "buying" | "selling" | "activity"
    vol_usd: float
    window_min: float
    vol_pct: Optional[float]
    exchange: str
    price: Optional[float]
    price_change_pct: Optional[float]
    vol_24h_usd: Optional[float]
    last_ago_hours: Optional[float]
    timestamp_utc: datetime
    raw_text: str
    message_id: Optional[int] = None
    is_spot_and_perp: bool = False

    @property
    def vol_ratio_pct(self) -> Optional[float]:
        """Alert volume as % of 24h volume (computed from exact USD figures)."""
        if self.vol_24h_usd and self.vol_24h_usd > 0:
            return round(100.0 * self.vol_usd / self.vol_24h_usd, 2)
        return self.vol_pct


def parse_cextrack_message(
    text: str,
    timestamp_utc: Optional[datetime] = None,
    message_id: Optional[int] = None,
) -> Optional[CexTrackSignal]:
    """Parse a #CEXTrack message into CexTrackSignal, or return None if not a match."""
    if not text or "#CEXTrack" not in text:
        return None

    lines = [line.strip() for line in text.strip().splitlines() if line.strip()]
    if not lines:
        return None

    m1 = LINE1_RE.search(lines[0])
    if not m1:
        return None

    symbol = m1.group(1).upper()
    side = m1.group(2).lower()
    vol_usd = _parse_num(m1.group(3), m1.group(4))
    window_val = int(m1.group(5))
    window_unit = m1.group(6).lower()
    if window_unit == "min":
        window_min = float(window_val)
    elif window_unit == "sec":
        window_min = window_val / 60.0
    else:
        window_min = window_val * 60.0

    vol_pct = float(m1.group(7).replace(",", ".")) if m1.group(7) else None
    exchange = _clean_exchange(m1.group(8))

    mp = PRICE_RE.search(text)
    price = float(mp.group(1).replace(",", ".")) if mp else None
    price_change_pct = float(mp.group(2).replace(",", ".")) if mp else None

    mv = VOL24_RE.search(text)
    vol_24h_usd = _parse_num(mv.group(1), mv.group(2)) if mv else None

    ml = LAST_RE.search(text)
    last_ago_hours: Optional[float] = None
    if ml:
        lv = float(ml.group(1).replace(",", "."))
        lu = ml.group(2).lower()
        if lu in ("min", "m"):
            last_ago_hours = lv / 60.0
        elif lu == "h":
            last_ago_hours = lv
        elif lu == "d":
            last_ago_hours = lv * 24.0
        elif lu == "s":
            last_ago_hours = lv / 3600.0

    ts = timestamp_utc or datetime.now(timezone.utc)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    else:
        ts = ts.astimezone(timezone.utc)

    return CexTrackSignal(
        symbol=symbol,
        pair=f"{symbol}USDT",
        side=side,
        vol_usd=vol_usd,
        window_min=window_min,
        vol_pct=vol_pct,
        exchange=exchange,
        price=price,
        price_change_pct=price_change_pct,
        vol_24h_usd=vol_24h_usd,
        last_ago_hours=last_ago_hours,
        timestamp_utc=ts,
        raw_text=text,
        message_id=message_id,
    )


class SignalDeduplicator:
    """10-minute deduplicator per (symbol, side) + Spot+Perp combo detector."""

    def __init__(self, window_sec: int = 600) -> None:
        self.window_sec = window_sec
        self._last_futures: Dict[Tuple[str, str], float] = {}
        self._last_spot: Dict[Tuple[str, str], float] = {}

    def _prune(self, now_ts: float) -> None:
        cutoff = now_ts - self.window_sec
        self._last_futures = {k: v for k, v in self._last_futures.items() if v >= cutoff}
        self._last_spot = {k: v for k, v in self._last_spot.items() if v >= cutoff}

    def check_and_record(self, signal: CexTrackSignal) -> Tuple[bool, bool]:
        """Register signal and return (is_duplicate_futures, is_spot_and_perp)."""
        now_ts = signal.timestamp_utc.timestamp()
        self._prune(now_ts)
        key = (signal.symbol, signal.side)
        ex = signal.exchange.lower()

        if ex == "binance":
            self._last_spot[key] = now_ts
            is_combo = key in self._last_futures and (now_ts - self._last_futures[key]) <= self.window_sec
            return (False, is_combo)

        if ex == "binance futures":
            prev_fut = self._last_futures.get(key)
            is_dup = prev_fut is not None and (now_ts - prev_fut) <= self.window_sec
            prev_spot = self._last_spot.get(key)
            is_combo = prev_spot is not None and (now_ts - prev_spot) <= self.window_sec
            if not is_dup:
                self._last_futures[key] = now_ts
            signal.is_spot_and_perp = is_combo
            return (is_dup, is_combo)

        return (False, False)
