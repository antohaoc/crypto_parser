"""Telegram Bot API notifier with automatic console fallback for dry-run testing."""

from __future__ import annotations

import asyncio
import html
import json
import logging
import re
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from zoneinfo import ZoneInfo

import aiohttp

from parser import CexTrackSignal
from storage import PaperTrade
from strategies import STRATEGIES, StrategyDecision

logger = logging.getLogger(__name__)

# Backoff between attempts: 1s, 3s, 8s (attempt 1 -> 2 -> 3 -> 4)
RETRY_DELAYS_SEC = (1.0, 3.0, 8.0)
MAX_RETRY_AFTER_SEC = 60.0


def _extract_retry_after(headers: Any, body: str) -> Optional[float]:
    """Read Telegram's retry_after (JSON `parameters.retry_after` or Retry-After header)."""
    try:
        data = json.loads(body)
        ra = (data.get("parameters") or {}).get("retry_after")
        if ra is not None:
            return float(ra)
    except Exception:
        pass
    try:
        ra = headers.get("Retry-After") if headers else None
        if ra is not None:
            return float(ra)
    except Exception:
        pass
    return None


def _fmt_price(val: Optional[float]) -> str:
    if val is None:
        return "n/a"
    if val >= 100:
        return f"{val:.2f}"
    if val >= 1:
        return f"{val:.4f}"
    if val >= 0.01:
        return f"{val:.5f}"
    return f"{val:.6f}"


def _fmt_time(iso_or_dt: str | datetime, tz_name: str) -> str:
    if isinstance(iso_or_dt, str):
        dt = datetime.fromisoformat(iso_or_dt)
    else:
        dt = iso_or_dt
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    try:
        tz = ZoneInfo(tz_name)
    except Exception:
        tz = timezone.utc
    local = dt.astimezone(tz)
    return local.strftime("%H:%M:%S %Z")


class TelegramNotifier:
    """Sends formatted HTML notifications via Telegram Bot API or logs to console."""

    def __init__(
        self,
        bot_token: str,
        chat_id: str,
        timezone_name: str = "Europe/Berlin",
        max_attempts: int = 4,
    ) -> None:
        self.bot_token = bot_token.strip()
        self.chat_id = chat_id.strip()
        self.timezone_name = timezone_name
        self.max_attempts = max_attempts
        self._session: Optional[aiohttp.ClientSession] = None

    @property
    def enabled(self) -> bool:
        return bool(self.bot_token and self.chat_id)

    async def start(self) -> None:
        if self.enabled and (self._session is None or self._session.closed):
            self._session = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15))

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()
        self._session = None

    async def send(self, text_html: str) -> bool:
        """Send one message, retrying transient failures with exponential backoff.

        Retries on network errors / timeouts and HTTP 429 / 5xx (honouring Telegram's
        `retry_after`). Permanent errors (400/401/403/404 ...) fail immediately.
        """
        if not self.enabled:
            plain = html.unescape(text_html)
            logger.info("[DRY-RUN NOTIFY]\n%s", plain)
            return True

        url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
        payload = {
            "chat_id": self.chat_id,
            "text": text_html,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }
        preview = html.unescape(re.sub(r"<[^>]+>", "", text_html)).splitlines()
        preview_txt = preview[0][:80] if preview else ""

        attempts = max(1, self.max_attempts)
        last_error = "unknown"
        for attempt in range(1, attempts + 1):
            retry_after: Optional[float] = None
            retryable = True
            try:
                await self.start()
                assert self._session is not None
                async with self._session.post(url, json=payload) as resp:
                    if resp.status == 200:
                        if attempt > 1:
                            logger.info("Telegram sendMessage succeeded on attempt %d/%d", attempt, attempts)
                        return True
                    body = await resp.text()
                    last_error = f"HTTP {resp.status}: {body[:300]}"
                    if resp.status == 429 or resp.status >= 500:
                        retry_after = _extract_retry_after(resp.headers, body)
                    else:
                        retryable = False
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                # Drop a possibly broken connection (e.g. after laptop sleep) before retrying.
                await self._reset_session()
            except Exception as exc:  # unexpected: log and retry as well
                last_error = f"{type(exc).__name__}: {exc}"

            if not retryable:
                logger.error("Telegram sendMessage failed permanently (%s) | msg: %s", last_error, preview_txt)
                return False
            if attempt >= attempts:
                break

            delay = RETRY_DELAYS_SEC[min(attempt - 1, len(RETRY_DELAYS_SEC) - 1)]
            if retry_after is not None:
                delay = max(delay, min(retry_after, MAX_RETRY_AFTER_SEC))
            logger.warning(
                "Telegram sendMessage attempt %d/%d failed (%s); retrying in %.1fs | msg: %s",
                attempt, attempts, last_error, delay, preview_txt,
            )
            await asyncio.sleep(delay)

        logger.error(
            "Telegram sendMessage FAILED after %d attempts (%s); notification dropped | msg: %s",
            attempts, last_error, preview_txt,
        )
        return False

    async def _reset_session(self) -> None:
        try:
            await self.close()
        except Exception:
            self._session = None

    async def notify_new_signal(
        self,
        signal: CexTrackSignal,
        decision: StrategyDecision,
        trade: PaperTrade,
        *,
        live_price: Optional[float],
        funding_rate: Optional[float],
    ) -> None:
        emoji = "🔴" if decision.direction == "SHORT" else "🟢"
        link = f"https://www.binance.com/en/futures/{trade.pair}"
        funding_str = f"{funding_rate * 100:+.4f}%" if funding_rate is not None else "n/a"
        vol_ratio_str = f"{signal.vol_ratio_pct:.1f}%" if signal.vol_ratio_pct is not None else "n/a"
        dp_str = f"{signal.price_change_pct:+.2f}%" if signal.price_change_pct is not None else "n/a"
        badges_block = ""
        if decision.badges:
            badges_block = "\n" + "\n".join(f"🏅 {html.escape(b)}" for b in decision.badges)

        msg = (
            f"{emoji} <b>[{decision.strategy_code}] {decision.direction} #{html.escape(signal.symbol)}</b> "
            f"(<a href=\"{link}\">{html.escape(trade.pair)}</a>)\n"
            f"Сигнал: <code>{signal.side}</code> ${signal.vol_usd / 1e6:.2f}M за {signal.window_min:g}м "
            f"(24h доля: {vol_ratio_str}, dP: {dp_str})\n"
            f"Цена алерта: <code>{_fmt_price(signal.price)}</code> | Live Mark: <code>{_fmt_price(live_price)}</code>\n"
            f"Фандинг: <code>{funding_str}</code>\n\n"
            f"🎯 <b>Limit Entry:</b> <code>{_fmt_price(trade.limit_price)}</code> "
            f"(истекает в {_fmt_time(trade.expires_at_utc, self.timezone_name)})\n"
            f"✅ <b>TP:</b> <code>{_fmt_price(trade.tp_price)}</code> | "
            f"🛑 <b>SL:</b> <code>{_fmt_price(trade.sl_price)}</code> | "
            f"⏱ Таймаут: {decision.timeout_min // 60}ч\n"
            f"💼 Paper: маржа ${trade.margin_usd:.2f} @ {trade.leverage:g}x (объём ${trade.notional_usd:.0f}) | Trade #{trade.id}"
            f"{badges_block}"
        )
        await self.send(msg)

    async def notify_filled(self, trade: PaperTrade) -> None:
        emoji = "🔴" if trade.direction == "SHORT" else "🟢"
        msg = (
            f"⚡ <b>FILLED #{trade.id}</b> | {emoji} <b>[{trade.strategy_code}] {trade.direction} {trade.pair}</b>\n"
            f"Вход по лимитке: <code>{_fmt_price(trade.limit_price)}</code>\n"
            f"TP: <code>{_fmt_price(trade.tp_price)}</code> | SL: <code>{_fmt_price(trade.sl_price)}</code>\n"
            f"Таймаут позиции: {_fmt_time(trade.timeout_at_utc or '', self.timezone_name)}"
        )
        await self.send(msg)

    async def notify_expired(self, trade: PaperTrade) -> None:
        msg = (
            f"⌛ <b>EXPIRED #{trade.id}</b> | [{trade.strategy_code}] {trade.direction} {trade.pair}\n"
            f"Лимитка <code>{_fmt_price(trade.limit_price)}</code> не зацепилась за {STRATEGIES[trade.strategy_code].limit_expiry_min} минут."
        )
        await self.send(msg)

    async def notify_closed(self, trade: PaperTrade, stats: Dict[str, Any]) -> None:
        icon = {"TP": "✅", "SL": "🛑", "TIMEOUT": "⏱"}.get(trade.status, "📌")
        ov = stats["overall"]
        msg = (
            f"{icon} <b>CLOSED ({trade.status}) #{trade.id}</b> | "
            f"<b>[{trade.strategy_code}] {trade.direction} {trade.pair}</b>\n"
            f"Вход: <code>{_fmt_price(trade.limit_price)}</code> → Выход: <code>{_fmt_price(trade.exit_price)}</code>\n"
            f"Net: <b>{(trade.net_pnl_pct or 0.0):+.2f}%</b> | "
            f"{trade.leverage:g}x ROE: <b>{(trade.roe_pct or 0.0):+.1f}%</b> | "
            f"PnL: <b>{(trade.pnl_usd or 0.0):+.2f} USDT</b>\n\n"
            f"📊 <b>Итого Paper (макс. 1/сигнал, {ov['closed']} сд.):</b> "
            f"Pure WR {ov['pure_wr']:.1f}% ({ov['tp']} TP / {ov['sl']} SL / {ov['timeout']} TO) | "
            f"PF {ov['profit_factor']:.2f} | Итог: <b>{ov['total_pnl_usd']:+.2f} USDT</b>"
        )
        await self.send(msg)
