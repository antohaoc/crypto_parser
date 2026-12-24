"""Real-time Paper Trader polling Binance USDⓈ-M Futures 1m klines."""

from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta, timezone
from typing import List, Optional, Tuple

from binance_client import BinanceClient, Kline
from config import Config
from notifier import TelegramNotifier
from parser import CexTrackSignal
from storage import PaperTrade, Storage
from strategies import STRATEGIES, StrategyDecision

logger = logging.getLogger(__name__)

# Realistic Binance USDT.P fee + slippage model (unlevered %):
# TP: maker + maker = 0.04%
# SL: maker + taker + slippage = 0.10%
# TIMEOUT: maker + taker = 0.07%
FEE_BY_STATUS = {
    "TP": 0.04,
    "SL": 0.10,
    "TIMEOUT": 0.07,
}


def next_full_minute_ms(dt: datetime) -> int:
    """Return open_time_ms of the next 1m candle strictly after dt (matches backtest)."""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    sec = int(dt.timestamp())
    return ((sec // 60) + 1) * 60 * 1000


def evaluate_pending_limit(
    trade: PaperTrade,
    klines: List[Kline],
    now_utc: datetime,
) -> Tuple[str, Optional[datetime]]:
    """Pure state transition for a PENDING_LIMIT trade.

    Returns:
      - ("FILLED", fill_dt_utc) if limit price was touched before expiry
      - ("EXPIRED", expires_dt_utc) if window elapsed with no fill
      - ("PENDING_LIMIT", None) if still waiting
    """
    sig_dt = datetime.fromisoformat(trade.signal_time_utc)
    exp_dt = datetime.fromisoformat(trade.expires_at_utc)
    start_ms = next_full_minute_ms(sig_dt)
    exp_ms = int(exp_dt.timestamp() * 1000)

    for k in klines:
        if k.open_time_ms < start_ms:
            continue
        if k.open_time_ms >= exp_ms:
            break
        if trade.direction == "SHORT" and k.high >= trade.limit_price:
            return ("FILLED", datetime.fromtimestamp(k.open_time_ms / 1000.0, tz=timezone.utc))
        if trade.direction == "LONG" and k.low <= trade.limit_price:
            return ("FILLED", datetime.fromtimestamp(k.open_time_ms / 1000.0, tz=timezone.utc))

    if now_utc >= exp_dt:
        return ("EXPIRED", exp_dt)
    return ("PENDING_LIMIT", None)


def evaluate_open_trade(
    trade: PaperTrade,
    klines: List[Kline],
    now_utc: datetime,
) -> Optional[Tuple[str, datetime, float, float, float, float, float, float]]:
    """Pure state transition for an OPEN trade.

    Conservative tie-breaker: if both SL and TP are touched in the same 1m candle, SL wins.
    Returns None if still open, or:
      (status, closed_at_utc, exit_price, gross_pnl_pct, fee_pct, net_pnl_pct, roe_pct, pnl_usd)
    """
    assert trade.filled_at_utc and trade.timeout_at_utc
    filled_ms = int(datetime.fromisoformat(trade.filled_at_utc).timestamp() * 1000)
    timeout_dt = datetime.fromisoformat(trade.timeout_at_utc)
    timeout_ms = int(timeout_dt.timestamp() * 1000)
    side = 1.0 if trade.direction == "LONG" else -1.0

    def _pack(status: str, closed_dt: datetime, exit_p: float):
        gross = (exit_p / trade.limit_price - 1.0) * 100.0 * side
        fee = FEE_BY_STATUS[status]
        net = gross - fee
        roe = net * trade.leverage
        pnl_usd = trade.margin_usd * (roe / 100.0)
        return (status, closed_dt, exit_p, gross, fee, net, roe, pnl_usd)

    last_candle_before_timeout: Optional[Kline] = None

    for k in klines:
        if k.open_time_ms <= filled_ms:
            continue
        if trade.direction == "LONG":
            hit_sl = k.low <= trade.sl_price
            hit_tp = k.high >= trade.tp_price
        else:
            hit_sl = k.high >= trade.sl_price
            hit_tp = k.low <= trade.tp_price

        closed_dt = datetime.fromtimestamp(k.open_time_ms / 1000.0, tz=timezone.utc)
        if hit_sl:
            return _pack("SL", closed_dt, trade.sl_price)
        if hit_tp:
            return _pack("TP", closed_dt, trade.tp_price)

        last_candle_before_timeout = k
        if k.open_time_ms >= timeout_ms:
            return _pack("TIMEOUT", closed_dt, k.close)

    if now_utc >= timeout_dt and last_candle_before_timeout is not None:
        return _pack("TIMEOUT", timeout_dt, last_candle_before_timeout.close)

    return None


class PaperTrader:
    """Manages virtual limit orders & open positions against live Binance Futures 1m klines."""

    def __init__(
        self,
        config: Config,
        storage: Storage,
        binance: BinanceClient,
        notifier: TelegramNotifier,
    ) -> None:
        self.config = config
        self.storage = storage
        self.binance = binance
        self.notifier = notifier

    async def open_paper_trade(
        self,
        *,
        signal_id: Optional[int],
        signal: CexTrackSignal,
        decision: StrategyDecision,
        live_price: Optional[float],
        funding_rate: Optional[float],
    ) -> PaperTrade:
        assert decision.limit_price is not None
        assert decision.tp_price is not None
        assert decision.sl_price is not None

        start_ms = next_full_minute_ms(signal.timestamp_utc)
        expires_at = datetime.fromtimestamp(start_ms / 1000.0, tz=timezone.utc) + timedelta(
            minutes=decision.expiry_min
        )
        trade = self.storage.create_trade(
            signal_id=signal_id,
            strategy_code=decision.strategy_code,
            symbol=signal.symbol,
            pair=signal.pair,
            direction=decision.direction,
            signal_time_utc=signal.timestamp_utc,
            alert_price=signal.price or decision.limit_price,
            live_price_at_signal=live_price,
            limit_price=decision.limit_price,
            tp_price=decision.tp_price,
            sl_price=decision.sl_price,
            expires_at_utc=expires_at,
            margin_usd=self.config.margin_usd,
            notional_usd=self.config.notional_usd,
            leverage=self.config.leverage,
            funding_rate=funding_rate,
            badges=decision.badges,
        )
        await self.notifier.notify_new_signal(
            signal,
            decision,
            trade,
            live_price=live_price,
            funding_rate=funding_rate,
        )
        return trade

    async def poll_once(self, now_utc: Optional[datetime] = None) -> int:
        """Check all PENDING_LIMIT and OPEN paper trades once. Returns count of state changes."""
        now = now_utc or datetime.now(timezone.utc)
        active = self.storage.get_active_trades()
        if not active:
            return 0

        changes = 0
        for trade in active:
            try:
                if trade.status == "PENDING_LIMIT":
                    sig_dt = datetime.fromisoformat(trade.signal_time_utc)
                    start_ms = next_full_minute_ms(sig_dt)
                    klines = await self.binance.get_1m_klines(trade.pair, start_time_ms=start_ms, limit=60)
                    new_status, event_dt = evaluate_pending_limit(trade, klines, now)
                    if new_status == "FILLED" and event_dt is not None:
                        spec = STRATEGIES[trade.strategy_code]
                        timeout_at = event_dt + timedelta(minutes=spec.timeout_min)
                        trade = self.storage.mark_filled(trade.id, event_dt, timeout_at)
                        await self.notifier.notify_filled(trade)
                        changes += 1
                        # Immediately check if subsequent candles already hit TP/SL
                        outcome = evaluate_open_trade(trade, klines, now)
                        if outcome is not None:
                            st, c_dt, ex_p, gross, fee, net, roe, pnl = outcome
                            trade = self.storage.mark_closed(
                                trade.id,
                                status=st,
                                closed_at_utc=c_dt,
                                exit_price=ex_p,
                                gross_pnl_pct=gross,
                                fee_pct=fee,
                                net_pnl_pct=net,
                                roe_pct=roe,
                                pnl_usd=pnl,
                            )
                            await self.notifier.notify_closed(trade, self.storage.get_stats())
                            changes += 1
                    elif new_status == "EXPIRED" and event_dt is not None:
                        trade = self.storage.mark_expired(trade.id, event_dt)
                        await self.notifier.notify_expired(trade)
                        changes += 1

                elif trade.status == "OPEN":
                    assert trade.filled_at_utc is not None
                    filled_ms = int(datetime.fromisoformat(trade.filled_at_utc).timestamp() * 1000)
                    klines = await self.binance.get_1m_klines(trade.pair, start_time_ms=filled_ms, limit=400)
                    outcome = evaluate_open_trade(trade, klines, now)
                    if outcome is not None:
                        st, c_dt, ex_p, gross, fee, net, roe, pnl = outcome
                        trade = self.storage.mark_closed(
                            trade.id,
                            status=st,
                            closed_at_utc=c_dt,
                            exit_price=ex_p,
                            gross_pnl_pct=gross,
                            fee_pct=fee,
                            net_pnl_pct=net,
                            roe_pct=roe,
                            pnl_usd=pnl,
                        )
                        await self.notifier.notify_closed(trade, self.storage.get_stats())
                        changes += 1
            except Exception as exc:
                logger.error("Error polling trade #%d (%s): %s", trade.id, trade.pair, exc)

        return changes

    async def run_loop(self, stop_event: asyncio.Event) -> None:
        """Background loop polling Binance 1m klines until stop_event is set."""
        logger.info("PaperTrader loop started (interval=%ds)", self.config.poll_interval_sec)
        while not stop_event.is_set():
            await self.poll_once()
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.config.poll_interval_sec)
            except asyncio.TimeoutError:
                continue
        logger.info("PaperTrader loop stopped.")
