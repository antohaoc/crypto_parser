"""CryptoAttack USDT.P 2026 Stage 1 Bot — Live Listener, Paper Trader, Replay & Stats."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import signal as os_signal
import sys
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, Optional, Tuple

from binance_client import BinanceClient
from config import Config
from notifier import TelegramNotifier
from paper_trader import PaperTrader
from parser import SignalDeduplicator, flatten_telegram_text, parse_cextrack_message
from storage import Storage
from strategies import evaluate_signal

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("cryptoattack_bot")


def print_stats(config: Config) -> None:
    if not config.db_path.exists():
        print(f"База данных не найдена: {config.db_path}")
        return
    storage = Storage(config.db_path, config.csv_path)
    try:
        stats = storage.get_stats()
    finally:
        storage.close()

    ov = stats["overall"]
    print("=" * 64)
    print("CryptoAttack Stage 1 — Paper Trading Statistics")
    print("Итого Paper: макс. 1 сделка на сигнал/монету (1A+1B одного алерта усредняются)")
    print("=" * 64)
    print(f"Signals logged : {stats['signals_total']} (passed: {stats['signals_passed']})")
    print(
        f"Paper trades   : {ov['total']} total | {ov['closed']} closed "
        f"(TP={ov['tp']}, SL={ov['sl']}, TO={ov['timeout']}) | "
        f"EXPIRED={ov['expired']} | OPEN={ov['open']} | PENDING={ov['pending']}"
    )
    print(
        f"Performance    : Pure WR={ov['pure_wr']:.1f}% | PF={ov['profit_factor']:.2f} | "
        f"Avg Net={ov['avg_net_pct']:+.2f}% (ROE {ov['avg_roe_pct']:+.1f}%) | "
        f"Total PnL={ov['total_pnl_usd']:+.2f} USDT"
    )
    if stats["by_strategy"]:
        print("-" * 64)
        print("По стратегиям (каждая сделка отдельно, без объединения):")
        for code, st in stats["by_strategy"].items():
            print(
                f"  [{code}] closed={st['closed']:3d} (TP={st['tp']} SL={st['sl']} TO={st['timeout']}) | "
                f"PureWR={st['pure_wr']:5.1f}% | PF={st['profit_factor']:4.2f} | "
                f"AvgROE={st['avg_roe_pct']:+5.1f}% | PnL={st['total_pnl_usd']:+8.2f} USDT"
            )
    print("=" * 64)


async def run_replay(config: Config, json_path: Path, days: int, offline: bool = False) -> None:
    """Offline dry-run replay of recent #CEXTrack messages from a Telegram result.json export."""
    if not json_path.exists():
        logger.error("Replay file not found: %s", json_path)
        sys.exit(1)

    logger.info("Loading Telegram export: %s", json_path)
    with open(json_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    messages = data.get("messages", [])
    parsed_msgs = []
    max_ts: Optional[datetime] = None

    for m in messages:
        if m.get("type") != "message":
            continue
        raw_txt = flatten_telegram_text(m.get("text", ""))
        if "#CEXTrack" not in raw_txt:
            continue
        unix_raw = m.get("date_unixtime")
        if unix_raw:
            ts = datetime.fromtimestamp(int(unix_raw), tz=timezone.utc)
        else:
            dt_str = m.get("date", "")
            ts = datetime.fromisoformat(dt_str).replace(tzinfo=timezone.utc)
        sig = parse_cextrack_message(raw_txt, timestamp_utc=ts, message_id=m.get("id"))
        if sig:
            parsed_msgs.append(sig)
            if max_ts is None or ts > max_ts:
                max_ts = ts

    if not parsed_msgs or max_ts is None:
        print("No #CEXTrack signals found in file.")
        return

    cutoff = max_ts - timedelta(days=days)
    recent = [s for s in parsed_msgs if s.timestamp_utc >= cutoff]
    recent.sort(key=lambda s: s.timestamp_utc)

    binance = BinanceClient()
    if not offline:
        try:
            await binance.refresh_exchange_info(force=True)
        except Exception as exc:
            logger.warning("Could not fetch live Binance exchangeInfo (%s); falling back to offline mode", exc)
            offline = True

    dedup = SignalDeduplicator(window_sec=600)
    passed_count = 0
    rejected_count = 0
    by_strategy = Counter()
    reject_reasons = Counter()

    print("=" * 78)
    print(
        f"REPLAY: {len(recent)} #CEXTrack alerts in last {days} days "
        f"({cutoff.strftime('%Y-%m-%d')} .. {max_ts.strftime('%Y-%m-%d')}) | "
        f"mode={'OFFLINE' if offline else 'LIVE Binance Spot/Futures list'}"
    )
    print("=" * 78)

    for sig in recent:
        is_dup, _ = dedup.check_and_record(sig)
        if sig.exchange.lower() != "binance futures":
            continue

        if offline:
            has_fut = True
            has_spot = True
            round_fn = lambda p: round(p, 6)
        else:
            pair = binance.resolve_futures_pair(sig.symbol)
            has_fut = pair is not None
            if pair:
                sig.pair = pair
            has_spot = binance.has_binance_spot(sig.symbol)
            round_fn = lambda p, pr=sig.pair: binance.round_price(pr, p)

        ev = evaluate_signal(
            sig,
            has_binance_futures=has_fut,
            has_binance_spot=has_spot,
            is_duplicate=is_dup,
            enabled_strategies=config.enabled_strategies,
            round_price=round_fn,
        )

        ts_str = sig.timestamp_utc.strftime("%Y-%m-%d %H:%M")
        if ev.passed:
            passed_count += 1
            for d in ev.passed_decisions:
                by_strategy[d.strategy_code] += 1
                badge_txt = f" | {' '.join(d.badges)}" if d.badges else ""
                print(
                    f"[PASS {d.strategy_code}] {ts_str}Z | {d.direction:5s} {sig.pair:12s} | "
                    f"P={sig.price} -> Lim={d.limit_price} TP={d.tp_price} SL={d.sl_price} | "
                    f"Vol=${sig.vol_usd / 1e6:.2f}M/{sig.window_min:g}m{badge_txt}"
                )
        else:
            rejected_count += 1
            if ev.global_rejection_reasons:
                for r in ev.global_rejection_reasons:
                    key = "Vol/Vol24h >= 20%" if r.startswith("Vol/Vol24h") else r.split("(")[0].strip()
                    reject_reasons[key] += 1
            else:
                seen_reasons = set()
                for d in ev.rejected_decisions:
                    for rr in d.rejection_reasons:
                        if rr.startswith("Volume "):
                            seen_reasons.add("Volume outside $1M-$10M")
                        elif rr.startswith("Window "):
                            seen_reasons.add("Window outside 6-15 min")
                        elif rr.startswith("|dP|"):
                            seen_reasons.add("|dP| >= 15%")
                        else:
                            seen_reasons.add(rr)
                for rr in seen_reasons:
                    reject_reasons[rr] += 1

    await binance.close()

    print("-" * 78)
    print(f"Binance Futures alerts evaluated : {passed_count + rejected_count}")
    print(f"PASSED                           : {passed_count} | by strategy: {dict(by_strategy)}")
    print(f"REJECTED                         : {rejected_count}")
    print("Top rejection reasons:")
    for reason, cnt in reject_reasons.most_common(10):
        print(f"  - {reason}: {cnt}")
    print("=" * 78)


class SignalProcessor:
    """Shared handler for live and caught-up channel messages (serialized, deduplicated by message_id)."""

    def __init__(
        self,
        config: Config,
        storage: Storage,
        binance: BinanceClient,
        trader: PaperTrader,
    ) -> None:
        self.config = config
        self.storage = storage
        self.binance = binance
        self.trader = trader
        self.dedup = SignalDeduplicator(window_sec=600)
        self.lock = asyncio.Lock()
        # CEXTrack messages seen in this run (also non-Futures ones, needed for Spot+Perp tagging)
        self._recent: Dict[int, Tuple[datetime, str, str, str]] = {}

    def _remember(self, sig) -> None:
        if sig.message_id is None:
            return
        self._recent[sig.message_id] = (sig.timestamp_utc, sig.symbol, sig.side, sig.exchange)
        cutoff = sig.timestamp_utc - timedelta(hours=2)
        self._recent = {k: v for k, v in self._recent.items() if v[0] >= cutoff}

    def _spot_combo_from_memory(self, sig) -> bool:
        ts = sig.timestamp_utc.timestamp()
        for mid, (t, sym, side, ex) in self._recent.items():
            if mid == sig.message_id:
                continue
            if sym == sig.symbol and side == sig.side and ex.lower() == "binance" and abs(ts - t.timestamp()) <= 600:
                return True
        return False

    async def handle(
        self,
        message_id: Optional[int],
        raw_text: str,
        msg_dt: datetime,
        *,
        source: str = "live",
        already_recorded: bool = False,
    ) -> bool:
        """Process one channel message. Returns True if it was newly processed."""
        async with self.lock:
            if message_id is not None and self.storage.is_message_processed(message_id):
                return False

            sig = parse_cextrack_message(raw_text, timestamp_utc=msg_dt, message_id=message_id)
            if not sig:
                return False

            is_dup, is_combo = self.dedup.check_and_record(sig)
            if not is_combo and self._spot_combo_from_memory(sig):
                is_combo = True
                sig.is_spot_and_perp = True
            self._remember(sig)

            if already_recorded:
                # Seen earlier in this run but never written to SQLite (LOG_ALL_SIGNALS=false + rejected).
                self.storage.mark_message_processed(message_id)
                return False

            if sig.exchange.lower() != "binance futures":
                self.storage.mark_message_processed(message_id)
                return True

            pair = self.binance.resolve_futures_pair(sig.symbol)
            has_fut = pair is not None
            if pair:
                sig.pair = pair
            has_spot = self.binance.has_binance_spot(sig.symbol)

            ev = evaluate_signal(
                sig,
                has_binance_futures=has_fut,
                has_binance_spot=has_spot,
                is_duplicate=is_dup,
                enabled_strategies=self.config.enabled_strategies,
                round_price=lambda p, pr=sig.pair: self.binance.round_price(pr, p),
            )

            live_price: Optional[float] = None
            funding_rate: Optional[float] = None
            if ev.passed and has_fut:
                prem = await self.binance.get_premium_index(sig.pair)
                if prem:
                    live_price = prem.mark_price
                    funding_rate = prem.last_funding_rate

            signal_id: Optional[int] = None
            if ev.passed or self.config.log_all_signals:
                signal_id = self.storage.log_signal(
                    sig,
                    has_binance_futures=has_fut,
                    has_binance_spot=has_spot,
                    live_price=live_price,
                    funding_rate=funding_rate,
                    passed=ev.passed,
                    matched_strategies=[d.strategy_code for d in ev.passed_decisions],
                    rejection_reasons=ev.all_rejection_reasons,
                )
            self.storage.mark_message_processed(message_id)

            tag = "" if source == "live" else f"[{source}] "
            if not ev.passed:
                logger.info(
                    "%sREJECTED %s (%s): %s",
                    tag,
                    sig.pair,
                    sig.side,
                    "; ".join(ev.all_rejection_reasons),
                )
                return True

            for decision in ev.passed_decisions:
                logger.info(
                    "%sPASSED [%s] %s %s | lim=%s tp=%s sl=%s",
                    tag,
                    decision.strategy_code,
                    decision.direction,
                    sig.pair,
                    decision.limit_price,
                    decision.tp_price,
                    decision.sl_price,
                )
                # Paper trade timing is anchored to the alert time (sig.timestamp_utc),
                # so a caught-up alert keeps its original 60-minute limit window.
                await self.trader.open_paper_trade(
                    signal_id=signal_id,
                    signal=sig,
                    decision=decision,
                    live_price=live_price,
                    funding_rate=funding_rate,
                )
            return True

    def _replay_into_dedup(self, message_id: int, raw_text: str, msg_dt: datetime) -> None:
        if message_id in self._recent:
            return  # already fed to the deduplicator in this run
        sig = parse_cextrack_message(raw_text, timestamp_utc=msg_dt, message_id=message_id)
        if not sig:
            return
        self.dedup.check_and_record(sig)
        self._remember(sig)

    async def catch_up(self, tg, entity, reason: str, now_utc: Optional[datetime] = None) -> int:
        """Fetch channel history for the last CATCHUP_MINUTES and process missed alerts oldest-first."""
        minutes = self.config.catchup_minutes
        if minutes <= 0:
            return 0
        now = now_utc or datetime.now(timezone.utc)
        cutoff = now - timedelta(minutes=minutes)

        fetched = []
        async for msg in tg.iter_messages(entity, limit=500):
            msg_dt = msg.date
            if msg_dt is None:
                continue
            if msg_dt.tzinfo is None:
                msg_dt = msg_dt.replace(tzinfo=timezone.utc)
            if msg_dt < cutoff:
                break
            fetched.append((msg, msg_dt))
        fetched.sort(key=lambda x: (x[1], x[0].id))

        processed = 0
        skipped = 0
        for msg, msg_dt in fetched:
            raw_text = getattr(msg, "raw_text", None) or getattr(msg, "message", None) or ""
            if "#CEXTrack" not in raw_text:
                continue
            if self.storage.is_message_processed(msg.id):
                skipped += 1
                # Already handled: still replay it through the 10-min deduplicator so that a
                # later missed alert of the same (symbol, side) is recognised as a duplicate.
                self._replay_into_dedup(msg.id, raw_text, msg_dt)
                continue
            seen_in_run = msg.id in self._recent
            try:
                if await self.handle(
                    msg.id, raw_text, msg_dt, source=f"catch-up {reason}", already_recorded=seen_in_run
                ):
                    processed += 1
            except Exception as exc:
                logger.error("Catch-up failed for message %s: %s", msg.id, exc)

        if processed:
            logger.info(
                "Catch-up (%s): processed %d missed alert(s) from the last %d min (%d already handled)",
                reason, processed, minutes, skipped,
            )
        else:
            logger.debug("Catch-up (%s): nothing missed (last %d min)", reason, minutes)
        return processed


async def run_live(config: Config) -> None:
    """Live Stage 1 bot: Telethon channel listener + Binance filter + PaperTrader."""
    if not config.tg_api_id or not config.tg_api_hash:
        logger.error(
            "TG_API_ID и TG_API_HASH не заданы. Скопируйте .env.example в .env и заполните ключи с my.telegram.org."
        )
        sys.exit(1)

    from telethon import TelegramClient, events

    storage = Storage(config.db_path, config.csv_path)
    binance = BinanceClient(refresh_hours=config.exchange_info_refresh_hours)
    notifier = TelegramNotifier(
        config.notify_bot_token, config.notify_chat_id, config.timezone_name, max_attempts=config.notify_max_attempts
    )
    trader = PaperTrader(config, storage, binance, notifier)
    processor = SignalProcessor(config, storage, binance, trader)

    await binance.refresh_exchange_info(force=True)
    await notifier.start()

    Path(config.tg_session_name).parent.mkdir(parents=True, exist_ok=True)
    tg = TelegramClient(config.tg_session_name, config.tg_api_id, config.tg_api_hash)

    stop_event = asyncio.Event()

    def _handle_stop(*_args) -> None:
        logger.info("Shutdown signal received, stopping gracefully...")
        stop_event.set()

    loop = asyncio.get_running_loop()
    for sig_name in (os_signal.SIGINT, os_signal.SIGTERM):
        try:
            loop.add_signal_handler(sig_name, _handle_stop)
        except NotImplementedError:
            pass  # Windows fallback

    await tg.start(phone=config.tg_phone or None)
    entity = await tg.get_entity(config.source_channel)
    logger.info("Listening to Telegram channel: %s (id=%s)", getattr(entity, "title", config.source_channel), entity.id)

    @tg.on(events.NewMessage(chats=entity))
    async def on_new_message(event) -> None:
        try:
            await processor.handle(
                event.message.id,
                event.raw_text or "",
                event.message.date or datetime.now(timezone.utc),
                source="live",
            )
        except Exception as exc:
            logger.exception("Error handling live message %s: %s", getattr(event.message, "id", "?"), exc)

    # 1) Startup catch-up (e.g. bot was off / laptop was asleep when alerts arrived)
    if config.catchup_minutes > 0:
        try:
            await processor.catch_up(tg, entity, "startup")
        except Exception as exc:
            logger.error("Startup catch-up failed: %s", exc)

    async def refresh_loop() -> None:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=config.exchange_info_refresh_hours * 3600.0)
            except asyncio.TimeoutError:
                await binance.refresh_exchange_info(force=True)

    async def catchup_loop() -> None:
        """Periodic catch-up; also detects wake-from-sleep via wall-clock jumps."""
        interval = config.catchup_interval_sec
        last_tick = datetime.now(timezone.utc)
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval)
                break
            except asyncio.TimeoutError:
                pass
            now = datetime.now(timezone.utc)
            gap = (now - last_tick).total_seconds()
            last_tick = now
            reason = "periodic"
            if gap > interval * 3 + 30:
                reason = f"wake/reconnect after {gap / 60:.1f} min pause"
                logger.info("Detected a %.1f min pause in the event loop (sleep/hibernate?) — running catch-up", gap / 60)
            try:
                if not tg.is_connected():
                    await tg.connect()
                await processor.catch_up(tg, entity, reason)
            except Exception as exc:
                logger.warning("Catch-up (%s) failed, will retry next cycle: %s", reason, exc)

    bg_tasks = [
        asyncio.create_task(trader.run_loop(stop_event), name="paper_trader"),
        asyncio.create_task(refresh_loop(), name="exchange_info_refresh"),
    ]
    if config.catchup_minutes > 0:
        bg_tasks.append(asyncio.create_task(catchup_loop(), name="catchup"))
        logger.info(
            "Catch-up enabled: last %d min on startup and every %ds (0 disables)",
            config.catchup_minutes, config.catchup_interval_sec,
        )

    run_task = asyncio.create_task(tg.run_until_disconnected(), name="telethon")
    stop_task = asyncio.create_task(stop_event.wait(), name="stop")
    try:
        done, _ = await asyncio.wait({run_task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
        if run_task in done and not stop_event.is_set():
            logger.warning("Telegram client disconnected.")
    finally:
        for t in bg_tasks + [run_task, stop_task]:
            t.cancel()
        await asyncio.gather(*bg_tasks, run_task, stop_task, return_exceptions=True)
        await tg.disconnect()
        await notifier.close()
        await binance.close()
        storage.close()
        logger.info("Bot stopped cleanly.")


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="CryptoAttack USDT.P 2026 Stage 1 Bot")
    p.add_argument("--replay", type=Path, help="Path to Telegram result.json for dry-run replay")
    p.add_argument("--days", type=int, default=7, help="Number of recent days to replay (default: 7)")
    p.add_argument("--offline", action="store_true", help="In --replay mode, skip Binance API calls")
    p.add_argument("--stats", action="store_true", help="Print current Paper Trading stats from SQLite")
    return p


def main() -> None:
    args = build_arg_parser().parse_args()
    config = Config.from_env()

    if args.stats:
        print_stats(config)
        return

    if args.replay:
        asyncio.run(run_replay(config, args.replay, days=args.days, offline=args.offline))
        return

    asyncio.run(run_live(config))


if __name__ == "__main__":
    main()
