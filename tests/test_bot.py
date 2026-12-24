"""Comprehensive unit & integration tests for CryptoAttack Stage 1 Bot."""

from __future__ import annotations

import asyncio
import csv
import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

# Ensure project root is importable
ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from binance_client import Kline
from config import Config
from notifier import TelegramNotifier
from paper_trader import PaperTrader, evaluate_open_trade, evaluate_pending_limit, next_full_minute_ms
from parser import SignalDeduplicator, flatten_telegram_text, parse_cextrack_message
from storage import Storage
from strategies import evaluate_signal

USAR_ALERT = """🎰 #USAR buying 🔫 2.27M USDT in 15 min (10%) on [Binance Futures](https://www.binance.com/en/futures/USARUSDT)
P: 6.245 ⬆️ (4.62%)
Vol 24h: 24.93M USDT
Last 24 h ago #CEXTrack"""

BUYING_PASS_1A_1B = """🎰 #SOL buying 🔫 3,50M USDT in 10 min (8%) on Binance Futures
P: 150,00 ⬆️ (3,20%)
Vol 24h: 50,00M USDT
Last 3 h ago #CEXTrack"""

SELLING_PASS_2B = """🎰 #ALLO selling 🧨 8,95M USDT in 6 min (10%) on Binance Futures
P: 0,36118 ⬇️ (-10,45%)
Vol 24h: 98,51M USDT
Last 7 h ago #CEXTrack"""

ACTIVITY_ALERT = """🎰 #BTC activity ⚡ 12,40M USDT in 12 min (5%) on Binance Futures
P: 95000 ⬆️ (1,10%)
Vol 24h: 500,00M USDT
Last 2 h ago #CEXTrack"""


def test_parse_and_reject_usar_perp_only():
    ts = datetime(2026, 12, 23, 14, 38, 0, tzinfo=timezone.utc)
    sig = parse_cextrack_message(USAR_ALERT, timestamp_utc=ts)
    assert sig is not None
    assert sig.symbol == "USAR"
    assert sig.pair == "USARUSDT"
    assert sig.side == "buying"
    assert sig.vol_usd == pytest.approx(2_270_000.0)
    assert sig.window_min == 15.0
    assert sig.exchange == "Binance Futures"
    assert sig.price == pytest.approx(6.245)
    assert sig.price_change_pct == pytest.approx(4.62)
    assert sig.vol_24h_usd == pytest.approx(24_930_000.0)
    assert sig.last_ago_hours == pytest.approx(24.0)

    ev = evaluate_signal(sig, has_binance_futures=True, has_binance_spot=False)
    assert not ev.passed
    assert len(ev.rejected_decisions) == 2  # 1A and 1B
    for d in ev.rejected_decisions:
        assert "Perp-only (no Binance Spot)" in d.rejection_reasons


def test_buying_passes_1a_and_1b_with_repeat_badge():
    ts = datetime(2026, 12, 20, 12, 0, 0, tzinfo=timezone.utc)
    sig = parse_cextrack_message(BUYING_PASS_1A_1B, timestamp_utc=ts)
    assert sig is not None

    ev = evaluate_signal(sig, has_binance_futures=True, has_binance_spot=True)
    assert ev.passed
    codes = {d.strategy_code for d in ev.passed_decisions}
    assert codes == {"1A", "1B"}

    d1a = next(d for d in ev.passed_decisions if d.strategy_code == "1A")
    assert d1a.direction == "SHORT"
    assert d1a.limit_price == pytest.approx(153.0)
    assert d1a.tp_price == pytest.approx(153.0 * 0.95)
    assert d1a.sl_price == pytest.approx(153.0 * 1.05)

    d1b = next(d for d in ev.passed_decisions if d.strategy_code == "1B")
    assert d1b.direction == "SHORT"
    assert d1b.limit_price == pytest.approx(154.5)
    assert d1b.tp_price == pytest.approx(154.5 * 0.94)
    assert d1b.sl_price == pytest.approx(154.5 * 1.05)
    assert any("Repeat alert <6h" in b for b in d1b.badges)


def test_selling_passes_2b_spot_and_perp_only():
    ts = datetime(2026, 12, 20, 13, 0, 0, tzinfo=timezone.utc)
    sig = parse_cextrack_message(SELLING_PASS_2B, timestamp_utc=ts)
    assert sig is not None

    # Perp-only passes 2B without Spot badge
    ev_perp = evaluate_signal(sig, has_binance_futures=True, has_binance_spot=False)
    assert ev_perp.passed
    assert [d.strategy_code for d in ev_perp.passed_decisions] == ["2B"]
    assert not any("Has Binance Spot" in b for b in ev_perp.passed_decisions[0].badges)

    # With Spot passes 2B WITH quality badge
    ev_spot = evaluate_signal(sig, has_binance_futures=True, has_binance_spot=True)
    assert ev_spot.passed
    d2b = ev_spot.passed_decisions[0]
    assert d2b.direction == "LONG"
    assert d2b.limit_price == pytest.approx(0.36118 * 0.96, rel=1e-4)
    assert any("Has Binance Spot" in b for b in d2b.badges)


def test_hard_stop_filters():
    ts = datetime(2026, 12, 20, 14, 0, 0, tzinfo=timezone.utc)

    # 1. activity disabled
    sig_act = parse_cextrack_message(ACTIVITY_ALERT, timestamp_utc=ts)
    assert sig_act is not None
    ev_act = evaluate_signal(sig_act, has_binance_futures=True, has_binance_spot=True)
    assert not ev_act.passed
    assert any("activity" in r for r in ev_act.global_rejection_reasons)

    # 2. Vol/Vol24h >= 20%
    spike_txt = """🎰 #TEST buying 🔫 5.0M USDT in 10 min (25%) on Binance Futures
P: 1.00 ⬆️ (5.0%)
Vol 24h: 20.0M USDT
Last 12 h ago #CEXTrack"""
    sig_spike = parse_cextrack_message(spike_txt, timestamp_utc=ts)
    assert sig_spike is not None
    ev_spike = evaluate_signal(sig_spike, has_binance_futures=True, has_binance_spot=True)
    assert not ev_spike.passed
    assert any("Vol/Vol24h" in r for r in ev_spike.global_rejection_reasons)

    # 3. 1-5 min window rejected by 1B, allowed by 1A
    fast_txt = """🎰 #FAST buying 🔫 2.0M USDT in 3 min (5%) on Binance Futures
P: 2.00 ⬆️ (2.5%)
Vol 24h: 40.0M USDT
Last 12 h ago #CEXTrack"""
    sig_fast = parse_cextrack_message(fast_txt, timestamp_utc=ts)
    assert sig_fast is not None
    ev_fast = evaluate_signal(sig_fast, has_binance_futures=True, has_binance_spot=True)
    assert [d.strategy_code for d in ev_fast.passed_decisions] == ["1A"]
    assert [d.strategy_code for d in ev_fast.rejected_decisions] == ["1B"]

    # 4. |dP| >= 15% rejected by 2B
    crash_txt = """🎰 #DUMP selling 🧨 3.0M USDT in 10 min (8%) on Binance Futures
P: 1.00 ⬇️ (-18.5%)
Vol 24h: 40.0M USDT
Last 12 h ago #CEXTrack"""
    sig_crash = parse_cextrack_message(crash_txt, timestamp_utc=ts)
    assert sig_crash is not None
    ev_crash = evaluate_signal(sig_crash, has_binance_futures=True, has_binance_spot=True)
    assert not ev_crash.passed
    assert any("|dP|" in r for r in ev_crash.rejected_decisions[0].rejection_reasons)


def test_deduplicator_and_spot_perp_combo():
    dedup = SignalDeduplicator(window_sec=600)
    t0 = datetime(2026, 12, 20, 15, 0, 0, tzinfo=timezone.utc)

    spot_msg = """🎰 #ETH buying 🔫 4.0M USDT in 10 min (5%) on Binance
P: 3000 ⬆️ (2.0%)
Vol 24h: 100.0M USDT
Last 5 h ago #CEXTrack"""
    fut_msg = """🎰 #ETH buying 🔫 5.0M USDT in 10 min (5%) on Binance Futures
P: 3001 ⬆️ (2.1%)
Vol 24h: 120.0M USDT
Last 5 h ago #CEXTrack"""

    s_spot = parse_cextrack_message(spot_msg, timestamp_utc=t0)
    s_fut1 = parse_cextrack_message(fut_msg, timestamp_utc=t0 + timedelta(minutes=2))
    s_fut2 = parse_cextrack_message(fut_msg, timestamp_utc=t0 + timedelta(minutes=5))
    s_fut3 = parse_cextrack_message(fut_msg, timestamp_utc=t0 + timedelta(minutes=13))
    assert s_spot and s_fut1 and s_fut2 and s_fut3

    is_dup0, _ = dedup.check_and_record(s_spot)
    assert not is_dup0

    is_dup1, is_combo1 = dedup.check_and_record(s_fut1)
    assert not is_dup1
    assert is_combo1
    assert s_fut1.is_spot_and_perp

    is_dup2, _ = dedup.check_and_record(s_fut2)
    assert is_dup2

    is_dup3, _ = dedup.check_and_record(s_fut3)
    assert not is_dup3


def _mk_klines(start_dt: datetime, bars: list[tuple[float, float, float, float]]) -> list[Kline]:
    base_ms = int(start_dt.timestamp() * 1000)
    out = []
    for i, (o, h, l, c) in enumerate(bars):
        ot = base_ms + i * 60_000
        out.append(Kline(ot, o, h, l, c, 1000.0, ot + 59_999))
    return out


def test_paper_trader_lifecycle_tp_sl_timeout_expired_and_csv(tmp_path: Path):
    db_path = tmp_path / "paper.db"
    csv_path = tmp_path / "paper.csv"
    storage = Storage(db_path, csv_path)

    cfg = Config(
        tg_api_id=0,
        tg_api_hash="",
        tg_phone="",
        tg_session_name="data/test",
        source_channel=1269133096,
        notify_bot_token="",
        notify_chat_id="",
        equity_usdt=1000.0,
        leverage=10.0,
        margin_pct=4.0,
        enabled_strategies={"1A", "1B", "2B"},
        poll_interval_sec=15,
        db_path=db_path,
        csv_path=csv_path,
        log_all_signals=True,
        timezone_name="Europe/Berlin",
    )

    t0 = datetime(2026, 12, 20, 10, 0, 15, tzinfo=timezone.utc)
    start_bar_dt = datetime.fromtimestamp(next_full_minute_ms(t0) / 1000.0, tz=timezone.utc)

    # 1. SHORT 1A -> FILLED on bar 1 -> TP on bar 3
    tr_tp = storage.create_trade(
        signal_id=None,
        strategy_code="1A",
        symbol="SOL",
        pair="SOLUSDT",
        direction="SHORT",
        signal_time_utc=t0,
        alert_price=100.0,
        live_price_at_signal=100.2,
        limit_price=102.0,
        tp_price=96.9,
        sl_price=107.1,
        expires_at_utc=start_bar_dt + timedelta(minutes=30),
        margin_usd=cfg.margin_usd,
        notional_usd=cfg.notional_usd,
        leverage=cfg.leverage,
        funding_rate=0.0001,
        badges=[],
    )
    kl_tp = _mk_klines(
        start_bar_dt,
        [
            (100.5, 101.5, 100.0, 101.0),  # bar 0: not filled
            (101.0, 102.5, 100.8, 101.8),  # bar 1: filled at 102.0
            (101.8, 102.0, 99.0, 99.5),    # bar 2: open
            (99.5, 100.0, 96.5, 97.0),     # bar 3: TP hit (96.9)
        ],
    )
    st, fill_dt = evaluate_pending_limit(tr_tp, kl_tp, start_bar_dt + timedelta(minutes=5))
    assert st == "FILLED" and fill_dt == start_bar_dt + timedelta(minutes=1)
    tr_tp = storage.mark_filled(tr_tp.id, fill_dt, fill_dt + timedelta(minutes=180))
    outcome = evaluate_open_trade(tr_tp, kl_tp, start_bar_dt + timedelta(minutes=5))
    assert outcome is not None
    c_st, c_dt, ex_p, gross, fee, net, roe, pnl = outcome
    assert c_st == "TP"
    assert gross == pytest.approx(5.0, abs=1e-3)
    assert fee == pytest.approx(0.04)
    assert net == pytest.approx(4.96, abs=1e-3)
    assert roe == pytest.approx(49.6, abs=1e-2)
    assert pnl == pytest.approx(40.0 * 0.496, abs=1e-2)
    storage.mark_closed(
        tr_tp.id,
        status=c_st,
        closed_at_utc=c_dt,
        exit_price=ex_p,
        gross_pnl_pct=gross,
        fee_pct=fee,
        net_pnl_pct=net,
        roe_pct=roe,
        pnl_usd=pnl,
    )

    # 2. Conservative same-candle TP+SL -> SL wins
    tr_sl = storage.create_trade(
        signal_id=None,
        strategy_code="1B",
        symbol="ETH",
        pair="ETHUSDT",
        direction="SHORT",
        signal_time_utc=t0,
        alert_price=100.0,
        live_price_at_signal=100.0,
        limit_price=103.0,
        tp_price=96.82,
        sl_price=108.15,
        expires_at_utc=start_bar_dt + timedelta(minutes=30),
        margin_usd=40.0,
        notional_usd=400.0,
        leverage=10.0,
        funding_rate=0.0,
        badges=[],
    )
    tr_sl = storage.mark_filled(tr_sl.id, start_bar_dt, start_bar_dt + timedelta(minutes=360))
    kl_both = _mk_klines(
        start_bar_dt,
        [
            (103.0, 103.5, 102.5, 103.0),  # fill bar
            (103.0, 109.0, 95.0, 98.0),    # touches BOTH SL and TP -> SL must win
        ],
    )
    out_sl = evaluate_open_trade(tr_sl, kl_both, start_bar_dt + timedelta(minutes=3))
    assert out_sl is not None
    assert out_sl[0] == "SL"
    assert out_sl[4] == pytest.approx(0.10)
    assert out_sl[5] == pytest.approx(-5.10, abs=1e-3)
    storage.mark_closed(
        tr_sl.id,
        status=out_sl[0],
        closed_at_utc=out_sl[1],
        exit_price=out_sl[2],
        gross_pnl_pct=out_sl[3],
        fee_pct=out_sl[4],
        net_pnl_pct=out_sl[5],
        roe_pct=out_sl[6],
        pnl_usd=out_sl[7],
    )

    # 3. EXPIRED limit order
    tr_exp = storage.create_trade(
        signal_id=None,
        strategy_code="2B",
        symbol="DOGE",
        pair="DOGEUSDT",
        direction="LONG",
        signal_time_utc=t0,
        alert_price=1.0,
        live_price_at_signal=1.0,
        limit_price=0.96,
        tp_price=1.0176,
        sl_price=0.912,
        expires_at_utc=start_bar_dt + timedelta(minutes=30),
        margin_usd=40.0,
        notional_usd=400.0,
        leverage=10.0,
        funding_rate=0.0,
        badges=[],
    )
    kl_miss = _mk_klines(start_bar_dt, [(0.99, 1.01, 0.98, 1.00)] * 30)
    exp_st, exp_dt = evaluate_pending_limit(tr_exp, kl_miss, start_bar_dt + timedelta(minutes=31))
    assert exp_st == "EXPIRED" and exp_dt is not None
    storage.mark_expired(tr_exp.id, exp_dt)

    # 4. TIMEOUT trade
    tr_to = storage.create_trade(
        signal_id=None,
        strategy_code="1A",
        symbol="ARB",
        pair="ARBUSDT",
        direction="SHORT",
        signal_time_utc=t0,
        alert_price=1.0,
        live_price_at_signal=1.0,
        limit_price=1.02,
        tp_price=0.969,
        sl_price=1.071,
        expires_at_utc=start_bar_dt + timedelta(minutes=30),
        margin_usd=40.0,
        notional_usd=400.0,
        leverage=10.0,
        funding_rate=0.0,
        badges=[],
    )
    tr_to = storage.mark_filled(tr_to.id, start_bar_dt, start_bar_dt + timedelta(minutes=3))
    kl_to = _mk_klines(
        start_bar_dt,
        [
            (1.02, 1.025, 1.015, 1.02),
            (1.02, 1.03, 1.00, 1.01),
            (1.01, 1.02, 1.00, 1.005),
            (1.005, 1.01, 0.995, 1.00),  # timeout bar at +3m
        ],
    )
    out_to = evaluate_open_trade(tr_to, kl_to, start_bar_dt + timedelta(minutes=4))
    assert out_to is not None
    assert out_to[0] == "TIMEOUT"
    assert out_to[4] == pytest.approx(0.07)
    storage.mark_closed(
        tr_to.id,
        status=out_to[0],
        closed_at_utc=out_to[1],
        exit_price=out_to[2],
        gross_pnl_pct=out_to[3],
        fee_pct=out_to[4],
        net_pnl_pct=out_to[5],
        roe_pct=out_to[6],
        pnl_usd=out_to[7],
    )

    # Verify SQLite stats & CSV export
    stats = storage.get_stats()
    assert stats["overall"]["closed"] == 3
    assert stats["overall"]["tp"] == 1
    assert stats["overall"]["sl"] == 1
    assert stats["overall"]["timeout"] == 1
    assert stats["overall"]["expired"] == 1
    assert stats["overall"]["pure_wr"] == pytest.approx(50.0)

    assert csv_path.exists()
    with open(csv_path, "r", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 4
    assert [r["status"] for r in rows] == ["TP", "SL", "EXPIRED", "TIMEOUT"]

    # Dry-run notifier should succeed without token
    notifier = TelegramNotifier("", "")
    assert asyncio.run(notifier.send("<b>Test dry-run</b>")) is True
    storage.close()


def test_real_result_json_messages_parse_cleanly():
    result_json = Path("/workspace/crypto_data/result.json")
    if not result_json.exists():
        pytest.skip("Local /workspace/crypto_data/result.json not present")

    with open(result_json, "r", encoding="utf-8") as f:
        data = json.load(f)

    # Sample the last 500 messages from the real channel export
    tail = data.get("messages", [])[-500:]
    cex_count = 0
    parsed_count = 0
    for m in tail:
        if m.get("type") != "message":
            continue
        txt = flatten_telegram_text(m.get("text", ""))
        if "#CEXTrack" not in txt:
            continue
        cex_count += 1
        sig = parse_cextrack_message(txt, message_id=m.get("id"))
        if sig is not None:
            parsed_count += 1

    assert cex_count > 50
    assert parsed_count / cex_count > 0.95


# ---------------------------------------------------------------------------
# Reliability upgrades: notifier retries + 30-minute catch-up
# ---------------------------------------------------------------------------

import aiohttp  # noqa: E402

import notifier as notifier_mod  # noqa: E402
from main import SignalProcessor  # noqa: E402
from paper_trader import PaperTrader  # noqa: E402


class _FakeResp:
    def __init__(self, status: int, body: str = "{}", headers=None):
        self.status = status
        self._body = body
        self.headers = headers or {}

    async def text(self):
        return self._body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class _FakeSession:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.calls = 0
        self.closed = False

    def post(self, url, json=None):
        self.calls += 1
        out = self.outcomes.pop(0)
        if isinstance(out, Exception):
            raise out
        return out

    async def close(self):
        self.closed = True


@pytest.fixture
def no_sleep(monkeypatch):
    sleeps = []

    async def _fake_sleep(sec):
        sleeps.append(sec)

    monkeypatch.setattr(notifier_mod.asyncio, "sleep", _fake_sleep)
    return sleeps


def _notifier_with(outcomes):
    n = TelegramNotifier("123:abc", "42")
    sess = _FakeSession(outcomes)
    n._session = sess

    async def _start():
        if n._session is None:
            n._session = sess  # reconnect keeps the same scripted outcomes

    n.start = _start  # type: ignore[assignment]
    return n, sess


def test_notifier_retries_after_network_error(no_sleep):
    n, sess = _notifier_with([aiohttp.ClientConnectionError("wifi down"), _FakeResp(200)])
    assert asyncio.run(n.send("<b>EXPIRED #1</b>")) is True
    assert no_sleep == [1.0]


def test_notifier_handles_429_retry_after_and_5xx(no_sleep):
    n, _ = _notifier_with([
        _FakeResp(429, '{"ok":false,"parameters":{"retry_after":5}}'),
        _FakeResp(502, "bad gateway"),
        _FakeResp(200),
    ])
    assert asyncio.run(n.send("<b>FILLED</b>")) is True
    assert no_sleep == [5.0, 3.0]


def test_notifier_gives_up_after_max_attempts_and_no_retry_on_400(no_sleep):
    n, _ = _notifier_with([asyncio.TimeoutError()] * 4)
    assert asyncio.run(n.send("<b>x</b>")) is False
    assert no_sleep == [1.0, 3.0, 8.0]

    n2, sess2 = _notifier_with([_FakeResp(400, "chat not found")])
    assert asyncio.run(n2.send("<b>x</b>")) is False
    assert sess2.calls == 1
    assert no_sleep == [1.0, 3.0, 8.0]


class _FakeMsg:
    def __init__(self, mid, dt, text):
        self.id = mid
        self.date = dt
        self.raw_text = text
        self.message = text


class _FakeTG:
    def __init__(self, msgs):
        self.msgs = sorted(msgs, key=lambda m: m.date, reverse=True)

    async def iter_messages(self, entity, limit=500):
        for m in self.msgs[:limit]:
            yield m


class _FakeBinance:
    futures_symbols = {}

    def resolve_futures_pair(self, symbol):
        return f"{symbol}USDT"

    def has_binance_spot(self, symbol):
        return symbol != "USAR"

    def round_price(self, pair, price):
        return round(price, 7)

    async def get_premium_index(self, pair):
        return None


def _mk_config(tmp_path, log_all=True):
    return Config(
        tg_api_id=0, tg_api_hash="", tg_phone="", tg_session_name="data/test",
        source_channel=1269133096, notify_bot_token="", notify_chat_id="",
        equity_usdt=1000.0, leverage=10.0, margin_pct=4.0,
        enabled_strategies={"1A", "1B", "2B"}, poll_interval_sec=15,
        db_path=tmp_path / "p.db", csv_path=tmp_path / "p.csv",
        log_all_signals=log_all, timezone_name="Europe/Berlin",
        catchup_minutes=30,
    )


ZIL_ALERT = """🎰 #ZIL buying 🔫 5.61M USDT in 15 min (10%) on [Binance Futures](https://www.binance.com/en/futures/ZILUSDT)
P: 0.0012656 ⬆️ (5.36%)
Vol 24h: 61.59M USDT
Last 11 h ago #CEXTrack"""


def _count(storage, table):
    return storage._conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]


def test_catchup_dedup_and_signal_time_anchor(tmp_path):
    cfg = _mk_config(tmp_path)
    storage = Storage(cfg.db_path, cfg.csv_path)
    binance = _FakeBinance()
    notifier = TelegramNotifier("", "")
    trader = PaperTrader(cfg, storage, binance, notifier)
    proc = SignalProcessor(cfg, storage, binance, trader)

    now = datetime(2026, 12, 24, 11, 30, tzinfo=timezone.utc)
    seen_dt = now - timedelta(minutes=25)
    missed_dt = now - timedelta(minutes=12)   # ZIL alert missed while laptop slept
    old_dt = now - timedelta(minutes=45)      # older than 30 min -> must be ignored

    # Message 100 was already handled live before sleep.
    asyncio.run(proc.handle(100, BUYING_PASS_1A_1B, seen_dt))
    trades_before = _count(storage, "paper_trades")

    tg = _FakeTG([
        _FakeMsg(100, seen_dt, BUYING_PASS_1A_1B),
        _FakeMsg(101, missed_dt, ZIL_ALERT),
        _FakeMsg(99, old_dt, ZIL_ALERT.replace("#ZIL", "#EGLD")),
        _FakeMsg(102, now - timedelta(minutes=5), "hello world"),
    ])
    processed = asyncio.run(proc.catch_up(tg, None, "test", now_utc=now))
    assert processed == 1

    rows = storage._conn.execute("SELECT message_id FROM signals ORDER BY id").fetchall()
    assert [r[0] for r in rows] == [100, 101]

    zil = storage._conn.execute(
        "SELECT * FROM paper_trades WHERE symbol = 'ZIL' ORDER BY strategy_code"
    ).fetchall()
    assert [r["strategy_code"] for r in zil] == ["1A", "1B"]
    for r in zil:
        assert datetime.fromisoformat(r["signal_time_utc"]) == missed_dt
        # expiry anchored to alert time (next full minute + 30m), not to catch-up time
        exp = datetime.fromisoformat(r["expires_at_utc"])
        assert exp == missed_dt.replace(second=0) + timedelta(minutes=31)
    assert zil[0]["limit_price"] == pytest.approx(0.0012909, abs=1e-7)

    # Second catch-up: everything already seen -> no duplicates
    total_trades = _count(storage, "paper_trades")
    assert total_trades == trades_before + 2
    assert asyncio.run(proc.catch_up(tg, None, "test2", now_utc=now)) == 0
    assert _count(storage, "paper_trades") == total_trades
    assert _count(storage, "signals") == 2

    # Live duplicate delivery of the same message id is ignored too
    assert asyncio.run(proc.handle(101, ZIL_ALERT, missed_dt)) is False
    assert _count(storage, "paper_trades") == total_trades
    storage.close()


def test_catchup_without_log_all_signals_no_duplicates(tmp_path):
    cfg = _mk_config(tmp_path, log_all=False)
    storage = Storage(cfg.db_path, cfg.csv_path)
    binance = _FakeBinance()
    trader = PaperTrader(cfg, storage, binance, TelegramNotifier("", ""))
    proc = SignalProcessor(cfg, storage, binance, trader)
    now = datetime(2026, 12, 24, 11, 30, tzinfo=timezone.utc)
    rej_dt = now - timedelta(minutes=10)
    # USAR is rejected (perp-only) and not written to signals when LOG_ALL_SIGNALS=false
    asyncio.run(proc.handle(200, USAR_ALERT, rej_dt))
    assert _count(storage, "signals") == 0
    tg = _FakeTG([_FakeMsg(200, rej_dt, USAR_ALERT)])
    assert asyncio.run(proc.catch_up(tg, None, "test", now_utc=now)) == 0
    storage.close()


def test_catchup_replays_seen_alert_for_10min_dedup(tmp_path):
    cfg = _mk_config(tmp_path)
    storage = Storage(cfg.db_path, cfg.csv_path)
    binance = _FakeBinance()
    trader = PaperTrader(cfg, storage, binance, TelegramNotifier("", ""))
    proc = SignalProcessor(cfg, storage, binance, trader)
    now = datetime(2026, 12, 24, 11, 30, tzinfo=timezone.utc)
    first = now - timedelta(minutes=15)
    repeat = now - timedelta(minutes=10)
    # Simulate restart: message 300 handled before restart (stored), dedup state lost.
    asyncio.run(proc.handle(300, ZIL_ALERT, first))
    proc2 = SignalProcessor(cfg, storage, binance, trader)
    tg = _FakeTG([_FakeMsg(300, first, ZIL_ALERT), _FakeMsg(301, repeat, ZIL_ALERT)])
    asyncio.run(proc2.catch_up(tg, None, "restart", now_utc=now))
    n_zil = storage._conn.execute("SELECT COUNT(*) FROM paper_trades WHERE symbol='ZIL'").fetchone()[0]
    assert n_zil == 2  # only the first alert opened 1A+1B; the repeat is a 10-min duplicate
    row = storage._conn.execute("SELECT rejection_reasons FROM signals WHERE message_id=301").fetchone()
    assert "Duplicate" in row[0]
    storage.close()
