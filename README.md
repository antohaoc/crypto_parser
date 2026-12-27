# CryptoAttack USDT.P 2026 — Stage 1 Bot (Signal Filter + Paper Trader)

> **Status:** Early v1 release — currently in testing (paper-trading mode only). Not financial advice.

An automated `Telethon` listener for a crypto activity channel, built from a backtest of historical JSON signal logs (2022–2026, with practical focus on 2026) combined with live trading observations, results, and notes. In real time, the bot:
1. Parses `#CEXTrack` alerts (including 10-minute duplicate consolidation and `Spot+Perp` tagging).
2. Checks each coin via the public Binance API (Binance Spot listing, tick size, current funding rate, and Mark Price — **no Binance API keys required**).
3. Selects qualifying setups using the 2026 model (**1A**, **1B**, **2B**) and filters out toxic traps (Perp-only shorts, non-crypto `TRADIFI_PERPETUAL` stock perps such as `USARUSDT`/`MPUSDT`/`CRMLUSDT`, `activity` alerts, `Vol/24h >= 20%`, `1–5m` windows, `|dP| >= 15%`).
4. Sends ready-to-use trade levels to Telegram (Limit / TP / SL / 60m limit expiry / 10x leverage margin sizing).
5. Runs automated **Paper Trading** against live 1-minute Binance USDⓈ-M Futures candles and stores full statistics in SQLite (`data/paper_trades.db`) and CSV (`data/paper_trades.csv`).

---

## Required Personal Configuration Before Running

This repository contains **no** personal keys, Telegram sessions, or trade databases. Before running the bot, copy `.env.example` to `.env` and fill in your own values:

| `.env` Variable | Required? | What to Enter & Where to Get It |
| :--- | :--- | :--- |
| `TG_API_ID` | Yes | Your `api_id` from [my.telegram.org](https://my.telegram.org) → *API development tools* |
| `TG_API_HASH` | Yes | Your `api_hash` from [my.telegram.org](https://my.telegram.org) |
| `TG_PHONE` | Yes | Your Telegram phone number in international format (`+...`) |
| `SOURCE_CHANNEL` | Yes | Source channel ID (pre-filled with `-1001269133096` for `Data \| CryptoAttack 🤖`) |
| `NOTIFY_BOT_TOKEN` | Recommended | Token for your notification bot from `@BotFather` (leave empty to print to console) |
| `NOTIFY_CHAT_ID` | Recommended | Your Telegram Chat ID (get it from `@userinfobot` after sending `/start` to your bot) |
| `EQUITY_USDT` / `TIMEZONE` | Optional | Paper-trading account equity for margin sizing (default `1000`) and your local timezone |

> **Security note:** `.env`, `*.session*` (your Telegram login session), and `data/` are already listed in `.gitignore` — never commit or upload them to GitHub.

---

## Active Strategies (10x Leverage Sizing)

| Code | Signal | Entry (Limit, 60m Expiry) | TP / SL | Timeout | Hard Filters |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **1A** | `buying` | SHORT at `+2%` above alert price | 5% / 5% | 3 h | Has Binance Spot, alert vol `$1M–$10M`, `Vol/24h < 20%` |
| **1B** | `buying` | SHORT at `+3%` above alert price | 6% / 5% | 6 h | Has Binance Spot, alert vol `$1M–$10M`, `Vol/24h < 20%`, window `6–15m` |
| **2B** | `selling` | LONG at `-4%` below alert price | 6% / 5% | 3 h | All crypto USDT.P, `Vol/24h < 20%`, window `6–15m`, `\|dP\| < 15%` |

*(Non-crypto `TRADIFI_PERPETUAL` stock perpetuals — e.g., `USARUSDT`, `MPUSDT`, `CRMLUSDT` — are excluded for now, as they behave differently from crypto perpetuals. The Paper Trader models real Binance USDT.P fees: `0.04%` on TP, `0.10%` on SL, `0.07%` on timeout; if both TP and SL are touched within the same 1m candle, SL is counted conservatively. Both `1A` and `1B` are tracked equally in per-strategy stats, while the headline Paper total counts at most one trade per alert/coin — averaging both legs when both fill on the same alert.)*

---

## Quick Setup (3 Minutes)

### 1. Install Dependencies (Python 3.10+)
```bash
python3 -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Get Telegram Credentials
1. **`TG_API_ID` & `TG_API_HASH`** (used to read the channel via your account):
   - Go to [my.telegram.org](https://my.telegram.org) → **API development tools** → create an app (any name) → copy `api_id` and `api_hash`.
2. **`NOTIFY_BOT_TOKEN` & `NOTIFY_CHAT_ID`** (for Telegram notifications):
   - Create a bot via `@BotFather` using `/newbot` and copy the token.
   - Send `/start` to your new bot.
   - Find your `CHAT_ID` via `@userinfobot` (or open `https://api.telegram.org/bot<TOKEN>/getUpdates`).
   - *(If `NOTIFY_BOT_TOKEN` is left blank, the bot runs in dry-run mode and logs notifications to the console.)*

### 3. Create `.env`
```bash
cp .env.example .env
```
Open `.env` and fill in `TG_API_ID`, `TG_API_HASH`, `TG_PHONE`, `NOTIFY_BOT_TOKEN`, and `NOTIFY_CHAT_ID`. Optionally adjust `EQUITY_USDT`, `LEVERAGE`, and `MARGIN_PCT`.

---

## Running & Commands

### Replay Against a Telegram Export (No Telegram Keys Needed)
```bash
python main.py --replay path/to/result.json --days 14
```

### Live Run (Stage 1 — Real-Time Listener + Paper Trader)
```bash
python main.py
```
On first launch, Telethon will prompt for a one-time Telegram login code and save the session to `data/cryptoattack_session.session`.

### View Paper-Trading Statistics
```bash
python main.py --stats
```

---

## Running 24/7 on a VPS

### Option A: Using `screen`
```bash
screen -S cryptoattack
source .venv/bin/activate
python main.py
# Detach without stopping: Ctrl+A, then D
# Reattach: screen -r cryptoattack
```

### Option B: `systemd` Service (`/etc/systemd/system/cryptoattack-bot.service`)
```ini
[Unit]
Description=CryptoAttack Stage 1 Paper Bot
After=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/cryptoattack_bot
ExecStart=/opt/cryptoattack_bot/.venv/bin/python /opt/cryptoattack_bot/main.py
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```
```bash
sudo systemctl daemon-reload
sudo systemctl enable --now cryptoattack-bot
sudo journalctl -u cryptoattack-bot -f
```

---

## Missed-Alert Catch-Up (Restart / Sleep)

If your laptop went to sleep or the bot was stopped, on startup it automatically fetches channel history from the last `CATCHUP_MINUTES` minutes (default `30`; set `0` to disable) and processes missed alerts in chronological order. The same check runs every `CATCHUP_INTERVAL_SEC` seconds (default `60`) and right after waking from sleep. Already-handled messages (tracked by `message_id` in SQLite) are skipped to prevent duplicate signals or trades.

Trade timing is always anchored to the **original alert timestamp**: the limit order stays valid for 60 minutes from the alert, and if price already hit the limit, TP, or SL during the missed window, the paper trader evaluates it accurately from 1-minute candles starting at the alert time. Alerts older than `CATCHUP_MINUTES` are ignored.

## Notification Retries

On transient network failures (Wi-Fi drops, waking from sleep), Telegram notifications are automatically retried up to `NOTIFY_MAX_ATTEMPTS` times (default `4`, with `1s`, `3s`, and `8s` backoff; HTTP `429` responses respect Telegram's `retry_after`). Every retry attempt is logged.

## Updating Without Losing Data

Release updates exclude `.env`, session files (`*.session`), and the `data/` directory. Unpacking over an existing folder preserves your API keys, Telegram session, and paper-trading history. Stop the bot (`Ctrl+C`) before updating.

---

## Changelog

### v1.1 — 2026-12-27
- **Updated:** Increased limit order expiry window from `30m` to `60m` across all active strategies (`1A`, `1B`, `2B`) and expanded pending-order candle fetch coverage accordingly.
- **Updated:** Deduplicated headline Paper Trading statistics (`--stats` and Telegram summaries) to count at most **1 trade per alert/coin** (equal-weight average when both `1A` and `1B` fill on the same alert), while preserving full per-strategy breakdowns for `1A`, `1B`, and `2B`.
- **Added:** Unit test coverage for `60m` limit expiry, concurrent `1A`+`1B` tracking, and headline stats deduplication (`21` tests passing).

### v1.0 — 2026-12-24
- **Added:** Initial Stage 1 release — real-time `Telethon` listener, Binance USDT.P filter (`1A`, `1B`, `2B`), automated 1m-candle Paper Trader, missed-alert catch-up, and Telegram notification retries.

---

## License

This project is licensed under the [MIT License](LICENSE).
