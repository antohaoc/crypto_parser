"""Configuration loader for CryptoAttack Stage 1 Bot."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Set, Union

from dotenv import load_dotenv


def _parse_bool(val: str | None, default: bool = True) -> bool:
    if val is None:
        return default
    return val.strip().lower() in ("1", "true", "yes", "y", "on")


def _parse_channel(val: str) -> Union[int, str]:
    raw = val.strip()
    if raw.lstrip("-").isdigit():
        return int(raw)
    return raw


@dataclass(frozen=True)
class Config:
    tg_api_id: int
    tg_api_hash: str
    tg_phone: str
    tg_session_name: str
    source_channel: Union[int, str]

    notify_bot_token: str
    notify_chat_id: str

    equity_usdt: float
    leverage: float
    margin_pct: float
    enabled_strategies: Set[str]

    poll_interval_sec: int
    db_path: Path
    csv_path: Path
    log_all_signals: bool
    timezone_name: str
    exchange_info_refresh_hours: float = 6.0
    catchup_minutes: int = 30
    catchup_interval_sec: int = 60
    notify_max_attempts: int = 4

    @property
    def margin_usd(self) -> float:
        return self.equity_usdt * (self.margin_pct / 100.0)

    @property
    def notional_usd(self) -> float:
        return self.margin_usd * self.leverage

    @classmethod
    def from_env(cls, env_file: str | Path | None = None) -> "Config":
        if env_file:
            load_dotenv(env_file, override=False)
        else:
            load_dotenv(override=False)

        api_id_raw = os.getenv("TG_API_ID", "0").strip()
        try:
            tg_api_id = int(api_id_raw) if api_id_raw else 0
        except ValueError:
            tg_api_id = 0

        enabled_raw = os.getenv("ENABLED_STRATEGIES", "1A,1B,2B")
        enabled = {s.strip().upper() for s in enabled_raw.split(",") if s.strip()}

        return cls(
            tg_api_id=tg_api_id,
            tg_api_hash=os.getenv("TG_API_HASH", "").strip(),
            tg_phone=os.getenv("TG_PHONE", "").strip(),
            tg_session_name=os.getenv("TG_SESSION_NAME", "data/cryptoattack_session").strip(),
            source_channel=_parse_channel(os.getenv("SOURCE_CHANNEL", "1269133096")),
            notify_bot_token=os.getenv("NOTIFY_BOT_TOKEN", "").strip(),
            notify_chat_id=os.getenv("NOTIFY_CHAT_ID", "").strip(),
            equity_usdt=float(os.getenv("EQUITY_USDT", "1000")),
            leverage=float(os.getenv("LEVERAGE", "10")),
            margin_pct=float(os.getenv("MARGIN_PCT", "4.0")),
            enabled_strategies=enabled,
            poll_interval_sec=max(5, int(os.getenv("POLL_INTERVAL_SEC", "15"))),
            db_path=Path(os.getenv("DB_PATH", "data/paper_trades.db")),
            csv_path=Path(os.getenv("CSV_PATH", "data/paper_trades.csv")),
            log_all_signals=_parse_bool(os.getenv("LOG_ALL_SIGNALS", "true"), default=True),
            timezone_name=os.getenv("TIMEZONE", "Europe/Berlin").strip() or "Europe/Berlin",
            exchange_info_refresh_hours=float(os.getenv("EXCHANGE_INFO_REFRESH_HOURS", "6.0")),
            catchup_minutes=max(0, int(os.getenv("CATCHUP_MINUTES", "30") or 0)),
            catchup_interval_sec=max(15, int(os.getenv("CATCHUP_INTERVAL_SEC", "60") or 60)),
            notify_max_attempts=max(1, int(os.getenv("NOTIFY_MAX_ATTEMPTS", "4") or 4)),
        )
