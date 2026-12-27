"""SQLite persistence + automatic CSV export for signals and paper trades."""

from __future__ import annotations

import csv
import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from parser import CexTrackSignal

TRADE_COLUMNS = [
    "id",
    "signal_id",
    "strategy_code",
    "symbol",
    "pair",
    "direction",
    "status",
    "signal_time_utc",
    "alert_price",
    "live_price_at_signal",
    "limit_price",
    "tp_price",
    "sl_price",
    "expires_at_utc",
    "filled_at_utc",
    "timeout_at_utc",
    "closed_at_utc",
    "exit_price",
    "gross_pnl_pct",
    "fee_pct",
    "net_pnl_pct",
    "roe_pct",
    "pnl_usd",
    "margin_usd",
    "notional_usd",
    "leverage",
    "funding_rate",
    "badges",
    "created_at_utc",
    "updated_at_utc",
]


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class PaperTrade:
    id: int
    signal_id: Optional[int]
    strategy_code: str
    symbol: str
    pair: str
    direction: str  # "SHORT" | "LONG"
    status: str  # PENDING_LIMIT | OPEN | TP | SL | TIMEOUT | EXPIRED
    signal_time_utc: str
    alert_price: float
    live_price_at_signal: Optional[float]
    limit_price: float
    tp_price: float
    sl_price: float
    expires_at_utc: str
    filled_at_utc: Optional[str]
    timeout_at_utc: Optional[str]
    closed_at_utc: Optional[str]
    exit_price: Optional[float]
    gross_pnl_pct: Optional[float]
    fee_pct: Optional[float]
    net_pnl_pct: Optional[float]
    roe_pct: Optional[float]
    pnl_usd: Optional[float]
    margin_usd: float
    notional_usd: float
    leverage: float
    funding_rate: Optional[float]
    badges: str
    created_at_utc: str
    updated_at_utc: str

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> "PaperTrade":
        return cls(**{col: row[col] for col in TRADE_COLUMNS})


class Storage:
    """SQLite storage with WAL mode and automatic CSV sync on every trade change."""

    def __init__(self, db_path: Path, csv_path: Path) -> None:
        self.db_path = Path(db_path)
        self.csv_path = Path(csv_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.csv_path.parent.mkdir(parents=True, exist_ok=True)

        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL;")
        self._conn.execute("PRAGMA foreign_keys=ON;")
        self._init_schema()

    def close(self) -> None:
        self._conn.close()

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_id INTEGER,
                timestamp_utc TEXT NOT NULL,
                symbol TEXT NOT NULL,
                pair TEXT NOT NULL,
                side TEXT NOT NULL,
                exchange TEXT NOT NULL,
                vol_usd REAL,
                window_min REAL,
                vol_pct REAL,
                vol_24h_usd REAL,
                vol_ratio_pct REAL,
                price REAL,
                price_change_pct REAL,
                last_ago_hours REAL,
                is_spot_and_perp INTEGER DEFAULT 0,
                has_binance_futures INTEGER DEFAULT 0,
                has_binance_spot INTEGER DEFAULT 0,
                live_price REAL,
                funding_rate REAL,
                passed INTEGER NOT NULL,
                matched_strategies TEXT,
                rejection_reasons TEXT,
                raw_text TEXT,
                created_at_utc TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS paper_trades (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                signal_id INTEGER REFERENCES signals(id),
                strategy_code TEXT NOT NULL,
                symbol TEXT NOT NULL,
                pair TEXT NOT NULL,
                direction TEXT NOT NULL,
                status TEXT NOT NULL,
                signal_time_utc TEXT NOT NULL,
                alert_price REAL NOT NULL,
                live_price_at_signal REAL,
                limit_price REAL NOT NULL,
                tp_price REAL NOT NULL,
                sl_price REAL NOT NULL,
                expires_at_utc TEXT NOT NULL,
                filled_at_utc TEXT,
                timeout_at_utc TEXT,
                closed_at_utc TEXT,
                exit_price REAL,
                gross_pnl_pct REAL,
                fee_pct REAL,
                net_pnl_pct REAL,
                roe_pct REAL,
                pnl_usd REAL,
                margin_usd REAL NOT NULL,
                notional_usd REAL NOT NULL,
                leverage REAL NOT NULL,
                funding_rate REAL,
                badges TEXT DEFAULT '',
                created_at_utc TEXT NOT NULL,
                updated_at_utc TEXT NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_trades_status ON paper_trades(status);
            CREATE INDEX IF NOT EXISTS idx_signals_ts ON signals(timestamp_utc);

            CREATE TABLE IF NOT EXISTS processed_messages (
                message_id INTEGER PRIMARY KEY,
                processed_at_utc TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_signals_msg ON signals(message_id);
            """
        )
        self._conn.commit()

    def is_message_processed(self, message_id: Optional[int]) -> bool:
        """True if this channel message_id was already handled (live or catch-up)."""
        if message_id is None:
            return False
        row = self._conn.execute(
            "SELECT 1 FROM processed_messages WHERE message_id = ? LIMIT 1", (int(message_id),)
        ).fetchone()
        if row:
            return True
        # Backward compatibility with databases created before processed_messages existed.
        row = self._conn.execute(
            "SELECT 1 FROM signals WHERE message_id = ? LIMIT 1", (int(message_id),)
        ).fetchone()
        return row is not None

    def mark_message_processed(self, message_id: Optional[int]) -> None:
        if message_id is None:
            return
        self._conn.execute(
            "INSERT OR IGNORE INTO processed_messages (message_id, processed_at_utc) VALUES (?, ?)",
            (int(message_id), _utc_now_iso()),
        )
        self._conn.commit()

    def log_signal(
        self,
        signal: CexTrackSignal,
        *,
        has_binance_futures: bool,
        has_binance_spot: bool,
        live_price: Optional[float],
        funding_rate: Optional[float],
        passed: bool,
        matched_strategies: List[str],
        rejection_reasons: List[str],
    ) -> int:
        cur = self._conn.execute(
            """
            INSERT INTO signals (
                message_id, timestamp_utc, symbol, pair, side, exchange,
                vol_usd, window_min, vol_pct, vol_24h_usd, vol_ratio_pct,
                price, price_change_pct, last_ago_hours, is_spot_and_perp,
                has_binance_futures, has_binance_spot, live_price, funding_rate,
                passed, matched_strategies, rejection_reasons, raw_text, created_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                signal.message_id,
                signal.timestamp_utc.isoformat(),
                signal.symbol,
                signal.pair,
                signal.side,
                signal.exchange,
                signal.vol_usd,
                signal.window_min,
                signal.vol_pct,
                signal.vol_24h_usd,
                signal.vol_ratio_pct,
                signal.price,
                signal.price_change_pct,
                signal.last_ago_hours,
                int(signal.is_spot_and_perp),
                int(has_binance_futures),
                int(has_binance_spot),
                live_price,
                funding_rate,
                int(passed),
                ",".join(matched_strategies),
                json.dumps(rejection_reasons, ensure_ascii=False),
                signal.raw_text,
                _utc_now_iso(),
            ),
        )
        self._conn.commit()
        return int(cur.lastrowid)

    def create_trade(
        self,
        *,
        signal_id: Optional[int],
        strategy_code: str,
        symbol: str,
        pair: str,
        direction: str,
        signal_time_utc: datetime,
        alert_price: float,
        live_price_at_signal: Optional[float],
        limit_price: float,
        tp_price: float,
        sl_price: float,
        expires_at_utc: datetime,
        margin_usd: float,
        notional_usd: float,
        leverage: float,
        funding_rate: Optional[float],
        badges: List[str],
    ) -> PaperTrade:
        now = _utc_now_iso()
        cur = self._conn.execute(
            """
            INSERT INTO paper_trades (
                signal_id, strategy_code, symbol, pair, direction, status,
                signal_time_utc, alert_price, live_price_at_signal,
                limit_price, tp_price, sl_price, expires_at_utc,
                margin_usd, notional_usd, leverage, funding_rate, badges,
                created_at_utc, updated_at_utc
            ) VALUES (?, ?, ?, ?, ?, 'PENDING_LIMIT', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                signal_id,
                strategy_code,
                symbol,
                pair,
                direction,
                signal_time_utc.isoformat(),
                alert_price,
                live_price_at_signal,
                limit_price,
                tp_price,
                sl_price,
                expires_at_utc.isoformat(),
                margin_usd,
                notional_usd,
                leverage,
                funding_rate,
                " | ".join(badges),
                now,
                now,
            ),
        )
        self._conn.commit()
        trade = self.get_trade(int(cur.lastrowid))
        assert trade is not None
        self.export_trades_csv()
        return trade

    def get_trade(self, trade_id: int) -> Optional[PaperTrade]:
        row = self._conn.execute("SELECT * FROM paper_trades WHERE id = ?", (trade_id,)).fetchone()
        return PaperTrade.from_row(row) if row else None

    def get_active_trades(self) -> List[PaperTrade]:
        rows = self._conn.execute(
            "SELECT * FROM paper_trades WHERE status IN ('PENDING_LIMIT', 'OPEN') ORDER BY id ASC"
        ).fetchall()
        return [PaperTrade.from_row(r) for r in rows]

    def mark_filled(
        self,
        trade_id: int,
        filled_at_utc: datetime,
        timeout_at_utc: datetime,
    ) -> PaperTrade:
        self._conn.execute(
            """
            UPDATE paper_trades
            SET status = 'OPEN', filled_at_utc = ?, timeout_at_utc = ?, updated_at_utc = ?
            WHERE id = ?
            """,
            (filled_at_utc.isoformat(), timeout_at_utc.isoformat(), _utc_now_iso(), trade_id),
        )
        self._conn.commit()
        trade = self.get_trade(trade_id)
        assert trade is not None
        self.export_trades_csv()
        return trade

    def mark_expired(self, trade_id: int, closed_at_utc: datetime) -> PaperTrade:
        self._conn.execute(
            """
            UPDATE paper_trades
            SET status = 'EXPIRED', closed_at_utc = ?, updated_at_utc = ?
            WHERE id = ?
            """,
            (closed_at_utc.isoformat(), _utc_now_iso(), trade_id),
        )
        self._conn.commit()
        trade = self.get_trade(trade_id)
        assert trade is not None
        self.export_trades_csv()
        return trade

    def mark_closed(
        self,
        trade_id: int,
        *,
        status: str,
        closed_at_utc: datetime,
        exit_price: float,
        gross_pnl_pct: float,
        fee_pct: float,
        net_pnl_pct: float,
        roe_pct: float,
        pnl_usd: float,
    ) -> PaperTrade:
        self._conn.execute(
            """
            UPDATE paper_trades
            SET status = ?, closed_at_utc = ?, exit_price = ?,
                gross_pnl_pct = ?, fee_pct = ?, net_pnl_pct = ?,
                roe_pct = ?, pnl_usd = ?, updated_at_utc = ?
            WHERE id = ?
            """,
            (
                status,
                closed_at_utc.isoformat(),
                exit_price,
                round(gross_pnl_pct, 4),
                round(fee_pct, 4),
                round(net_pnl_pct, 4),
                round(roe_pct, 4),
                round(pnl_usd, 4),
                _utc_now_iso(),
                trade_id,
            ),
        )
        self._conn.commit()
        trade = self.get_trade(trade_id)
        assert trade is not None
        self.export_trades_csv()
        return trade

    def export_trades_csv(self) -> Path:
        rows = self._conn.execute("SELECT * FROM paper_trades ORDER BY id ASC").fetchall()
        with open(self.csv_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(TRADE_COLUMNS)
            for row in rows:
                writer.writerow([row[col] for col in TRADE_COLUMNS])
        return self.csv_path

    def get_stats(self) -> Dict[str, Any]:
        rows = self._conn.execute(
            """
            SELECT t.*, s.message_id AS _msg_id
            FROM paper_trades t
            LEFT JOIN signals s ON s.id = t.signal_id
            ORDER BY t.id ASC
            """
        ).fetchall()
        trades = [PaperTrade.from_row({col: r[col] for col in TRADE_COLUMNS}) for r in rows]
        msg_ids: Dict[int, Optional[int]] = {int(r["id"]): r["_msg_id"] for r in rows}

        def _summarize(subset: List[PaperTrade]) -> Dict[str, Any]:
            closed = [t for t in subset if t.status in ("TP", "SL", "TIMEOUT")]
            tp = sum(1 for t in closed if t.status == "TP")
            sl = sum(1 for t in closed if t.status == "SL")
            to = sum(1 for t in closed if t.status == "TIMEOUT")
            expired = sum(1 for t in subset if t.status == "EXPIRED")
            open_cnt = sum(1 for t in subset if t.status == "OPEN")
            pending = sum(1 for t in subset if t.status == "PENDING_LIMIT")

            pure_wr = (100.0 * tp / (tp + sl)) if (tp + sl) else 0.0
            wins_usd = sum((t.pnl_usd or 0.0) for t in closed if (t.pnl_usd or 0.0) > 0)
            losses_usd = abs(sum((t.pnl_usd or 0.0) for t in closed if (t.pnl_usd or 0.0) < 0))
            pf = (wins_usd / losses_usd) if losses_usd > 0 else (99.0 if wins_usd > 0 else 0.0)
            total_pnl_usd = sum((t.pnl_usd or 0.0) for t in closed)
            avg_net_pct = (sum((t.net_pnl_pct or 0.0) for t in closed) / len(closed)) if closed else 0.0
            avg_roe_pct = (sum((t.roe_pct or 0.0) for t in closed) / len(closed)) if closed else 0.0

            return {
                "total": len(subset),
                "closed": len(closed),
                "tp": tp,
                "sl": sl,
                "timeout": to,
                "expired": expired,
                "open": open_cnt,
                "pending": pending,
                "pure_wr": round(pure_wr, 1),
                "profit_factor": round(pf, 2),
                "avg_net_pct": round(avg_net_pct, 2),
                "avg_roe_pct": round(avg_roe_pct, 1),
                "total_pnl_usd": round(total_pnl_usd, 2),
            }

        def _summarize_headline(subset: List[PaperTrade]) -> Dict[str, Any]:
            """Headline totals: at most one result per alert (msg_id) and coin.

            1A and 1B opened on the same alert are merged into one virtual trade whose
            PnL fields are the equal-weight average of its filled, closed legs.
            Trades without a message_id fall back to their own trade id (never merged).
            """
            groups: Dict[Tuple[Any, ...], List[PaperTrade]] = {}
            for t in subset:
                mid = msg_ids.get(t.id)
                if mid is None or int(mid) == 0:
                    key: Tuple[Any, ...] = ("trade", t.id, t.symbol)
                else:
                    key = ("msg", int(mid), t.symbol)
                groups.setdefault(key, []).append(t)

            closed_status: List[str] = []
            nets: List[float] = []
            roes: List[float] = []
            pnls: List[float] = []
            expired = open_cnt = pending = 0
            for legs in groups.values():
                filled = [t for t in legs if t.status in ("TP", "SL", "TIMEOUT")]
                if filled:
                    n = len(filled)
                    net = sum((t.net_pnl_pct or 0.0) for t in filled) / n
                    statuses = {t.status for t in filled}
                    if len(statuses) == 1:
                        outcome = next(iter(statuses))
                    elif net > 0:
                        outcome = "TP"
                    elif net < 0:
                        outcome = "SL"
                    else:
                        outcome = "TIMEOUT"
                    closed_status.append(outcome)
                    nets.append(net)
                    roes.append(sum((t.roe_pct or 0.0) for t in filled) / n)
                    pnls.append(sum((t.pnl_usd or 0.0) for t in filled) / n)
                elif any(t.status == "OPEN" for t in legs):
                    open_cnt += 1
                elif any(t.status == "PENDING_LIMIT" for t in legs):
                    pending += 1
                elif any(t.status == "EXPIRED" for t in legs):
                    expired += 1

            tp = closed_status.count("TP")
            sl = closed_status.count("SL")
            to = closed_status.count("TIMEOUT")
            pure_wr = (100.0 * tp / (tp + sl)) if (tp + sl) else 0.0
            wins_usd = sum(v for v in pnls if v > 0)
            losses_usd = abs(sum(v for v in pnls if v < 0))
            pf = (wins_usd / losses_usd) if losses_usd > 0 else (99.0 if wins_usd > 0 else 0.0)
            n_closed = len(closed_status)

            return {
                "total": len(groups),
                "closed": n_closed,
                "tp": tp,
                "sl": sl,
                "timeout": to,
                "expired": expired,
                "open": open_cnt,
                "pending": pending,
                "pure_wr": round(pure_wr, 1),
                "profit_factor": round(pf, 2),
                "avg_net_pct": round(sum(nets) / n_closed, 2) if n_closed else 0.0,
                "avg_roe_pct": round(sum(roes) / n_closed, 1) if n_closed else 0.0,
                "total_pnl_usd": round(sum(pnls), 2),
            }

        by_strat: Dict[str, Dict[str, Any]] = {}
        for code in sorted({t.strategy_code for t in trades}):
            by_strat[code] = _summarize([t for t in trades if t.strategy_code == code])

        sig_total = self._conn.execute("SELECT COUNT(*) FROM signals").fetchone()[0]
        sig_passed = self._conn.execute("SELECT COUNT(*) FROM signals WHERE passed = 1").fetchone()[0]

        return {
            "signals_total": sig_total,
            "signals_passed": sig_passed,
            "overall": _summarize_headline(trades),
            "by_strategy": by_strat,
        }
