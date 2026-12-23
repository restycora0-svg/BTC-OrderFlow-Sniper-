import json
import sqlite3
from pathlib import Path
from threading import RLock
from typing import Any

class EventStore:
    """Append-only local archive of raw exchange events for deterministic replay."""
    def __init__(self, path: str):
        target = Path(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(target, timeout=10, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        self.lock = RLock()
        with self.lock:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=NORMAL")
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS trades (
                    symbol TEXT NOT NULL, trade_id INTEGER NOT NULL,
                    event_time_ms INTEGER NOT NULL, trade_time_ms INTEGER NOT NULL,
                    price REAL NOT NULL, quantity REAL NOT NULL,
                    aggressor TEXT NOT NULL, raw_json TEXT NOT NULL,
                    PRIMARY KEY(symbol, trade_id)
                );
                CREATE INDEX IF NOT EXISTS idx_trades_time ON trades(symbol, trade_time_ms);
                CREATE TABLE IF NOT EXISTS depth_events (
                    symbol TEXT NOT NULL, first_update_id INTEGER NOT NULL,
                    final_update_id INTEGER NOT NULL, event_time_ms INTEGER NOT NULL,
                    raw_json TEXT NOT NULL,
                    PRIMARY KEY(symbol, first_update_id, final_update_id)
                );
                CREATE INDEX IF NOT EXISTS idx_depth_time ON depth_events(symbol, event_time_ms);
            """)
            self.db.commit()

    def record_trade(self, symbol: str, trade: Any, raw: dict) -> None:
        with self.lock, self.db:
            self.db.execute("""
                INSERT OR IGNORE INTO trades
                (symbol, trade_id, event_time_ms, trade_time_ms, price, quantity, aggressor, raw_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """, (symbol, trade.trade_id, trade.event_time_ms, trade.trade_time_ms,
                  trade.price, trade.quantity, trade.aggressor, json.dumps(raw, separators=(",", ":"))))

    def record_depth(self, symbol: str, event: dict) -> None:
        with self.lock, self.db:
            self.db.execute("""
                INSERT OR IGNORE INTO depth_events
                (symbol, first_update_id, final_update_id, event_time_ms, raw_json)
                VALUES (?, ?, ?, ?, ?)
            """, (symbol, int(event["U"]), int(event["u"]), int(event["E"]),
                  json.dumps(event, separators=(",", ":"))))

    def summary(self, symbol: str) -> dict:
        with self.lock:
            trades = self.db.execute("SELECT COUNT(*), MIN(trade_time_ms), MAX(trade_time_ms) FROM trades WHERE symbol=?", (symbol,)).fetchone()
            depth = self.db.execute("SELECT COUNT(*), MIN(event_time_ms), MAX(event_time_ms) FROM depth_events WHERE symbol=?", (symbol,)).fetchone()
        return {
            "symbol": symbol,
            "trades": {"count": trades[0], "first_time_ms": trades[1], "last_time_ms": trades[2]},
            "depth_events": {"count": depth[0], "first_time_ms": depth[1], "last_time_ms": depth[2]},
        }

    def close(self) -> None:
        with self.lock:
            self.db.close()
