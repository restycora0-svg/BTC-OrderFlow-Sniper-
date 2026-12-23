import json
import sqlite3
from collections.abc import Iterator

def iter_trades(db_path: str, symbol: str, start_ms: int | None = None,
                end_ms: int | None = None, batch_size: int = 5000) -> Iterator[dict]:
    """Stream archived trades in exchange trade-time order; never loads full history."""
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    clauses = ["symbol = ?"]
    params: list = [symbol.lower()]
    if start_ms is not None:
        clauses.append("trade_time_ms >= ?")
        params.append(start_ms)
    if end_ms is not None:
        clauses.append("trade_time_ms < ?")
        params.append(end_ms)
    query = ("SELECT trade_id,event_time_ms,trade_time_ms,price,quantity,aggressor,raw_json "
             "FROM trades WHERE " + " AND ".join(clauses) +
             " ORDER BY trade_time_ms,trade_id")
    with sqlite3.connect(db_path) as db:
        cursor = db.execute(query, params)
        while rows := cursor.fetchmany(batch_size):
            for row in rows:
                yield {"trade_id": row[0], "event_time_ms": row[1],
                       "trade_time_ms": row[2], "price": row[3],
                       "quantity": row[4], "aggressor": row[5],
                       "raw": json.loads(row[6])}
