from __future__ import annotations

import argparse
import json
import math
from collections.abc import Iterator
from decimal import Decimal, ROUND_FLOOR
from pathlib import Path
from typing import Any

from app.storage.replay import iter_trades


class FootprintBar:
    """Incremental, event-time OHLC and price-level executed-volume bar."""

    def __init__(self, start_ms: int, interval_ms: int, price_bucket: float):
        if interval_ms <= 0 or price_bucket <= 0:
            raise ValueError("interval_ms and price_bucket must be positive")
        self.start_ms = start_ms
        self.end_ms = start_ms + interval_ms
        self.price_bucket = Decimal(str(price_bucket))
        self.open: float | None = None
        self.high: float | None = None
        self.low: float | None = None
        self.close: float | None = None
        self.buy_volume = 0.0
        self.sell_volume = 0.0
        self.trade_count = 0
        self.levels: dict[float, dict[str, float | int]] = {}

    def add(self, trade: dict[str, Any]) -> None:
        price = float(trade["price"])
        quantity = float(trade["quantity"])
        if quantity < 0:
            raise ValueError("trade quantity cannot be negative")
        if self.open is None:
            self.open = self.high = self.low = price
        else:
            self.high = max(float(self.high), price)
            self.low = min(float(self.low), price)
        self.close = price
        aggressor = trade["aggressor"]
        if aggressor == "buy":
            self.buy_volume += quantity
            side = "buy"
        elif aggressor == "sell":
            self.sell_volume += quantity
            side = "sell"
        else:
            raise ValueError(f"unknown aggressor side: {aggressor!r}")
        self.trade_count += 1
        bucket_index = (Decimal(str(price)) / self.price_bucket).to_integral_value(rounding=ROUND_FLOOR)
        level_price = float(bucket_index * self.price_bucket)
        level = self.levels.setdefault(level_price, {"buy_volume": 0.0, "sell_volume": 0.0, "trades": 0})
        key = f"{side}_volume"
        level[key] = float(level[key]) + quantity
        level["trades"] = int(level["trades"]) + 1

    def to_dict(self) -> dict[str, Any]:
        if self.open is None:
            raise ValueError("cannot emit an empty footprint bar")
        levels = []
        for price in sorted(self.levels):
            level = self.levels[price]
            buy = float(level["buy_volume"])
            sell = float(level["sell_volume"])
            levels.append({
                "price": price,
                "buy_volume": buy,
                "sell_volume": sell,
                "delta": buy - sell,
                "total_volume": buy + sell,
                "trades": int(level["trades"]),
            })
        return {
            "start_ms": self.start_ms,
            "end_ms": self.end_ms,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "buy_volume": self.buy_volume,
            "sell_volume": self.sell_volume,
            "delta": self.buy_volume - self.sell_volume,
            "total_volume": self.buy_volume + self.sell_volume,
            "trade_count": self.trade_count,
            "levels": levels,
        }


def iter_footprint_bars(
    db_path: str,
    symbol: str,
    interval_ms: int,
    price_bucket: float,
    start_ms: int | None = None,
    end_ms: int | None = None,
    batch_size: int = 5000,
) -> Iterator[dict[str, Any]]:
    """Yield completed bars in deterministic event-time order.

    Bars are aligned to Unix epoch boundaries. A bar is yielded only after the
    first trade from the next bar is encountered, so no future trade contributes
    to a previously emitted bar. The final populated bar is yielded at EOF.
    """
    if interval_ms <= 0 or price_bucket <= 0:
        raise ValueError("interval_ms and price_bucket must be positive")
    current: FootprintBar | None = None
    for trade in iter_trades(db_path, symbol, start_ms, end_ms, batch_size):
        bucket_start = (int(trade["trade_time_ms"]) // interval_ms) * interval_ms
        if current is None:
            current = FootprintBar(bucket_start, interval_ms, price_bucket)
        elif bucket_start < current.start_ms:
            raise ValueError("replay source is not in chronological order")
        elif bucket_start > current.start_ms:
            yield current.to_dict()
            current = FootprintBar(bucket_start, interval_ms, price_bucket)
        current.add(trade)
    if current is not None:
        yield current.to_dict()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Replay archived trades into OHLC footprint bars.")
    parser.add_argument("--db", default="data/btc_orderflow.sqlite3")
    parser.add_argument("--symbol", default="btcusdt", help="Archive key, e.g. btcusdt or um:btcusdt")
    parser.add_argument("--interval-ms", type=int, default=60_000)
    parser.add_argument("--price-bucket", type=float, required=True)
    parser.add_argument("--start-ms", type=int)
    parser.add_argument("--end-ms", type=int)
    parser.add_argument("--output", required=True, help="JSONL output path")
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with output.open("w", encoding="utf-8") as handle:
        for bar in iter_footprint_bars(
            args.db, args.symbol, args.interval_ms, args.price_bucket,
            args.start_ms, args.end_ms,
        ):
            handle.write(json.dumps(bar, separators=(",", ":")) + "\n")
            count += 1
    print(json.dumps({"bars_written": count, "output": str(output)}))


if __name__ == "__main__":
    main()
