from __future__ import annotations

import argparse
import asyncio
import logging
from datetime import datetime, timezone
from typing import Any

import httpx

from app.config import settings
from app.orderflow.models import Trade
from app.storage.event_store import EventStore

LOG = logging.getLogger("backfill")
PAGE_LIMIT = 1000
FUTURES_HISTORY_LIMIT_MS = 48 * 60 * 60 * 1000
FUTURES_WINDOW_MS = 59 * 60 * 1000


class BinanceAggregateTradeBackfiller:
    """Backfill Binance aggregate trades into the existing deduplicating archive.

    Binance aggregate trades are compressed executions, not individual fills.
    Historical depth/order-book state is not reconstructed by this importer.
    """

    def __init__(
        self,
        venue: str,
        symbol: str,
        store: EventStore,
        client: httpx.AsyncClient | None = None,
        page_limit: int = PAGE_LIMIT,
        request_pause: float = 0.15,
        max_retries: int = 5,
    ) -> None:
        venue = venue.lower()
        if venue not in {"spot", "usdm"}:
            raise ValueError("venue must be 'spot' or 'usdm'")
        if not 1 <= page_limit <= PAGE_LIMIT:
            raise ValueError("page_limit must be between 1 and 1000")
        self.venue = venue
        self.symbol = symbol.upper()
        self.store_symbol = self.symbol.lower() if venue == "spot" else f"um:{self.symbol.lower()}"
        self.store = store
        self.base_url = (
            settings.binance_spot_rest.rstrip("/")
            if venue == "spot"
            else settings.binance_usdm_rest.rstrip("/")
        )
        self.endpoint = "/api/v3/aggTrades" if venue == "spot" else "/fapi/v1/aggTrades"
        self.client = client
        self._owns_client = client is None
        self.page_limit = page_limit
        self.request_pause = max(0.0, request_pause)
        self.max_retries = max_retries

    async def _get_page(self, params: dict[str, Any]) -> list[dict[str, Any]]:
        if self.client is None:
            self.client = httpx.AsyncClient(
                base_url=self.base_url,
                timeout=httpx.Timeout(20.0, connect=10.0),
                headers={"User-Agent": "BTC-OrderFlow-Sniper/0.1"},
            )
        for attempt in range(self.max_retries + 1):
            try:
                response = await self.client.get(self.endpoint, params=params)
                if response.status_code in {418, 429, 500, 502, 503, 504}:
                    if attempt >= self.max_retries:
                        response.raise_for_status()
                    retry_after = response.headers.get("Retry-After")
                    delay = float(retry_after) if retry_after else min(2 ** attempt, 30)
                    await asyncio.sleep(max(0.1, delay))
                    continue
                response.raise_for_status()
                payload = response.json()
                if not isinstance(payload, list):
                    raise ValueError(f"Unexpected Binance response: {payload!r}")
                return payload
            except (httpx.TimeoutException, httpx.NetworkError):
                if attempt >= self.max_retries:
                    raise
                await asyncio.sleep(min(2 ** attempt, 30))
        return []

    def _persist_page(self, rows: list[dict[str, Any]], start_ms: int, end_ms: int) -> tuple[int, int | None]:
        inserted_candidates = 0
        last_id: int | None = None
        for row in rows:
            trade_time = int(row["T"])
            trade_id = int(row["a"])
            last_id = trade_id if last_id is None else max(last_id, trade_id)
            if trade_time < start_ms or trade_time > end_ms:
                continue
            # Binance's m=true means buyer was maker, hence seller was taker.
            aggressor = "sell" if bool(row["m"]) else "buy"
            trade = Trade(
                event_time_ms=trade_time,
                trade_time_ms=trade_time,
                price=float(row["p"]),
                quantity=float(row["q"]),
                aggressor=aggressor,
                trade_id=trade_id,
            )
            self.store.record_trade(self.store_symbol, trade, row)
            inserted_candidates += 1
        return inserted_candidates, last_id

    async def _backfill_window(self, start_ms: int, end_ms: int) -> int:
        total = 0
        cursor_id: int | None = None
        first_page = True
        while True:
            params: dict[str, Any] = {
                "symbol": self.symbol,
                "limit": self.page_limit,
            }
            if first_page:
                params.update({"startTime": start_ms, "endTime": end_ms})
            elif cursor_id is not None:
                # Do not combine fromId with time bounds on Futures; Binance warns
                # this combination can time out.
                params["fromId"] = cursor_id
            else:
                break

            rows = await self._get_page(params)
            if not rows:
                break
            if all(int(row["T"]) > end_ms for row in rows):
                break
            count, last_id = self._persist_page(rows, start_ms, end_ms)
            total += count
            if len(rows) < self.page_limit or last_id is None:
                break
            next_id = last_id + 1
            if cursor_id is not None and next_id <= cursor_id:
                raise RuntimeError("Binance pagination cursor did not advance")
            cursor_id = next_id
            first_page = False
            if self.request_pause:
                await asyncio.sleep(self.request_pause)
        return total

    async def backfill(self, start_ms: int, end_ms: int) -> dict[str, Any]:
        if start_ms < 0 or end_ms < start_ms:
            raise ValueError("Require 0 <= start_ms < end_ms")
        if self.venue == "usdm":
            now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
            if start_ms < now_ms - FUTURES_HISTORY_LIMIT_MS:
                raise ValueError(
                    "Binance USDⓈ-M /fapi/v1/aggTrades only exposes the most recent "
                    "48 hours. Use Binance public historical data archives for older Futures trades."
                )
        total = 0
        windows = 0
        window_size = FUTURES_WINDOW_MS if self.venue == "usdm" else end_ms - start_ms
        try:
            cursor = start_ms
            while cursor <= end_ms:
                window_end = min(end_ms, cursor + window_size - 1)
                total += await self._backfill_window(cursor, window_end)
                windows += 1
                cursor = window_end + 1
                if self.request_pause:
                    await asyncio.sleep(self.request_pause)
        finally:
            if self._owns_client and self.client is not None:
                await self.client.aclose()
                self.client = None
        return {
            "venue": self.venue,
            "symbol": self.symbol,
            "archive_symbol": self.store_symbol,
            "start_ms": start_ms,
            "end_ms": end_ms,
            "aggregate_trades_processed": total,
            "time_windows": windows,
            "archive": self.store.summary(self.store_symbol),
        }


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Backfill Binance aggregate trades into SQLite.")
    parser.add_argument("--venue", choices=("spot", "usdm"), required=True)
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--start-ms", type=int, required=True, help="Inclusive UTC Unix timestamp in milliseconds")
    parser.add_argument("--end-ms", type=int, required=True, help="Inclusive UTC Unix timestamp in milliseconds")
    parser.add_argument("--db", default=settings.event_db_path)
    parser.add_argument("--pause", type=float, default=0.15, help="Pause between API pages/windows in seconds")
    return parser.parse_args()


async def _run_cli(args: argparse.Namespace) -> None:
    store = EventStore(args.db)
    try:
        importer = BinanceAggregateTradeBackfiller(
            args.venue, args.symbol, store, request_pause=args.pause
        )
        result = await importer.backfill(args.start_ms, args.end_ms)
        print(result)
    finally:
        store.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    args = _parse_args()
    asyncio.run(_run_cli(args))


if __name__ == "__main__":
    main()
