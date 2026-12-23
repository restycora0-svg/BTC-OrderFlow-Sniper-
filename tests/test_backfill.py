import httpx
import pytest

from app.orderflow.models import Trade
from app.research.backfill import BinanceAggregateTradeBackfiller
from app.storage.event_store import EventStore
from app.storage.replay import iter_trades


class FakeStore:
    def __init__(self):
        self.rows = {}
    def record_trade(self, symbol, trade, raw):
        self.rows[(symbol, trade.trade_id)] = trade
    def summary(self, symbol):
        items = [v for (s, _), v in self.rows.items() if s == symbol]
        return {"symbol": symbol, "trades": {"count": len(items)}}


@pytest.mark.asyncio
async def test_spot_backfill_paginates_by_aggregate_trade_id():
    pages = [
        [{"a": 10, "p": "100", "q": "0.2", "T": 1000, "m": True},
         {"a": 11, "p": "101", "q": "0.3", "T": 1100, "m": False}],
        [{"a": 12, "p": "102", "q": "0.4", "T": 1200, "m": True}],
    ]
    calls = []
    async def handler(request):
        calls.append(dict(request.url.params))
        return httpx.Response(200, json=pages.pop(0))
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="https://test")
    store = FakeStore()
    importer = BinanceAggregateTradeBackfiller(
        "spot", "BTCUSDT", store, client=client, page_limit=2, request_pause=0
    )
    result = await importer.backfill(1000, 1200)
    await client.aclose()
    assert result["aggregate_trades_processed"] == 3
    assert calls[0]["startTime"] == "1000" and calls[0]["endTime"] == "1200"
    assert calls[1]["fromId"] == "12"
    assert "startTime" not in calls[1]
    assert store.rows[("btcusdt", 10)].aggressor == "sell"
    assert store.rows[("btcusdt", 11)].aggressor == "buy"


@pytest.mark.asyncio
async def test_backfill_dedupes_through_event_store(tmp_path):
    store = EventStore(str(tmp_path / "events.sqlite3"))
    payload = [{"a": 1, "p": "10", "q": "1", "T": 1000, "m": False}]
    async def handler(request):
        return httpx.Response(200, json=payload)
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="https://test")
    importer = BinanceAggregateTradeBackfiller(
        "spot", "BTCUSDT", store, client=client, request_pause=0
    )
    await importer.backfill(1000, 1000)
    await importer.backfill(1000, 1000)
    assert store.summary("btcusdt")["trades"]["count"] == 1
    assert len(list(iter_trades(str(tmp_path / "events.sqlite3"), "btcusdt"))) == 1
    await client.aclose()
    store.close()


@pytest.mark.asyncio
async def test_usdm_rejects_history_older_than_documented_window():
    importer = BinanceAggregateTradeBackfiller("usdm", "BTCUSDT", FakeStore(), request_pause=0)
    with pytest.raises(ValueError, match="most recent 48 hours"):
        await importer.backfill(1, 2)
