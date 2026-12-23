import asyncio
import json
import logging
from collections import deque
import httpx
import websockets
from app.config import settings
from app.orderflow.book import LocalOrderBook, BookSyncError
from app.orderflow.metrics import OrderFlowMetrics
from app.orderflow.models import Trade
from app.storage.event_store import EventStore

log = logging.getLogger(__name__)

class BinanceSpotFeed:
    def __init__(self):
        self.symbol = settings.symbol.lower()
        self.book = LocalOrderBook()
        self.metrics = OrderFlowMetrics(price_bucket=settings.price_bucket, window_seconds=settings.footprint_window_seconds)
        self.store = EventStore(settings.event_db_path)
        self.connected = False
        self.last_event_ms: int | None = None
        self.last_error: str | None = None

    async def _snapshot(self) -> dict:
        url = f"{settings.binance_spot_rest}/api/v3/depth"
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.get(url, params={"symbol": self.symbol.upper(), "limit": 5000})
            response.raise_for_status()
            return response.json()

    def _process_trade(self, msg: dict) -> None:
        aggressor = "sell" if msg.get("m") else "buy"
        trade = Trade(event_time_ms=int(msg["E"]), trade_time_ms=int(msg["T"]),
                      price=float(msg["p"]), quantity=float(msg["q"]),
                      aggressor=aggressor, trade_id=int(msg["a"]))
        self.store.record_trade(self.symbol, trade, msg)
        self.metrics.add_trade(trade)

    async def _receive_snapshot_and_buffer(self, ws, buffer: deque) -> dict:
        snapshot_task = asyncio.create_task(self._snapshot())
        try:
            while not snapshot_task.done():
                recv_task = asyncio.create_task(ws.recv())
                done, _ = await asyncio.wait({snapshot_task, recv_task}, return_when=asyncio.FIRST_COMPLETED)
                if recv_task in done:
                    msg = json.loads(recv_task.result()).get("data", {})
                    if msg.get("e") == "depthUpdate":
                        self.store.record_depth(self.symbol, msg)
                        buffer.append(msg)
                    elif msg.get("e") == "aggTrade":
                        self._process_trade(msg)
                    self.last_event_ms = int(msg.get("E", 0)) or self.last_event_ms
                else:
                    recv_task.cancel()
                    try:
                        await recv_task
                    except asyncio.CancelledError:
                        pass
            return await snapshot_task
        except BaseException:
            snapshot_task.cancel()
            raise

    async def run(self) -> None:
        streams = f"{self.symbol}@aggTrade/{self.symbol}@depth@100ms"
        url = f"{settings.binance_spot_ws}?streams={streams}"
        while True:
            buffer = deque()
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=60, close_timeout=5, max_queue=10000) as ws:
                    self.connected = True
                    self.book.invalidate()
                    snapshot = await self._receive_snapshot_and_buffer(ws, buffer)
                    self.book.load_snapshot(snapshot)
                    while buffer and int(buffer[0]["u"]) <= self.book.last_update_id:
                        buffer.popleft()
                    if buffer:
                        first = buffer[0]
                        if not (int(first["U"]) <= self.book.last_update_id + 1 <= int(first["u"])):
                            raise BookSyncError("Buffered depth events do not bridge snapshot; resync required")
                        while buffer:
                            self.book.apply_diff(buffer.popleft())
                    async for raw in ws:
                        msg = json.loads(raw).get("data", {})
                        event_type = msg.get("e")
                        if event_type == "depthUpdate":
                            self.store.record_depth(self.symbol, msg)
                            self.book.apply_diff(msg)
                        elif event_type == "aggTrade":
                            self._process_trade(msg)
                        self.last_event_ms = int(msg.get("E", 0)) or self.last_event_ms
                    self.connected = False
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self.last_error = f"{type(exc).__name__}: {exc}"
                log.exception("Binance Spot feed disconnected; book invalidated")
                self.book.invalidate()
                self.connected = False
                await asyncio.sleep(2)
