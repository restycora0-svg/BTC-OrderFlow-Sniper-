import asyncio
from contextlib import asynccontextmanager, suppress
from fastapi import FastAPI
from app.config import settings
from app.feeds.binance_spot import BinanceSpotFeed

feed = BinanceSpotFeed()
feed_task: asyncio.Task | None = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global feed_task
    feed_task = asyncio.create_task(feed.run())
    yield
    if feed_task:
        feed_task.cancel()
        with suppress(asyncio.CancelledError):
            await feed_task
    feed.store.close()

app = FastAPI(title="BTC Order Flow Sniper", version="0.2.0", lifespan=lifespan,
              description="Research-only market microstructure monitor. No order execution.")

@app.get("/health")
async def health():
    return {"status": "ok", "mode": "research", "execution_enabled": False,
            "symbol": settings.symbol.upper(), "feed_connected": feed.connected,
            "order_book_valid": feed.book.valid, "last_event_ms": feed.last_event_ms,
            "last_error": feed.last_error}

@app.get("/api/v1/orderbook")
async def orderbook():
    return feed.book.view(settings.max_book_levels)

@app.get("/api/v1/orderflow")
async def orderflow():
    return {"symbol": settings.symbol.upper(), "source": "Binance Spot aggregate trades",
            "cvd_base_quantity": feed.metrics.cvd, "footprint": feed.metrics.footprint(),
            "absorption": feed.metrics.absorption_diagnostic(),
            "warning": "Research diagnostics only; not a trade signal."}

@app.get("/api/v1/archive")
async def archive():
    return feed.store.summary(feed.symbol)

@app.get("/api/v1/status")
async def status():
    return {"mode": "research", "execution_enabled": False,
            "feed_connected": feed.connected, "book_valid": feed.book.valid,
            "symbol": settings.symbol.upper(), "archive": feed.store.summary(feed.symbol),
            "book": feed.book.view(5), "metrics": feed.metrics.footprint()}
