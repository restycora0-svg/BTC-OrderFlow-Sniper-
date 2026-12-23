import asyncio
from contextlib import asynccontextmanager, suppress
from fastapi import FastAPI
from app.config import settings
from app.feeds.binance_spot import BinanceSpotFeed
from app.feeds.binance_usdm import BinanceUsdmFeed

spot_feed = BinanceSpotFeed()
futures_feed = BinanceUsdmFeed()
feed_tasks: list[asyncio.Task] = []

@asynccontextmanager
async def lifespan(app: FastAPI):
    feed_tasks.extend([
        asyncio.create_task(spot_feed.run(), name="binance-spot"),
        asyncio.create_task(futures_feed.run(), name="binance-usdm"),
    ])
    yield
    for task in feed_tasks:
        task.cancel()
    for task in feed_tasks:
        with suppress(asyncio.CancelledError):
            await task
    spot_feed.store.close()
    futures_feed.store.close()

app = FastAPI(title="BTC Order Flow Sniper", version="0.3.1", lifespan=lifespan,
              description="Research-only market microstructure monitor. No order execution.")

@app.get("/health")
async def health():
    return {
        "status": "ok", "mode": "research", "execution_enabled": False,
        "spot_connected": spot_feed.connected, "spot_book_valid": spot_feed.book.valid,
        "futures_connected": futures_feed.connected, "futures_book_valid": futures_feed.book.valid,
        "spot_error": spot_feed.last_error, "futures_error": futures_feed.last_error,
    }

@app.get("/api/v1/orderbook")
async def orderbook():
    return {"venue": "binance_spot", "symbol": settings.symbol.upper(),
            **spot_feed.book.view(settings.max_book_levels)}

@app.get("/api/v1/orderflow")
async def orderflow():
    return {"venue": "binance_spot", "symbol": settings.symbol.upper(),
            "cvd_base_quantity": spot_feed.metrics.cvd,
            "footprint": spot_feed.metrics.footprint(),
            "absorption": spot_feed.metrics.absorption_diagnostic(),
            "warning": "Research diagnostics only; not a trade signal."}

@app.get("/api/v1/futures/orderbook")
async def futures_orderbook():
    return {"venue": "binance_usdm", "symbol": settings.futures_symbol.upper(),
            **futures_feed.book.view(settings.max_book_levels)}

@app.get("/api/v1/futures/orderflow")
async def futures_orderflow():
    return {"venue": "binance_usdm", "symbol": settings.futures_symbol.upper(),
            "cvd_base_quantity": futures_feed.metrics.cvd,
            "footprint": futures_feed.metrics.footprint(),
            "absorption": futures_feed.metrics.absorption_diagnostic(),
            "warning": "Research diagnostics only; not a trade signal."}

@app.get("/api/v1/archive")
async def archive():
    return {"spot": spot_feed.store.summary(spot_feed.symbol),
            "futures": futures_feed.store.summary(futures_feed.store_symbol)}

@app.get("/api/v1/status")
async def status():
    return {
        "mode": "research", "execution_enabled": False,
        "spot": {"connected": spot_feed.connected, "book_valid": spot_feed.book.valid,
                 "archive": spot_feed.store.summary(spot_feed.symbol)},
        "futures": {"connected": futures_feed.connected, "book_valid": futures_feed.book.valid,
                    "archive": futures_feed.store.summary(futures_feed.store_symbol)},
    }
