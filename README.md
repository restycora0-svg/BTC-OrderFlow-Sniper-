# BTCUSD Order Flow Sniper

Research-first BTC order-flow platform. Binance Spot and Binance USDⓈ-M Futures provide executed trades and sequence-checked local order books. MT5 broker data is a planned adapter. Execution is disabled.

## Quick start
Python 3.11+

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
uvicorn app.main:app --reload
```

Open `/docs`. Run tests with `pytest -q`.

## Current implementation
- Binance Spot aggregate-trade and diff-depth collector.
- Binance USDⓈ-M Futures aggregate-trade and diff-depth collector.
- Separate book synchronization: Spot update-ID bridging; Futures snapshot bridge plus `pu == previous u` continuity.
- SQLite WAL archive for raw trades and depth events; venue namespaces prevent Spot/Futures symbol collisions.
- Timestamp-ordered streaming trade replay.
- Aggressor-side delta, price-bucket footprint, CVD and heuristic absorption diagnostics.
- Read-only FastAPI research endpoints for both venues.

## Endpoints
- `/health`
- `/api/v1/orderbook`, `/api/v1/orderflow` (Spot)
- `/api/v1/futures/orderbook`, `/api/v1/futures/orderflow` (USDⓈ-M Futures)
- `/api/v1/archive`, `/api/v1/status`

No orders are sent. Spot and Futures are distinct markets; do not combine their volume or liquidity as if they were one venue. Displayed liquidity is not executed volume. Absorption is a heuristic, not proof of hidden orders. Candle history cannot recreate historical footprint or order-book events.

## Environment
See `.env.example`. All timestamps are UTC. Configure `PRICE_BUCKET` before interpreting footprint levels; it is an aggregation increment, not an exchange tick-size claim. Set `FUTURES_SYMBOL` to a supported USDⓈ-M symbol.
