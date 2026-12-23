# BTCUSD Order Flow Sniper

Research-first BTC order-flow platform. Binance Spot provides executed trades and a sequence-checked local order book. MT5 broker data and Futures feeds are planned adapters; execution is disabled.

## Quick start
Python 3.11+

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
uvicorn app.main:app --reload
```

Open /docs. Run tests with `pytest -q`.

## Current implementation
- Binance Spot aggregate-trade and diff-depth websocket collector.
- REST depth snapshot + buffered diff synchronization.
- Book invalidation on sequence gaps and reconnect.
- Aggressor-side delta, price-bucket footprint, CVD and heuristic absorption diagnostics.
- FastAPI read-only research endpoints.

No orders are sent. Displayed liquidity is not executed volume. Absorption is a heuristic, not proof of hidden orders. Candle history cannot recreate historical footprint or order-book events.

## Environment
See .env.example. All timestamps are UTC. Configure PRICE_BUCKET before interpreting footprint levels; it is an aggregation increment, not an exchange tick-size claim.


## Raw event archive
- SQLite WAL archive stores Binance aggregate trades and raw depth-diff events with exchange timestamps and IDs.
- Duplicate trade/depth messages are ignored by primary keys.
- `/api/v1/archive` reports the captured time range and event counts.
- `app.storage.replay.iter_trades()` streams archived trades in timestamp order for deterministic research without loading the full dataset into memory.
- Set `EVENT_DB_PATH` to change the database location. Back up the SQLite database and its WAL safely while the app is stopped.
