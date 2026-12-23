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

Open `/docs`. Run tests with `PYTHONPATH=. pytest -q`.

## Historical aggregate-trade backfill

Backfill Binance executed aggregate trades into the same SQLite archive used by live collectors:

```bash
python -m app.research.backfill --venue spot --symbol BTCUSDT --start-ms 1735689600000 --end-ms 1735775999999
```

Use UTC Unix timestamps in milliseconds. Both bounds are inclusive. The importer resumes safely by rerunning the same range: the archive deduplicates on venue-namespaced aggregate trade ID.

For USDⓈ-M Futures:

```bash
python -m app.research.backfill --venue usdm --symbol BTCUSDT --start-ms 1766500000000 --end-ms 1766503500000
```

The Futures REST aggregate-trade endpoint currently exposes only the most recent 48 hours and requires time windows shorter than one hour. The importer enforces both restrictions. Older Futures history must be sourced from Binance's public historical data archive; it cannot be retrieved from this REST endpoint. The importer paginates full pages by aggregate trade ID and retries transient rate-limit/server errors with bounded backoff.

**Data limitations:** aggregate trades combine executions from the same taker order at the same price/time (Spot) or compressed market trades (Futures). They are not a complete individual-fill tape. Historical trade backfill does not recreate historical order-book depth, queue position, or hidden liquidity. Spot and Futures remain separate datasets.

## Deterministic footprint replay\n\nBuild minute bars with a $1 price bucket (choose the bucket deliberately for the instrument):\n\n```bash\npython -m app.research.replay_engine --db data/btc_orderflow.sqlite3 --symbol btcusdt --interval-ms 60000 --price-bucket 1 --output data/spot_1m_footprint.jsonl\n```\n\nUse `um:btcusdt` for Futures. Bars are epoch-aligned, include executed buy/sell volume and per-price delta, and are streamed to JSONL without loading the full archive into memory. The replay is event-time ordered and does not use future trades to form an already emitted bar.\n\n## Candidate discovery and cost-aware research backtest\n\nGenerate a two-sided labelled dataset from replayed footprint bars:\n\n```bash\npython -m app.research.discovery --input data/spot_1m_footprint.jsonl --output data/candidates.jsonl --rr 3 --horizon 20 --lookback 20 --train-fraction 0.70 --spread-bps 2 --slippage-bps 1 --fee-bps 0 --summary data/candidate_summary.json\n```\n\nThe first research pass deliberately does not invent a winning setup or train a model. It evaluates both directions on every eligible closed bar, builds features only from the signal bar and earlier bars, enters at the next bar open, uses the signal candle extreme as the structural stop, and labels outcomes at the requested RR. Intrabar stop/target ambiguity is resolved stop-first. Training candidates whose outcome window would cross the chronological train/test boundary are excluded. The output is a candidate feature/outcome dataset and a descriptive train/test report. Candidates overlap and are **not** a portfolio equity curve; these results do not authorize live trading.\n\nCosts are configurable in basis points. Spread is charged half on each side, slippage is adverse on entry and exit, and fees are charged on both fills. Defaults are placeholders, not a claim about your MT5 broker. Set them to measured broker costs before interpreting results.\n\n## Current implementation
- Binance Spot aggregate-trade and diff-depth collector.
- Binance USDⓈ-M Futures aggregate-trade and diff-depth collector.
- Separate book synchronization: Spot update-ID bridging; Futures snapshot bridge plus `pu == previous u` continuity.
- SQLite WAL archive for raw trades and depth events; venue namespaces prevent Spot/Futures symbol collisions.
- Historical aggregate-trade backfill CLI for Spot and recent USDⓈ-M Futures.
- Timestamp-ordered streaming trade replay with deterministic OHLC/price-level footprint bars and JSONL export.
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
