from app.orderflow.models import Trade
from app.research.replay_engine import iter_footprint_bars
from app.storage.event_store import EventStore


def test_replay_builds_deterministic_ohlc_and_price_level_delta(tmp_path):
    path = str(tmp_path / "replay.sqlite3")
    store = EventStore(path)
    store.record_trade("btcusdt", Trade(1000, 1000, 100.2, 0.5, "buy", 1), {"a": 1})
    store.record_trade("btcusdt", Trade(2000, 2000, 99.8, 0.2, "sell", 2), {"a": 2})
    store.record_trade("btcusdt", Trade(61000, 61000, 101.1, 0.4, "buy", 3), {"a": 3})
    store.close()

    bars = list(iter_footprint_bars(path, "btcusdt", 60_000, 1.0))
    assert len(bars) == 2
    first = bars[0]
    assert (first["open"], first["high"], first["low"], first["close"]) == (100.2, 100.2, 99.8, 99.8)
    assert first["buy_volume"] == 0.5
    assert first["sell_volume"] == 0.2
    assert round(first["delta"], 8) == 0.3
    assert first["trade_count"] == 2
    assert first["levels"][0]["price"] == 99.0
    assert first["levels"][1]["price"] == 100.0
    assert bars[1]["start_ms"] == 60_000


def test_replay_respects_half_open_time_filter(tmp_path):
    path = str(tmp_path / "replay.sqlite3")
    store = EventStore(path)
    store.record_trade("btcusdt", Trade(1000, 1000, 10, 1, "buy", 1), {"a": 1})
    store.record_trade("btcusdt", Trade(2000, 2000, 11, 1, "sell", 2), {"a": 2})
    store.close()
    bars = list(iter_footprint_bars(path, "btcusdt", 60_000, 1, 1000, 2000))
    assert sum(bar["trade_count"] for bar in bars) == 1
