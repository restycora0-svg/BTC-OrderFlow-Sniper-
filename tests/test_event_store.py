from app.storage.event_store import EventStore
from app.storage.replay import iter_trades
from app.orderflow.models import Trade

def test_event_store_deduplicates_and_replays_in_time_order(tmp_path):
    path = str(tmp_path / "events.sqlite3")
    store = EventStore(path)
    late = Trade(2000, 2000, 101.0, 0.4, "buy", 2)
    early = Trade(1000, 1000, 100.0, 0.3, "sell", 1)
    store.record_trade("btcusdt", late, {"a": 2})
    store.record_trade("btcusdt", late, {"a": 2})
    store.record_trade("btcusdt", early, {"a": 1})
    assert store.summary("btcusdt")["trades"]["count"] == 2
    rows = list(iter_trades(path, "btcusdt"))
    assert [r["trade_id"] for r in rows] == [1, 2]
    store.close()

def test_event_store_persists_depth_events(tmp_path):
    store = EventStore(str(tmp_path / "events.sqlite3"))
    event = {"U": 10, "u": 11, "E": 1000, "b": [], "a": []}
    store.record_depth("btcusdt", event)
    assert store.summary("btcusdt")["depth_events"]["count"] == 1
    store.close()
