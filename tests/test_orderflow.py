from app.orderflow.book import LocalOrderBook, BookSyncError
from app.orderflow.metrics import OrderFlowMetrics
from app.orderflow.models import Trade

def test_book_snapshot_and_diff():
    book = LocalOrderBook()
    book.load_snapshot({"lastUpdateId": 10, "bids": [["100", "2"]], "asks": [["101", "3"]]})
    assert book.apply_diff({"U": 11, "u": 12, "b": [["100", "0"], ["99", "4"]], "a": []})
    assert book.last_update_id == 12
    assert 100.0 not in book.bids and book.bids[99.0] == 4.0

def test_book_invalidates_on_gap():
    book = LocalOrderBook()
    book.load_snapshot({"lastUpdateId": 10, "bids": [["100", "2"]], "asks": [["101", "3"]]})
    try:
        book.apply_diff({"U": 13, "u": 14, "b": [], "a": []})
        assert False, "expected sequence gap"
    except BookSyncError:
        assert not book.valid

def test_trade_delta_and_footprint():
    metrics = OrderFlowMetrics(price_bucket=10, window_seconds=60)
    metrics.add_trade(Trade(1000, 1000, 100.0, 2.0, "buy", 1))
    metrics.add_trade(Trade(1100, 1100, 101.0, 1.5, "sell", 2))
    result = metrics.footprint()
    assert result["buy_volume"] == 2.0
    assert result["sell_volume"] == 1.5
    assert result["delta"] == 0.5
    assert metrics.cvd == 0.5
