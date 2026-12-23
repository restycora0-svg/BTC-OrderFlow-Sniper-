import pytest
from app.orderflow.book import BookSyncError
from app.orderflow.futures_book import FuturesLocalOrderBook

def snapshot():
    return {"lastUpdateId": 100, "bids": [["99", "2"]], "asks": [["101", "3"]]}

def test_futures_snapshot_bridge_and_pu_continuity():
    book = FuturesLocalOrderBook()
    book.load_snapshot(snapshot())
    assert book.apply_first_buffered({"U": 98, "u": 101, "pu": 97,
                                      "b": [["99", "4"]], "a": []})
    assert book.last_update_id == 101
    assert book.apply_diff({"U": 102, "u": 104, "pu": 101,
                            "b": [["99", "0"], ["98", "2"]], "a": []})
    assert book.last_update_id == 104
    assert 99.0 not in book.bids and book.bids[98.0] == 2.0

def test_futures_pu_gap_invalidates_book():
    book = FuturesLocalOrderBook()
    book.load_snapshot(snapshot())
    book.apply_first_buffered({"U": 99, "u": 101, "pu": 98, "b": [], "a": []})
    with pytest.raises(BookSyncError):
        book.apply_diff({"U": 103, "u": 105, "pu": 102, "b": [], "a": []})
    assert not book.valid

def test_futures_snapshot_must_be_bridged():
    book = FuturesLocalOrderBook()
    book.load_snapshot(snapshot())
    with pytest.raises(BookSyncError):
        book.apply_first_buffered({"U": 102, "u": 103, "pu": 101, "b": [], "a": []})
    assert not book.valid
