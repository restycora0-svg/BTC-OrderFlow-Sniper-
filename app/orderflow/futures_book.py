from dataclasses import dataclass, field
from app.orderflow.book import BookSyncError

@dataclass
class FuturesLocalOrderBook:
    bids: dict[float, float] = field(default_factory=dict)
    asks: dict[float, float] = field(default_factory=dict)
    last_update_id: int | None = None
    valid: bool = False

    def load_snapshot(self, snapshot: dict) -> None:
        self.bids = {float(p): float(q) for p, q in snapshot["bids"] if float(q) > 0}
        self.asks = {float(p): float(q) for p, q in snapshot["asks"] if float(q) > 0}
        self.last_update_id = int(snapshot["lastUpdateId"])
        self.valid = True

    def apply_first_buffered(self, event: dict) -> bool:
        if not self.valid or self.last_update_id is None:
            raise BookSyncError("Futures book is not initialized")
        first_id, final_id = int(event["U"]), int(event["u"])
        if final_id < self.last_update_id:
            return False
        if not (first_id <= self.last_update_id <= final_id):
            self.invalidate()
            raise BookSyncError(
                f"Futures snapshot not bridged: snapshot={self.last_update_id}, event=[{first_id},{final_id}]"
            )
        self._apply(event)
        self.last_update_id = final_id
        return True

    def apply_diff(self, event: dict) -> bool:
        if not self.valid or self.last_update_id is None:
            raise BookSyncError("Futures book is not synchronized")
        final_id = int(event["u"])
        if final_id <= self.last_update_id:
            return False
        previous_final_id = int(event["pu"])
        if previous_final_id != self.last_update_id:
            self.invalidate()
            raise BookSyncError(
                f"Futures depth sequence gap: local={self.last_update_id}, pu={previous_final_id}, u={final_id}"
            )
        self._apply(event)
        self.last_update_id = final_id
        return True

    def _apply(self, event: dict) -> None:
        self._apply_side(self.bids, event.get("b", []))
        self._apply_side(self.asks, event.get("a", []))

    @staticmethod
    def _apply_side(side: dict[float, float], updates: list) -> None:
        for price_raw, qty_raw in updates:
            price, qty = float(price_raw), float(qty_raw)
            if qty == 0:
                side.pop(price, None)
            else:
                side[price] = qty

    def invalidate(self) -> None:
        self.valid = False
        self.last_update_id = None
        self.bids.clear()
        self.asks.clear()

    def view(self, levels: int = 20) -> dict:
        if not self.valid:
            return {"valid": False, "bids": [], "asks": [], "spread": None, "mid": None}
        bids = sorted(self.bids.items(), reverse=True)[:levels]
        asks = sorted(self.asks.items())[:levels]
        if not bids or not asks:
            return {"valid": False, "bids": bids, "asks": asks, "spread": None, "mid": None}
        bid, ask = bids[0][0], asks[0][0]
        return {"valid": True, "last_update_id": self.last_update_id, "bids": bids,
                "asks": asks, "spread": ask-bid, "mid": (ask+bid)/2}
