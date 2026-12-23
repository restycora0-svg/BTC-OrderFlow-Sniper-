from collections import deque
from dataclasses import dataclass
from math import floor
from app.orderflow.models import Trade, FootprintBucket, PriceLevel

@dataclass
class OrderFlowMetrics:
    price_bucket: float = 10.0
    window_seconds: int = 60
    trades: deque = None
    cvd: float = 0.0
    last_price: float | None = None
    def __post_init__(self):
        self.trades = deque() if self.trades is None else self.trades

    def add_trade(self, trade: Trade) -> None:
        signed = trade.quantity if trade.aggressor == "buy" else -trade.quantity
        self.cvd += signed
        self.last_price = trade.price
        self.trades.append(trade)
        cutoff = trade.trade_time_ms - self.window_seconds * 1000
        while self.trades and self.trades[0].trade_time_ms < cutoff:
            self.trades.popleft()

    def footprint(self) -> dict:
        if not self.trades:
            return {"trade_count": 0, "buy_volume": 0.0, "sell_volume": 0.0, "delta": 0.0, "levels": []}
        levels: dict[float, PriceLevel] = {}
        buy = sell = 0.0
        for t in self.trades:
            bucket = floor(t.price / self.price_bucket) * self.price_bucket
            level = levels.setdefault(bucket, PriceLevel(price=bucket))
            if t.aggressor == "buy":
                level.ask_qty += t.quantity
                buy += t.quantity
            else:
                level.bid_qty += t.quantity
                sell += t.quantity
        return {"trade_count": len(self.trades), "buy_volume": buy, "sell_volume": sell,
                "delta": buy-sell, "levels": [vars(levels[k]) for k in sorted(levels)]}

    def absorption_diagnostic(self) -> dict:
        fp = self.footprint()
        if len(self.trades) < 5:
            return {"status": "insufficient_data", "note": "At least five trades are required for this basic diagnostic."}
        first, last = self.trades[0], self.trades[-1]
        price_change = last.price - first.price
        total = fp["buy_volume"] + fp["sell_volume"]
        delta = fp["delta"]
        # Heuristic only: high one-sided aggression with little net price progress.
        progress = abs(price_change) / max(first.price, 1e-12)
        dominance = abs(delta) / max(total, 1e-12)
        candidate = dominance >= 0.55 and progress <= 0.00015
        side = "buying" if delta > 0 else "selling"
        return {"status": "possible_absorption" if candidate else "not_detected",
                "aggressive_side": side if candidate else None, "delta_dominance": dominance,
                "price_change": price_change, "note": "Heuristic research flag; not proof of passive absorption."}
