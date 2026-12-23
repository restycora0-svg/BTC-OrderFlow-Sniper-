from dataclasses import dataclass, field
from typing import Literal

@dataclass(frozen=True)
class Trade:
    event_time_ms: int
    trade_time_ms: int
    price: float
    quantity: float
    aggressor: Literal["buy", "sell"]
    trade_id: int

@dataclass
class PriceLevel:
    price: float
    bid_qty: float = 0.0
    ask_qty: float = 0.0

@dataclass
class FootprintBucket:
    start_ms: int
    end_ms: int
    levels: dict[float, PriceLevel] = field(default_factory=dict)
    buy_volume: float = 0.0
    sell_volume: float = 0.0

    @property
    def delta(self) -> float:
        return self.buy_volume - self.sell_volume

    @property
    def total_volume(self) -> float:
        return self.buy_volume + self.sell_volume
