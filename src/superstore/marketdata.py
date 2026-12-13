"""Synthetic market data: trades and quotes for a set of symbols.

Mid prices follow a geometric random walk. Quotes sit around the mid with a
small spread; trades print at the bid or the ask with lognormal sizes. The
generator is seeded, so a run can be reproduced exactly.
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

DEFAULT_SYMBOLS = ("AAPL", "MSFT", "NVDA", "AMZN", "GOOG", "META", "TSLA", "JPM")

TRADES_SCHEMA = [
    {"name": "ts", "type": "timestamp"}, {"name": "sym", "type": "string"},
    {"name": "trade_id", "type": "int64"}, {"name": "px", "type": "float64"},
    {"name": "qty", "type": "int64"}, {"name": "side", "type": "string"},
]
QUOTES_SCHEMA = [
    {"name": "ts", "type": "timestamp"}, {"name": "sym", "type": "string"},
    {"name": "bid", "type": "float64"}, {"name": "ask", "type": "float64"},
    {"name": "bid_sz", "type": "int64"}, {"name": "ask_sz", "type": "int64"},
]


@dataclass
class Market:
    symbols: tuple[str, ...] = DEFAULT_SYMBOLS
    seed: int = 7
    vol: float = 0.0004          # per-tick log-return standard deviation
    spread_bps: float = 2.0
    rng: random.Random = field(init=False)
    mids: dict[str, float] = field(init=False)
    next_trade_id: int = field(init=False, default=1)

    def __post_init__(self) -> None:
        self.rng = random.Random(self.seed)
        self.mids = {s: round(self.rng.uniform(20, 900), 2) for s in self.symbols}

    def _tick(self, sym: str) -> float:
        self.mids[sym] *= math.exp(self.rng.gauss(0, self.vol))
        return self.mids[sym]

    def _book(self, sym: str) -> tuple[float, float]:
        mid = self._tick(sym)
        half = max(0.01, mid * self.spread_bps / 2 / 10_000)
        return round(mid - half, 2), round(mid + half, 2)

    def quotes(self, n: int, now: datetime | None = None) -> list[dict]:
        now = now or datetime.now(timezone.utc)
        out = []
        for i in range(n):
            sym = self.rng.choice(self.symbols)
            bid, ask = self._book(sym)
            out.append({
                "ts": (now + timedelta(microseconds=i)).isoformat(), "sym": sym,
                "bid": bid, "ask": ask,
                "bid_sz": 100 * self.rng.randint(1, 20), "ask_sz": 100 * self.rng.randint(1, 20),
            })
        return out

    def trades(self, n: int, now: datetime | None = None) -> list[dict]:
        now = now or datetime.now(timezone.utc)
        out = []
        for i in range(n):
            sym = self.rng.choice(self.symbols)
            bid, ask = self._book(sym)
            side = self.rng.choice(("buy", "sell"))
            out.append({
                "ts": (now + timedelta(microseconds=i)).isoformat(), "sym": sym,
                "trade_id": self.next_trade_id, "px": ask if side == "buy" else bid,
                "qty": max(1, int(self.rng.lognormvariate(4, 1))), "side": side,
            })
            self.next_trade_id += 1
        return out
