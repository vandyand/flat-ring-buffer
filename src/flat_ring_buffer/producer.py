"""
Market data producer — writes serialized market messages into the ring buffer.
"""

from __future__ import annotations

import time
from typing import Optional

from flat_ring_buffer.ring_buffer import SharedRingBuffer, RingWriter
from flat_ring_buffer.serialization import (
    MarketMessage,
    MessageType,
    Ticker,
    DepthUpdate,
    PriceLevel,
)


class MarketDataProducer:
    """Publishes market data to a shared memory ring buffer."""

    def __init__(
        self,
        path: str = "/dev/shm/market_data",
        capacity: int = 16 * 1024 * 1024,  # 16 MB default
    ) -> None:
        self.ring = SharedRingBuffer(path, capacity=capacity, create=True)
        self.writer = RingWriter(self.ring)
        self._seq = 0

    def publish_ticker(
        self,
        symbol: str,
        time_iso: str,
        bid: float,
        ask: float,
        last: Optional[float] = None,
        open: float = 0.0,
        high: float = 0.0,
        low: float = 0.0,
        bid_liquidity: int = 0,
        ask_liquidity: int = 0,
        tradeable: bool = True,
    ) -> int:
        """Publish a ticker message. Returns the sequence number."""
        if last is None:
            last = (bid + ask) / 2.0
        ticker = Ticker(
            symbol=symbol, time=time_iso,
            bid=bid, ask=ask, last=last,
            open=open, high=high, low=low,
            bid_liquidity=bid_liquidity, ask_liquidity=ask_liquidity,
            tradeable=tradeable,
        )
        msg = MarketMessage(
            type=MessageType.TICKER,
            data=ticker,
            sequence=self._seq,
            timestamp_ns=time.time_ns(),
        )
        seq = self.writer.write(msg.encode())
        self._seq += 1
        return seq

    def publish_depth(
        self,
        symbol: str,
        time_iso: str,
        bids: list[tuple[float, int]],
        asks: list[tuple[float, int]],
    ) -> int:
        """Publish a depth update. bids/asks are [(price, liquidity), ...]."""
        depth = DepthUpdate(
            symbol=symbol, time=time_iso,
            bids=[PriceLevel(p, l) for p, l in bids],
            asks=[PriceLevel(p, l) for p, l in asks],
        )
        msg = MarketMessage(
            type=MessageType.DEPTH,
            data=depth,
            sequence=self._seq,
            timestamp_ns=time.time_ns(),
        )
        seq = self.writer.write(msg.encode())
        self._seq += 1
        return seq

    def close(self) -> None:
        self.ring.close()

    def close_and_unlink(self) -> None:
        self.ring.close()
        self.ring.unlink()
