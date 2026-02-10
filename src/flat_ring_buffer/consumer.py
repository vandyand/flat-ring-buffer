"""
Market data consumer — reads from the shared memory ring buffer
and yields decoded market messages filtered by instrument.
"""

from __future__ import annotations

from typing import Dict, Generator, Iterable, Optional, Tuple

from flat_ring_buffer.ring_buffer import SharedRingBuffer, RingReader
from flat_ring_buffer.serialization import MarketMessage, MessageType


class MarketDataConsumer:
    """Consumes market data from a shared memory ring buffer."""

    def __init__(self, path: str = "/dev/shm/market_data", start_at_head: bool = True) -> None:
        self.ring = SharedRingBuffer(path, create=False)
        self.reader = RingReader(self.ring, start_at_head=start_at_head)

    def stream(
        self, instruments: Iterable[str]
    ) -> Generator[Tuple[str, Dict[str, float]], None, None]:
        """
        Yield (symbol, data_dict) for each matching instrument.

        Ticker messages yield: {"mid", "open", "high", "low", "bid", "ask"}
        Depth messages yield:  {"mid"} derived from best bid/ask
        """
        instset = {s.upper() for s in instruments}
        while True:
            rec = self.reader.read_next(block=True)
            if not rec:
                continue
            _seq, payload = rec
            msg = MarketMessage.decode(payload)

            if msg.type == MessageType.TICKER:
                ticker = msg.data
                sym = ticker.symbol.upper()
                if sym not in instset:
                    continue
                yield sym, {
                    "mid": ticker.last,
                    "bid": ticker.bid,
                    "ask": ticker.ask,
                    "open": ticker.open,
                    "high": ticker.high,
                    "low": ticker.low,
                }
            elif msg.type == MessageType.DEPTH:
                depth = msg.data
                sym = depth.symbol.upper()
                if sym not in instset:
                    continue
                best_bid = depth.bids[0].price if depth.bids else None
                best_ask = depth.asks[0].price if depth.asks else None
                if best_bid is None and best_ask is None:
                    continue
                if best_bid is not None and best_ask is not None:
                    mid = (best_bid + best_ask) / 2.0
                else:
                    mid = best_bid if best_bid is not None else best_ask
                yield sym, {"mid": mid}

    def read_one(self, block: bool = False) -> Optional[MarketMessage]:
        """Read and decode a single message (unfiltered)."""
        rec = self.reader.read_next(block=block)
        if not rec:
            return None
        _seq, payload = rec
        return MarketMessage.decode(payload)

    def close(self) -> None:
        self.ring.close()
