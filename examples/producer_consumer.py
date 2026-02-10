"""
Example: producer writes ticks, consumer reads them — via shared memory.

Run in one terminal:
    python examples/producer_consumer.py

This demo runs both in-process. In production, producer and consumer
run as separate processes sharing /dev/shm/market_data.
"""

import tempfile
import os
import time

from flat_ring_buffer import SharedRingBuffer, RingWriter, RingReader
from flat_ring_buffer.serialization import MarketMessage, MessageType, Ticker


def main():
    # Use a temp file so the example works anywhere (not just Linux /dev/shm)
    path = os.path.join(tempfile.gettempdir(), "frb_example")
    capacity = 1024 * 1024  # 1 MB

    # --- Producer side ---
    ring = SharedRingBuffer(path, capacity=capacity, create=True)
    writer = RingWriter(ring)

    symbols = ["EUR_USD", "GBP_USD", "USD_JPY"]
    print("Writing 10 ticks...")
    for i in range(10):
        sym = symbols[i % len(symbols)]
        ticker = Ticker(
            symbol=sym,
            time=f"2025-01-15T10:00:{i:02d}Z",
            bid=1.1000 + i * 0.0001,
            ask=1.1002 + i * 0.0001,
            last=1.1001 + i * 0.0001,
        )
        msg = MarketMessage(
            type=MessageType.TICKER,
            data=ticker,
            sequence=i,
            timestamp_ns=time.time_ns(),
        )
        writer.write(msg.encode())
        print(f"  [{i}] {sym} bid={ticker.bid:.4f} ask={ticker.ask:.4f}")

    # --- Consumer side ---
    ring2 = SharedRingBuffer(path, create=False)
    reader = RingReader(ring2, start_at_head=False)  # read from beginning

    print("\nReading back all ticks...")
    count = 0
    while True:
        rec = reader.read_next(block=False)
        if rec is None:
            break
        seq, payload = rec
        msg = MarketMessage.decode(payload)
        t = msg.data
        print(f"  [{seq}] {t.symbol} bid={t.bid:.4f} ask={t.ask:.4f} time={t.time}")
        count += 1

    print(f"\nDone: wrote 10, read {count}")

    ring.close()
    ring2.close()
    os.unlink(path)


if __name__ == "__main__":
    main()
