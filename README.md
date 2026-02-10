# flat-ring-buffer

Lock-free shared memory ring buffer with binary serialization for real-time market data streaming.

Built for low-latency IPC between a market data producer (e.g., a broker API stream) and one or more consumer processes (e.g., trading strategies), without network overhead or copying.

## Architecture

```
┌──────────────┐     shared memory      ┌──────────────┐
│   Producer   │  ──── /dev/shm/ ────>  │   Consumer   │
│  (OANDA API) │     ring buffer        │  (strategy)  │
└──────────────┘                        └──────────────┘
                                        ┌──────────────┐
                                   ──>  │   Consumer   │
                                        │  (logger)    │
                                        └──────────────┘
```

A single producer writes serialized market data messages into a fixed-size memory-mapped ring buffer. Multiple consumers can independently read from the same buffer at their own pace. When the buffer fills, old messages are overwritten — consumers that fall behind are automatically fast-forwarded to the oldest valid record.

## Ring Buffer Layout

```
Header (64 bytes, cache-line aligned):
    Bytes 0-3:    magic (0x46524200 = "FRB\0")
    Bytes 4-7:    version
    Bytes 8-15:   capacity (data region size in bytes)
    Bytes 16-23:  write_pos (monotonic byte offset)
    Bytes 24-31:  write_seq (monotonic record sequence number)
    Bytes 32-63:  reserved

Data region (circular):
    Each record: [len:4][crc32:4][seq:4][payload:N][padding to 8B]
```

Key design decisions:
- **Monotonic write position** — the write pointer only moves forward; wrapping is handled via modulo. This means readers can detect when they've been lapped.
- **CRC32 per record** — readers verify integrity before returning a payload. Partially overwritten records are silently skipped.
- **8-byte alignment** — each record is padded so the next record header is naturally aligned.
- **No locks** — single-producer/single-consumer with atomic position reads. The producer never blocks.

## Binary Serialization

Messages use a compact binary format (FlatBuffers-inspired, no external dependencies):

```
MarketMessage:
    [type:1][sequence:8][timestamp_ns:8][payload_len:2][payload:N]

Ticker payload (~115 bytes for a typical FX tick):
    [symbol_len:2][symbol:N][time_len:2][time:N]
    [bid:8][ask:8][last:8][open:8][high:8][low:8]
    [bid_liquidity:8][ask_liquidity:8][tradeable:1]

DepthUpdate payload (variable):
    [symbol_len:2][symbol:N][time_len:2][time:N]
    [num_bids:2][bids: N * (price:8 + liquidity:8)]
    [num_asks:2][asks: N * (price:8 + liquidity:8)]
```

A full FX ticker message is ~115 bytes. At 16 MB buffer capacity, that's ~140,000 ticks before wrap-around — enough for hours of multi-instrument streaming at typical FX tick rates.

## Usage

### Installation

```bash
pip install -e .
```

### Producer

```python
from flat_ring_buffer import SharedRingBuffer, RingWriter
from flat_ring_buffer.serialization import MarketMessage, MessageType, Ticker

ring = SharedRingBuffer("/dev/shm/market_data", capacity=16*1024*1024, create=True)
writer = RingWriter(ring)

ticker = Ticker(
    symbol="EUR_USD",
    time="2025-01-15T10:00:00Z",
    bid=1.10234,
    ask=1.10256,
    last=1.10245,
)
msg = MarketMessage(type=MessageType.TICKER, data=ticker, sequence=0)
writer.write(msg.encode())
```

Or use the high-level producer API:

```python
from flat_ring_buffer.producer import MarketDataProducer

producer = MarketDataProducer("/dev/shm/market_data", capacity=16*1024*1024)
producer.publish_ticker(
    symbol="EUR_USD",
    time_iso="2025-01-15T10:00:00Z",
    bid=1.10234,
    ask=1.10256,
)
producer.publish_depth(
    symbol="EUR_USD",
    time_iso="2025-01-15T10:00:00Z",
    bids=[(1.10234, 500000), (1.10230, 300000)],
    asks=[(1.10256, 400000)],
)
```

### Consumer

```python
from flat_ring_buffer.consumer import MarketDataConsumer

consumer = MarketDataConsumer("/dev/shm/market_data", start_at_head=True)
for symbol, data in consumer.stream(["EUR_USD", "GBP_USD"]):
    print(f"{symbol}: {data}")
    # EUR_USD: {'mid': 1.10245, 'bid': 1.10234, 'ask': 1.10256, ...}
```

`start_at_head=True` begins reading from the current write position (only new messages). `start_at_head=False` reads from the oldest available record.

### Low-level access

```python
from flat_ring_buffer import SharedRingBuffer, RingReader
from flat_ring_buffer.serialization import MarketMessage

ring = SharedRingBuffer("/dev/shm/market_data", create=False)
reader = RingReader(ring, start_at_head=False)

while True:
    rec = reader.read_next(block=True)
    if rec is None:
        continue
    seq, payload = rec
    msg = MarketMessage.decode(payload)
    print(f"[{seq}] {msg.type.name}: {msg.data.symbol}")
```

## FlatBuffers Schema

The schema definition is in `schemas/market_data.fbs`. While the Python implementation uses a hand-rolled binary format for zero external dependencies, the schema documents the wire format and can be compiled with `flatc` for interop with C++/Rust/Go consumers.

## Tests

```bash
pip install -e ".[dev]"
pytest tests/ -v
```

```
27 passed in 0.13s
```

Tests cover:
- Ring buffer create/reopen, write/read, wrap-around, corruption detection
- Binary serialization roundtrips for all message types
- Producer/consumer integration with instrument filtering
- High-throughput (10K messages), CRC integrity, edge cases

## Design Context

This was built for a live algorithmic trading system that streams FX tick data from OANDA's API across 20+ instruments. The original architecture ran producer and consumer as separate processes on the same machine — the producer subscribing to OANDA's streaming API, the consumer feeding ticks into a reinforcement learning trading agent.

Shared memory was chosen over TCP/WebSocket/Redis because:
- **Zero copy** — no serialization/deserialization at the transport layer
- **No network stack** — kernel bypass for same-machine IPC
- **Backpressure is free** — slow consumers just get fast-forwarded, never block the producer
- **Persistence optional** — `/dev/shm` is RAM-backed; use a file path for disk persistence

## License

MIT
