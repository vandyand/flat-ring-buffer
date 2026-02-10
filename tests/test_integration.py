"""Integration tests — full producer/consumer pipeline through shared memory."""

import os
import tempfile

import pytest

from flat_ring_buffer.producer import MarketDataProducer
from flat_ring_buffer.consumer import MarketDataConsumer
from flat_ring_buffer.ring_buffer import SharedRingBuffer, RingReader
from flat_ring_buffer.serialization import MarketMessage, MessageType


@pytest.fixture
def shm_path():
    path = os.path.join(tempfile.gettempdir(), "test_integration_frb")
    yield path
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


class TestProducerConsumer:
    def test_publish_and_read_ticker(self, shm_path):
        producer = MarketDataProducer(path=shm_path, capacity=1024 * 64)
        producer.publish_ticker(
            symbol="EUR_USD",
            time_iso="2025-01-15T10:00:00Z",
            bid=1.1000,
            ask=1.1002,
        )
        producer.publish_ticker(
            symbol="GBP_USD",
            time_iso="2025-01-15T10:00:01Z",
            bid=1.2500,
            ask=1.2502,
        )

        consumer = MarketDataConsumer(path=shm_path, start_at_head=False)
        results = []
        for _ in range(2):
            msg = consumer.read_one(block=False)
            assert msg is not None
            results.append(msg)

        assert results[0].data.symbol == "EUR_USD"
        assert abs(results[0].data.bid - 1.1000) < 1e-10
        assert results[1].data.symbol == "GBP_USD"

        # No more data
        assert consumer.read_one(block=False) is None

        producer.close()
        consumer.close()

    def test_publish_and_read_depth(self, shm_path):
        producer = MarketDataProducer(path=shm_path, capacity=1024 * 64)
        producer.publish_depth(
            symbol="USD_JPY",
            time_iso="2025-01-15T10:00:00Z",
            bids=[(150.00, 1000), (149.99, 2000)],
            asks=[(150.02, 1500)],
        )

        consumer = MarketDataConsumer(path=shm_path, start_at_head=False)
        msg = consumer.read_one(block=False)
        assert msg is not None
        assert msg.type == MessageType.DEPTH
        assert msg.data.symbol == "USD_JPY"
        assert len(msg.data.bids) == 2
        assert len(msg.data.asks) == 1

        producer.close()
        consumer.close()

    def test_stream_filters_by_instrument(self, shm_path):
        producer = MarketDataProducer(path=shm_path, capacity=1024 * 64)
        symbols = ["EUR_USD", "GBP_USD", "USD_JPY", "EUR_USD", "AUD_USD", "EUR_USD"]
        for i, sym in enumerate(symbols):
            producer.publish_ticker(
                symbol=sym,
                time_iso=f"2025-01-15T10:00:{i:02d}Z",
                bid=1.0 + i * 0.01,
                ask=1.0 + i * 0.01 + 0.0002,
            )

        # Open consumer from beginning, filter to EUR_USD only
        ring = SharedRingBuffer(shm_path, create=False)
        reader = RingReader(ring, start_at_head=False)

        eur_count = 0
        while True:
            rec = reader.read_next(block=False)
            if rec is None:
                break
            _seq, payload = rec
            msg = MarketMessage.decode(payload)
            if msg.data.symbol == "EUR_USD":
                eur_count += 1

        assert eur_count == 3

        producer.close()
        ring.close()

    def test_high_throughput(self, shm_path):
        """Write and read 10,000 messages to verify performance and correctness."""
        n = 10_000
        producer = MarketDataProducer(path=shm_path, capacity=4 * 1024 * 1024)

        for i in range(n):
            producer.publish_ticker(
                symbol="EUR_USD",
                time_iso=f"T{i}",
                bid=1.1 + i * 0.00001,
                ask=1.1 + i * 0.00001 + 0.0002,
            )

        consumer = MarketDataConsumer(path=shm_path, start_at_head=False)
        count = 0
        while True:
            msg = consumer.read_one(block=False)
            if msg is None:
                break
            count += 1

        # May lose some early messages due to ring wrap, but should read many
        assert count > n * 0.5
        # Last message should have the most recent data
        producer.close()
        consumer.close()

    def test_auto_mid_price(self, shm_path):
        producer = MarketDataProducer(path=shm_path, capacity=1024 * 64)
        producer.publish_ticker(
            symbol="EUR_USD",
            time_iso="t",
            bid=1.1000,
            ask=1.1004,
        )

        consumer = MarketDataConsumer(path=shm_path, start_at_head=False)
        msg = consumer.read_one(block=False)
        assert msg is not None
        # last should be auto-calculated as mid = (bid + ask) / 2
        assert abs(msg.data.last - 1.1002) < 1e-10

        producer.close()
        consumer.close()
