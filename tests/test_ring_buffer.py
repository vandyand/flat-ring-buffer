"""Tests for the shared memory ring buffer core."""

import os
import tempfile

import pytest

from flat_ring_buffer.ring_buffer import (
    SharedRingBuffer,
    RingWriter,
    RingReader,
    HEADER_SIZE,
    ALIGNMENT,
)


@pytest.fixture
def ring_path():
    path = os.path.join(tempfile.gettempdir(), "test_ring_buffer")
    yield path
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


class TestSharedRingBuffer:
    def test_create_and_reopen(self, ring_path):
        ring = SharedRingBuffer(ring_path, capacity=4096, create=True)
        assert ring.capacity == 4096
        assert ring.write_pos == 0
        assert ring.write_seq == 0
        ring.close()

        ring2 = SharedRingBuffer(ring_path, create=False)
        assert ring2.capacity == 4096
        ring2.close()

    def test_invalid_magic_raises(self, ring_path):
        # Write garbage
        with open(ring_path, "wb") as f:
            f.write(b"\x00" * 128)
        with pytest.raises(ValueError, match="Invalid magic"):
            SharedRingBuffer(ring_path, create=False)

    def test_create_requires_positive_capacity(self, ring_path):
        with pytest.raises(ValueError, match="capacity must be positive"):
            SharedRingBuffer(ring_path, capacity=0, create=True)

    def test_unlink(self, ring_path):
        ring = SharedRingBuffer(ring_path, capacity=1024, create=True)
        ring.close()
        assert os.path.exists(ring_path)
        ring.unlink()
        assert not os.path.exists(ring_path)


class TestWriterReader:
    def test_write_and_read_single(self, ring_path):
        ring = SharedRingBuffer(ring_path, capacity=4096, create=True)
        writer = RingWriter(ring)
        reader = RingReader(ring, start_at_head=False)

        payload = b"hello world"
        seq = writer.write(payload)
        assert seq == 0

        result = reader.read_next(block=False)
        assert result is not None
        rseq, rpayload = result
        assert rseq == 0
        assert rpayload == payload

    def test_write_and_read_multiple(self, ring_path):
        ring = SharedRingBuffer(ring_path, capacity=4096, create=True)
        writer = RingWriter(ring)
        reader = RingReader(ring, start_at_head=False)

        payloads = [f"message-{i}".encode() for i in range(20)]
        for p in payloads:
            writer.write(p)

        results = []
        while True:
            rec = reader.read_next(block=False)
            if rec is None:
                break
            results.append(rec[1])
        assert results == payloads

    def test_read_empty_returns_none(self, ring_path):
        ring = SharedRingBuffer(ring_path, capacity=4096, create=True)
        reader = RingReader(ring, start_at_head=False)
        assert reader.read_next(block=False) is None

    def test_start_at_head_skips_existing(self, ring_path):
        ring = SharedRingBuffer(ring_path, capacity=4096, create=True)
        writer = RingWriter(ring)

        # Write some data before reader starts
        writer.write(b"old-1")
        writer.write(b"old-2")

        # Reader starts at head — should not see old data
        reader = RingReader(ring, start_at_head=True)
        assert reader.read_next(block=False) is None

        # New data should be visible
        writer.write(b"new-1")
        result = reader.read_next(block=False)
        assert result is not None
        assert result[1] == b"new-1"

    def test_wrap_around(self, ring_path):
        # Small capacity to force wrapping
        capacity = 256
        ring = SharedRingBuffer(ring_path, capacity=capacity, create=True)
        writer = RingWriter(ring)

        # Write enough to wrap around multiple times
        payloads = []
        for i in range(50):
            p = f"wrap-{i:04d}".encode()
            writer.write(p)
            payloads.append(p)

        # Reader from oldest valid position
        reader = RingReader(ring, start_at_head=False)
        results = []
        while True:
            rec = reader.read_next(block=False)
            if rec is None:
                break
            results.append(rec[1])

        # Should get the most recent records (older ones were overwritten)
        assert len(results) > 0
        assert len(results) < len(payloads)  # some were overwritten
        # Last record should be the most recent
        assert results[-1] == payloads[-1]

    def test_large_payload(self, ring_path):
        ring = SharedRingBuffer(ring_path, capacity=1024 * 1024, create=True)
        writer = RingWriter(ring)
        reader = RingReader(ring, start_at_head=False)

        payload = os.urandom(50_000)
        writer.write(payload)

        result = reader.read_next(block=False)
        assert result is not None
        assert result[1] == payload

    def test_payload_too_large_raises(self, ring_path):
        ring = SharedRingBuffer(ring_path, capacity=64, create=True)
        writer = RingWriter(ring)

        with pytest.raises(ValueError, match="Record too large"):
            writer.write(b"x" * 100)

    def test_crc_integrity(self, ring_path):
        ring = SharedRingBuffer(ring_path, capacity=4096, create=True)
        writer = RingWriter(ring)

        writer.write(b"integrity-test")

        # Corrupt a byte in the payload region
        ring._mm[HEADER_SIZE + 15] ^= 0xFF

        reader = RingReader(ring, start_at_head=False)
        # Should skip the corrupted record
        result = reader.read_next(block=False)
        assert result is None

    def test_separate_ring_instances(self, ring_path):
        """Simulate producer and consumer as separate processes."""
        producer_ring = SharedRingBuffer(ring_path, capacity=4096, create=True)
        writer = RingWriter(producer_ring)

        consumer_ring = SharedRingBuffer(ring_path, create=False)
        reader = RingReader(consumer_ring, start_at_head=False)

        writer.write(b"cross-process")
        result = reader.read_next(block=False)
        assert result is not None
        assert result[1] == b"cross-process"

        producer_ring.close()
        consumer_ring.close()
