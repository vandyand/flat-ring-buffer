"""
Shared-memory flat ring buffer for lock-free single-producer / single-consumer IPC.

Layout (all integers little-endian):
    Bytes 0-3:    magic (0x46524200 = "FRB\0")
    Bytes 4-7:    version (1)
    Bytes 8-15:   capacity (uint64) — usable data region size in bytes
    Bytes 16-23:  write_pos (uint64) — monotonic byte offset (wraps via modulo)
    Bytes 24-31:  write_seq (uint64) — monotonic record sequence number
    Bytes 32-63:  reserved (padding to 64B cache line)
    Bytes 64+:    data region

Each record in the data region:
    Bytes 0-3:    record_len (uint32) — length of payload
    Bytes 4-7:    checksum (uint32) — CRC32 of payload
    Bytes 8-11:   sequence (uint32) — low 32 bits of write_seq
    Bytes 12+:    payload (record_len bytes)
    Padded to 8-byte alignment
"""

from __future__ import annotations

import mmap
import os
import struct
import zlib
from pathlib import Path
from typing import Optional, Tuple

MAGIC = 0x46524200  # "FRB\0"
VERSION = 1
HEADER_SIZE = 64
RECORD_HEADER_SIZE = 12  # len(4) + crc(4) + seq(4)
ALIGNMENT = 8

_HDR_STRUCT = struct.Struct("<IIQ")  # magic, version, capacity
_POS_STRUCT = struct.Struct("<Q")  # write_pos or write_seq
_REC_STRUCT = struct.Struct("<III")  # record_len, crc32, seq_low32


def _align(n: int) -> int:
    return (n + ALIGNMENT - 1) & ~(ALIGNMENT - 1)


class SharedRingBuffer:
    """Manages a memory-mapped ring buffer backed by a file or /dev/shm path."""

    def __init__(self, path: str, capacity: int = 0, create: bool = False) -> None:
        self.path = path
        self._fd: Optional[int] = None
        self._mm: Optional[mmap.mmap] = None

        if create:
            if capacity <= 0:
                raise ValueError("capacity must be positive when creating")
            total = HEADER_SIZE + capacity
            fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o666)
            os.ftruncate(fd, total)
            self._fd = fd
            self._mm = mmap.mmap(fd, total)
            # Write header
            _HDR_STRUCT.pack_into(self._mm, 0, MAGIC, VERSION, capacity)
            # Zero write_pos and write_seq
            _POS_STRUCT.pack_into(self._mm, 16, 0)
            _POS_STRUCT.pack_into(self._mm, 24, 0)
            self.capacity = capacity
        else:
            fd = os.open(path, os.O_RDWR)
            # Read header to determine total size
            stat = os.fstat(fd)
            self._fd = fd
            self._mm = mmap.mmap(fd, stat.st_size)
            magic, version, capacity = _HDR_STRUCT.unpack_from(self._mm, 0)
            if magic != MAGIC:
                raise ValueError(f"Invalid magic: 0x{magic:08X} (expected 0x{MAGIC:08X})")
            if version != VERSION:
                raise ValueError(f"Unsupported version: {version}")
            self.capacity = capacity

    @property
    def write_pos(self) -> int:
        return _POS_STRUCT.unpack_from(self._mm, 16)[0]

    @write_pos.setter
    def write_pos(self, val: int) -> None:
        _POS_STRUCT.pack_into(self._mm, 16, val)

    @property
    def write_seq(self) -> int:
        return _POS_STRUCT.unpack_from(self._mm, 24)[0]

    @write_seq.setter
    def write_seq(self, val: int) -> None:
        _POS_STRUCT.pack_into(self._mm, 24, val)

    def _data_offset(self, pos: int) -> int:
        """Convert a monotonic byte position to an offset in the data region."""
        return HEADER_SIZE + (pos % self.capacity)

    def _write_bytes_at(self, offset: int, data: bytes) -> None:
        """Write bytes into the data region, handling wrap-around."""
        data_start = HEADER_SIZE
        data_end = HEADER_SIZE + self.capacity
        n = len(data)
        space_to_end = data_end - offset
        if n <= space_to_end:
            self._mm[offset : offset + n] = data
        else:
            self._mm[offset : data_end] = data[:space_to_end]
            remaining = n - space_to_end
            self._mm[data_start : data_start + remaining] = data[space_to_end:]

    def _read_bytes_at(self, offset: int, n: int) -> bytes:
        """Read n bytes from the data region, handling wrap-around."""
        data_start = HEADER_SIZE
        data_end = HEADER_SIZE + self.capacity
        space_to_end = data_end - offset
        if n <= space_to_end:
            return bytes(self._mm[offset : offset + n])
        else:
            part1 = bytes(self._mm[offset : data_end])
            remaining = n - space_to_end
            part2 = bytes(self._mm[data_start : data_start + remaining])
            return part1 + part2

    def close(self) -> None:
        if self._mm is not None:
            self._mm.close()
            self._mm = None
        if self._fd is not None:
            os.close(self._fd)
            self._fd = None

    def unlink(self) -> None:
        """Remove the backing file."""
        try:
            os.unlink(self.path)
        except FileNotFoundError:
            pass

    def __del__(self) -> None:
        self.close()


class RingWriter:
    """Appends records to a SharedRingBuffer."""

    def __init__(self, ring: SharedRingBuffer) -> None:
        self.ring = ring

    def write(self, payload: bytes) -> int:
        """Write a payload into the ring buffer. Returns the sequence number."""
        record_len = len(payload)
        total = _align(RECORD_HEADER_SIZE + record_len)
        if total > self.ring.capacity:
            raise ValueError(
                f"Record too large: {total} bytes > capacity {self.ring.capacity}"
            )

        crc = zlib.crc32(payload) & 0xFFFFFFFF
        seq = self.ring.write_seq
        header = _REC_STRUCT.pack(record_len, crc, seq & 0xFFFFFFFF)

        pos = self.ring.write_pos
        offset = self.ring._data_offset(pos)
        self.ring._write_bytes_at(offset, header + payload)

        self.ring.write_pos = pos + total
        self.ring.write_seq = seq + 1
        return seq


class RingReader:
    """Reads records from a SharedRingBuffer."""

    def __init__(self, ring: SharedRingBuffer, start_at_head: bool = True) -> None:
        self.ring = ring
        if start_at_head:
            self.read_pos = ring.write_pos
        else:
            self.read_pos = self._find_oldest_valid()

    def _find_oldest_valid(self) -> int:
        """Find the oldest readable position. If buffer hasn't wrapped, start at 0."""
        wp = self.ring.write_pos
        if wp <= self.ring.capacity:
            return 0
        return wp - self.ring.capacity

    def read_next(self, block: bool = False) -> Optional[Tuple[int, bytes]]:
        """
        Read the next record. Returns (sequence, payload) or None.
        If block=True, spins until data is available.
        """
        while True:
            wp = self.ring.write_pos
            if self.read_pos >= wp:
                if not block:
                    return None
                continue

            # Check if our read_pos has been overwritten (writer lapped us)
            if wp - self.read_pos > self.ring.capacity:
                self.read_pos = wp - self.ring.capacity

            offset = self.ring._data_offset(self.read_pos)
            header_bytes = self.ring._read_bytes_at(offset, RECORD_HEADER_SIZE)
            record_len, expected_crc, seq_low = _REC_STRUCT.unpack(header_bytes)

            if record_len == 0 or record_len > self.ring.capacity:
                # Corrupted or zeroed region — skip forward
                self.read_pos += ALIGNMENT
                continue

            payload_offset = self.ring._data_offset(self.read_pos + RECORD_HEADER_SIZE)
            payload = self.ring._read_bytes_at(payload_offset, record_len)

            actual_crc = zlib.crc32(payload) & 0xFFFFFFFF
            total = _align(RECORD_HEADER_SIZE + record_len)

            if actual_crc != expected_crc:
                # CRC mismatch — record was partially overwritten, skip
                self.read_pos += total
                continue

            self.read_pos += total
            return seq_low, payload
