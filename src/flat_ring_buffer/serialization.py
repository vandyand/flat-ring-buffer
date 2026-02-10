"""
FlatBuffers-compatible binary serialization for market data messages.

Binary format (little-endian):
    MarketMessage:
        byte 0:       message_type (0=TICKER, 1=DEPTH)
        bytes 1-8:    sequence (uint64)
        bytes 9-16:   timestamp_ns (int64)
        bytes 17-18:  payload_len (uint16)
        bytes 19+:    payload (Ticker or DepthUpdate)

    Ticker:
        bytes 0-1:    symbol_len (uint16)
        bytes 2+:     symbol (UTF-8)
        next 26:      time_len(2) + time(variable)
        next 64:      bid(8) + ask(8) + last(8) + open(8) + high(8) + low(8)
        next 16:      bid_liquidity(8) + ask_liquidity(8)
        next 1:       tradeable (bool)

    DepthUpdate:
        bytes 0-1:    symbol_len (uint16)
        bytes 2+:     symbol (UTF-8)
        next:         time_len(2) + time(variable)
        next 2:       num_bids (uint16)
        next:         bids (each: price(8) + liquidity(8) = 16 bytes)
        next 2:       num_asks (uint16)
        next:         asks (each: price(8) + liquidity(8) = 16 bytes)
"""

from __future__ import annotations

import struct
import time
from dataclasses import dataclass, field
from enum import IntEnum
from typing import List, Optional


class MessageType(IntEnum):
    TICKER = 0
    DEPTH = 1


@dataclass
class PriceLevel:
    price: float
    liquidity: int

    def encode(self) -> bytes:
        return struct.pack("<dq", self.price, self.liquidity)

    @classmethod
    def decode(cls, data: bytes, offset: int = 0) -> tuple[PriceLevel, int]:
        price, liquidity = struct.unpack_from("<dq", data, offset)
        return cls(price=price, liquidity=liquidity), offset + 16


@dataclass
class Ticker:
    symbol: str
    time: str
    bid: float = 0.0
    ask: float = 0.0
    last: float = 0.0
    open: float = 0.0
    high: float = 0.0
    low: float = 0.0
    bid_liquidity: int = 0
    ask_liquidity: int = 0
    tradeable: bool = True

    def encode(self) -> bytes:
        sym_bytes = self.symbol.encode("utf-8")
        time_bytes = self.time.encode("utf-8")
        parts = [
            struct.pack("<H", len(sym_bytes)),
            sym_bytes,
            struct.pack("<H", len(time_bytes)),
            time_bytes,
            struct.pack(
                "<dddddd",
                self.bid, self.ask, self.last,
                self.open, self.high, self.low,
            ),
            struct.pack("<qq", self.bid_liquidity, self.ask_liquidity),
            struct.pack("<B", 1 if self.tradeable else 0),
        ]
        return b"".join(parts)

    @classmethod
    def decode(cls, data: bytes, offset: int = 0) -> Ticker:
        pos = offset
        sym_len = struct.unpack_from("<H", data, pos)[0]; pos += 2
        symbol = data[pos : pos + sym_len].decode("utf-8"); pos += sym_len
        time_len = struct.unpack_from("<H", data, pos)[0]; pos += 2
        time_str = data[pos : pos + time_len].decode("utf-8"); pos += time_len
        bid, ask, last, opn, high, low = struct.unpack_from("<dddddd", data, pos); pos += 48
        bid_liq, ask_liq = struct.unpack_from("<qq", data, pos); pos += 16
        tradeable = struct.unpack_from("<B", data, pos)[0] != 0
        return cls(
            symbol=symbol, time=time_str,
            bid=bid, ask=ask, last=last,
            open=opn, high=high, low=low,
            bid_liquidity=bid_liq, ask_liquidity=ask_liq,
            tradeable=tradeable,
        )


@dataclass
class DepthUpdate:
    symbol: str
    time: str
    bids: List[PriceLevel] = field(default_factory=list)
    asks: List[PriceLevel] = field(default_factory=list)

    def encode(self) -> bytes:
        sym_bytes = self.symbol.encode("utf-8")
        time_bytes = self.time.encode("utf-8")
        parts = [
            struct.pack("<H", len(sym_bytes)),
            sym_bytes,
            struct.pack("<H", len(time_bytes)),
            time_bytes,
            struct.pack("<H", len(self.bids)),
        ]
        for level in self.bids:
            parts.append(level.encode())
        parts.append(struct.pack("<H", len(self.asks)))
        for level in self.asks:
            parts.append(level.encode())
        return b"".join(parts)

    @classmethod
    def decode(cls, data: bytes, offset: int = 0) -> DepthUpdate:
        pos = offset
        sym_len = struct.unpack_from("<H", data, pos)[0]; pos += 2
        symbol = data[pos : pos + sym_len].decode("utf-8"); pos += sym_len
        time_len = struct.unpack_from("<H", data, pos)[0]; pos += 2
        time_str = data[pos : pos + time_len].decode("utf-8"); pos += time_len
        num_bids = struct.unpack_from("<H", data, pos)[0]; pos += 2
        bids = []
        for _ in range(num_bids):
            level, pos = PriceLevel.decode(data, pos)
            bids.append(level)
        num_asks = struct.unpack_from("<H", data, pos)[0]; pos += 2
        asks = []
        for _ in range(num_asks):
            level, pos = PriceLevel.decode(data, pos)
            asks.append(level)
        return cls(symbol=symbol, time=time_str, bids=bids, asks=asks)


@dataclass
class MarketMessage:
    type: MessageType
    data: Ticker | DepthUpdate
    sequence: int = 0
    timestamp_ns: int = 0

    def encode(self) -> bytes:
        payload = self.data.encode()
        header = struct.pack(
            "<BQqH",
            int(self.type),
            self.sequence,
            self.timestamp_ns or time.time_ns(),
            len(payload),
        )
        return header + payload

    @classmethod
    def decode(cls, data: bytes, offset: int = 0) -> MarketMessage:
        pos = offset
        msg_type, sequence, ts_ns, payload_len = struct.unpack_from("<BQqH", data, pos)
        pos += 19  # 1 + 8 + 8 + 2
        msg_type = MessageType(msg_type)
        payload_bytes = data[pos : pos + payload_len]
        if msg_type == MessageType.TICKER:
            payload = Ticker.decode(payload_bytes)
        elif msg_type == MessageType.DEPTH:
            payload = DepthUpdate.decode(payload_bytes)
        else:
            raise ValueError(f"Unknown message type: {msg_type}")
        return cls(type=msg_type, data=payload, sequence=sequence, timestamp_ns=ts_ns)
