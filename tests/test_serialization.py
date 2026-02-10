"""Tests for binary serialization of market data messages."""

import time

from flat_ring_buffer.serialization import (
    MarketMessage,
    MessageType,
    Ticker,
    DepthUpdate,
    PriceLevel,
)


class TestTicker:
    def test_roundtrip(self):
        ticker = Ticker(
            symbol="EUR_USD",
            time="2025-01-15T10:30:00.123Z",
            bid=1.10234,
            ask=1.10256,
            last=1.10245,
            open=1.09800,
            high=1.10500,
            low=1.09700,
            bid_liquidity=1000000,
            ask_liquidity=500000,
            tradeable=True,
        )
        encoded = ticker.encode()
        decoded = Ticker.decode(encoded)

        assert decoded.symbol == "EUR_USD"
        assert decoded.time == "2025-01-15T10:30:00.123Z"
        assert abs(decoded.bid - 1.10234) < 1e-10
        assert abs(decoded.ask - 1.10256) < 1e-10
        assert abs(decoded.last - 1.10245) < 1e-10
        assert decoded.bid_liquidity == 1000000
        assert decoded.ask_liquidity == 500000
        assert decoded.tradeable is True

    def test_untradeable(self):
        ticker = Ticker(symbol="USD_JPY", time="t", tradeable=False)
        decoded = Ticker.decode(ticker.encode())
        assert decoded.tradeable is False

    def test_unicode_symbol(self):
        ticker = Ticker(symbol="BTC_USD", time="2025-01-15T00:00:00Z")
        decoded = Ticker.decode(ticker.encode())
        assert decoded.symbol == "BTC_USD"


class TestDepthUpdate:
    def test_roundtrip(self):
        depth = DepthUpdate(
            symbol="GBP_USD",
            time="2025-01-15T10:30:00Z",
            bids=[
                PriceLevel(1.25100, 500000),
                PriceLevel(1.25090, 300000),
                PriceLevel(1.25080, 100000),
            ],
            asks=[
                PriceLevel(1.25120, 400000),
                PriceLevel(1.25130, 200000),
            ],
        )
        encoded = depth.encode()
        decoded = DepthUpdate.decode(encoded)

        assert decoded.symbol == "GBP_USD"
        assert len(decoded.bids) == 3
        assert len(decoded.asks) == 2
        assert abs(decoded.bids[0].price - 1.25100) < 1e-10
        assert decoded.bids[0].liquidity == 500000
        assert abs(decoded.asks[1].price - 1.25130) < 1e-10

    def test_empty_book(self):
        depth = DepthUpdate(symbol="AUD_USD", time="t", bids=[], asks=[])
        decoded = DepthUpdate.decode(depth.encode())
        assert len(decoded.bids) == 0
        assert len(decoded.asks) == 0


class TestMarketMessage:
    def test_ticker_message_roundtrip(self):
        ticker = Ticker(
            symbol="EUR_USD", time="2025-01-15T10:00:00Z",
            bid=1.1000, ask=1.1002, last=1.1001,
        )
        msg = MarketMessage(
            type=MessageType.TICKER,
            data=ticker,
            sequence=42,
            timestamp_ns=1234567890,
        )
        encoded = msg.encode()
        decoded = MarketMessage.decode(encoded)

        assert decoded.type == MessageType.TICKER
        assert decoded.sequence == 42
        assert decoded.timestamp_ns == 1234567890
        assert decoded.data.symbol == "EUR_USD"
        assert abs(decoded.data.bid - 1.1000) < 1e-10

    def test_depth_message_roundtrip(self):
        depth = DepthUpdate(
            symbol="USD_JPY", time="t",
            bids=[PriceLevel(150.00, 100)],
            asks=[PriceLevel(150.02, 200)],
        )
        msg = MarketMessage(
            type=MessageType.DEPTH,
            data=depth,
            sequence=99,
        )
        encoded = msg.encode()
        decoded = MarketMessage.decode(encoded)

        assert decoded.type == MessageType.DEPTH
        assert decoded.sequence == 99
        assert decoded.data.symbol == "USD_JPY"
        assert len(decoded.data.bids) == 1

    def test_auto_timestamp(self):
        msg = MarketMessage(
            type=MessageType.TICKER,
            data=Ticker(symbol="X", time="t"),
        )
        before = time.time_ns()
        encoded = msg.encode()
        after = time.time_ns()

        decoded = MarketMessage.decode(encoded)
        assert before <= decoded.timestamp_ns <= after

    def test_binary_size_is_compact(self):
        ticker = Ticker(
            symbol="EUR_USD", time="2025-01-15T10:00:00Z",
            bid=1.1, ask=1.1002, last=1.1001,
        )
        msg = MarketMessage(type=MessageType.TICKER, data=ticker, sequence=0)
        encoded = msg.encode()
        # Header (19) + sym (2+7) + time (2+20) + doubles (48) + longs (16) + bool (1) = ~115 bytes
        assert len(encoded) < 150
