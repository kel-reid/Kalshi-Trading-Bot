"""
Offline Market Data Recording & Backtesting Package (Issue #86).

Strictly isolated from live order execution: modules in this package must never
import or invoke ``execution.order_manager`` or place exchange orders.
"""

from backtest.recorder import (
    BOOK_FIELDS,
    POLYMARKET_FIELDS,
    TRADE_FIELDS,
    MarketDataRecorder,
    PartitionedStreamWriter,
    RecorderStats,
    parse_kalshi_public_trade,
)

__all__ = [
    "BOOK_FIELDS",
    "POLYMARKET_FIELDS",
    "TRADE_FIELDS",
    "MarketDataRecorder",
    "PartitionedStreamWriter",
    "RecorderStats",
    "parse_kalshi_public_trade",
]
