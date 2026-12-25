"""
Venue-Agnostic Exchange Gateway Protocol and Normalized Domain Models.

Decouples strategy pricing, risk, and inventory logic from exchange-specific REST
and WebSocket details (Kalshi, Polymarket US, etc.). Uses Decimal fixed-point
values for prices and contract quantities to prevent floating-point drift.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Dict, List, Optional, Protocol, runtime_checkable


@dataclass(frozen=True)
class NormalizedOrderRequest:
    """Venue-agnostic limit or market order submission request."""

    market_id: str
    action: str  # "buy" | "sell"
    side: str  # "yes" | "no"
    price_dollars: Decimal  # e.g. Decimal("0.55")
    quantity: Decimal  # e.g. Decimal("5")
    order_type: str = "limit"  # "limit" | "market"
    time_in_force: str = "gtc"  # "gtc" | "ioc" | "fok"
    post_only: bool = True
    reduce_only: bool = False
    client_order_id: Optional[str] = None


@dataclass(frozen=True)
class NormalizedOrderResult:
    """Normalized response from submitting an order to an exchange."""

    venue: str
    market_id: str
    order_id: Optional[str]
    client_order_id: Optional[str]
    status: str  # "resting" | "filled" | "partial" | "rejected" | "unknown"
    filled_quantity: Decimal = Decimal("0")
    remaining_quantity: Decimal = Decimal("0")
    raw: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class NormalizedOpenOrder:
    """Normalized resting order returned from an exchange open-orders query."""

    venue: str
    market_id: str
    order_id: str
    client_order_id: Optional[str]
    action: str  # "buy" | "sell"
    side: str  # "yes" | "no"
    price_dollars: Decimal
    quantity: Decimal
    remaining_quantity: Decimal
    status: str
    raw: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class NormalizedPosition:
    """Normalized net position for a single binary market."""

    venue: str
    market_id: str
    net_quantity: Decimal  # >0 = long YES, <0 = short YES / long NO
    avg_entry_price_dollars: Optional[Decimal] = None
    market_value_dollars: Optional[Decimal] = None
    raw: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class NormalizedBalance:
    """Normalized USD account balance summary."""

    venue: str
    available_dollars: Decimal
    total_equity_dollars: Decimal
    raw: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class NormalizedBookLevel:
    """Single orderbook price level."""

    price_dollars: Decimal
    quantity: Decimal


@dataclass(frozen=True)
class NormalizedOrderbook:
    """Normalized L2 orderbook snapshot for a binary market (YES perspective)."""

    venue: str
    market_id: str
    bids: List[NormalizedBookLevel] = field(default_factory=list)
    asks: List[NormalizedBookLevel] = field(default_factory=list)
    timestamp_ms: Optional[int] = None

    @property
    def best_bid(self) -> Optional[Decimal]:
        return max((lvl.price_dollars for lvl in self.bids), default=None)

    @property
    def best_ask(self) -> Optional[Decimal]:
        return min((lvl.price_dollars for lvl in self.asks), default=None)


@runtime_checkable
class ExchangeGateway(Protocol):
    """Minimal venue-agnostic interface for prediction-market order execution and state queries."""

    venue: str

    def place_order(self, request: NormalizedOrderRequest) -> NormalizedOrderResult:
        ...

    def cancel_order(self, order_id: str, market_id: Optional[str] = None) -> bool:
        ...

    def cancel_all_orders(self, market_id: Optional[str] = None) -> int:
        ...

    def get_open_orders(self, market_id: Optional[str] = None) -> List[NormalizedOpenOrder]:
        ...

    def get_orderbook(self, market_id: str) -> NormalizedOrderbook:
        ...

    def get_positions(self) -> List[NormalizedPosition]:
        ...

    def get_balance(self) -> NormalizedBalance:
        ...
