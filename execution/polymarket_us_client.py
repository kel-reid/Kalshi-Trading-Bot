"""
Polymarket US REST Client implementing the ExchangeGateway protocol.

Connects to:
- Authenticated Trading & Portfolio API: https://api.polymarket.us
- Public Market Data Gateway:            https://gateway.polymarket.us

Authentication uses Ed25519 request signatures via auth.polymarket_us_auth.PolymarketUSAuth.
All prices and quantities are validated at ingress using Decimal fixed-point arithmetic.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
import logging
from typing import Any, Dict, List, Optional, Tuple
import uuid

import requests

from auth.polymarket_us_auth import PolymarketUSAuth
from execution.exchange_gateway import (
    NormalizedBalance,
    NormalizedBookLevel,
    NormalizedOpenOrder,
    NormalizedOrderRequest,
    NormalizedOrderResult,
    NormalizedOrderbook,
    NormalizedPosition,
)

logger = logging.getLogger("PolymarketUSClient")

DEFAULT_TRADING_BASE_URL = "https://api.polymarket.us"
DEFAULT_GATEWAY_BASE_URL = "https://gateway.polymarket.us"

_INTENT_MAP: Dict[Tuple[str, str], str] = {
    ("buy", "yes"): "ORDER_INTENT_BUY_LONG",
    ("sell", "yes"): "ORDER_INTENT_SELL_LONG",
    ("buy", "no"): "ORDER_INTENT_BUY_SHORT",
    ("sell", "no"): "ORDER_INTENT_SELL_SHORT",
}

_REVERSE_INTENT_MAP: Dict[str, Tuple[str, str]] = {
    v: k for k, v in _INTENT_MAP.items()
}

_TIF_MAP: Dict[str, str] = {
    "gtc": "TIME_IN_FORCE_GOOD_TILL_CANCEL",
    "ioc": "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL",
    "fok": "TIME_IN_FORCE_FILL_OR_KILL",
}

_ORDER_TYPE_MAP: Dict[str, str] = {
    "limit": "ORDER_TYPE_LIMIT",
    "market": "ORDER_TYPE_MARKET",
}


def _to_decimal(raw: Any, default: Optional[Decimal] = None) -> Optional[Decimal]:
    """Safely converts wire strings, numbers, or {'value': ...} dicts into finite Decimal."""
    if isinstance(raw, dict):
        raw = raw.get("value")
    if raw is None or isinstance(raw, bool):
        return default
    try:
        val = Decimal(str(raw).strip())
        if not val.is_finite():
            return default
        return val
    except (InvalidOperation, ValueError, TypeError):
        return default


def map_intent(action: str, side: str) -> str:
    """Maps normalized (action, side) to Polymarket US order intent enum."""
    key = (str(action or "").strip().lower(), str(side or "").strip().lower())
    if key not in _INTENT_MAP:
        raise ValueError(f"Unsupported (action, side) pair for Polymarket US: {key!r}")
    return _INTENT_MAP[key]


def parse_intent(intent: str) -> Tuple[str, str]:
    """Maps Polymarket US order intent enum back to normalized (action, side)."""
    norm = str(intent or "").strip().upper()
    if norm not in _REVERSE_INTENT_MAP:
        raise ValueError(f"Unknown Polymarket US order intent: {intent!r}")
    return _REVERSE_INTENT_MAP[norm]


class PolymarketUSClient:
    """
    Synchronous REST client for Polymarket US implementing ExchangeGateway.

    Public market data methods (get_orderbook, get_bbo, list_events, get_market_by_slug)
    can be used without credentials; trading/portfolio methods require PolymarketUSAuth.
    """

    venue: str = "polymarket_us"

    def __init__(
        self,
        auth: Optional[PolymarketUSAuth] = None,
        trading_base_url: str = DEFAULT_TRADING_BASE_URL,
        gateway_base_url: str = DEFAULT_GATEWAY_BASE_URL,
        timeout_seconds: float = 10.0,
        session: Optional[requests.Session] = None,
    ) -> None:
        self.auth = auth
        self.trading_base_url = trading_base_url.rstrip("/")
        self.gateway_base_url = gateway_base_url.rstrip("/")
        self.timeout_seconds = float(timeout_seconds)
        self.session = session or requests.Session()

    def _require_auth(self) -> PolymarketUSAuth:
        if self.auth is None:
            raise RuntimeError(
                "PolymarketUSAuth credentials are required for authenticated trading/portfolio endpoints."
            )
        return self.auth

    def _request(
        self,
        method: str,
        path: str,
        *,
        authenticated: bool = True,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
        use_gateway: bool = False,
    ) -> requests.Response:
        base_url = self.gateway_base_url if use_gateway else self.trading_base_url
        url = f"{base_url}{path}"
        headers: Dict[str, str] = {"Accept": "application/json"}
        if json_body is not None:
            headers["Content-Type"] = "application/json"
        if authenticated:
            auth_headers = self._require_auth().build_headers(method=method, path=path)
            headers.update(auth_headers)

        return self.session.request(
            method=method.upper(),
            url=url,
            headers=headers,
            params=params,
            json=json_body,
            timeout=self.timeout_seconds,
        )

    # ------------------------------------------------------------------
    # Public Market Data (gateway.polymarket.us)
    # ------------------------------------------------------------------

    def list_events(self, params: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """Fetches events from the public Polymarket US gateway."""
        resp = self._request("GET", "/v1/events", authenticated=False, params=params, use_gateway=True)
        resp.raise_for_status()
        payload = resp.json()
        if isinstance(payload, list):
            return payload
        if isinstance(payload, dict):
            return list(payload.get("events") or payload.get("data") or [])
        return []

    def get_market_by_slug(self, market_slug: str) -> Dict[str, Any]:
        """Retrieves market metadata by slug."""
        slug = str(market_slug or "").strip()
        if not slug:
            raise ValueError("market_slug must be non-empty.")
        resp = self._request("GET", f"/v1/markets/{slug}", authenticated=False, use_gateway=True)
        resp.raise_for_status()
        payload = resp.json()
        return payload if isinstance(payload, dict) else {}

    def get_orderbook(self, market_id: str) -> NormalizedOrderbook:
        """Fetches L2 orderbook depth for market_id (market slug) from gateway.polymarket.us."""
        slug = str(market_id or "").strip()
        if not slug:
            raise ValueError("market_id (slug) must be non-empty.")

        resp = self._request("GET", f"/v1/markets/{slug}/book", authenticated=False, use_gateway=True)
        resp.raise_for_status()
        payload = resp.json() if resp.content else {}
        book_obj = payload.get("marketData", payload) if isinstance(payload, dict) else {}

        bids = self._parse_book_side(book_obj.get("bids") or [])
        asks = self._parse_book_side(book_obj.get("offers") or book_obj.get("asks") or [])
        ts_raw = book_obj.get("timestampMs") or book_obj.get("timestamp_ms")
        ts_ms = int(ts_raw) if isinstance(ts_raw, (int, float)) and not isinstance(ts_raw, bool) else None

        return NormalizedOrderbook(
            venue=self.venue,
            market_id=slug,
            bids=bids,
            asks=asks,
            timestamp_ms=ts_ms,
        )

    def get_bbo(self, market_id: str) -> Tuple[Optional[Decimal], Optional[Decimal]]:
        """Fetches Best Bid and Offer (YES perspective) in USD dollars."""
        slug = str(market_id or "").strip()
        if not slug:
            raise ValueError("market_id (slug) must be non-empty.")

        resp = self._request("GET", f"/v1/markets/{slug}/bbo", authenticated=False, use_gateway=True)
        resp.raise_for_status()
        payload = resp.json() if resp.content else {}
        bbo_obj = payload.get("marketData", payload) if isinstance(payload, dict) else {}
        best_bid = _to_decimal(bbo_obj.get("bestBid") or bbo_obj.get("best_bid"))
        best_ask = _to_decimal(bbo_obj.get("bestAsk") or bbo_obj.get("bestOffer") or bbo_obj.get("best_ask"))
        return best_bid, best_ask

    @staticmethod
    def _parse_book_side(raw_levels: Any) -> List[NormalizedBookLevel]:
        levels: List[NormalizedBookLevel] = []
        if not isinstance(raw_levels, list):
            return levels
        for lvl in raw_levels:
            if isinstance(lvl, dict):
                price = _to_decimal(lvl.get("px") if "px" in lvl else lvl.get("price"))
                qty = _to_decimal(lvl.get("qty") if "qty" in lvl else lvl.get("size", lvl.get("quantity")))
            elif isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
                price = _to_decimal(lvl[0])
                qty = _to_decimal(lvl[1])
            else:
                continue
            if price is None or qty is None:
                continue
            if price <= Decimal("0") or price >= Decimal("1") or qty <= Decimal("0"):
                continue
            levels.append(NormalizedBookLevel(price_dollars=price, quantity=qty))
        return levels

    # ------------------------------------------------------------------
    # Authenticated Trading & Portfolio (api.polymarket.us)
    # ------------------------------------------------------------------

    def place_order(self, request: NormalizedOrderRequest) -> NormalizedOrderResult:
        """
        Validates and submits an order to POST /v1/orders on Polymarket US.
        Drops invalid requests at ingress before performing any network call.
        """
        slug = str(request.market_id or "").strip()
        if not slug:
            raise ValueError("Order market_id (slug) must be non-empty.")

        qty = _to_decimal(request.quantity)
        if qty is None or qty <= Decimal("0"):
            raise ValueError(f"Order quantity must be positive, got {request.quantity!r}")

        order_type_key = str(request.order_type or "limit").strip().lower()
        if order_type_key not in _ORDER_TYPE_MAP:
            raise ValueError(f"Unsupported order_type: {request.order_type!r}")

        tif_key = str(request.time_in_force or "gtc").strip().lower()
        if tif_key not in _TIF_MAP:
            raise ValueError(f"Unsupported time_in_force: {request.time_in_force!r}")

        intent = map_intent(request.action, request.side)

        price = _to_decimal(request.price_dollars)
        if order_type_key == "limit":
            if price is None or price <= Decimal("0") or price >= Decimal("1"):
                raise ValueError(
                    f"Limit order price_dollars must be strictly between 0 and 1, got {request.price_dollars!r}"
                )

        client_order_id = (request.client_order_id or "").strip() or str(uuid.uuid4())
        payload: Dict[str, Any] = {
            "marketSlug": slug,
            "intent": intent,
            "type": _ORDER_TYPE_MAP[order_type_key],
            "quantity": int(qty) if qty == qty.to_integral_value() else float(qty),
            "tif": _TIF_MAP[tif_key],
            "clientOrderId": client_order_id,
        }
        if order_type_key == "limit" and price is not None:
            payload["price"] = {
                "value": format(price.normalize(), "f"),
                "currency": "USD",
            }
        if request.post_only and order_type_key == "limit":
            payload["postOnly"] = True
        if request.reduce_only:
            payload["reduceOnly"] = True

        resp = self._request("POST", "/v1/orders", authenticated=True, json_body=payload)
        raw = resp.json() if resp.content else {}

        if resp.status_code not in (200, 201):
            logger.warning(
                "Polymarket US order rejected (HTTP %s) for %s: %s",
                resp.status_code,
                slug,
                raw,
            )
            return NormalizedOrderResult(
                venue=self.venue,
                market_id=slug,
                order_id=None,
                client_order_id=client_order_id,
                status="rejected",
                filled_quantity=Decimal("0"),
                remaining_quantity=Decimal("0"),
                raw=raw if isinstance(raw, dict) else {"body": raw},
            )

        order_obj = raw.get("order", raw) if isinstance(raw, dict) else {}
        order_id = str(order_obj.get("id") or order_obj.get("orderId") or raw.get("id") or "") or None
        filled_qty = _to_decimal(
            order_obj.get("cumQuantity") or order_obj.get("filledQuantity") or order_obj.get("fill_count"),
            default=Decimal("0"),
        ) or Decimal("0")
        remaining_qty = _to_decimal(
            order_obj.get("leavesQuantity") or order_obj.get("remainingQuantity") or order_obj.get("remaining_count"),
            default=max(Decimal("0"), qty - filled_qty),
        ) or Decimal("0")

        if remaining_qty == Decimal("0") and filled_qty > Decimal("0"):
            status = "filled"
        elif filled_qty > Decimal("0") and remaining_qty > Decimal("0"):
            status = "partial"
        else:
            status = "resting"

        return NormalizedOrderResult(
            venue=self.venue,
            market_id=slug,
            order_id=order_id,
            client_order_id=client_order_id,
            status=status,
            filled_quantity=filled_qty,
            remaining_quantity=remaining_qty,
            raw=raw if isinstance(raw, dict) else {},
        )

    def cancel_order(self, order_id: str, market_id: Optional[str] = None) -> bool:
        """Cancels an open order via POST /v1/order/{id}/cancel."""
        oid = str(order_id or "").strip()
        if not oid:
            raise ValueError("order_id must be non-empty.")

        body: Dict[str, Any] = {}
        if market_id and str(market_id).strip():
            body["marketSlug"] = str(market_id).strip()

        resp = self._request(
            "POST",
            f"/v1/order/{oid}/cancel",
            authenticated=True,
            json_body=body if body else None,
        )
        if resp.status_code in (200, 204):
            return True
        if resp.status_code == 404:
            logger.info("Polymarket US cancel 404 for order %s (already closed or unknown).", oid)
            return False
        resp.raise_for_status()
        return False

    def cancel_all_orders(self, market_id: Optional[str] = None) -> int:
        """Cancels all open orders (optionally scoped to market_id) and returns count cancelled."""
        open_orders = self.get_open_orders(market_id=market_id)
        cancelled = 0
        for order in open_orders:
            if self.cancel_order(order.order_id, market_id=order.market_id):
                cancelled += 1
        return cancelled

    def get_open_orders(self, market_id: Optional[str] = None) -> List[NormalizedOpenOrder]:
        """Retrieves active working orders from GET /v1/orders/open."""
        params: Optional[Dict[str, Any]] = None
        if market_id and str(market_id).strip():
            params = {"marketSlug": str(market_id).strip()}

        resp = self._request("GET", "/v1/orders/open", authenticated=True, params=params)
        resp.raise_for_status()
        payload = resp.json() if resp.content else {}
        raw_orders = payload.get("orders", payload) if isinstance(payload, dict) else payload
        if not isinstance(raw_orders, list):
            return []

        result: List[NormalizedOpenOrder] = []
        for item in raw_orders:
            if not isinstance(item, dict):
                continue
            oid = str(item.get("id") or item.get("orderId") or "").strip()
            slug = str(item.get("marketSlug") or item.get("market_slug") or "").strip()
            intent_raw = item.get("intent")
            price = _to_decimal(item.get("price"))
            qty = _to_decimal(item.get("quantity"))
            rem = _to_decimal(item.get("leavesQuantity") or item.get("remainingQuantity"), default=qty)
            if not oid or not slug or not intent_raw or price is None or qty is None or rem is None:
                continue
            try:
                action, side = parse_intent(str(intent_raw))
            except ValueError:
                continue
            result.append(
                NormalizedOpenOrder(
                    venue=self.venue,
                    market_id=slug,
                    order_id=oid,
                    client_order_id=item.get("clientOrderId") or item.get("client_order_id"),
                    action=action,
                    side=side,
                    price_dollars=price,
                    quantity=qty,
                    remaining_quantity=rem,
                    status=str(item.get("state") or item.get("status") or "resting").lower(),
                    raw=item,
                )
            )
        return result

    def get_positions(self) -> List[NormalizedPosition]:
        """Retrieves active positions from GET /v1/portfolio/positions."""
        resp = self._request("GET", "/v1/portfolio/positions", authenticated=True)
        resp.raise_for_status()
        payload = resp.json() if resp.content else {}

        raw_positions = payload.get("positions", payload) if isinstance(payload, dict) else payload
        items: List[Tuple[str, Dict[str, Any]]] = []
        if isinstance(raw_positions, dict):
            for slug, pos_data in raw_positions.items():
                if isinstance(pos_data, dict):
                    items.append((str(slug), pos_data))
        elif isinstance(raw_positions, list):
            for pos_data in raw_positions:
                if isinstance(pos_data, dict):
                    slug = str(pos_data.get("marketSlug") or pos_data.get("market_slug") or "")
                    items.append((slug, pos_data))

        result: List[NormalizedPosition] = []
        for slug, pos_data in items:
            slug_clean = slug.strip()
            if not slug_clean:
                continue
            net_qty = _to_decimal(pos_data.get("netPosition") or pos_data.get("net_position") or pos_data.get("quantity"))
            if net_qty is None:
                continue
            avg_px = _to_decimal(pos_data.get("cost") or pos_data.get("avgEntryPrice") or pos_data.get("avg_price"))
            mkt_val = _to_decimal(pos_data.get("cashValue") or pos_data.get("marketValue"))
            result.append(
                NormalizedPosition(
                    venue=self.venue,
                    market_id=slug_clean,
                    net_quantity=net_qty,
                    avg_entry_price_dollars=avg_px,
                    market_value_dollars=mkt_val,
                    raw=pos_data,
                )
            )
        return result

    def get_balance(self) -> NormalizedBalance:
        """Retrieves USD account balances from GET /v1/account/balances."""
        resp = self._request("GET", "/v1/account/balances", authenticated=True)
        resp.raise_for_status()
        payload = resp.json() if resp.content else {}

        balances = payload.get("balances", []) if isinstance(payload, dict) else []
        primary = balances[0] if isinstance(balances, list) and balances and isinstance(balances[0], dict) else (
            payload if isinstance(payload, dict) else {}
        )

        available = _to_decimal(
            primary.get("buyingPower") or primary.get("availableBalance") or primary.get("currentBalance"),
            default=Decimal("0"),
        ) or Decimal("0")
        total = _to_decimal(
            primary.get("currentBalance") or primary.get("totalEquity") or primary.get("buyingPower"),
            default=available,
        ) or available

        return NormalizedBalance(
            venue=self.venue,
            available_dollars=available,
            total_equity_dollars=total,
            raw=payload if isinstance(payload, dict) else {},
        )
