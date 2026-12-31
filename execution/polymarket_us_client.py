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
import time
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote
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

_CONCLUSIVE_REJECT_STATUSES = {400, 401, 403, 404, 422}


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


def _first_valid_decimal(obj: Dict[str, Any], keys: Tuple[str, ...]) -> Optional[Decimal]:
    """Returns the first key in priority order that parses to a valid finite Decimal (preserving zero)."""
    if not isinstance(obj, dict):
        return None
    for key in keys:
        if key in obj:
            parsed = _to_decimal(obj.get(key))
            if parsed is not None:
                return parsed
    return None


def _safe_json(resp: requests.Response) -> Tuple[Any, bool]:
    """Decodes JSON defensively without raising on HTML/plain-text responses."""
    if not getattr(resp, "content", None):
        return {}, False
    try:
        return resp.json(), True
    except (ValueError, TypeError):
        text = getattr(resp, "text", None)
        return {"raw_text": text if isinstance(text, str) else ""}, False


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
        max_get_retries: int = 3,
    ) -> requests.Response:
        method_upper = method.upper()
        base_url = self.gateway_base_url if use_gateway else self.trading_base_url
        url = f"{base_url}{path}"
        attempts = (1 + max(0, int(max_get_retries))) if method_upper == "GET" else 1

        resp: Optional[requests.Response] = None
        for attempt in range(attempts):
            headers: Dict[str, str] = {"Accept": "application/json"}
            if json_body is not None:
                headers["Content-Type"] = "application/json"
            if authenticated:
                auth_headers = self._require_auth().build_headers(method=method_upper, path=path)
                headers.update(auth_headers)

            resp = self.session.request(
                method=method_upper,
                url=url,
                headers=headers,
                params=params,
                json=json_body,
                timeout=self.timeout_seconds,
            )
            if resp.status_code != 429 or attempt + 1 >= attempts:
                return resp

            retry_after_raw = resp.headers.get("Retry-After") if hasattr(resp, "headers") and resp.headers else None
            delay = 0.5 * (2 ** attempt)
            if retry_after_raw is not None:
                try:
                    parsed = float(str(retry_after_raw).strip())
                    if parsed > 0:
                        delay = parsed
                except (ValueError, TypeError):
                    pass
            delay = max(0.25, min(5.0, delay))
            logger.warning(
                "Polymarket US GET %s rate-limited (429); retrying in %.2fs (attempt %d/%d).",
                path,
                delay,
                attempt + 1,
                attempts - 1,
            )
            time.sleep(delay)

        assert resp is not None
        return resp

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
        payload, is_valid_json = _safe_json(resp)
        if not is_valid_json or not isinstance(payload, dict):
            raise ValueError(f"Polymarket US orderbook response for {slug} is not a valid JSON object.")

        book_obj = payload.get("marketData", payload)
        if not isinstance(book_obj, dict) or not any(k in book_obj for k in ("bids", "offers", "asks")):
            raise ValueError(
                f"Polymarket US orderbook response for {slug} is missing expected book fields (bids/offers/asks)."
            )

        bids_raw = book_obj.get("bids")
        asks_raw = book_obj.get("offers") if "offers" in book_obj else book_obj.get("asks")
        if (bids_raw is not None and not isinstance(bids_raw, list)) or (
            asks_raw is not None and not isinstance(asks_raw, list)
        ):
            raise ValueError(f"Polymarket US orderbook levels for {slug} must be lists.")

        bids = self._parse_book_side(bids_raw or [])
        asks = self._parse_book_side(asks_raw or [])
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
            raise ValueError(f"Orderbook side must be a list, got {type(raw_levels).__name__}.")
        for lvl in raw_levels:
            if isinstance(lvl, dict):
                price = _to_decimal(lvl.get("px") if "px" in lvl else lvl.get("price"))
                qty = _to_decimal(lvl.get("qty") if "qty" in lvl else lvl.get("size", lvl.get("quantity")))
            elif isinstance(lvl, (list, tuple)) and len(lvl) >= 2:
                price = _to_decimal(lvl[0])
                qty = _to_decimal(lvl[1])
            else:
                raise ValueError(f"Malformed orderbook level entry: {lvl!r}")
            if price is None or qty is None:
                raise ValueError(f"Malformed orderbook level price/quantity: {lvl!r}")
            if price <= Decimal("0") or price >= Decimal("1") or qty <= Decimal("0"):
                continue
            levels.append(NormalizedBookLevel(price_dollars=price, quantity=qty))
        if raw_levels and not levels:
            raise ValueError("Orderbook side contained entries but zero valid price/quantity levels.")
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
            # Polymarket US price.value always represents the long (YES) side price.
            wire_price = (Decimal("1") - price) if str(request.side).strip().lower() == "no" else price
            payload["price"] = {
                "value": format(wire_price.normalize(), "f"),
                "currency": "USD",
            }
        if request.post_only and order_type_key == "limit":
            payload["postOnly"] = True
        if request.reduce_only:
            payload["reduceOnly"] = True
        if tif_key in ("ioc", "fok"):
            # Polymarket US docs recommend synchronousExecution for immediately-fillable orders
            payload["synchronousExecution"] = True

        resp = self._request("POST", "/v1/orders", authenticated=True, json_body=payload)
        raw, is_valid_json = _safe_json(resp)
        raw_dict = raw if isinstance(raw, dict) else {"body": raw}

        if resp.status_code in _CONCLUSIVE_REJECT_STATUSES:
            logger.warning(
                "Polymarket US order rejected (HTTP %s) for %s: %s",
                resp.status_code,
                slug,
                raw_dict,
            )
            return NormalizedOrderResult(
                venue=self.venue,
                market_id=slug,
                order_id=None,
                client_order_id=client_order_id,
                status="rejected",
                filled_quantity=Decimal("0"),
                remaining_quantity=Decimal("0"),
                raw=raw_dict,
            )

        if resp.status_code not in (200, 201) or not is_valid_json or not isinstance(raw, dict):
            logger.warning(
                "Polymarket US order outcome ambiguous (HTTP %s, valid_json=%s) for %s (cid=%s); reconciliation required.",
                resp.status_code,
                is_valid_json,
                slug,
                client_order_id,
            )
            return NormalizedOrderResult(
                venue=self.venue,
                market_id=slug,
                order_id=None,
                client_order_id=client_order_id,
                status="unknown",
                filled_quantity=Decimal("0"),
                remaining_quantity=Decimal("0"),
                raw=raw_dict,
            )

        order_obj: Dict[str, Any] = raw
        if isinstance(raw.get("order"), dict):
            order_obj = raw["order"]
        elif isinstance(raw.get("executions"), list) and raw["executions"]:
            # Polymarket US returns {"id": "...", "executions": [{"order": {...}, ...}]}.
            # Skip execution entries without a nested "order" dict so an execution ID never
            # overwrites the top-level order ID.
            for exec_entry in reversed(raw["executions"]):
                if isinstance(exec_entry, dict) and isinstance(exec_entry.get("order"), dict):
                    order_obj = exec_entry["order"]
                    break

        order_id = str(order_obj.get("id") or order_obj.get("orderId") or raw.get("id") or "").strip() or None
        filled_qty = _first_valid_decimal(order_obj, ("cumQuantity", "filledQuantity", "fill_count"))
        remaining_qty = _first_valid_decimal(order_obj, ("leavesQuantity", "remainingQuantity", "remaining_count"))
        raw_state = str(order_obj.get("state") or order_obj.get("status") or "").strip().lower()

        if order_id is None:
            return NormalizedOrderResult(
                venue=self.venue,
                market_id=slug,
                order_id=None,
                client_order_id=client_order_id,
                status="unknown",
                filled_quantity=Decimal("0"),
                remaining_quantity=Decimal("0"),
                raw=raw_dict,
            )

        if filled_qty is None and remaining_qty is None and not raw_state:
            # Empirically verified Polymarket US behavior: resting GTC postOnly orders return an
            # asynchronous HTTP 200/201 ack {"id": "<order_id>", "executions": []} without order quantities.
            # Track the order ID as resting immediately; live fills/cancels/rejects stream over private WS.
            if order_type_key == "limit" and tif_key == "gtc" and request.post_only:
                return NormalizedOrderResult(
                    venue=self.venue,
                    market_id=slug,
                    order_id=order_id,
                    client_order_id=client_order_id,
                    status="resting",
                    filled_quantity=Decimal("0"),
                    remaining_quantity=qty,
                    raw=raw_dict,
                )
            return NormalizedOrderResult(
                venue=self.venue,
                market_id=slug,
                order_id=order_id,
                client_order_id=client_order_id,
                status="unknown",
                filled_quantity=Decimal("0"),
                remaining_quantity=Decimal("0"),
                raw=raw_dict,
            )

        if raw_state in ("rejected", "order_state_rejected"):
            status = "rejected"
            filled_out = Decimal("0")
            remaining_out = Decimal("0")
        elif remaining_qty is not None:
            filled_out = filled_qty if filled_qty is not None else max(Decimal("0"), qty - remaining_qty)
            remaining_out = remaining_qty
            if remaining_out == Decimal("0") and filled_out > Decimal("0"):
                status = "filled"
            elif filled_out > Decimal("0") and remaining_out > Decimal("0"):
                status = "partial"
            elif remaining_out > Decimal("0"):
                status = "resting"
            else:
                status = "unknown"
        elif filled_qty is not None and filled_qty >= qty:
            status = "filled"
            filled_out = filled_qty
            remaining_out = Decimal("0")
        elif raw_state in ("filled", "order_state_filled"):
            status = "filled"
            filled_out = filled_qty if filled_qty is not None else qty
            remaining_out = Decimal("0")
        elif raw_state in (
            "open",
            "resting",
            "new",
            "pending_new",
            "order_state_new",
            "order_state_open",
            "order_state_pending_new",
        ):
            status = "resting"
            filled_out = filled_qty if filled_qty is not None else Decimal("0")
            remaining_out = max(Decimal("0"), qty - filled_out)
        else:
            # Partial ack (e.g. {"id": "o1", "cumQuantity": "0"} without leavesQuantity or state)
            # does not establish whether remaining contracts are resting, canceled, or expired.
            status = "unknown"
            filled_out = filled_qty if filled_qty is not None else Decimal("0")
            remaining_out = Decimal("0")

        return NormalizedOrderResult(
            venue=self.venue,
            market_id=slug,
            order_id=order_id,
            client_order_id=client_order_id,
            status=status,
            filled_quantity=filled_out,
            remaining_quantity=remaining_out,
            raw=raw_dict,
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
        """Retrieves active working orders from GET /v1/orders/open, filtered client-side by market_id."""
        target_slug = str(market_id).strip() if market_id and str(market_id).strip() else None
        params: Optional[Dict[str, Any]] = {"marketSlug": target_slug} if target_slug else None

        resp = self._request("GET", "/v1/orders/open", authenticated=True, params=params)
        resp.raise_for_status()
        payload, is_valid_json = _safe_json(resp)
        if not is_valid_json:
            raise ValueError("Polymarket US open-orders response is not valid JSON.")

        if isinstance(payload, dict):
            if "orders" in payload:
                raw_orders = payload["orders"]
            elif not payload:
                raw_orders = []
            else:
                raise ValueError(f"Unexpected Polymarket US open-orders response keys: {sorted(payload.keys())}")
        elif isinstance(payload, list):
            raw_orders = payload
        else:
            raise ValueError(f"Unsupported Polymarket US open-orders response type: {type(payload).__name__}")

        if not isinstance(raw_orders, list):
            raise ValueError(f"Polymarket US open-orders payload must be a list, got {type(raw_orders).__name__}.")

        result: List[NormalizedOpenOrder] = []
        for idx, item in enumerate(raw_orders):
            if not isinstance(item, dict):
                raise ValueError(f"Malformed Polymarket US open-order record at index {idx}: expected dict.")
            raw_oid = item.get("id") if "id" in item else item.get("orderId")
            raw_slug = item.get("marketSlug") if "marketSlug" in item else item.get("market_slug")
            if not isinstance(raw_oid, str) or not raw_oid.strip():
                raise ValueError(f"Malformed Polymarket US open-order record at index {idx}: order id must be a non-empty string.")
            if not isinstance(raw_slug, str) or not raw_slug.strip():
                raise ValueError(f"Malformed Polymarket US open-order record at index {idx}: marketSlug must be a non-empty string.")
            oid = raw_oid.strip()
            slug = raw_slug.strip()
            intent_raw = item.get("intent")
            price = _to_decimal(item.get("price"))
            qty = _to_decimal(item.get("quantity"))
            rem = _to_decimal(item.get("leavesQuantity") or item.get("remainingQuantity"), default=qty)
            if not isinstance(intent_raw, str) or not intent_raw.strip() or price is None or qty is None or rem is None:
                raise ValueError(f"Malformed Polymarket US open-order record at index {idx}: missing required fields.")
            action, side = parse_intent(intent_raw)
            if target_slug is not None and slug != target_slug:
                continue
            normalized_price = (Decimal("1") - price) if side == "no" else price
            result.append(
                NormalizedOpenOrder(
                    venue=self.venue,
                    market_id=slug,
                    order_id=oid,
                    client_order_id=item.get("clientOrderId") or item.get("client_order_id"),
                    action=action,
                    side=side,
                    price_dollars=normalized_price,
                    quantity=qty,
                    remaining_quantity=rem,
                    status=str(item.get("state") or item.get("status") or "resting").lower(),
                    raw=item,
                )
            )
        return result

    def get_order(self, order_id: str) -> Optional[NormalizedOrderResult]:
        """
        Retrieves authoritative order status from empirically verified `GET /v1/order/{id}`.
        Returns None on HTTP 404; raises on unexpected HTTP/JSON errors.
        """
        oid = str(order_id or "").strip()
        if not oid:
            return None
        resp = self._request("GET", f"/v1/order/{quote(oid, safe='')}", authenticated=True)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        raw, is_valid_json = _safe_json(resp)
        if not is_valid_json or not isinstance(raw, dict):
            raise ValueError("Polymarket US get_order response is not valid JSON.")
        order_obj = raw["order"] if isinstance(raw.get("order"), dict) else raw
        slug = str(order_obj.get("marketSlug") or order_obj.get("market_slug") or "").strip()
        client_order_id = order_obj.get("clientOrderId") or order_obj.get("client_order_id")
        qty = _first_valid_decimal(order_obj, ("quantity", "count"))
        filled_qty = _first_valid_decimal(order_obj, ("cumQuantity", "filledQuantity", "fill_count"))
        remaining_qty = _first_valid_decimal(order_obj, ("leavesQuantity", "remainingQuantity", "remaining_count"))
        raw_state = str(order_obj.get("state") or order_obj.get("status") or "").strip().lower()

        if raw_state in ("filled", "order_state_filled"):
            if filled_qty is None and qty is None:
                status = "unknown"
                filled_out = Decimal("0")
                remaining_out = Decimal("0")
            else:
                status = "filled"
                filled_out = filled_qty if filled_qty is not None else qty
                remaining_out = Decimal("0")
        elif raw_state in ("rejected", "order_state_rejected"):
            filled_out = filled_qty if filled_qty is not None else Decimal("0")
            remaining_out = Decimal("0")
            status = "partial" if filled_out > Decimal("0") else "rejected"
        elif raw_state in (
            "canceled",
            "cancelled",
            "expired",
            "order_state_canceled",
            "order_state_cancelled",
            "order_state_expired",
        ):
            if filled_qty is None:
                # Missing cumulative fill quantity on a canceled/expired order is inconclusive
                # (a partially filled IOC also transitions to CANCELED/EXPIRED).
                status = "unknown"
                filled_out = Decimal("0")
                remaining_out = Decimal("0")
            else:
                filled_out = filled_qty
                remaining_out = Decimal("0")
                status = "partial" if filled_out > Decimal("0") else "rejected"
        elif raw_state in (
            "new",
            "open",
            "resting",
            "pending_new",
            "partially_filled",
            "order_state_new",
            "order_state_open",
            "order_state_pending_new",
            "order_state_partially_filled",
        ):
            filled_out = filled_qty if filled_qty is not None else Decimal("0")
            remaining_out = (
                remaining_qty
                if remaining_qty is not None
                else (max(Decimal("0"), qty - filled_out) if qty is not None else Decimal("0"))
            )
            status = "resting"
        else:
            status = "unknown"
            filled_out = filled_qty if filled_qty is not None else Decimal("0")
            remaining_out = remaining_qty if remaining_qty is not None else Decimal("0")

        return NormalizedOrderResult(
            venue=self.venue,
            market_id=slug,
            order_id=str(order_obj.get("id") or oid),
            client_order_id=client_order_id,
            status=status,
            filled_quantity=filled_out,
            remaining_quantity=remaining_out,
            raw=raw,
        )

    def get_positions(self) -> List[NormalizedPosition]:
        """Retrieves active positions from GET /v1/portfolio/positions."""
        resp = self._request("GET", "/v1/portfolio/positions", authenticated=True)
        resp.raise_for_status()
        payload, is_valid_json = _safe_json(resp)
        if not is_valid_json:
            raise ValueError("Polymarket US positions response is not valid JSON.")

        if isinstance(payload, dict):
            if "positions" in payload:
                raw_positions = payload["positions"]
            elif not payload:
                raw_positions = {}
            else:
                raise ValueError(f"Unexpected Polymarket US positions response keys: {sorted(payload.keys())}")
        elif isinstance(payload, list):
            raw_positions = payload
        else:
            raise ValueError(f"Unsupported Polymarket US positions response type: {type(payload).__name__}")

        items: List[Tuple[str, Dict[str, Any]]] = []
        if isinstance(raw_positions, dict):
            for slug, pos_data in raw_positions.items():
                if not isinstance(slug, str) or not slug.strip():
                    raise ValueError(f"Malformed Polymarket US position key {slug!r}: expected non-empty string.")
                if not isinstance(pos_data, dict):
                    raise ValueError(f"Malformed Polymarket US position record for {slug!r}: expected dict.")
                items.append((slug, pos_data))
        elif isinstance(raw_positions, list):
            for idx, pos_data in enumerate(raw_positions):
                if not isinstance(pos_data, dict):
                    raise ValueError(f"Malformed Polymarket US position record at index {idx}: expected dict.")
                raw_slug = pos_data.get("marketSlug") if "marketSlug" in pos_data else pos_data.get("market_slug")
                if not isinstance(raw_slug, str) or not raw_slug.strip():
                    raise ValueError(
                        f"Malformed Polymarket US position record at index {idx}: marketSlug must be a non-empty string."
                    )
                items.append((raw_slug, pos_data))
        else:
            raise ValueError(f"Polymarket US positions payload must be a dict or list, got {type(raw_positions).__name__}.")

        result: List[NormalizedPosition] = []
        for idx, (slug, pos_data) in enumerate(items):
            slug_clean = slug.strip()
            if not slug_clean:
                raise ValueError(f"Malformed Polymarket US position record at index {idx}: missing market slug.")
            net_qty = _first_valid_decimal(pos_data, ("netPosition", "net_position", "quantity"))
            if net_qty is None:
                raise ValueError(f"Malformed Polymarket US position record for {slug_clean!r}: missing netPosition.")
            # Only populate avg_entry_price_dollars from explicit per-contract fields;
            # vendor `cost` is aggregate position cost basis, not per-contract average price.
            avg_px = _first_valid_decimal(pos_data, ("avgEntryPrice", "avg_price"))
            mkt_val = _first_valid_decimal(pos_data, ("cashValue", "marketValue"))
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
        payload, is_valid_json = _safe_json(resp)
        if not is_valid_json or not isinstance(payload, dict):
            raise ValueError("Polymarket US balance response is not a valid JSON object.")

        balances = payload.get("balances")
        if isinstance(balances, list):
            primary = balances[0] if balances and isinstance(balances[0], dict) else {}
        else:
            primary = payload

        available = _first_valid_decimal(primary, ("buyingPower", "availableBalance"))
        total = _first_valid_decimal(primary, ("currentBalance", "totalEquity"))
        if available is None or total is None:
            raise ValueError(
                "Polymarket US balance response contains no usable available and total balance fields."
            )

        return NormalizedBalance(
            venue=self.venue,
            available_dollars=available,
            total_equity_dollars=total,
            raw=payload,
        )
