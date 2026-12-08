"""
Read-Only Polymarket CLOB Market Feed

Subscribes to Polymarket's public CLOB WebSocket and REST /book endpoint to maintain
live top-of-book pricing in cents (0.0-100.0) with freshness tracking.
Designed to run isolated from Kalshi execution so feed errors never halt trading.
"""

import asyncio
import json
import logging
import math
import ssl
import time
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, Set, Union

import certifi
import requests
import websockets

logger = logging.getLogger("PolymarketFeed")

POLYMARKET_CLOB_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
POLYMARKET_CLOB_REST_URL = "https://clob.polymarket.com"


def _parse_price_cents(raw: Any) -> Optional[float]:
    """Converts a Polymarket 0.0-1.0 price string/float into cents (0.0-100.0)."""
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = float(raw)
    except (ValueError, TypeError):
        return None
    if not math.isfinite(val) or val < 0.0 or val > 1.0:
        return None
    return round(val * 100.0, 4)


def _parse_size(raw: Any) -> float:
    """Parses a non-negative orderbook size."""
    if raw is None or isinstance(raw, bool):
        return 0.0
    try:
        val = float(raw)
    except (ValueError, TypeError):
        return 0.0
    if not math.isfinite(val) or val < 0.0:
        return 0.0
    return val


@dataclass
class PolymarketTopOfBook:
    """Normalized top-of-book snapshot for a Polymarket CLOB outcome token (in cents)."""

    token_id: str
    best_bid_cents: Optional[float] = None
    best_bid_size: float = 0.0
    best_ask_cents: Optional[float] = None
    best_ask_size: float = 0.0
    last_trade_cents: Optional[float] = None
    updated_at: float = 0.0

    @property
    def mid_cents(self) -> Optional[float]:
        if self.best_bid_cents is None or self.best_ask_cents is None:
            return None
        if self.best_bid_cents > self.best_ask_cents:
            return None
        return round((self.best_bid_cents + self.best_ask_cents) / 2.0, 4)

    @property
    def spread_cents(self) -> Optional[float]:
        if self.best_bid_cents is None or self.best_ask_cents is None:
            return None
        if self.best_bid_cents > self.best_ask_cents:
            return None
        return round(self.best_ask_cents - self.best_bid_cents, 4)

    @property
    def microprice_cents(self) -> Optional[float]:
        mid = self.mid_cents
        if mid is None:
            return None
        total_sz = self.best_bid_size + self.best_ask_size
        if total_sz <= 0.0:
            return mid
        return round(
            ((self.best_bid_cents * self.best_ask_size) + (self.best_ask_cents * self.best_bid_size)) / total_sz,
            4,
        )

    def age_seconds(self, now: Optional[float] = None) -> float:
        ref = time.monotonic() if now is None else now
        if self.updated_at <= 0.0:
            return float("inf")
        return max(0.0, ref - self.updated_at)


class PolymarketFeed:
    """
    Read-only Polymarket CLOB orderbook feed maintaining top-of-book snapshots per token_id.
    """

    def __init__(
        self,
        ws_url: str = POLYMARKET_CLOB_WS_URL,
        rest_url: str = POLYMARKET_CLOB_REST_URL,
    ):
        self.ws_url = ws_url
        self.rest_url = rest_url
        self.subscribed_tokens: Set[str] = set()
        self.books: Dict[str, PolymarketTopOfBook] = {}
        self.ws_connection = None
        self.is_connected = False
        self._stop_requested = False

    def subscribe_token(self, token_id: str) -> None:
        if token_id:
            self.subscribed_tokens.add(token_id)

    def unsubscribe_token(self, token_id: str) -> None:
        self.subscribed_tokens.discard(token_id)
        self.books.pop(token_id, None)

    def get_top_of_book(self, token_id: str) -> Optional[PolymarketTopOfBook]:
        return self.books.get(token_id)

    def is_fresh(
        self,
        token_id: str,
        max_age_seconds: float = 3.0,
        now: Optional[float] = None,
    ) -> bool:
        book = self.books.get(token_id)
        if book is None or book.mid_cents is None:
            return False
        return book.age_seconds(now=now) <= max_age_seconds

    @staticmethod
    def _extract_best_level(levels: Any, is_bid: bool) -> tuple[Optional[float], float]:
        if not isinstance(levels, list):
            return None, 0.0
        best_price: Optional[float] = None
        best_size = 0.0
        for lvl in levels:
            if not isinstance(lvl, dict):
                continue
            price_c = _parse_price_cents(lvl.get("price"))
            size = _parse_size(lvl.get("size"))
            if price_c is None or size <= 0.0:
                continue
            if best_price is None or (is_bid and price_c > best_price) or (not is_bid and price_c < best_price):
                best_price = price_c
                best_size = size
        return best_price, best_size

    def _apply_event(self, event: Dict[str, Any], now: Optional[float] = None) -> None:
        ts = time.monotonic() if now is None else now
        event_type = str(event.get("event_type") or "").lower()

        if event_type == "book":
            token_id = str(event.get("asset_id") or "")
            if not token_id:
                return
            bid_c, bid_sz = self._extract_best_level(event.get("bids"), is_bid=True)
            ask_c, ask_sz = self._extract_best_level(event.get("asks"), is_bid=False)
            prev = self.books.get(token_id)
            self.books[token_id] = PolymarketTopOfBook(
                token_id=token_id,
                best_bid_cents=bid_c,
                best_bid_size=bid_sz,
                best_ask_cents=ask_c,
                best_ask_size=ask_sz,
                last_trade_cents=prev.last_trade_cents if prev else None,
                updated_at=ts,
            )
            return

        if event_type == "best_bid_ask":
            token_id = str(event.get("asset_id") or "")
            if not token_id:
                return
            bid_c = _parse_price_cents(event.get("best_bid"))
            ask_c = _parse_price_cents(event.get("best_ask"))
            entry = self.books.setdefault(token_id, PolymarketTopOfBook(token_id=token_id))
            if bid_c is not None:
                entry.best_bid_cents = bid_c
            if ask_c is not None:
                entry.best_ask_cents = ask_c
            entry.updated_at = ts
            return

        if event_type == "price_change":
            changes = event.get("price_changes")
            if isinstance(changes, list):
                for change in changes:
                    if not isinstance(change, dict):
                        continue
                    token_id = str(change.get("asset_id") or "")
                    if not token_id:
                        continue
                    bid_c = _parse_price_cents(change.get("best_bid"))
                    ask_c = _parse_price_cents(change.get("best_ask"))
                    if bid_c is None and ask_c is None:
                        continue
                    entry = self.books.setdefault(token_id, PolymarketTopOfBook(token_id=token_id))
                    if bid_c is not None:
                        entry.best_bid_cents = bid_c
                    if ask_c is not None:
                        entry.best_ask_cents = ask_c
                    entry.updated_at = ts
            return

        if event_type == "last_trade_price":
            token_id = str(event.get("asset_id") or "")
            trade_c = _parse_price_cents(event.get("price"))
            if token_id and trade_c is not None:
                entry = self.books.setdefault(token_id, PolymarketTopOfBook(token_id=token_id))
                entry.last_trade_cents = trade_c
                entry.updated_at = ts

    def process_message(
        self,
        raw_msg: Union[str, Dict[str, Any], List[Dict[str, Any]]],
        now: Optional[float] = None,
    ) -> None:
        """Parses and applies incoming Polymarket CLOB WebSocket messages."""
        payload = raw_msg
        if isinstance(raw_msg, str):
            try:
                payload = json.loads(raw_msg)
            except (ValueError, TypeError):
                return
        if isinstance(payload, dict):
            self._apply_event(payload, now=now)
        elif isinstance(payload, list):
            for item in payload:
                if isinstance(item, dict):
                    self._apply_event(item, now=now)

    def fetch_rest_book(self, token_id: str, timeout: float = 10.0) -> Optional[PolymarketTopOfBook]:
        """Synchronously hydrates top-of-book from Polymarket REST /book endpoint."""
        if not token_id:
            return None
        try:
            resp = requests.get(
                f"{self.rest_url}/book",
                params={"token_id": token_id},
                timeout=timeout,
                verify=certifi.where(),
            )
            if resp.status_code != 200:
                return None
            data = resp.json()
            if not isinstance(data, dict):
                return None
            bid_c, bid_sz = self._extract_best_level(data.get("bids"), is_bid=True)
            ask_c, ask_sz = self._extract_best_level(data.get("asks"), is_bid=False)
            last_trade = _parse_price_cents(data.get("last_trade_price"))
            book = PolymarketTopOfBook(
                token_id=token_id,
                best_bid_cents=bid_c,
                best_bid_size=bid_sz,
                best_ask_cents=ask_c,
                best_ask_size=ask_sz,
                last_trade_cents=last_trade,
                updated_at=time.monotonic(),
            )
            self.books[token_id] = book
            return book
        except Exception as exc:
            logger.warning(f"Polymarket REST /book fetch failed for {token_id}: {exc}")
            return None

    async def fetch_rest_book_async(self, token_id: str, timeout: float = 10.0) -> Optional[PolymarketTopOfBook]:
        """Async wrapper around fetch_rest_book."""
        return await asyncio.to_thread(self.fetch_rest_book, token_id, timeout=timeout)

    async def send_subscription(self, token_ids: Iterable[str]) -> None:
        tokens = [t for t in token_ids if t]
        for t in tokens:
            self.subscribed_tokens.add(t)
        if self.ws_connection is not None and self.is_connected and tokens:
            await self.ws_connection.send(json.dumps({"assets_ids": tokens, "type": "market"}))

    def stop(self) -> None:
        self._stop_requested = True

    async def connect(self) -> None:
        """Maintains a supervised read-only WebSocket connection with exponential backoff."""
        ssl_context = ssl.create_default_context(cafile=certifi.where())
        reconnect_delay = 1
        max_reconnect_delay = 60

        while not self._stop_requested:
            try:
                async with websockets.connect(
                    self.ws_url,
                    ssl=ssl_context,
                    ping_interval=20,
                    ping_timeout=10,
                ) as websocket:
                    self.ws_connection = websocket
                    self.is_connected = True
                    reconnect_delay = 1
                    if self.subscribed_tokens:
                        await self.send_subscription(self.subscribed_tokens)
                    async for message in websocket:
                        if self._stop_requested:
                            break
                        self.process_message(message)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.warning(f"Polymarket CLOB WS disconnected: {exc}")
            finally:
                self.is_connected = False
                self.ws_connection = None

            if not self._stop_requested:
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, max_reconnect_delay)
