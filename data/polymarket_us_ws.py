"""
Polymarket US Public & Private WebSocket Client.

Supports:
- Public Markets Feed: wss://api.polymarket.us/v1/ws/markets
  (MARKET_DATA, MARKET_DATA_LITE, TRADE)
- Private User Feed:   wss://api.polymarket.us/v1/ws/private
  (ORDER, POSITION, ACCOUNT_BALANCE) with Ed25519 handshake authentication.

Features exponential-backoff reconnect with jitter, subscription replay on reconnect,
handler fan-out, and strict ingress validation so malformed messages never crash the loop.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import random
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Set, Union
from urllib.parse import urlsplit

import websockets

from auth.polymarket_us_auth import PolymarketUSAuth

logger = logging.getLogger("PolymarketUSWS")

DEFAULT_MARKETS_WS_URL = "wss://api.polymarket.us/v1/ws/markets"
DEFAULT_PRIVATE_WS_URL = "wss://api.polymarket.us/v1/ws/private"

MessageHandler = Callable[[Dict[str, Any]], Union[None, Awaitable[None]]]


def parse_polymarket_us_ws_message(raw_message: Union[str, bytes]) -> Optional[Dict[str, Any]]:
    """
    Parses a raw Polymarket US WebSocket frame into a normalized dictionary,
    returning None for malformed JSON or non-object payloads.
    """
    if isinstance(raw_message, bytes):
        try:
            raw_message = raw_message.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if not isinstance(raw_message, str) or not raw_message.strip():
        return None
    try:
        parsed = json.loads(raw_message)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict):
        return None
    return parsed


class PolymarketUSWebSocketClient:
    """
    Supervised async WebSocket client for Polymarket US public or private streams.
    """

    def __init__(
        self,
        url: str = DEFAULT_MARKETS_WS_URL,
        auth: Optional[PolymarketUSAuth] = None,
        *,
        is_private: bool = False,
        reconnect_base_seconds: float = 1.0,
        reconnect_max_seconds: float = 30.0,
        connect_fn: Optional[Callable[..., Any]] = None,
    ) -> None:
        if is_private and auth is None:
            raise ValueError("PolymarketUSAuth is required for private WebSocket connections.")
        self.url = url
        self.auth = auth
        self.is_private = bool(is_private)
        self.reconnect_base_seconds = max(0.1, float(reconnect_base_seconds))
        self.reconnect_max_seconds = max(self.reconnect_base_seconds, float(reconnect_max_seconds))
        self._connect_fn = connect_fn or websockets.connect

        self._ws: Optional[Any] = None
        self._running: bool = False
        self._stop_requested: bool = False
        self._connected: bool = False
        self._handlers: List[MessageHandler] = []
        self._subscriptions: Dict[str, Set[str]] = {}  # subscriptionType -> set(marketSlugs)
        self._last_message_time: float = 0.0
        self._message_count: int = 0
        self._connect_epoch: int = 0

    @property
    def is_connected(self) -> bool:
        return self._connected

    @property
    def connect_epoch(self) -> int:
        return self._connect_epoch

    @property
    def last_message_time(self) -> float:
        return self._last_message_time

    def add_message_handler(self, handler: MessageHandler) -> None:
        if handler not in self._handlers:
            self._handlers.append(handler)

    def remove_message_handler(self, handler: MessageHandler) -> None:
        if handler in self._handlers:
            self._handlers.remove(handler)

    def build_handshake_headers(self) -> Dict[str, str]:
        """Builds Ed25519 handshake headers when auth is configured (required for private WS)."""
        if self.auth is None:
            return {}
        ws_path = urlsplit(self.url).path or "/"
        return self.auth.build_headers(method="GET", path=ws_path)

    def register_subscription(self, subscription_type: str, market_slugs: Optional[List[str]] = None) -> Dict[str, Any]:
        """Registers a subscription for initial send and automatic replay on reconnect."""
        sub_type = str(subscription_type or "").strip().upper()
        if not sub_type:
            raise ValueError("subscription_type must be non-empty.")

        slugs = sorted({str(s).strip() for s in (market_slugs or []) if str(s).strip()})
        bucket = self._subscriptions.setdefault(sub_type, set())
        bucket.update(slugs)

        payload: Dict[str, Any] = {
            "subscribe": {
                "requestId": f"sub-{sub_type.lower()}",
                "subscriptionType": sub_type,
            }
        }
        if slugs:
            payload["subscribe"]["marketSlugs"] = slugs
        return payload

    async def subscribe(self, subscription_type: str, market_slugs: Optional[List[str]] = None) -> None:
        """Registers and immediately sends a subscription if currently connected."""
        payload = self.register_subscription(subscription_type, market_slugs)
        if self._ws is not None and self._connected:
            await self._ws.send(json.dumps(payload))

    async def _replay_subscriptions(self, ws: Any) -> None:
        # Snapshot subscriptions before awaiting ws.send() so concurrent subscribe()
        # calls cannot mutate the dict mid-iteration.
        snapshot = [
            (sub_type, sorted(slugs))
            for sub_type, slugs in list(self._subscriptions.items())
        ]
        for sub_type, slugs in snapshot:
            payload: Dict[str, Any] = {
                "subscribe": {
                    "requestId": f"sub-{sub_type.lower()}",
                    "subscriptionType": sub_type,
                }
            }
            if slugs:
                payload["subscribe"]["marketSlugs"] = slugs
            await ws.send(json.dumps(payload))

    async def _dispatch(self, message: Dict[str, Any]) -> None:
        self._last_message_time = time.time()
        self._message_count += 1
        for handler in list(self._handlers):
            try:
                res = handler(message)
                if inspect.isawaitable(res):
                    await res
            except Exception as exc:
                logger.error("Polymarket US WS handler error: %s", exc)

    def _compute_backoff_delay(self, attempt: int) -> float:
        """Computes bounded exponential backoff + jitter without float exponent overflow."""
        bounded_exp = min(max(0, int(attempt)), 30)
        delay = min(
            self.reconnect_max_seconds,
            self.reconnect_base_seconds * (2 ** bounded_exp),
        )
        jitter = random.uniform(0.0, delay * 0.25)
        return delay + jitter

    async def connect_once(self) -> None:
        """Performs a single WebSocket lifecycle: connect, replay subscriptions, and drain frames."""
        if self._stop_requested:
            return
        headers = self.build_handshake_headers()
        connect_kwargs: Dict[str, Any] = {}
        if headers:
            connect_kwargs["additional_headers"] = headers

        async with self._connect_fn(self.url, **connect_kwargs) as ws:
            if self._stop_requested:
                try:
                    await ws.close()
                except Exception:
                    pass
                return
            self._ws = ws
            try:
                await self._replay_subscriptions(ws)
                self._connect_epoch += 1
                self._connected = True
                logger.info("Connected to Polymarket US WS: %s (epoch=%d)", self.url, self._connect_epoch)
                async for raw_frame in ws:
                    if self._stop_requested:
                        break
                    parsed = parse_polymarket_us_ws_message(raw_frame)
                    if parsed is None:
                        continue
                    await self._dispatch(parsed)
            finally:
                self._connected = False
                self._ws = None

    async def run(self) -> None:
        """Runs the WebSocket loop with bounded exponential backoff reconnect until stop() is called."""
        self._stop_requested = False
        self._running = True
        attempt = 0
        try:
            while self._running and not self._stop_requested:
                msgs_before = self._message_count
                try:
                    await self.connect_once()
                except asyncio.CancelledError:
                    self._running = False
                    self._stop_requested = True
                    raise
                except Exception as exc:
                    if not self._running or self._stop_requested:
                        break
                    wait_s = self._compute_backoff_delay(attempt)
                    attempt = min(attempt + 1, 30)
                    logger.warning(
                        "Polymarket US WS disconnected (%s). Reconnecting in %.2fs...",
                        exc,
                        wait_s,
                    )
                    await asyncio.sleep(wait_s)
                    continue

                if not self._running or self._stop_requested:
                    break
                # Clean server close (e.g. ConnectionClosedOK): still apply backoff to avoid tight spin.
                if self._message_count > msgs_before:
                    attempt = 0
                wait_s = self._compute_backoff_delay(attempt)
                attempt = min(attempt + 1, 30)
                logger.info("Polymarket US WS closed cleanly. Reconnecting in %.2fs...", wait_s)
                await asyncio.sleep(wait_s)
        finally:
            self._running = False

    async def stop(self) -> None:
        """Signals graceful shutdown and closes any active WebSocket."""
        self._stop_requested = True
        self._running = False
        self._connected = False
        ws = self._ws
        self._ws = None
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass
