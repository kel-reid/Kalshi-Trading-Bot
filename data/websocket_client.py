"""
Kalshi WebSocket Client

This module establishes and manages a persistent connection to the Kalshi V2 WebSocket 
interface. It handles automatic reconnection with exponential backoff, signs connection 
requests using RSA keys, routes messages to handlers, and manages market subscriptions.
"""

import asyncio
import json
import logging
import websockets
import ssl
import certifi
from typing import Callable, Awaitable, Dict, Any



from config import ENVIRONMENT
from auth.kalshi_auth import get_auth_headers

# Set up logging for the client
logger = logging.getLogger("KalshiWS")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler()
formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
handler.setFormatter(formatter)
logger.addHandler(handler)


class FatalIngestionError(RuntimeError):
    """The caller must stop trading and reconcile missed fills before restarting."""


class KalshiWebsocketClient:
    def __init__(self):
        if ENVIRONMENT == "prod":
            self.ws_url = "wss://api.elections.kalshi.com/trade-api/ws/v2"
        else:
            self.ws_url = "wss://demo-api.kalshi.co/trade-api/ws/v2"
            
        self.ws_connection = None
        self.message_handlers = []
        self.active_subscriptions = []
        self.subscription_requests = []
        self.is_connected = False
        self.connection_generation = 0
        self._msg_id = 1
        self._ingestion_failure = None

    async def fail_ingestion(self, cause):
        self._ingestion_failure = cause
        if self.ws_connection is not None:
            await self.ws_connection.close()
        
    def add_message_handler(self, handler: Callable[[Dict[str, Any]], Awaitable[None]]):
        """Register a handler for incoming websocket messages."""
        self.message_handlers.append(handler)

    async def connect(self):
        """Establish the WebSocket connection to Kalshi."""
        logger.info(f"Connecting to {self.ws_url}")
        
        ssl_context = ssl.create_default_context(cafile=certifi.where())
        
        max_reconnect_delay = 60
        reconnect_delay = 1
        
        while True:
            try:
                if self._ingestion_failure is not None:
                    raise FatalIngestionError("fill ingestion failed") from self._ingestion_failure
                # Generate fresh auth headers for each connection attempt to prevent signature timeouts
                headers = get_auth_headers("GET", "/trade-api/ws/v2")
                
                # Configure explicit keep-alive ping frames to detect dead sockets proactively
                async with websockets.connect(
                    self.ws_url,
                    additional_headers=headers,
                    ssl=ssl_context,
                    ping_interval=20,
                    ping_timeout=10
                ) as websocket:
                    self.ws_connection = websocket
                    self.is_connected = True
                    self.connection_generation += 1
                    reconnect_delay = 1 # Reset backoff on successful connection
                    logger.info("Connected successfully.")
                    
                    # Re-send all registered channel/market subscriptions upon every connect/reconnect
                    active_keys = {self._subscription_key(sub) for sub in self.active_subscriptions}
                    for sub in self.active_subscriptions:
                        logger.info(f"Restoring subscription: {sub.get('params')}")
                        await websocket.send(json.dumps(sub))
                    
                    # Flush any one-off queued messages, skipping stale subscribes/unsubscribes
                    # already superseded by the current active_subscriptions state.
                    while self.subscription_requests:
                        queued_msg = self.subscription_requests.pop(0)
                        if queued_msg in self.active_subscriptions:
                            continue
                        q_cmd = queued_msg.get("cmd")
                        q_key = self._subscription_key(queued_msg)
                        if q_key is not None and q_key in active_keys and q_cmd in ("subscribe", "unsubscribe"):
                            continue
                        await websocket.send(json.dumps(queued_msg))
                    
                    # Listen for incoming text messages
                    async for message in websocket:
                        try:
                            data = json.loads(message)
                            for handler in self.message_handlers:
                                if data.get("type") == "fill":
                                    try:
                                        await handler(data)
                                    except FatalIngestionError:
                                        raise
                                    except Exception as exc:
                                        raise FatalIngestionError("fill handler failed") from exc
                                else:
                                    asyncio.create_task(handler(data))
                        except FatalIngestionError:
                            raise
                        except Exception as e:
                            logger.error(f"Error handling message: {e}")
                    if self._ingestion_failure is not None:
                        raise FatalIngestionError("fill ingestion failed") from self._ingestion_failure
                # Socket exited cleanly (e.g. local close for resync); apply backoff before reconnecting
                self.is_connected = False
                self.ws_connection = None
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, max_reconnect_delay)
                            
            except FatalIngestionError as exc:
                self._ingestion_failure = exc
                raise
            except websockets.exceptions.ConnectionClosed as e:
                self.is_connected = False
                logger.warning(f"Connection closed. Reconnecting in {reconnect_delay} seconds... ({e})")
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, max_reconnect_delay)
            except Exception as e:
                self.is_connected = False
                logger.error(f"WebSocket error: {e}. Reconnecting in {reconnect_delay} seconds...")
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, max_reconnect_delay)
            finally:
                self.is_connected = False
                self.ws_connection = None

    async def send_message(self, message: dict):
        """Send a JSON payload over the socket."""
        if self.is_connected and self.ws_connection:
            await self.ws_connection.send(json.dumps(message))
        else:
            logger.warning("Not connected. Queuing message to send upon connection.")
            self.subscription_requests.append(message)
            
    @staticmethod
    def _subscription_key(message: dict):
        params = message.get("params") if isinstance(message, dict) else None
        if not isinstance(params, dict):
            return None
        channels = params.get("channels")
        if channels is None:
            return None
        tickers = params.get("market_tickers")
        return (tuple(channels), tuple(tickers) if tickers is not None else None)

    async def subscribe(self, channels: list[str], market_tickers: list[str] = None):
        """Helper method to subscribe to channels like orderbook or fill."""
        msg = {
            "id": self._msg_id,
            "cmd": "subscribe",
            "params": {
                "channels": channels
            }
        }
        if market_tickers:
            msg["params"]["market_tickers"] = market_tickers
            
        self._msg_id += 1
        sub_key = self._subscription_key(msg)

        # Drop any pending queued subscribe/unsubscribe for this exact subscription key
        # so reconnect replay reflects the latest desired state.
        if sub_key is not None and self.subscription_requests:
            self.subscription_requests = [
                q for q in self.subscription_requests
                if not (q.get("cmd") in ("subscribe", "unsubscribe") and self._subscription_key(q) == sub_key)
            ]
        
        # Persist subscription so reconnects automatically restore it (deduped by key)
        if not any(self._subscription_key(s) == sub_key for s in self.active_subscriptions):
            self.active_subscriptions.append(msg)
            
        await self.send_message(msg)

    async def unsubscribe(self, channels: list[str], market_tickers: list[str] = None):
        """Helper method to unsubscribe from channels like orderbook."""
        msg = {
            "id": self._msg_id,
            "cmd": "unsubscribe",
            "params": {
                "channels": channels
            }
        }
        if market_tickers:
            msg["params"]["market_tickers"] = market_tickers
            
        self._msg_id += 1
        sub_key = self._subscription_key(msg)

        # Drop any pending queued subscribe/unsubscribe for this exact subscription key
        if sub_key is not None and self.subscription_requests:
            self.subscription_requests = [
                q for q in self.subscription_requests
                if not (q.get("cmd") in ("subscribe", "unsubscribe") and self._subscription_key(q) == sub_key)
            ]
        
        # Remove matching subscriptions from active_subscriptions
        self.active_subscriptions = [
            s for s in self.active_subscriptions
            if self._subscription_key(s) != sub_key
        ]
        
        await self.send_message(msg)

