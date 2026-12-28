"""
Order Execution Manager

This module processes order placements and cancellations via the Kalshi REST API. 
It rate-limits REST requests to 10/s, records active quote states, and persists 
all transaction records (order IDs, parameters, and statuses) in the PostgreSQL database.
"""

from config import BASE_URL, DB_HOST, DB_PORT, DB_NAME, DB_USER, DB_PASSWORD
from auth.kalshi_auth import get_auth_headers
from contextlib import closing, contextmanager

import logging
import requests
from requests.adapters import HTTPAdapter
import asyncio
import uuid
import certifi
import psycopg2
from psycopg2 import pool
import datetime
import random
import threading
import time
from decimal import Decimal, InvalidOperation
from typing import Dict, Any, List, Optional, Union
from utils.rate_limiter import RateLimiter
from utils.metrics import measure_latency, ORDERS_PLACED_TOTAL, ORDER_ERRORS_TOTAL

_ORIGINAL_REQUESTS_POST = requests.post
_ORIGINAL_REQUESTS_DELETE = requests.delete

logger = logging.getLogger("OrderManager")
logger.setLevel(logging.INFO)
if not logger.handlers:
    handler = logging.StreamHandler()
    formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
    handler.setFormatter(formatter)
    logger.addHandler(handler)

class OrderManager:
    """
    Handles placing, replacing, and canceling discrete Limit orders via Kalshi REST API.
    Maintains a local lightweight record of active order IDs.
    """
    def __init__(self):
        # Maps client_order_id -> Order Dict
        self.active_orders: Dict[str, Dict[str, Any]] = {}
        self._ioc_order_ids: Dict[str, str] = {}
        self._ioc_terminal_statuses: Dict[str, Dict[str, Any]] = {}
        # In-flight client_order_ids currently undergoing placement POST requests
        self._pending_client_ids: set[str] = set()
        # Tickers with ambiguous timed-out order placements -> monotonic ambiguity generation
        self._ambiguous_tickers: Dict[str, int] = {}
        self._ambiguity_seq: int = 0
        # Recently cancelled/executed order IDs -> monotonic timestamp to avoid Kalshi read-replica 404 loops
        self._recently_cleared_orders: Dict[str, float] = {}
        self._recent_clear_ttl_seconds: float = 5.0
        self.db_pool: Optional[pool.ThreadedConnectionPool] = None

        # Initialize PostgreSQL database connection pool and schema
        self._init_db_pool()
        self._init_db()

        # Kalshi Rate Limit: 10 requests per second (global) + 1 req/s for portfolio endpoints
        self.rate_limiter = RateLimiter(rate=10, per=1.0)
        self.portfolio_rate_limiter = RateLimiter(rate=1, per=1.0)
        self._balance_cache: Dict[str, Any] = {
            "data": None,
            "raw": None,
            "ts": 0.0,
            "generation": 0,
            "lock": threading.Lock(),
        }
        self._balance_cache_ttl: float = 5.0
        self._ticker_exchange_indices: Dict[str, int] = {}
        self._last_place_was_post_only_cross: bool = False
        self._post_only_cross_ts: Dict[tuple, float] = {}
        self._http_session: Optional[requests.Session] = requests.Session()
        adapter = HTTPAdapter(pool_connections=16, pool_maxsize=32)
        self._http_session.mount("https://", adapter)
        self._http_session.mount("http://", adapter)

    def _mark_ticker_ambiguous(self, ticker: str) -> int:
        """Records an unresolved ambiguous placement for `ticker` with a fresh monotonic generation."""
        self._ambiguity_seq = int(getattr(self, "_ambiguity_seq", 0)) + 1
        ambiguous = getattr(self, "_ambiguous_tickers", None)
        if not isinstance(ambiguous, dict):
            ambiguous = {}
            self._ambiguous_tickers = ambiguous
        ambiguous[ticker] = self._ambiguity_seq
        return self._ambiguity_seq

    def has_ambiguous_orders(self, ticker: Optional[str] = None) -> bool:
        """Returns True if an ambiguous timed-out order placement has not yet been reconciled."""
        ambiguous = getattr(self, "_ambiguous_tickers", None)
        if not ambiguous:
            return False
        if ticker is not None:
            return ticker in ambiguous
        return bool(ambiguous)

    def invalidate_balance_cache(self) -> None:
        """Invalidate the shared /trade-api/v2/portfolio/balance cache and advance its generation."""
        cache = getattr(self, "_balance_cache", None)
        if not cache:
            return
        lock = cache.get("lock")
        if lock is not None:
            with lock:
                cache["generation"] = int(cache.get("generation", 0)) + 1
                cache["data"] = None
                cache["raw"] = None
                cache["ts"] = 0.0
        else:
            cache["generation"] = int(cache.get("generation", 0)) + 1
            cache["data"] = None
            cache["raw"] = None
            cache["ts"] = 0.0

    def _mark_order_cleared(
        self,
        client_order_id: Optional[str] = None,
        kalshi_order_id: Optional[str] = None,
    ) -> None:
        """Record an order ID as recently cancelled/executed to suppress read-replica lag phantom reconciliations."""
        now = time.monotonic()
        self._prune_recently_cleared(now)
        if client_order_id:
            self._recently_cleared_orders[client_order_id] = now
        if kalshi_order_id:
            self._recently_cleared_orders[kalshi_order_id] = now

    def _prune_recently_cleared(self, now: Optional[float] = None) -> None:
        if not self._recently_cleared_orders:
            return
        cur = now if now is not None else time.monotonic()
        cutoff = cur - self._recent_clear_ttl_seconds
        expired = [oid for oid, ts in self._recently_cleared_orders.items() if ts < cutoff]
        for oid in expired:
            self._recently_cleared_orders.pop(oid, None)

    def _is_recently_cleared(
        self,
        client_order_id: Optional[str] = None,
        kalshi_order_id: Optional[str] = None,
    ) -> bool:
        """Return True if either client_order_id or kalshi_order_id was cleared within the TTL window."""
        self._prune_recently_cleared()
        if client_order_id and client_order_id in self._recently_cleared_orders:
            return True
        if kalshi_order_id and kalshi_order_id in self._recently_cleared_orders:
            return True
        return False

    def get_ticker_exchange_index(self, ticker: str) -> Optional[int]:
        """Returns cached exchange_index for ticker, or queries market_api if uncached."""
        if not ticker:
            return None
        if ticker in self._ticker_exchange_indices:
            return self._ticker_exchange_indices[ticker]
        try:
            from utils.market_api import get_market_exchange_index
            idx = get_market_exchange_index(ticker)
            if idx is not None:
                self._ticker_exchange_indices[ticker] = idx
            return idx
        except Exception:
            return None


    def _init_db_pool(self, allow_retries: bool = True):
        """Initializes a ThreadedConnectionPool for PostgreSQL."""
        import time
        max_retries = 10 if allow_retries else 1
        delay = 2
        for attempt in range(max_retries):
            try:
                self.db_pool = pool.ThreadedConnectionPool(
                    minconn=1,
                    maxconn=10,
                    host=DB_HOST,
                    port=DB_PORT,
                    database=DB_NAME,
                    user=DB_USER,
                    password=DB_PASSWORD,
                    connect_timeout=5
                )
                logger.info("PostgreSQL ThreadedConnectionPool successfully initialized.")
                return
            except psycopg2.OperationalError as e:
                if attempt == max_retries - 1:
                    if allow_retries:
                        logger.critical(f"Database connection pool init failed after {max_retries} attempts: {e}")
                    else:
                        logger.error(f"Database connection pool init failed: {e}")
                    raise
                logger.warning(f"Database not ready yet for pool (attempt {attempt+1}/{max_retries}). Retrying in {delay}s...")
                time.sleep(delay)

    @contextmanager
    def _get_connection(self, allow_retries: bool = False):
        """Context manager borrowing a connection from the pool and returning it upon exit."""
        if self.db_pool is None:
            self._init_db_pool(allow_retries=allow_retries)

        conn = self.db_pool.getconn()
        try:
            yield conn
        except Exception:
            if conn:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            if self.db_pool and conn:
                self.db_pool.putconn(conn)

    def close(self):
        """Closes all database connections and the keep-alive HTTP session."""
        if getattr(self, "_http_session", None) is not None:
            try:
                self._http_session.close()
            except Exception as e:
                logger.warning(f"Error closing HTTP session: {e}")
            self._http_session = None
        if self.db_pool:
            try:
                self.db_pool.closeall()
            except Exception as e:
                logger.warning(f"Error closing db pool: {e}")
            self.db_pool = None

    def _init_db(self):
        """Initializes the PostgreSQL database table for order tracking."""
        with self._get_connection(allow_retries=True) as conn:
            with conn.cursor() as cursor:
                cursor.execute('''
                    CREATE TABLE IF NOT EXISTS orders (
                        client_order_id VARCHAR(255) PRIMARY KEY,
                        kalshi_order_id VARCHAR(255),
                        ticker VARCHAR(255),
                        action VARCHAR(255),
                        side VARCHAR(255),
                        price INTEGER,
                        count NUMERIC,
                        status VARCHAR(255),
                        created_at TIMESTAMPTZ,
                        updated_at TIMESTAMPTZ,
                        exchange_index INTEGER
                    )
                ''')
                cursor.execute('''
                    ALTER TABLE orders ADD COLUMN IF NOT EXISTS exchange_index INTEGER
                ''')
                cursor.execute('''
                    ALTER TABLE orders ALTER COLUMN count TYPE NUMERIC
                ''')
                cursor.execute('''
                    CREATE TABLE IF NOT EXISTS pnl_attribution (
                        id SERIAL PRIMARY KEY,
                        ticker VARCHAR(64) NOT NULL,
                        timestamp TIMESTAMPTZ DEFAULT NOW(),
                        realized_pnl_cents NUMERIC(12, 4) NOT NULL,
                        unrealized_pnl_cents NUMERIC(12, 4) NOT NULL,
                        total_fees_cents NUMERIC(12, 4) DEFAULT 0,
                        session_start_realized_cents NUMERIC(12, 4) DEFAULT NULL,
                        session_start_fees_cents NUMERIC(12, 4) DEFAULT NULL,
                        inventory_at_snapshot INT NOT NULL,
                        rotation_session_id UUID NOT NULL
                    )
                ''')
                cursor.execute('''
                    ALTER TABLE pnl_attribution ADD COLUMN IF NOT EXISTS session_start_realized_cents NUMERIC(12, 4) DEFAULT NULL
                ''')
                cursor.execute('''
                    ALTER TABLE pnl_attribution ADD COLUMN IF NOT EXISTS session_start_fees_cents NUMERIC(12, 4) DEFAULT NULL
                ''')
                cursor.execute('''
                    CREATE INDEX IF NOT EXISTS idx_pnl_attribution_ticker_time 
                    ON pnl_attribution(ticker, timestamp DESC)
                ''')
                conn.commit()

    def record_pnl_snapshot(
        self,
        ticker: str,
        realized_pnl_cents: float,
        unrealized_pnl_cents: float,
        total_fees_cents: float,
        inventory: int,
        rotation_session_id: str,
        session_start_realized_cents: float = 0.0,
        session_start_fees_cents: float = 0.0,
    ):
        """Persists a real-time PnL attribution snapshot into PostgreSQL."""
        try:
            valid_uuid = str(uuid.UUID(str(rotation_session_id)))
        except (ValueError, AttributeError, TypeError) as err:
            logger.error(f"Invalid rotation_session_id {rotation_session_id!r} for {ticker}: {err}")
            raise ValueError(f"Invalid rotation_session_id: {rotation_session_id!r}. Expected a valid UUID.") from err

        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        try:
            with self._get_connection(allow_retries=False) as conn:
                with conn.cursor() as cursor:
                    cursor.execute('''
                        INSERT INTO pnl_attribution (
                            ticker, timestamp, realized_pnl_cents, unrealized_pnl_cents,
                            total_fees_cents, inventory_at_snapshot, rotation_session_id,
                            session_start_realized_cents, session_start_fees_cents
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ''', (
                        ticker,
                        now,
                        round(float(realized_pnl_cents), 4),
                        round(float(unrealized_pnl_cents), 4),
                        round(float(total_fees_cents), 4),
                        int(inventory),
                        valid_uuid,
                        round(float(session_start_realized_cents), 4),
                        round(float(session_start_fees_cents), 4),
                    ))
                    conn.commit()
        except Exception as e:
            logger.error(f"Failed to record PnL snapshot in DB for {ticker}: {e}")

    async def record_pnl_snapshot_async(
        self,
        ticker: str,
        realized_pnl_cents: float,
        unrealized_pnl_cents: float,
        total_fees_cents: float,
        inventory: int,
        rotation_session_id: str,
        session_start_realized_cents: float = 0.0,
        session_start_fees_cents: float = 0.0,
    ):
        """Persists a real-time PnL attribution snapshot asynchronously without blocking the event loop."""
        return await asyncio.to_thread(
            self.record_pnl_snapshot,
            ticker=ticker,
            realized_pnl_cents=realized_pnl_cents,
            unrealized_pnl_cents=unrealized_pnl_cents,
            total_fees_cents=total_fees_cents,
            inventory=inventory,
            rotation_session_id=rotation_session_id,
            session_start_realized_cents=session_start_realized_cents,
            session_start_fees_cents=session_start_fees_cents,
        )

    def _update_db_order_status(self, client_order_id: str, status: str, kalshi_order_id: str = None, order_details: dict = None, exchange_index: int = None):
        """Updates or inserts an order record into the PostgreSQL database. Fails fast without blocking."""
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()
        try:
            with self._get_connection(allow_retries=False) as conn:
                with conn.cursor() as cursor:
                    # Check if order exists
                    cursor.execute("SELECT client_order_id FROM orders WHERE client_order_id = %s", (client_order_id,))
                    exists = cursor.fetchone()
                    
                    eff_exchange_index = exchange_index
                    if eff_exchange_index is None and order_details:
                        eff_exchange_index = order_details.get("exchange_index")

                    if exists:
                        updates = ["status = %s", "updated_at = %s"]
                        params = [status, now]
                        if kalshi_order_id:
                            updates.append("kalshi_order_id = %s")
                            params.append(kalshi_order_id)
                        if eff_exchange_index is not None:
                            updates.append("exchange_index = %s")
                            params.append(eff_exchange_index)
                        params.append(client_order_id)
                        query = f"UPDATE orders SET {', '.join(updates)} WHERE client_order_id = %s"
                        cursor.execute(query, tuple(params))
                    elif order_details:
                        cursor.execute('''
                            INSERT INTO orders (
                                client_order_id, kalshi_order_id, ticker, action, side, 
                                price, count, status, created_at, updated_at, exchange_index
                            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ''', (
                            client_order_id, 
                            kalshi_order_id, 
                            order_details.get("ticker"), 
                            order_details.get("action"), 
                            order_details.get("side"), 
                            order_details.get("price"), 
                            order_details.get("count"), 
                            status, 
                            now, 
                            now,
                            eff_exchange_index
                        ))
                    conn.commit()
        except Exception as e:
            logger.error(f"Failed to write order status to database (client_id: {client_order_id}, status: {status}): {e}")

    async def place_order(
        self,
        ticker: str,
        side: str,
        action: str,
        count: Union[int, float, Decimal],
        price: Union[int, float],
        exchange_index: Optional[int] = None,
        *,
        reduce_only: bool = False,
        time_in_force: str = "good_till_canceled",
        post_only: Optional[bool] = None,
    ) -> Optional[str]:
        """
        Place a new order.
        side: "yes" or "no"
        action: "buy" or "sell"
        count: positive number of contracts, in increments of 0.01
        price: limit price in cents (1-99, or sub-cent float like 32.4)
        exchange_index: optional exchange shard index (0=default, 3=NBA/sports, etc.)
        reduce_only: cap the order by the current position; requires immediate_or_cancel
        time_in_force: good_till_canceled, immediate_or_cancel, or fill_or_kill
        Returns the client_order_id if successful, None otherwise.
        """
        if isinstance(count, bool) or not isinstance(count, (int, float, Decimal)):
            raise ValueError("count must be a positive number of contracts")
        count_decimal = Decimal(str(count))
        if not count_decimal.is_finite() or count_decimal <= 0:
            raise ValueError("count must be a finite, positive number of contracts")
        _, digits, exponent = count_decimal.as_tuple()
        while exponent < -2 and digits and digits[-1] == 0:
            digits = digits[:-1]
            exponent += 1
        if exponent < -2:
            raise ValueError("count must be in increments of 0.01 contracts")
        count_str = format(count_decimal, "f")
        if "." in count_str:
            whole, fraction = count_str.split(".")
            count_str = whole + "." + fraction[:2]
        if not isinstance(reduce_only, bool):
            raise ValueError("reduce_only must be a boolean")
        if time_in_force not in ("good_till_canceled", "immediate_or_cancel", "fill_or_kill"):
            raise ValueError("invalid time_in_force")
        if reduce_only and time_in_force != "immediate_or_cancel":
            raise ValueError("reduce_only requires immediate_or_cancel")
        if post_only is not None and not isinstance(post_only, bool):
            raise ValueError("post_only must be a boolean")
        effective_post_only = (
            (time_in_force == "good_till_canceled" and not reduce_only)
            if post_only is None
            else post_only
        )
        if effective_post_only and time_in_force != "good_till_canceled":
            raise ValueError("post_only requires good_till_canceled")
        self._last_place_was_post_only_cross = False

        client_order_id = str(uuid.uuid4())
        
        # Map legacy (action, side) parameters to V2 order book (side) parameter
        # In V2 events/orders, side represents YES contract order book interaction:
        # - buying YES is a "bid"
        # - selling YES (or buying NO) is an "ask"
        side = side.lower()
        action = action.lower()
        if side not in ("yes", "no"):
            raise ValueError(f"Invalid side: {side!r}. Expected 'yes' or 'no'.")
        if action not in ("buy", "sell"):
            raise ValueError(f"Invalid action: {action!r}. Expected 'buy' or 'sell'.")
        if side == "yes":
            v2_side = "bid" if action == "buy" else "ask"
        else:
            v2_side = "ask" if action == "buy" else "bid"

        price_dollars = round(float(price) / 100.0, 4)
        if round(price_dollars, 2) == price_dollars:
            price_str = f"{price_dollars:.2f}"
        else:
            price_str = f"{price_dollars:.4f}".rstrip("0")

        target_shard = exchange_index
        if target_shard is None:
            target_shard = await asyncio.to_thread(self.get_ticker_exchange_index, ticker)

        payload = {
            "side": v2_side,
            "count": count_str,
            "type": "limit",
            "ticker": ticker,
            "client_order_id": client_order_id,
            "price": price_str,
            "time_in_force": time_in_force,
            "self_trade_prevention_type": "taker_at_cross"
        }
        if reduce_only:
            payload["reduce_only"] = True
        if effective_post_only:
            payload["post_only"] = True
        if target_shard is not None:
            payload["exchange_index"] = int(target_shard)
        
        sign_path = "/trade-api/v2/portfolio/events/orders"
        
        max_retries = 3
        base_delay = 1.0
        
        self._pending_client_ids.add(client_order_id)
        try:
            for attempt in range(max_retries + 1):
                # 1. Wait for token to enforce overall rate limit
                await self.rate_limiter.acquire()
                
                # 2. Perform REST request without blocking the async loop
                response = await asyncio.to_thread(self._post_request, sign_path, payload)
                
                if response is not None:
                    if response.status_code == 201:
                        logger.info(f"Order Placed: {action} {count} {side} @ {price}c for {ticker} (ID: {client_order_id}, shard: {target_shard})")
                        ORDERS_PLACED_TOTAL.labels(ticker=ticker, action=action, side=side).inc()
                        
                        resp_json = response.json() if callable(getattr(response, "json", None)) else {}
                        # Kalshi V2 events/orders returns root order_id; fallback to legacy/mocked {"order": {"order_id": ...}}
                        kalshi_order_id = resp_json.get("order_id") or resp_json.get("order", {}).get("order_id")
                        confirmed_shard = resp_json.get("exchange_index")
                        if confirmed_shard is None:
                            confirmed_shard = resp_json.get("order", {}).get("exchange_index")
                        if confirmed_shard is None:
                            confirmed_shard = target_shard

                        order_record = {
                            "ticker": ticker,
                            "side": side,
                            "action": action,
                            "count": count if isinstance(count, int) else count_decimal,
                            "price": price,
                            "kalshi_order_id": kalshi_order_id,
                            "exchange_index": confirmed_shard,
                        }
                        if time_in_force in ("immediate_or_cancel", "fill_or_kill"):
                            if kalshi_order_id:
                                self._ioc_order_ids[client_order_id] = kalshi_order_id
                            order_payload = resp_json.get("order", resp_json) if isinstance(resp_json, dict) else {}
                            if isinstance(order_payload, dict):
                                raw_fill = order_payload.get("fill_count_fp", order_payload.get("fill_count"))
                                raw_rem = order_payload.get("remaining_count_fp", order_payload.get("remaining_count"))
                                if (
                                    raw_fill is not None
                                    and raw_rem is not None
                                    and not isinstance(raw_fill, bool)
                                    and not isinstance(raw_rem, bool)
                                ):
                                    try:
                                        fill_dec = Decimal(str(raw_fill))
                                        rem_dec = Decimal(str(raw_rem))
                                        if fill_dec.is_finite() and rem_dec.is_finite() and fill_dec >= 0 and rem_dec == 0:
                                            if len(self._ioc_terminal_statuses) >= 1000:
                                                self._ioc_terminal_statuses.pop(next(iter(self._ioc_terminal_statuses)))
                                            self._ioc_terminal_statuses[client_order_id] = {
                                                "order_id": kalshi_order_id,
                                                "client_order_id": client_order_id,
                                                "status": "executed" if fill_dec > 0 else "canceled",
                                                "fill_count_fp": str(fill_dec),
                                                "remaining_count_fp": "0",
                                            }
                                    except (InvalidOperation, ValueError, TypeError):
                                        pass
                            self._mark_order_cleared(client_order_id, kalshi_order_id)
                        else:
                            self.active_orders[client_order_id] = order_record
                        if confirmed_shard is not None and ticker:
                            self._ticker_exchange_indices[ticker] = int(confirmed_shard)
                        
                        # Persist to database off the event loop
                        await asyncio.to_thread(
                            self._update_db_order_status,
                            client_order_id,
                            {"immediate_or_cancel": "ioc_completed", "fill_or_kill": "fok_completed"}.get(time_in_force, "resting"),
                            kalshi_order_id=kalshi_order_id,
                            order_details=order_record,
                            exchange_index=confirmed_shard,
                        )
                        
                        return client_order_id
                    
                    elif response.status_code == 429:
                        if attempt < max_retries:
                            delay = base_delay * (2 ** attempt)
                            logger.warning(f"Rate limited (429) placing order. Retrying in {delay}s (Attempt {attempt+1}/{max_retries})")
                            await asyncio.sleep(delay)
                            continue # Retry
                        else:
                            logger.error(f"Failed to place order after {max_retries} retries due to rate limits.")
                            ORDER_ERRORS_TOTAL.labels(type="place_rate_limit").inc()
                            return None
                    elif (
                        effective_post_only
                        and response.status_code == 400
                        and "post only cross" in (response.text or "").lower()
                    ):
                        self._last_place_was_post_only_cross = True
                        self._post_only_cross_ts[(ticker, side, action)] = time.monotonic()
                        logger.info(
                            f"Post-only quote rejected (would cross book) for {ticker} @ {price}c; "
                            f"will re-quote on next book update."
                        )
                        ORDER_ERRORS_TOTAL.labels(type="post_only_cross").inc()
                        return None
                    
                err_text = response.text if response is not None else "No response"
                is_ambiguous = response is None or getattr(response, "status_code", None) in (502, 503, 504)
                if is_ambiguous:
                    logger.warning(
                        f"Ambiguous order placement response ({err_text}) for {ticker} "
                        f"(client_id={client_order_id}); verifying resting orders on exchange..."
                    )
                    resting_orders = await asyncio.to_thread(self.fetch_resting_orders_sync, ticker=ticker)
                    if resting_orders is not None:
                        matched = next(
                            (o for o in resting_orders if o.get("client_order_id") == client_order_id),
                            None,
                        )
                        if matched is not None:
                            kalshi_order_id = matched.get("order_id")
                            confirmed_shard = matched.get("exchange_index")
                            if confirmed_shard is None:
                                confirmed_shard = target_shard
                            order_record = {
                                "ticker": ticker,
                                "side": side,
                                "action": action,
                                "count": count if isinstance(count, int) else count_decimal,
                                "price": price,
                                "kalshi_order_id": kalshi_order_id,
                                "exchange_index": confirmed_shard,
                            }
                            if time_in_force not in ("immediate_or_cancel", "fill_or_kill"):
                                self.active_orders[client_order_id] = order_record
                                if confirmed_shard is not None and ticker:
                                    self._ticker_exchange_indices[ticker] = int(confirmed_shard)
                                ORDERS_PLACED_TOTAL.labels(ticker=ticker, action=action, side=side).inc()
                                await asyncio.to_thread(
                                    self._update_db_order_status,
                                    client_order_id,
                                    "resting",
                                    kalshi_order_id=kalshi_order_id,
                                    order_details=order_record,
                                    exchange_index=confirmed_shard,
                                )
                                logger.warning(
                                    f"Recovered resting order after ambiguous POST reply: "
                                    f"{action} {count} {side} @ {price}c for {ticker} "
                                    f"(client_id={client_order_id}, kalshi_id={kalshi_order_id})."
                                )
                                return client_order_id
                            elif kalshi_order_id:
                                logger.warning(
                                    f"Cancelling unexpected resting IOC/FOK order {kalshi_order_id} "
                                    f"recovered after ambiguous POST reply for {ticker}."
                                )
                                cancel_kwargs = {}
                                if confirmed_shard is not None:
                                    cancel_kwargs["exchange_index"] = confirmed_shard
                                    if ticker:
                                        cancel_kwargs["ticker"] = ticker
                                await self._cancel_by_kalshi_id(kalshi_order_id, client_order_id, **cancel_kwargs)
                        else:
                            logger.info(
                                f"Verified client_id={client_order_id} is not resting on exchange for {ticker}."
                            )
                    else:
                        self._mark_ticker_ambiguous(ticker)
                        logger.error(
                            f"Could not verify resting orders after ambiguous POST reply for {ticker} "
                            f"(client_id={client_order_id}); gating new quotes until reconciliation succeeds."
                        )
                logger.error(f"Failed to place order: {payload}. Error: {err_text}")
                ORDER_ERRORS_TOTAL.labels(type="place_api_error").inc()
                return None
        finally:
            self._pending_client_ids.discard(client_order_id)

    async def cancel_order(self, client_order_id: str) -> bool:
        """
        Cancel an existing order by its ID.
        Returns True if successfully cancelled/already cancelled, False on error.
        """
        if client_order_id not in self.active_orders:
            logger.warning(f"Order {client_order_id} not found in active orders.")
        
        order_to_cancel = self.active_orders.get(client_order_id)
        if order_to_cancel and order_to_cancel.get("kalshi_order_id"):
            # V2 API uses the actual order_id returned by Kalshi, not client_order_id, for cancellations
            order_id = order_to_cancel["kalshi_order_id"]
        else:
            # Fallback (Kalshi V2 usually expects `order_id` in the URL path)
            order_id = client_order_id
            
        sign_path = f"/trade-api/v2/portfolio/events/orders/{order_id}"
        
        shard_idx = (order_to_cancel or {}).get("exchange_index")
        order_ticker = (order_to_cancel or {}).get("ticker")
        if shard_idx is None and order_ticker:
            shard_idx = await asyncio.to_thread(self.get_ticker_exchange_index, order_ticker)

        params = {}
        if shard_idx is not None:
            params["exchange_index"] = shard_idx
        if order_ticker:
            params["ticker"] = order_ticker
            params["market_ticker"] = order_ticker

        max_retries = 3
        base_delay = 1.0
        
        for attempt in range(max_retries + 1):
            # 1. Wait for token to enforce overall rate limit
            await self.rate_limiter.acquire()
            
            response = await asyncio.to_thread(self._delete_request, sign_path, params if params else None)
            
            if response is not None:
                if response.status_code in [200, 204]:
                    logger.info(f"Order Cancelled: {client_order_id} (kalshi_id: {order_id}, shard: {shard_idx})")
                    self.active_orders.pop(client_order_id, None)
                    self._mark_order_cleared(client_order_id, order_id)
                    await asyncio.to_thread(self._update_db_order_status, client_order_id, "cancelled")
                    return True
                elif response.status_code == 404:
                    if self._is_recently_cleared(client_order_id, order_id):
                        logger.info(
                            f"DELETE 404 for order {client_order_id} ({order_id}): "
                            f"already confirmed cleared/filled within propagation window."
                        )
                        self.active_orders.pop(client_order_id, None)
                        await asyncio.to_thread(self._update_db_order_status, client_order_id, "verified_cleared_404")
                        return True
                    # Never assume 404 means the order is already cleared without empirical verification!
                    logger.warning(
                        f"DELETE 404 for order {client_order_id} ({order_id}, shard={shard_idx}); "
                        f"verifying ground-truth order status..."
                    )
                    order_status = await self.get_order_status(order_id)
                    if order_status is not None:
                        status_str = str(order_status.get("status", "")).lower()
                        rem_count = float(
                            order_status.get("remaining_count")
                            or order_status.get("remaining_count_fp")
                            or 0
                        )
                        # Kalshi's Shard 3 DELETE endpoint can transiently return 404 while the order is still resting.
                        # Attempt one fast direct DELETE retry after 150ms before escalating to paginated reconciliation.
                        if status_str == "resting" or rem_count > 0:
                            await asyncio.sleep(0.15)
                            await self.rate_limiter.acquire()
                            fast_retry_resp = await asyncio.to_thread(
                                self._delete_request, sign_path, params if params else None
                            )
                            if fast_retry_resp is not None and fast_retry_resp.status_code in [200, 204]:
                                logger.info(
                                    f"Order Cancelled on fast 404 retry: {client_order_id} "
                                    f"(kalshi_id: {order_id}, shard: {shard_idx})"
                                )
                                self.active_orders.pop(client_order_id, None)
                                self._mark_order_cleared(client_order_id, order_id)
                                await asyncio.to_thread(self._update_db_order_status, client_order_id, "cancelled")
                                return True

                            await asyncio.sleep(0.20)
                            recheck = await self.get_order_status(order_id)
                            if recheck is not None:
                                order_status = recheck
                                status_str = str(order_status.get("status", "")).lower()
                                rem_count = float(
                                    order_status.get("remaining_count")
                                    or order_status.get("remaining_count_fp")
                                    or 0
                                )

                        if status_str == "resting" or rem_count > 0:
                            logger.error(
                                f"DELETE returned 404 for order {client_order_id} ({order_id}), but exchange status "
                                f"confirms order is STILL ACTIVE (status={status_str}, rem={rem_count})! "
                                f"Retaining active order tracking and attempting resting order reconciliation."
                            )
                            recon = await self.reconcile_resting_orders(
                                ticker=order_ticker,
                                target_client_order_id=client_order_id,
                            )
                            if recon is not None and recon > 0:
                                self.active_orders.pop(client_order_id, None)
                                self._mark_order_cleared(client_order_id, order_id)
                                await asyncio.to_thread(self._update_db_order_status, client_order_id, "reconciled_after_404")
                                return True
                            return False
                        elif status_str in ("canceled", "cancelled", "executed"):
                            logger.info(
                                f"Order {client_order_id} ({order_id}) verified cleared on exchange (status={status_str})."
                            )
                            self.active_orders.pop(client_order_id, None)
                            self._mark_order_cleared(client_order_id, order_id)
                            await asyncio.to_thread(self._update_db_order_status, client_order_id, f"verified_{status_str}")
                            return True

                    # Fallback reconciliation if order status was None
                    recon_result = await self.reconcile_resting_orders(
                        ticker=order_ticker,
                        target_client_order_id=client_order_id,
                    )
                    if recon_result is not None:
                        self.active_orders.pop(client_order_id, None)
                        self._mark_order_cleared(client_order_id, order_id)
                        await asyncio.to_thread(self._update_db_order_status, client_order_id, "reconciled_after_404")
                        return True
                    else:
                        logger.error(f"Failed to verify/reconcile order {client_order_id} after 404.")
                        return False
                elif response.status_code == 429:
                    if attempt < max_retries:
                        delay = base_delay * (2 ** attempt)
                        logger.warning(f"Rate limited (429) canceling order. Retrying in {delay}s (Attempt {attempt+1}/{max_retries})")
                        await asyncio.sleep(delay)
                        continue # Retry
                    else:
                        logger.error(f"Failed to cancel order after {max_retries} retries due to rate limits.")
                        ORDER_ERRORS_TOTAL.labels(type="cancel_rate_limit").inc()
                        return False
            
            err_text = response.text if response is not None else "No response"
            logger.error(f"Failed to cancel order {client_order_id}. Error: {err_text}")
            ORDER_ERRORS_TOTAL.labels(type="cancel_api_error").inc()
            return False

    def _post_request(self, sign_path: str, payload: dict) -> Optional[requests.Response]:
        """Synchronous wrapper for POST requests"""
        try:
            # get_auth_headers needs the path and method
            headers = get_auth_headers(method="POST", sign_path=sign_path)
            # Kalshi API expects content-type to be application/json
            headers["Content-Type"] = "application/json"
            
            import json
            json_payload = json.dumps(payload, separators=(',', ':'))
            
            logger.info(f"POST {BASE_URL + sign_path} payload: {json_payload}")
            session = getattr(self, "_http_session", None)
            post_fn = session.post if (session is not None and requests.post is _ORIGINAL_REQUESTS_POST) else requests.post
            with measure_latency("POST", sign_path):
                resp = post_fn(
                    BASE_URL + sign_path,
                    data=json_payload,
                    headers=headers,
                    timeout=10,
                    verify=certifi.where()
                )
            logger.info(f"POST Response: {resp.status_code} - {resp.text}")
            return resp
        except Exception as e:
            import traceback
            logger.error(f"POST Request Exception: {e}\n{traceback.format_exc()}")
            return None

    def _delete_request(self, sign_path: str, params: Optional[dict] = None) -> Optional[requests.Response]:
        """Synchronous wrapper for DELETE requests"""
        try:
            headers = get_auth_headers(method="DELETE", sign_path=sign_path)
            session = getattr(self, "_http_session", None)
            delete_fn = session.delete if (session is not None and requests.delete is _ORIGINAL_REQUESTS_DELETE) else requests.delete
            with measure_latency("DELETE", "/trade-api/v2/portfolio/events/orders"):
                return delete_fn(
                    BASE_URL + sign_path,
                    headers=headers,
                    params=params,
                    timeout=10,
                    verify=certifi.where()
                )
        except Exception as e:
            logger.error(f"DELETE Request Exception: {e}")
            return None

    async def _cancel_by_kalshi_id(
        self,
        order_id: str,
        client_order_id: Optional[str] = None,
        exchange_index: Optional[int] = None,
        ticker: Optional[str] = None,
    ) -> bool:
        """Helper method to cancel an order directly by Kalshi order ID (used during recovery/reconciliation)."""
        cancel_path = f"/trade-api/v2/portfolio/events/orders/{order_id}"
        max_retries = 3
        base_delay = 1.0

        params = {}
        if exchange_index is not None:
            params["exchange_index"] = exchange_index
        if ticker:
            params["ticker"] = ticker
            params["market_ticker"] = ticker

        for attempt in range(max_retries + 1):
            await self.rate_limiter.acquire()
            resp = await asyncio.to_thread(self._delete_request, cancel_path, params if params else None)
            if resp is not None:
                if resp.status_code in [200, 204]:
                    logger.info(f"Successfully cancelled orphaned order {cancel_path} (shard={exchange_index})")
                    self._mark_order_cleared(client_order_id, order_id)
                    if client_order_id:
                        await asyncio.to_thread(self._update_db_order_status, client_order_id, "cancelled", kalshi_order_id=order_id)
                    return True
                elif resp.status_code == 404:
                    status_info = await self.get_order_status(order_id)
                    if not status_info:
                        logger.error(
                            f"Orphaned order {cancel_path} returned 404 on DELETE and order status lookup failed. "
                            f"Cannot verify cancellation; retaining tracking."
                        )
                        return False

                    ord_status = status_info.get("status")
                    rem_int = status_info.get("remaining_count", 0)
                    rem_fp = float(status_info.get("remaining_count_fp", 0.0) or 0.0)

                    is_terminal = ord_status in ("canceled", "cancelled", "executed")
                    is_zero_remaining = (rem_int == 0 and rem_fp == 0.0)

                    if not (is_terminal and is_zero_remaining):
                        # Re-check briefly after Kalshi read-replica propagation window (~350ms)
                        await asyncio.sleep(0.35)
                        recheck_info = await self.get_order_status(order_id)
                        if recheck_info:
                            status_info = recheck_info
                            ord_status = status_info.get("status")
                            rem_int = status_info.get("remaining_count", 0)
                            rem_fp = float(status_info.get("remaining_count_fp", 0.0) or 0.0)
                            is_terminal = ord_status in ("canceled", "cancelled", "executed")
                            is_zero_remaining = (rem_int == 0 and rem_fp == 0.0)

                    if is_terminal and is_zero_remaining:
                        logger.info(
                            f"Orphaned order {cancel_path} confirmed closed on exchange (404, status={ord_status})."
                        )
                        self._mark_order_cleared(client_order_id, order_id)
                        if client_order_id:
                            await asyncio.to_thread(self._update_db_order_status, client_order_id, "cancelled_or_filled_404", kalshi_order_id=order_id)
                        return True

                    logger.error(
                        f"Orphaned order {cancel_path} returned 404 on DELETE, but status is non-terminal or unverified "
                        f"(status={ord_status}, remaining_count={rem_int}, remaining_count_fp={rem_fp}). "
                        f"Retaining tracking."
                    )
                    return False
                elif resp.status_code == 429:
                    if attempt < max_retries:
                        delay = base_delay * (2 ** attempt)
                        logger.warning(
                            f"Rate limited (429) canceling orphaned order {order_id}. "
                            f"Retrying in {delay}s (Attempt {attempt+1}/{max_retries})"
                        )
                        await asyncio.sleep(delay)
                        continue
                    else:
                        logger.error(f"Failed to cancel orphaned order {order_id} after {max_retries} retries due to rate limits.")
                        ORDER_ERRORS_TOTAL.labels(type="cancel_rate_limit").inc()
                        return False

            err = resp.text if resp is not None else "No response"
            logger.error(f"Failed to cancel orphaned order {cancel_path}: {err}")
            ORDER_ERRORS_TOTAL.labels(type="cancel_api_error").inc()
            return False
        return False

    async def get_order_status(self, order_id: str) -> Optional[Dict[str, Any]]:
        """
        Query Kalshi for the current execution status of an order.
        Supports lookup by client_order_id or Kalshi order_id.
        Returns the order dictionary from Kalshi with 'status', 'count', 'remaining_count',
        or None on failure.
        """
        kalshi_id = order_id
        if order_id in self.active_orders and self.active_orders[order_id].get("kalshi_order_id"):
            kalshi_id = self.active_orders[order_id]["kalshi_order_id"]
        elif order_id in self._ioc_order_ids:
            kalshi_id = self._ioc_order_ids[order_id]

        sign_path = f"/trade-api/v2/portfolio/orders/{kalshi_id}"
        max_retries = 2
        base_delay = 0.5

        for attempt in range(max_retries + 1):
            await self.rate_limiter.acquire()
            try:
                headers = get_auth_headers(method="GET", sign_path=sign_path)
                with measure_latency("GET", "/trade-api/v2/portfolio/orders"):
                    resp = await asyncio.to_thread(
                        requests.get,
                        BASE_URL + sign_path,
                        headers=headers,
                        timeout=10,
                        verify=certifi.where()
                    )
                if resp.status_code == 200:
                    data = resp.json()
                    return data.get("order", data)
                elif resp.status_code == 404:
                    final_status_code = resp.status_code
                    if kalshi_id != order_id:
                        alt_path = f"/trade-api/v2/portfolio/orders/{order_id}"
                        headers_alt = get_auth_headers(method="GET", sign_path=alt_path)
                        with measure_latency("GET", "/trade-api/v2/portfolio/orders"):
                            resp_alt = await asyncio.to_thread(
                                requests.get,
                                BASE_URL + alt_path,
                                headers=headers_alt,
                                timeout=10,
                                verify=certifi.where()
                            )
                        if resp_alt.status_code == 200:
                            data = resp_alt.json()
                            return data.get("order", data)
                        final_status_code = resp_alt.status_code
                    if final_status_code == 404 and order_id in self._ioc_terminal_statuses:
                        logger.info(
                            f"Order {order_id} returned 404 on status lookup; "
                            f"using terminal IOC/FOK snapshot from placement response."
                        )
                        return dict(self._ioc_terminal_statuses[order_id])
                elif resp.status_code == 429:
                    if attempt < max_retries:
                        await asyncio.sleep(base_delay * (2 ** attempt))
                        continue
                logger.error(f"Failed to fetch order status for {order_id}: {resp.status_code} - {resp.text}")
                return None
            except Exception as e:
                logger.error(f"Exception fetching order status for {order_id}: {e}")
                return None
        return None

    def get_tracked_active_orders(self, ticker: str = None) -> List[Dict[str, Any]]:
        """Return list of active orders we are currently tracking, optionally filtered by ticker."""
        orders = []
        for cid, details in self.active_orders.items():
            if not ticker or details.get("ticker") == ticker:
                order_copy = dict(details)
                order_copy["client_order_id"] = cid
                orders.append(order_copy)
        return orders
    def fetch_resting_orders_sync(self, ticker: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
        """
        Fetch all resting orders across the portfolio (or for a specific ticker) synchronously with cursor pagination.
        Applies per-page rate-limiting and 429 exponential backoff retries.

        Args:
            ticker: Optional market ticker to filter orders. If None, queries across portfolio.

        Returns:
            List of order dictionaries on success, or None on failure.
        """
        import time
        sign_path = "/trade-api/v2/portfolio/orders"
        cursor: Optional[str] = None
        orders_list: List[Dict[str, Any]] = []
        seen_cursors = set()
        max_retries = 3
        base_delay = 1.0

        try:
            while True:
                params: Dict[str, Any] = {"status": "resting", "limit": 100}
                if ticker:
                    params["ticker"] = ticker
                if cursor:
                    params["cursor"] = cursor

                page_success = False
                for attempt in range(max_retries + 1):
                    # Reserve a rate-limit token and generate fresh signed headers for each attempt
                    if hasattr(self, "rate_limiter") and self.rate_limiter:
                        if hasattr(self.rate_limiter, "acquire_sync"):
                            self.rate_limiter.acquire_sync()

                    headers = get_auth_headers(method="GET", sign_path=sign_path)
                    with measure_latency("GET", sign_path):
                        resp = requests.get(
                            BASE_URL + sign_path,
                            headers=headers,
                            params=params,
                            timeout=10,
                            verify=certifi.where(),
                        )
                    if resp.status_code == 200:
                        page_success = True
                        break
                    elif resp.status_code == 429:
                        if attempt < max_retries:
                            delay = base_delay * (2 ** attempt)
                            logger.warning(
                                f"Rate limited (429) fetching resting orders. Retrying in {delay}s (Attempt {attempt+1}/{max_retries})"
                            )
                            time.sleep(delay)
                            continue
                        else:
                            logger.error(
                                f"Failed to fetch resting orders after {max_retries} retries due to 429 rate limit."
                            )
                            return None
                    else:
                        logger.error(
                            f"Failed to fetch resting orders: {resp.status_code} - {resp.text}"
                        )
                        return None

                if not page_success:
                    return None

                data = resp.json()
                if not isinstance(data, dict) or not isinstance(data.get("orders"), list):
                    logger.error("Invalid resting-orders response: payload must be a dict containing an orders list.")
                    return None
                page_orders = data["orders"]
                if not all(isinstance(order, dict) for order in page_orders):
                    logger.error("Invalid resting-orders response: orders list must contain object elements.")
                    return None
                orders_list.extend(page_orders)
                next_cursor = data.get("cursor")
                if not next_cursor:
                    break
                if next_cursor == cursor or next_cursor in seen_cursors:
                    logger.error("Resting order pagination cursor did not advance; aborting pagination.")
                    return None
                if cursor:
                    seen_cursors.add(cursor)
                cursor = next_cursor
            return orders_list
        except Exception as e:
            logger.error(f"Exception fetching resting orders: {e}")
            return None

    async def reconcile_resting_orders(
        self,
        ticker: Optional[str] = None,
        target_client_order_id: Optional[str] = None,
        exchange_index: Optional[int] = None,
    ) -> Optional[int]:
        """
        Actively queries Kalshi for all resting orders on the exchange.
        Follows cursor pagination to retrieve orders across all pages.
        Cancels any order resting on Kalshi that does not correspond to an active tracked order,
        or that matches target_client_order_id.
        Returns the count of orphaned orders cancelled on success, or None on failure.
        """
        try:
            ambiguous_map = getattr(self, "_ambiguous_tickers", None)
            ambiguous_snapshot = dict(ambiguous_map) if isinstance(ambiguous_map, dict) else {}
            orders_list = await asyncio.to_thread(self.fetch_resting_orders_sync, ticker=ticker)
            if orders_list is None:
                return None

            tracked_kalshi_ids = {
                v.get("kalshi_order_id") for v in self.active_orders.values() if v.get("kalshi_order_id")
            }
            tracked_client_ids = set(self.active_orders.keys()) | set(self._pending_client_ids)
            
            cancelled_count = 0
            cancel_tasks = []
            for order in orders_list:
                oid = order.get("order_id")
                cid = order.get("client_order_id")
                order_ticker = order.get("ticker") or ticker
                order_shard = order.get("exchange_index")
                if order_shard is None:
                    order_shard = exchange_index
                if not oid:
                    continue
                if ticker and order_ticker != ticker:
                    continue
                if exchange_index is not None and order_shard is not None and order_shard != exchange_index:
                    continue
                
                is_target = bool(target_client_order_id and cid == target_client_order_id)
                if not is_target and self._is_recently_cleared(cid, oid):
                    logger.debug(
                        f"Skipping recently cleared order {oid} (client_id: {cid}) during reconciliation "
                        f"(within {self._recent_clear_ttl_seconds:.1f}s read-replica propagation window)."
                    )
                    continue
                is_orphan = (
                    target_client_order_id is None
                    and oid not in tracked_kalshi_ids
                    and cid not in tracked_client_ids
                )

                if is_target or is_orphan:
                    logger.warning(
                        f"Reconciling {'target' if is_target else 'orphaned'} resting order on exchange: {oid} "
                        f"(client_id: {cid}, ticker: {order_ticker}, shard: {order_shard})"
                    )
                    cancel_kwargs = {}
                    if order_shard is not None:
                        cancel_kwargs["exchange_index"] = order_shard
                        if order_ticker:
                            cancel_kwargs["ticker"] = order_ticker
                    cancel_tasks.append(
                        self._cancel_by_kalshi_id(oid, cid, **cancel_kwargs)
                    )
                    cancelled_count += 1
                    
            if cancel_tasks:
                results = await asyncio.gather(*cancel_tasks, return_exceptions=True)
                if any(result is not True for result in results):
                    logger.error("Failed to cancel one or more orphaned resting orders during reconciliation.")
                    return None
                logger.info(f"Reconciliation cancelled {cancelled_count} orphaned resting orders.")
            if target_client_order_id is None and isinstance(getattr(self, "_ambiguous_tickers", None), dict):
                if ticker:
                    if ticker in ambiguous_snapshot and self._ambiguous_tickers.get(ticker) == ambiguous_snapshot[ticker]:
                        self._ambiguous_tickers.pop(ticker, None)
                else:
                    for amb_ticker, amb_gen in ambiguous_snapshot.items():
                        if self._ambiguous_tickers.get(amb_ticker) == amb_gen:
                            self._ambiguous_tickers.pop(amb_ticker, None)
            return cancelled_count
        except Exception as e:
            logger.error(f"Error during resting order reconciliation: {e}")
            return None

    async def sync_and_recover_state(self):
        """
        Fetches all resting orders from the REST API and cancels them.
        This ensures that when the bot starts, it doesn't leave orphaned orders
        from a previous crashed run.
        """
        logger.info("Starting state recovery and reconciliation...")
        
        try:
            orders_list = await asyncio.to_thread(self.fetch_resting_orders_sync)
            
            if orders_list is not None:
                logger.info(f"Found {len(orders_list)} resting orders on Kalshi.")
                
                cancel_tasks = []
                for order in orders_list:
                    order_id = order.get("order_id")
                    client_order_id = order.get("client_order_id")
                    order_ticker = order.get("ticker")
                    order_shard = order.get("exchange_index")
                    logger.info(
                        f"Preparing to cancel orphaned order: {order_id} "
                        f"(Client ID: {client_order_id}, ticker: {order_ticker}, shard: {order_shard})"
                    )
                    
                    # Pass verified exchange_index and ticker to route to correct shard
                    cancel_tasks.append(
                        self._cancel_by_kalshi_id(
                            order_id,
                            client_order_id,
                            exchange_index=order_shard,
                            ticker=order_ticker
                        )
                    )
                    
                if cancel_tasks:
                    logger.info(f"Executing {len(cancel_tasks)} cancellation tasks...")
                    await asyncio.gather(*cancel_tasks, return_exceptions=True)
                else:
                    logger.info("No orphaned resting orders found. State is clean.")
            else:
                logger.error("Failed to fetch resting orders during recovery.")
                
            # Now hunt for combo orders (order_groups)
            group_path = "/trade-api/v2/portfolio/order_groups"
            group_headers = get_auth_headers(method="GET", sign_path=group_path)
            
            with measure_latency("GET", group_path):
                group_resp = await asyncio.to_thread(
                    requests.get,
                    BASE_URL + group_path,
                    headers=group_headers,
                    params={"status": "resting", "limit": 100},
                    timeout=10,
                    verify=certifi.where()
                )
                
            if group_resp.status_code == 200:
                groups_list = group_resp.json().get("order_groups", [])
                logger.info(f"Found {len(groups_list)} resting combo orders (order groups) on Kalshi.")
                
                group_tasks = []
                for group in groups_list:
                    group_id = group.get("order_group_id")
                    logger.info(f"Preparing to cancel orphaned combo order group: {group_id}")
                    
                    # Group cancellation endpoint is DELETE /trade-api/v2/portfolio/order_groups/{order_group_id}
                    cancel_path = f"/trade-api/v2/portfolio/order_groups/{group_id}"
                    
                    async def cancel_group(path, gid):
                        headers = get_auth_headers(method="DELETE", sign_path=path)
                        res = await asyncio.to_thread(
                            requests.delete,
                            BASE_URL + path,
                            headers=headers,
                            timeout=10,
                            verify=certifi.where()
                        )
                        if res.status_code in [200, 204]:
                            logger.info(f"Successfully killed combo order {gid}")
                        else:
                            logger.error(f"Failed to kill combo order {gid}: {res.status_code} - {res.text}")
                    
                    group_tasks.append(cancel_group(cancel_path, group_id))
                
                if group_tasks:
                    logger.info(f"Executing {len(group_tasks)} combo cancellation tasks...")
                    await asyncio.gather(*group_tasks, return_exceptions=True)
                    
            logger.info("State recovery and reconciliation complete.")
                
        except Exception as e:
            import traceback
            logger.error(f"Exception during state recovery: {e}\n{traceback.format_exc()}")

    def cancel_all_orders_sync(
        self,
        exchange_index: Optional[int] = None,
        ticker: Optional[str] = None,
    ) -> bool:
        """
        Executes Kalshi portfolio-level bulk order cancellation across an exchange shard or portfolio.
        """
        sign_path = "/trade-api/v2/portfolio/events/orders"
        params = {}
        if exchange_index is not None:
            params["exchange_index"] = int(exchange_index)
        if ticker:
            params["ticker"] = ticker
            params["market_ticker"] = ticker
        resp = self._delete_request(sign_path, params=params if params else None)
        if resp is not None and resp.status_code in (200, 204):
            logger.info(f"Successfully bulk cancelled orders (exchange_index={exchange_index}, ticker={ticker})")
            return True
        logger.warning(f"Bulk order cancellation response: {resp.status_code if resp is not None else 'None'}")
        return False

    def get_portfolio_balances(self, force_refresh: bool = False) -> Optional[Dict[str, Any]]:
        """
        Queries portfolio balance breakdown across all exchange shards.
        Uses a short-TTL shared cache across bots unless force_refresh=True.
        Returns dict on success, or None when the API is rate-limited / unavailable
        (so callers never confuse an unknown balance with $0.00):
        {
            "total_balance_dollars": float,
            "shard_balances": {0: float, 1: float, 2: float, 3: float, ...}
        }
        """
        sign_path = "/trade-api/v2/portfolio/balance"
        cache = getattr(self, "_balance_cache", None)
        ttl = float(getattr(self, "_balance_cache_ttl", 5.0) or 0.0)
        if not force_refresh and cache and ttl > 0.0:
            lock = cache.get("lock")
            if lock is not None:
                with lock:
                    cached = cache.get("data")
                    cached_ts = float(cache.get("ts") or 0.0)
            else:
                cached = cache.get("data")
                cached_ts = float(cache.get("ts") or 0.0)
            if cached is not None and (time.monotonic() - cached_ts) < ttl:
                return {
                    "total_balance_dollars": cached["total_balance_dollars"],
                    "shard_balances": dict(cached["shard_balances"]),
                }

        req_gen = 0
        if cache is not None:
            lock = cache.get("lock")
            if lock is not None:
                with lock:
                    req_gen = int(cache.get("generation", 0))
            else:
                req_gen = int(cache.get("generation", 0))

        max_retries = 3
        base_delay = 1.0
        portfolio_limiter = getattr(self, "portfolio_rate_limiter", None)

        for attempt in range(max_retries + 1):
            if portfolio_limiter is not None:
                portfolio_limiter.acquire_sync()
            self.rate_limiter.acquire_sync()
            headers = get_auth_headers(method="GET", sign_path=sign_path)
            try:
                resp = requests.get(
                    BASE_URL + sign_path,
                    headers=headers,
                    timeout=10,
                    verify=certifi.where()
                )
                if resp.status_code == 200:
                    data = resp.json()
                    shards: Dict[int, float] = {}
                    for b in data.get("balance_breakdown", []):
                        idx = b.get("exchange_index")
                        if idx is not None:
                            shards[int(idx)] = float(b.get("balance", 0.0))
                    total_dollars = float(data.get("balance_dollars") or (data.get("balance", 0) / 100.0))
                    parsed = {
                        "total_balance_dollars": total_dollars,
                        "shard_balances": shards,
                    }
                    if cache is not None:
                        now_mono = time.monotonic()
                        lock = cache.get("lock")
                        if lock is not None:
                            with lock:
                                if int(cache.get("generation", 0)) == req_gen:
                                    cache["data"] = {
                                        "total_balance_dollars": total_dollars,
                                        "shard_balances": dict(shards),
                                    }
                                    cache["raw"] = data
                                    cache["ts"] = now_mono
                        elif int(cache.get("generation", 0)) == req_gen:
                            cache["data"] = {
                                "total_balance_dollars": total_dollars,
                                "shard_balances": dict(shards),
                            }
                            cache["raw"] = data
                            cache["ts"] = now_mono
                    return parsed
                elif resp.status_code == 429:
                    if attempt < max_retries:
                        delay = base_delay * (2 ** attempt)
                        retry_after = (getattr(resp, "headers", None) or {}).get("Retry-After")
                        if retry_after:
                            try:
                                delay = float(retry_after)
                            except (TypeError, ValueError):
                                pass
                        delay = max(0.25, min(10.0, delay)) + random.uniform(0.0, 0.35)
                        logger.warning(
                            f"Rate limited (429) fetching portfolio balances. Retrying in {delay:.2f}s (Attempt {attempt+1}/{max_retries})"
                        )
                        time.sleep(delay)
                        continue
                    else:
                        logger.error(
                            f"Failed to fetch portfolio balances after {max_retries} retries due to 429 rate limit."
                        )
                        return None
                else:
                    logger.error(f"Failed to fetch portfolio balances: {resp.status_code} - {resp.text}")
                    return None
            except Exception as e:
                logger.error(f"Exception fetching portfolio balances: {e}")
                return None

        return None

    def transfer_intra_exchange(
        self,
        source_shard: int,
        destination_shard: int,
        amount_dollars: float,
        source_subaccount: int = 0,
        destination_subaccount: int = 0,
    ) -> bool:
        """
        Transfers funds between exchange shards via Kalshi intra-exchange transfer API.
        Amount is specified in dollars (converted to centicents integer, 10,000 per dollar).
        """
        amount_centicents = int(round(amount_dollars * 10000))
        if amount_centicents <= 0:
            logger.warning(f"Invalid transfer amount: {amount_dollars} (centicents: {amount_centicents})")
            return False

        self.rate_limiter.acquire_sync()
            
        sign_path = "/trade-api/v2/portfolio/intra_exchange_instance_transfer"
        payload = {
            "amount": amount_centicents,
            "client_transfer_id": str(uuid.uuid4()),
            "source": "event_contract",
            "destination": "event_contract",
            "source_exchange_shard": int(source_shard),
            "destination_exchange_shard": int(destination_shard),
            "source_subaccount": int(source_subaccount),
            "destination_subaccount": int(destination_subaccount),
        }
        
        logger.info(
            f"Executing intra-exchange transfer: ${amount_dollars:.2f} ({amount_centicents} centicents) "
            f"from Shard {source_shard} -> Shard {destination_shard}"
        )
        resp = self._post_request(sign_path, payload)
        if resp is not None and resp.status_code in (200, 201):
            self.invalidate_balance_cache()
            logger.info(
                f"Successfully transferred ${amount_dollars:.2f} from Shard {source_shard} to Shard {destination_shard}"
            )
            return True
        logger.error(
            f"Failed intra-exchange transfer from Shard {source_shard} to Shard {destination_shard}: "
            f"{resp.status_code if resp is not None else 'No response'} - {resp.text if resp is not None else ''}"
        )
        return False
