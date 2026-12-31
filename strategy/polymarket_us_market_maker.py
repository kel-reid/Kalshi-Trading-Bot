"""
Polymarket US Live Avellaneda-Stoikov Market Maker & KillSwitch.

Decoupled execution engine for the separate `polymarket-bot` container (`EXCHANGE=polymarket_us`).
Features:
- Fail-closed startup hydration (requires both balance and positions verified + orphan cancel).
- Public orderbook WS (`wss://api.polymarket.us/v1/ws/markets`) + Ed25519 private WS (`wss://api.polymarket.us/v1/ws/private`).
- Avellaneda-Stoikov reservation-price & volatility-adjusted spread calculation quantized safely
  outward to each market's `tick_size` (e.g. $0.001 or $0.01) so post-only quotes never cross.
- Complete risk guardrails: max_position_contracts, max_quote_position_ratio, danger-price band,
  per-position underwater tighten (5c) & reduce-only IOC stop-loss (8c), session stop-loss,
  expiry cutoff, and strict dry-run mode (`POLYMARKET_DRY_RUN=true` by default).
- Conserved PnL accounting via PnLTracker (Total PnL = Realized + Unrealized) and Prometheus export.
"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
import datetime
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import logging
import math
import time
from typing import Any, Deque, Dict, Optional, Tuple

from data.pnl_tracker import PnLTracker
from data.polymarket_us_ws import (
    DEFAULT_MARKETS_WS_URL,
    DEFAULT_PRIVATE_WS_URL,
    PolymarketUSWebSocketClient,
)
from execution.exchange_gateway import (
    ExchangeGateway,
    NormalizedBookLevel,
    NormalizedOrderRequest,
    NormalizedOrderResult,
    NormalizedOrderbook,
)
from execution.polymarket_us_client import _first_valid_decimal, _to_decimal, parse_intent
from strategy.fair_value import (
    apply_decimal_stale_side_shield,
    compute_blended_fair_value,
    compute_orderbook_microprice,
)
from strategy.markout_tracker import FillMarkoutTracker
from utils.alerting import send_alert
from utils.metrics import (
    BOT_INVENTORY_NET_POSITION,
    KALSHI_FILL_MARKOUT_CENTS,
    KALSHI_MARKOUT_SPREAD_PADDING_CENTS,
    KALSHI_MID_PRICE_CENTS,
    KALSHI_PORTFOLIO_VALUE_CENTS,
    KALSHI_REALIZED_PNL_CENTS,
    KALSHI_UNREALIZED_PNL_CENTS,
    SAFEGUARD_EVENTS_TOTAL,
)

logger = logging.getLogger("PolymarketUSMarketMaker")


@dataclass(frozen=True)
class PolymarketUSBotConfig:
    """Configuration for a single Polymarket US Avellaneda-Stoikov quoting slot."""

    market_slug: str
    tick_size: Decimal = Decimal("0.01")
    gamma: float = 0.10
    min_spread_cents: float = 3.0
    order_size: Decimal = Decimal("5")
    order_dollars: Decimal = Decimal("25.0")
    max_position_contracts: Decimal = Decimal("5")
    max_quote_position_ratio: float = 1.0
    danger_price_low_cents: float = 30.0
    danger_price_high_cents: float = 70.0
    position_tighten_cents: float = 5.0
    position_stop_loss_cents: float = 8.0
    max_session_loss_cents: float = 2500.0
    expiration_buffer_minutes: int = 25
    quote_interval_seconds: float = 1.0
    reconcile_interval_seconds: float = 30.0
    max_book_age_seconds: float = 15.0
    drain_timeout_seconds: float = 10.0
    cancel_verify_delays: Tuple[float, ...] = (0.15, 0.25, 0.4, 0.5)
    replace_tolerance_dollars: Decimal = Decimal("0.01")
    # Fast passive inventory exit (PR #127 / #128): pull the reducing/closing side near passive
    # fair/touch when profitable or within `inventory_exit_max_loss_cents` of entry, avoiding
    # panic-chasing sudden 1-3s adverse spikes while underwater tighten/stop-loss handle breakouts.
    fast_inventory_exit_enabled: bool = True
    inventory_exit_offset_cents: float = 0.2
    inventory_exit_max_loss_cents: float = 1.0
    exit_replace_tolerance_dollars: Decimal = Decimal("0.003")
    # Crossing slippage buffer + async REST settle delay for reduce-only IOC flatten exits (PR #128)
    ioc_flatten_slippage_cents: float = 3.0
    ioc_reconcile_delay_seconds: float = 0.35
    # Finished/settled zombie-slot auto-rotation (0 disables hold; rotates when flat at extreme prices)
    settled_price_low_cents: float = 3.0
    settled_price_high_cents: float = 97.0
    settled_hold_seconds: float = 300.0
    # Adverse-selection shields (Step 2 / PR #116)
    post_fill_pause_seconds: float = 12.0
    price_velocity_threshold_cents: float = 4.0
    price_velocity_window_seconds: float = 20.0
    price_velocity_quiesce_seconds: float = 30.0
    microprice_enabled: bool = True
    microprice_max_shift_cents: float = 1.5
    l2_imbalance_levels: int = 5
    l2_imbalance_max_shift_cents: float = 1.0
    markout_adaptive_spread_enabled: bool = True
    markout_adverse_threshold_cents: float = -1.0
    markout_max_padding_cents: int = 4
    markout_min_samples: int = 3
    # Kalshi WebSocket Fair-Value Anchor & Asymmetric Stale-Side Shield (Issue #119 Step 4A)
    kalshi_anchor_enabled: bool = True
    kalshi_anchor_shadow_mode: bool = False
    kalshi_anchor_weight: float = 0.70
    kalshi_anchor_max_age_seconds: float = 5.0
    kalshi_anchor_max_spread_cents: float = 6.0
    kalshi_anchor_max_divergence_cents: float = 15.0
    kalshi_shield_enabled: bool = True
    kalshi_shield_widen_cents: float = 1.0
    kalshi_shield_pull_cents: float = 1.5
    kalshi_shield_buffer_cents: float = 1.0
    dry_run: bool = True
    end_time: Optional[datetime.datetime] = None


def quantize_bid_ask(
    reservation_dollars: Decimal,
    half_spread_dollars: Decimal,
    tick_size: Decimal,
    best_bid: Optional[Decimal] = None,
    best_ask: Optional[Decimal] = None,
) -> Tuple[Optional[Decimal], Optional[Decimal]]:
    """
    Quantizes bid down and ask up to multiples of tick_size within [tick_size, 1 - tick_size],
    clamping passively behind the opposing touch so post-only quotes never cross.
    """
    if tick_size <= Decimal("0") or tick_size >= Decimal("1"):
        raise ValueError(f"Invalid tick_size: {tick_size!r}")

    min_px = tick_size
    max_px = Decimal("1") - tick_size

    raw_bid = reservation_dollars - half_spread_dollars
    raw_ask = reservation_dollars + half_spread_dollars

    bid_ticks = (raw_bid / tick_size).to_integral_value(rounding=ROUND_FLOOR)
    ask_ticks = (raw_ask / tick_size).to_integral_value(rounding=ROUND_CEILING)

    bid = bid_ticks * tick_size
    ask = ask_ticks * tick_size

    # Passive post-only clamp: bid strictly below best_ask, ask strictly above best_bid
    if best_ask is not None and bid >= best_ask:
        bid = best_ask - tick_size
    if best_bid is not None and ask <= best_bid:
        ask = best_bid + tick_size

    bid_out: Optional[Decimal] = bid if (min_px <= bid <= max_px) else None
    ask_out: Optional[Decimal] = ask if (min_px <= ask <= max_px) else None

    if bid_out is not None and ask_out is not None and bid_out >= ask_out:
        return None, None
    return bid_out, ask_out


async def _verify_open_orders_cleared(
    gateway: ExchangeGateway,
    market_slug: Optional[str],
    poll_delays: Tuple[float, ...] = (0.15, 0.25, 0.4, 0.5),
) -> list:
    """
    Polls gateway.get_open_orders() briefly after cancel_all_orders() to absorb Polymarket US's
    asynchronous cancel propagation (~100-500ms) while still failing closed if orders remain stuck.
    """
    remaining = await asyncio.to_thread(gateway.get_open_orders, market_slug)
    if not remaining:
        return []
    for delay in poll_delays:
        if delay > 0:
            await asyncio.sleep(delay)
        remaining = await asyncio.to_thread(gateway.get_open_orders, market_slug)
        if not remaining:
            return []
    return list(remaining)


class PolymarketUSKillSwitch:
    """Emergency order cancellation safeguard for Polymarket US."""

    def __init__(
        self,
        gateway: ExchangeGateway,
        market_slug: Optional[str] = None,
        cancel_verify_delays: Tuple[float, ...] = (0.15, 0.25, 0.4, 0.5),
    ) -> None:
        self.gateway = gateway
        self.market_slug = market_slug
        self.cancel_verify_delays = cancel_verify_delays
        self.triggered: bool = False

    async def trigger(self, reason: str = "manual") -> bool:
        """Cancels all open orders and confirms zero remaining open orders on the exchange."""
        self.triggered = True
        logger.warning("PolymarketUSKillSwitch triggered (%s) for %s", reason, self.market_slug or "ALL")
        try:
            await asyncio.to_thread(self.gateway.cancel_all_orders, self.market_slug)
            remaining = await _verify_open_orders_cleared(
                self.gateway, self.market_slug, self.cancel_verify_delays
            )
            if remaining:
                logger.error(
                    "KillSwitch verification failed: %d open order(s) still active on Polymarket US.",
                    len(remaining),
                )
                await send_alert(
                    f"CRITICAL: Polymarket US KillSwitch verification failed ({reason}) for "
                    f"{self.market_slug or 'ALL'}: {len(remaining)} order(s) still open!",
                    bypass_throttle=True,
                )
                return False
            return True
        except Exception as exc:
            logger.error("PolymarketUSKillSwitch failed: %s", exc)
            await send_alert(
                f"CRITICAL: Polymarket US KillSwitch raised error ({reason}) for {self.market_slug or 'ALL'}: {exc}",
                bypass_throttle=True,
            )
            return False


class PolymarketUSMarketMaker:
    """
    Single-market Avellaneda-Stoikov market maker for Polymarket US implementing:
    - Complete fail-closed startup hydration (balance + positions + orphan cleanup)
    - Live L2 book and private fill tracking
    - Inventory-skewed AS quoting + underwater tighten / IOC stop-loss
    - Session stop-loss & clean KillSwitch shutdown
    """

    def __init__(
        self,
        gateway: ExchangeGateway,
        cfg: PolymarketUSBotConfig,
        *,
        public_ws: Optional[PolymarketUSWebSocketClient] = None,
        private_ws: Optional[PolymarketUSWebSocketClient] = None,
        pnl_tracker: Optional[PnLTracker] = None,
        heartbeat_path: Optional[str] = None,
        kalshi_anchor_feed: Optional[Any] = None,
    ) -> None:
        self.gateway = gateway
        self.cfg = cfg
        self.market_slug = cfg.market_slug
        self.pnl_tracker = pnl_tracker or PnLTracker()
        self.kalshi_anchor_feed = kalshi_anchor_feed
        self.kill_switch = PolymarketUSKillSwitch(
            gateway,
            market_slug=cfg.market_slug,
            cancel_verify_delays=cfg.cancel_verify_delays,
        )
        self.heartbeat_path = heartbeat_path

        auth = getattr(gateway, "auth", None)
        self.public_ws = public_ws or PolymarketUSWebSocketClient(
            url=DEFAULT_MARKETS_WS_URL,
            auth=auth,
            is_private=False,
        )
        self.private_ws = private_ws
        if self.private_ws is None and auth is not None:
            self.private_ws = PolymarketUSWebSocketClient(
                url=DEFAULT_PRIVATE_WS_URL,
                auth=auth,
                is_private=True,
            )

        self.hydrated_balance: bool = False
        self.hydrated_positions: bool = False
        self.available_dollars: Decimal = Decimal("0")
        self.total_equity_dollars: Decimal = Decimal("0")
        self.net_position: Decimal = Decimal("0")
        self.orderbook: Optional[NormalizedOrderbook] = None
        self._last_bid_update_mono: Optional[float] = None
        self._last_ask_update_mono: Optional[float] = None
        self._bid_depth_real: bool = False
        self._ask_depth_real: bool = False

        self.active_bid_id: Optional[str] = None
        self.active_bid_price: Optional[Decimal] = None
        self.active_bid_qty: Optional[Decimal] = None
        self.active_ask_id: Optional[str] = None
        self.active_ask_price: Optional[Decimal] = None
        self.active_ask_qty: Optional[Decimal] = None

        self._mid_history: Deque[Tuple[float, float]] = deque(maxlen=120)
        self._velocity_min_dq: Deque[Tuple[float, float]] = deque()
        self._velocity_max_dq: Deque[Tuple[float, float]] = deque()
        self._velocity_quiesce_until_mono: float = 0.0
        self._last_fill_mono: Optional[float] = None
        self._settled_since_mono: Optional[float] = None
        self._last_kalshi_anchor_log_mono: float = -1e9
        self._last_shield_min_ask: Optional[Decimal] = None
        self._last_shield_max_bid: Optional[Decimal] = None
        self.markout_tracker = FillMarkoutTracker(min_samples=cfg.markout_min_samples)
        self._last_published_markout_state: Optional[
            Tuple[Tuple[Tuple[float, Optional[float]], ...], int]
        ] = None
        self._seen_fill_ids: set[str] = set()
        self._terminal_order_ids: Deque[str] = deque(maxlen=500)
        self._terminal_order_id_set: set[str] = set()
        self._order_terminal_outcomes: Dict[str, Tuple[str, Optional[Decimal]]] = {}
        self._running: bool = False
        self._stop_event = asyncio.Event()
        self._ambiguous_order_latch: bool = False
        self._session_stop_triggered: bool = False
        self._session_stop_flattened: bool = False
        self._last_synced_private_epoch: int = 0
        self._last_reconcile_mono: float = 0.0
        self._private_state_version: int = 0
        self._inflight_submissions: set[asyncio.Task] = set()

    @property
    def is_hydrated(self) -> bool:
        return self.hydrated_balance and self.hydrated_positions

    def request_stop(self) -> None:
        self._running = False
        self._stop_event.set()

    # ------------------------------------------------------------------
    # Startup Hydration & Reconciliation (Fail-Closed)
    # ------------------------------------------------------------------

    async def hydrate_state(self) -> bool:
        """
        Hydrates ground-truth balance and positions from Polymarket US, reconciles any
        orphaned resting orders BEFORE finalizing position state (so any partial fill
        occurring during orphan cancellation is captured), and fetches initial L2 book.
        Requires BOTH balance and positions to succeed before quoting can start.
        """
        self.hydrated_balance = False
        self.hydrated_positions = False

        try:
            bal = await asyncio.to_thread(self.gateway.get_balance)
            self.available_dollars = bal.available_dollars
            self.total_equity_dollars = bal.total_equity_dollars
            self.hydrated_balance = True
        except Exception as exc:
            logger.error("Balance hydration failed for %s: %s", self.market_slug, exc)
            return False

        # Cancel any orphaned resting orders BEFORE snapshotting positions so fills during cancel are captured
        if not self.cfg.dry_run:
            try:
                open_orders = await asyncio.to_thread(self.gateway.get_open_orders, self.market_slug)
                if open_orders:
                    logger.warning(
                        "Found %d orphaned Polymarket US orders on %s; cancelling before quoting.",
                        len(open_orders),
                        self.market_slug,
                    )
                    await asyncio.to_thread(self.gateway.cancel_all_orders, self.market_slug)
                    remaining = await _verify_open_orders_cleared(
                        self.gateway, self.market_slug, self.cfg.cancel_verify_delays
                    )
                    if remaining:
                        logger.error(
                            "Orphan cleanup failed for %s: %d orders still open.",
                            self.market_slug,
                            len(remaining),
                        )
                        return False
            except Exception as exc:
                logger.error("Orphan order reconciliation failed for %s: %s", self.market_slug, exc)
                return False

        try:
            positions = await asyncio.to_thread(self.gateway.get_positions)
            matched_pos = Decimal("0")
            matched_avg_px: Optional[Decimal] = None
            for pos in positions:
                if pos.market_id == self.market_slug:
                    matched_pos = pos.net_quantity
                    matched_avg_px = pos.avg_entry_price_dollars
                    break
            self.net_position = matched_pos
            market_state = self.pnl_tracker.get_or_create_market(self.market_slug)
            if market_state.open_lots:
                # Reusing a shared session PnLTracker: reconcile instead of double-seeding lots
                self.pnl_tracker.reconcile_inventory(self.market_slug, float(matched_pos))
            elif matched_pos != Decimal("0"):
                cost_basis_cents = float(matched_avg_px * Decimal("100")) if matched_avg_px is not None else None
                self.pnl_tracker.seed_initial_inventory(
                    self.market_slug,
                    float(matched_pos),
                    cost_basis_cents=cost_basis_cents,
                )
            self.hydrated_positions = True
            self._last_reconcile_mono = time.monotonic()
        except Exception as exc:
            logger.error("Position hydration failed for %s: %s", self.market_slug, exc)
            return False

        try:
            self.orderbook = await asyncio.to_thread(self.gateway.get_orderbook, self.market_slug)
            now_mono = time.monotonic()
            if self.orderbook is not None:
                if self.orderbook.best_bid is not None:
                    self._last_bid_update_mono = now_mono
                    self._bid_depth_real = bool(self.orderbook.bids)
                else:
                    self._bid_depth_real = False
                if self.orderbook.best_ask is not None:
                    self._last_ask_update_mono = now_mono
                    self._ask_depth_real = bool(self.orderbook.asks)
                else:
                    self._ask_depth_real = False
            else:
                self._bid_depth_real = False
                self._ask_depth_real = False
            self._record_mid_from_book(self.orderbook)
        except Exception as exc:
            logger.warning("Initial orderbook fetch failed for %s (will await WS): %s", self.market_slug, exc)

        self._publish_metrics()
        logger.info(
            "Hydrated %s | avail=$%s | equity=$%s | net_pos=%s | book=%s/%s",
            self.market_slug,
            self.available_dollars,
            self.total_equity_dollars,
            self.net_position,
            self.orderbook.best_bid if self.orderbook else None,
            self.orderbook.best_ask if self.orderbook else None,
        )
        return self.is_hydrated

    # ------------------------------------------------------------------
    # WebSocket Message Ingestion
    # ------------------------------------------------------------------

    def handle_public_ws_message(self, msg: Dict[str, Any]) -> None:
        """Updates local L2 orderbook from public Polymarket US WS frames."""
        if not isinstance(msg, dict):
            return
        data = msg.get("marketData") or msg.get("marketDataLite") or msg
        if not isinstance(data, dict):
            return
        slug = str(data.get("marketSlug") or msg.get("marketSlug") or "").strip()
        if slug and slug != self.market_slug:
            return

        bids_raw = data.get("bids")
        asks_raw = data.get("offers") if "offers" in data else data.get("asks")
        if isinstance(bids_raw, list) or isinstance(asks_raw, list):
            now_mono = time.monotonic()
            if isinstance(bids_raw, list):
                bids = self._parse_ws_levels(bids_raw)
                self._last_bid_update_mono = now_mono if bids else None
                self._bid_depth_real = bool(bids)
            else:
                bids = self.orderbook.bids if self.orderbook else []
            if isinstance(asks_raw, list):
                asks = self._parse_ws_levels(asks_raw)
                self._last_ask_update_mono = now_mono if asks else None
                self._ask_depth_real = bool(asks)
            else:
                asks = self.orderbook.asks if self.orderbook else []
            self.orderbook = NormalizedOrderbook(
                venue=self.gateway.venue,
                market_id=self.market_slug,
                bids=bids,
                asks=asks,
                timestamp_ms=int(time.time() * 1000),
            )
            if not self.is_book_stale(now_mono=now_mono):
                self._record_mid_from_book(self.orderbook, now_mono=now_mono)
            return

        # Handle lightweight BBO tick
        best_bid = _first_valid_decimal(data, ("bestBid", "best_bid"))
        best_ask = _first_valid_decimal(data, ("bestAsk", "bestOffer", "best_ask"))
        if best_bid is not None or best_ask is not None:
            now_mono = time.monotonic()
            if best_bid is not None:
                self._bid_depth_real = False
                if Decimal("0") < best_bid < Decimal("1"):
                    bids = [NormalizedBookLevel(best_bid, Decimal("1"))]
                    self._last_bid_update_mono = now_mono
                else:
                    bids = []
                    self._last_bid_update_mono = None
            else:
                bids = self.orderbook.bids if self.orderbook else []

            if best_ask is not None:
                self._ask_depth_real = False
                if Decimal("0") < best_ask < Decimal("1"):
                    asks = [NormalizedBookLevel(best_ask, Decimal("1"))]
                    self._last_ask_update_mono = now_mono
                else:
                    asks = []
                    self._last_ask_update_mono = None
            else:
                asks = self.orderbook.asks if self.orderbook else []

            self.orderbook = NormalizedOrderbook(
                venue=self.gateway.venue,
                market_id=self.market_slug,
                bids=bids,
                asks=asks,
                timestamp_ms=int(time.time() * 1000),
            )
            if not self.is_book_stale(now_mono=now_mono):
                self._record_mid_from_book(self.orderbook, now_mono=now_mono)

    @staticmethod
    def _parse_ws_levels(raw_levels: Any) -> list[NormalizedBookLevel]:
        levels: list[NormalizedBookLevel] = []
        if not isinstance(raw_levels, list):
            return levels
        for lvl in raw_levels:
            if not isinstance(lvl, dict):
                continue
            px = _to_decimal(lvl.get("px") if "px" in lvl else lvl.get("price"))
            qty = _to_decimal(lvl.get("qty") if "qty" in lvl else lvl.get("size", lvl.get("quantity")))
            if px is None or qty is None or px <= Decimal("0") or px >= Decimal("1") or qty <= Decimal("0"):
                continue
            levels.append(NormalizedBookLevel(price_dollars=px, quantity=qty))
        return levels

    def _record_terminal_order_id(
        self,
        oid: str,
        *,
        status: Optional[str] = None,
        filled_qty: Optional[Decimal] = None,
    ) -> None:
        """Retains recent terminal order IDs and outcomes so pre-ack WS events and async IOCs reconcile safely."""
        if not oid:
            return
        if status is not None:
            self._order_terminal_outcomes[oid] = (status, filled_qty)
        if oid in self._terminal_order_id_set:
            return
        if self._terminal_order_ids.maxlen and len(self._terminal_order_ids) >= self._terminal_order_ids.maxlen:
            evicted = self._terminal_order_ids.popleft()
            self._terminal_order_id_set.discard(evicted)
            self._order_terminal_outcomes.pop(evicted, None)
        self._terminal_order_ids.append(oid)
        self._terminal_order_id_set.add(oid)

    def handle_private_ws_message(self, msg: Dict[str, Any]) -> None:
        """
        Processes private ORDER / POSITION / ACCOUNT_BALANCE updates from Polymarket US WS.
        Supports both official documented Polymarket US nested envelopes
        (`orderSubscriptionUpdate.execution`, `accountBalancesSnapshot`, `accountBalancesUpdate`,
        `positionSubscriptionUpdate`) and flat fallback payloads.
        """
        if not isinstance(msg, dict):
            return

        # 1. Execution / order updates
        order_sub_update = msg.get("orderSubscriptionUpdate")
        exec_obj: Optional[Dict[str, Any]] = None
        order_obj: Optional[Dict[str, Any]] = None
        is_explicit_fill = False

        if isinstance(order_sub_update, dict):
            if isinstance(order_sub_update.get("execution"), dict):
                exec_obj = order_sub_update["execution"]
                is_explicit_fill = True
                if isinstance(exec_obj.get("order"), dict):
                    order_obj = exec_obj["order"]
            if order_obj is None and isinstance(order_sub_update.get("order"), dict):
                order_obj = order_sub_update["order"]
        elif isinstance(msg.get("execution"), dict):
            exec_obj = msg["execution"]
            is_explicit_fill = True
            if isinstance(exec_obj.get("order"), dict):
                order_obj = exec_obj["order"]
        elif isinstance(msg.get("fill"), dict):
            exec_obj = msg["fill"]
            is_explicit_fill = True
            if isinstance(exec_obj.get("order"), dict):
                order_obj = exec_obj["order"]
        elif msg.get("type") == "ORDER" and isinstance(msg.get("order"), dict):
            order_obj = msg["order"]

        fill_src = exec_obj or order_obj
        if isinstance(fill_src, dict):
            slug = str(
                (order_obj.get("marketSlug") if isinstance(order_obj, dict) else None)
                or fill_src.get("marketSlug")
                or msg.get("marketSlug")
                or ""
            ).strip()
            if slug and slug != self.market_slug:
                pass
            else:
                # On generic ORDER frames without an execution envelope, never fall back to order total "quantity".
                qty_keys = (
                    ("lastShares", "lastFilledQuantity", "fillQuantity", "quantity")
                    if is_explicit_fill
                    else ("lastShares", "lastFilledQuantity", "fillQuantity")
                )
                px_keys = ("lastPx", "lastFilledPrice", "fillPrice", "price")
                fill_qty = _first_valid_decimal(fill_src, qty_keys)
                fill_px = _first_valid_decimal(fill_src, px_keys)
                intent_raw = (
                    (order_obj.get("intent") if isinstance(order_obj, dict) else None)
                    or fill_src.get("intent")
                )
                fill_id = str(
                    (exec_obj.get("id") if isinstance(exec_obj, dict) else None)
                    or fill_src.get("executionId")
                    or fill_src.get("fillId")
                    or ""
                ).strip()

                if (
                    fill_qty is not None
                    and fill_qty > Decimal("0")
                    and fill_px is not None
                    and Decimal("0") < fill_px < Decimal("1")
                    and intent_raw
                ):
                    try:
                        action, side = parse_intent(str(intent_raw))
                    except ValueError:
                        action = side = ""
                    if action and side:
                        if not (fill_id and fill_id in self._seen_fill_ids):
                            if fill_id:
                                self._seen_fill_ids.add(fill_id)
                            # Polymarket US wire fill price is YES-perspective; convert to YES action & cents
                            yes_action = action if side == "yes" else ("sell" if action == "buy" else "buy")
                            fee_dollars = _first_valid_decimal(fill_src, ("fee", "feeDollars")) or Decimal("0")
                            fill_price_cents = float(fill_px * Decimal("100"))
                            self.pnl_tracker.record_fill(
                                ticker=self.market_slug,
                                action=yes_action,
                                side="yes",
                                count=float(fill_qty),
                                price_cents=fill_price_cents,
                                fee_cents=float(fee_dollars * Decimal("100")),
                            )
                            self.markout_tracker.record_fill(
                                ticker=self.market_slug,
                                action=yes_action,
                                side="yes",
                                fill_price_cents=fill_price_cents,
                                count=float(fill_qty),
                                fill_identity=fill_id or None,
                            )
                            delta = fill_qty if yes_action == "buy" else -fill_qty
                            self.net_position += delta
                            self._last_fill_mono = time.monotonic()
                            self._settled_since_mono = None
                            self._private_state_version += 1
                            logger.info(
                                "Fill on %s: %s %s YES @ $%s (fee=$%s) | net_pos=%s",
                                self.market_slug,
                                yes_action.upper(),
                                fill_qty,
                                fill_px,
                                fee_dollars,
                                self.net_position,
                            )
                            self._publish_metrics()

                # Clear resting order tracking if order reached terminal state
                term_src = order_obj if isinstance(order_obj, dict) else fill_src
                oid = str(term_src.get("id") or term_src.get("orderId") or "").strip()
                state = str(term_src.get("state") or term_src.get("status") or "").strip().lower()
                if oid and state in (
                    "filled",
                    "canceled",
                    "cancelled",
                    "expired",
                    "rejected",
                    "order_state_filled",
                    "order_state_canceled",
                    "order_state_cancelled",
                    "order_state_expired",
                    "order_state_rejected",
                ):
                    cum_qty = _to_decimal(
                        term_src.get("cumQuantity")
                        if "cumQuantity" in term_src
                        else term_src.get("filledQuantity", term_src.get("fill_count"))
                    )
                    if state in ("filled", "order_state_filled"):
                        norm_term = "filled"
                        if cum_qty is None:
                            cum_qty = _to_decimal(term_src.get("quantity"))
                    elif cum_qty is not None and cum_qty > Decimal("0"):
                        norm_term = "partial"
                    else:
                        norm_term = "rejected"
                    self._record_terminal_order_id(oid, status=norm_term, filled_qty=cum_qty)
                    if oid == self.active_bid_id:
                        self.active_bid_id = self.active_bid_price = self.active_bid_qty = None
                    if oid == self.active_ask_id:
                        self.active_ask_id = self.active_ask_price = self.active_ask_qty = None

        # 2. Position updates (documented `positionSubscriptionUpdate` / snapshot envelopes)
        pos_envelope = (
            msg.get("positionSubscriptionUpdate")
            or msg.get("positionsSnapshot")
            or msg.get("positionSnapshot")
            or msg.get("position")
        )
        if isinstance(pos_envelope, dict):
            self._apply_ws_position_envelope(pos_envelope)

        # 3. Account balance updates (documented snapshot & update envelopes + flat fallback)
        bal_candidates: list[Dict[str, Any]] = []
        bal_snap = msg.get("accountBalancesSnapshot") or msg.get("accountBalanceSnapshot")
        if isinstance(bal_snap, dict):
            raw_bals = bal_snap.get("balances")
            if isinstance(raw_bals, list):
                bal_candidates.extend(b for b in raw_bals if isinstance(b, dict))
            elif isinstance(raw_bals, dict):
                bal_candidates.append(raw_bals)
            else:
                bal_candidates.append(bal_snap)

        bal_upd = msg.get("accountBalancesUpdate") or msg.get("accountBalanceUpdate")
        if isinstance(bal_upd, dict):
            change = bal_upd.get("balanceChange")
            if isinstance(change, dict) and isinstance(change.get("afterBalance"), dict):
                bal_candidates.append(change["afterBalance"])
            elif isinstance(bal_upd.get("afterBalance"), dict):
                bal_candidates.append(bal_upd["afterBalance"])
            else:
                bal_candidates.append(bal_upd)

        flat_bal = msg.get("accountBalance") or msg.get("balance")
        if isinstance(flat_bal, dict):
            bal_candidates.append(flat_bal)

        for bal_obj in bal_candidates:
            avail = _first_valid_decimal(bal_obj, ("buyingPower", "availableBalance"))
            total = _first_valid_decimal(bal_obj, ("currentBalance", "totalEquity"))
            if avail is not None or total is not None:
                if avail is not None:
                    self.available_dollars = avail
                if total is not None:
                    self.total_equity_dollars = total
                self._publish_metrics()
                break

    def _apply_ws_position_envelope(self, envelope: Dict[str, Any]) -> None:
        """Applies position snapshot/update frames for self.market_slug if present."""
        raw_positions = envelope.get("positions")
        pos_entry: Optional[Dict[str, Any]] = None
        if isinstance(raw_positions, dict):
            candidate = raw_positions.get(self.market_slug)
            if isinstance(candidate, dict):
                pos_entry = candidate
        elif isinstance(raw_positions, list):
            for item in raw_positions:
                if isinstance(item, dict) and str(item.get("marketSlug") or item.get("market_slug") or "").strip() == self.market_slug:
                    pos_entry = item
                    break
        else:
            nested = envelope.get("afterPosition") or envelope.get("position") or envelope
            if isinstance(nested, dict):
                slug = str(
                    nested.get("marketSlug")
                    or nested.get("market_slug")
                    or envelope.get("marketSlug")
                    or ""
                ).strip()
                if not slug or slug == self.market_slug:
                    pos_entry = nested

        if not isinstance(pos_entry, dict):
            return
        net_qty = _first_valid_decimal(pos_entry, ("netPosition", "net_position", "quantity"))
        if net_qty is None:
            return
        self._private_state_version += 1
        if net_qty != Decimal("0") or net_qty != self.net_position:
            self._settled_since_mono = None
        if net_qty != self.net_position:
            self.net_position = net_qty
            self.pnl_tracker.reconcile_inventory(self.market_slug, float(net_qty))
            self._publish_metrics()

    # ------------------------------------------------------------------
    # Avellaneda-Stoikov Math & Risk Guardrails
    # ------------------------------------------------------------------

    def _is_settled_extreme_mid(self, mid_cents: float) -> bool:
        return (
            (self.cfg.settled_price_low_cents > 0.0 and mid_cents <= self.cfg.settled_price_low_cents)
            or (self.cfg.settled_price_high_cents < 100.0 and mid_cents >= self.cfg.settled_price_high_cents)
        )

    def _record_mid_from_book(
        self,
        book: Optional[NormalizedOrderbook],
        now_mono: Optional[float] = None,
        now_wall: Optional[float] = None,
    ) -> Optional[float]:
        if book is None or book.best_bid is None or book.best_ask is None:
            return None
        if self.is_book_stale(now_mono=now_mono):
            return None
        mid_cents = float((book.best_bid + book.best_ask) * Decimal("50"))
        if not self._is_settled_extreme_mid(mid_cents):
            self._settled_since_mono = None
        ref_wall = time.time() if now_wall is None else float(now_wall)
        ref_mono = time.monotonic() if now_mono is None else float(now_mono)
        self._mid_history.append((ref_wall, mid_cents))
        self.pnl_tracker.update_mid_price(self.market_slug, mid_cents)

        # Evaluate 5s / 15s / 30s fill markouts against live arithmetic midpoint (non-crossed books only)
        if book.best_bid < book.best_ask:
            self._evaluate_markouts(mid_cents, now_wall=ref_wall)
            self._update_velocity_breaker(mid_cents, ref_mono)
        return mid_cents

    def _evaluate_markouts(self, mid_cents: float, now_wall: Optional[float] = None) -> None:
        """Evaluates due 5s/15s/30s markout horizons against a fresh non-crossed midpoint."""
        ref_wall = time.time() if now_wall is None else float(now_wall)
        settled = self.markout_tracker.on_mid_price(self.market_slug, mid_cents, now=ref_wall)
        for sample in settled:
            logger.info(
                "[MARKOUT] %s %.0fs: %+.2fc (fill=%.2fc -> mid=%.2fc, qty=%.2f)",
                self.market_slug,
                sample.horizon_seconds,
                sample.markout_cents,
                sample.fill_price_cents,
                sample.eval_mid_cents,
                sample.count,
            )
        # Always check metric publication so expired samples clear gauges and reset padding to 0
        self._publish_markout_metrics(now_wall=ref_wall)

    def _update_velocity_breaker(self, mid_cents: float, now_mono: float) -> None:
        """
        Trips the velocity circuit breaker when midpoint range exceeds threshold in the rolling
        window. Uses time-pruned monotonic min/max deques so earlier in-window extrema are never
        evicted by high-frequency unchanged updates while keeping memory bounded.
        """
        threshold = float(self.cfg.price_velocity_threshold_cents)
        window = float(self.cfg.price_velocity_window_seconds)
        quiesce = float(self.cfg.price_velocity_quiesce_seconds)
        if threshold <= 0.0 or window <= 0.0 or quiesce <= 0.0:
            return
        if now_mono < self._velocity_quiesce_until_mono:
            return

        cutoff = now_mono - window
        while self._velocity_min_dq and self._velocity_min_dq[0][0] < cutoff:
            self._velocity_min_dq.popleft()
        while self._velocity_max_dq and self._velocity_max_dq[0][0] < cutoff:
            self._velocity_max_dq.popleft()

        while self._velocity_min_dq and self._velocity_min_dq[-1][1] >= mid_cents:
            self._velocity_min_dq.pop()
        self._velocity_min_dq.append((now_mono, mid_cents))

        while self._velocity_max_dq and self._velocity_max_dq[-1][1] <= mid_cents:
            self._velocity_max_dq.pop()
        self._velocity_max_dq.append((now_mono, mid_cents))

        span = self._velocity_max_dq[0][1] - self._velocity_min_dq[0][1]
        if span >= threshold:
            logger.warning(
                "[VELOCITY BREAKER] %s moved %.2fc (>= %.2fc) in %.1fs; pausing accumulating quotes for %.1fs.",
                self.market_slug,
                span,
                threshold,
                window,
                quiesce,
            )
            try:
                SAFEGUARD_EVENTS_TOTAL.labels(safeguard="price_velocity", ticker=self.market_slug).inc()
            except Exception:
                pass
            self._velocity_quiesce_until_mono = now_mono + quiesce
            self._velocity_min_dq.clear()
            self._velocity_max_dq.clear()

    def _compute_fair_price_cents(self, book: NormalizedOrderbook, raw_mid_cents: float) -> float:
        """
        Computes L1 volume-imbalance microprice plus top-K L2 orderbook depth imbalance skew.
        Falls back cleanly to raw arithmetic midpoint when disabled, when either side only has
        synthetic BBO placeholder depth, or when levels lack positive depth.
        """
        fair = raw_mid_cents
        if not (self._bid_depth_real and self._ask_depth_real):
            return max(1.0, min(99.0, fair))

        if self.cfg.microprice_enabled and book.bids and book.asks:
            top_bid = max(book.bids, key=lambda lvl: lvl.price_dollars)
            top_ask = min(book.asks, key=lambda lvl: lvl.price_dollars)
            micro = compute_orderbook_microprice(
                (float(top_bid.price_dollars * Decimal("100")), float(top_bid.quantity)),
                (float(top_ask.price_dollars * Decimal("100")), float(top_ask.quantity)),
                max_shift_cents=self.cfg.microprice_max_shift_cents,
            )
            if micro is not None:
                fair = micro

        levels_k = int(self.cfg.l2_imbalance_levels)
        max_l2_shift = float(self.cfg.l2_imbalance_max_shift_cents)
        if levels_k > 0 and max_l2_shift > 0.0 and book.bids and book.asks:
            top_bids = sorted(book.bids, key=lambda lvl: lvl.price_dollars, reverse=True)[:levels_k]
            top_asks = sorted(book.asks, key=lambda lvl: lvl.price_dollars)[:levels_k]
            bid_depth = sum(float(lvl.quantity) for lvl in top_bids)
            ask_depth = sum(float(lvl.quantity) for lvl in top_asks)
            total_depth = bid_depth + ask_depth
            if total_depth > 0.0:
                imbalance = (bid_depth - ask_depth) / total_depth  # [-1.0, +1.0]
                fair += imbalance * max_l2_shift

        return max(1.0, min(99.0, fair))

    def _publish_markout_metrics(self, now_wall: Optional[float] = None) -> None:
        horizon_vals: Tuple[Tuple[float, Optional[float]], ...] = tuple(
            (h, self.markout_tracker.get_rolling_markout(horizon_seconds=h, now=now_wall))
            for h in self.markout_tracker.horizons
        )
        pad = (
            self.markout_tracker.get_adaptive_spread_padding_cents(
                horizon_seconds=15.0,
                adverse_threshold_cents=self.cfg.markout_adverse_threshold_cents,
                max_padding_cents=self.cfg.markout_max_padding_cents,
                now=now_wall,
            )
            if self.cfg.markout_adaptive_spread_enabled
            else 0
        )
        state = (horizon_vals, int(pad))
        if state == self._last_published_markout_state:
            return
        self._last_published_markout_state = state
        try:
            for h, val in horizon_vals:
                label_h = f"{int(h)}s"
                if val is not None:
                    KALSHI_FILL_MARKOUT_CENTS.labels(ticker=self.market_slug, horizon=label_h).set(val)
                else:
                    try:
                        KALSHI_FILL_MARKOUT_CENTS.remove(self.market_slug, label_h)
                    except KeyError:
                        pass
            KALSHI_MARKOUT_SPREAD_PADDING_CENTS.labels(ticker=self.market_slug).set(pad)
        except Exception:
            pass

    def _estimate_volatility_cents(self) -> float:
        if len(self._mid_history) < 3:
            return 1.0
        diffs = [
            self._mid_history[i][1] - self._mid_history[i - 1][1]
            for i in range(1, len(self._mid_history))
        ]
        mean = sum(diffs) / len(diffs)
        var = sum((d - mean) ** 2 for d in diffs) / max(1, len(diffs) - 1)
        return max(0.25, min(10.0, math.sqrt(var)))

    def _get_open_position_avg_entry_cents(self) -> Optional[float]:
        """Returns the weighted average entry price in cents for open costed lots, or None."""
        if self.net_position == Decimal("0"):
            return None
        market = self.pnl_tracker.get_or_create_market(self.market_slug)
        costed_lots = [
            l for l in market.open_lots
            if not l.is_uncosted and l.price_cents is not None and l.count > 0
        ]
        if not costed_lots:
            return None
        total_cnt = sum(l.count for l in costed_lots)
        if total_cnt <= 0:
            return None
        return sum(l.price_cents * l.count for l in costed_lots) / total_cnt

    def _check_underwater_state(self, mid_cents: float) -> str:
        """
        Evaluates per-position underwater thresholds (0 disables the corresponding guard):
        - Returns 'stop_loss' when position_stop_loss_cents > 0 and adverse excursion >= position_stop_loss_cents
        - Returns 'tighten' when position_tighten_cents > 0 and adverse excursion >= position_tighten_cents
        - Returns 'normal' otherwise
        """
        avg_entry = self._get_open_position_avg_entry_cents()
        if avg_entry is None:
            return "normal"
        adverse = (avg_entry - mid_cents) if self.net_position > 0 else (mid_cents - avg_entry)
        if self.cfg.position_stop_loss_cents > 0.0 and adverse >= self.cfg.position_stop_loss_cents:
            return "stop_loss"
        if self.cfg.position_tighten_cents > 0.0 and adverse >= self.cfg.position_tighten_cents:
            return "tighten"
        return "normal"

    def _get_pooled_session_pnl_cents(self, now_mono: Optional[float] = None) -> float:
        """
        Returns aggregate session PnL across all markets tracked by self.pnl_tracker.
        When this market's orderbook is stale, excludes stale mark-to-market unrealized PnL
        for self.market_slug (using realized_pnl_cents instead) so stale midpoints cannot
        trigger a false session stop while realized-loss protection remains active.
        """
        if not self.pnl_tracker.markets:
            return 0.0
        book_stale = self.is_book_stale(now_mono=now_mono)
        total = 0.0
        for slug in list(self.pnl_tracker.markets.keys()):
            summary = self.pnl_tracker.get_market_summary(slug)
            if slug == self.market_slug and book_stale:
                total += float(summary.get("realized_pnl_cents", 0.0))
            else:
                total += float(summary.get("total_pnl_cents", 0.0))
        return total

    def is_book_stale(self, now_mono: Optional[float] = None) -> bool:
        """
        Returns True if EITHER side of the orderbook has never been populated or has
        exceeded max_book_age_seconds (preventing a one-sided update from reviving a stale opposite side).
        """
        if self._last_bid_update_mono is None or self._last_ask_update_mono is None:
            return True
        ref_mono = time.monotonic() if now_mono is None else now_mono
        max_age = float(self.cfg.max_book_age_seconds)
        return (
            (ref_mono - self._last_bid_update_mono) > max_age
            or (ref_mono - self._last_ask_update_mono) > max_age
        )

    def compute_target_quotes(
        self,
        now: Optional[datetime.datetime] = None,
        now_mono: Optional[float] = None,
    ) -> Tuple[Optional[Decimal], Optional[Decimal], Decimal, Decimal, str]:
        """
        Computes (bid_price, ask_price, bid_qty, ask_qty, mode).
        mode is one of: 'normal', 'post_fill_pause', 'velocity_pause', 'tighten', 'stop_loss',
        'danger_band', 'expiring', 'no_book', 'stale_book', 'not_hydrated', 'session_stop'.
        """
        if not self.is_hydrated:
            return None, None, Decimal("0"), Decimal("0"), "not_hydrated"

        self._last_shield_min_ask = None
        self._last_shield_max_bid = None

        if self._get_pooled_session_pnl_cents(now_mono=now_mono) <= -float(self.cfg.max_session_loss_cents):
            self._session_stop_triggered = True
            return None, None, Decimal("0"), Decimal("0"), "session_stop"

        ref_now = now or datetime.datetime.now(datetime.timezone.utc)
        if self.cfg.end_time is not None:
            mins_left = (self.cfg.end_time - ref_now).total_seconds() / 60.0
            if mins_left <= float(self.cfg.expiration_buffer_minutes):
                return None, None, Decimal("0"), Decimal("0"), "expiring"

        if self.orderbook is None or self.orderbook.best_bid is None or self.orderbook.best_ask is None:
            return None, None, Decimal("0"), Decimal("0"), "no_book"

        best_bid = self.orderbook.best_bid
        best_ask = self.orderbook.best_ask
        mid_dollars = (best_bid + best_ask) / Decimal("2")
        mid_cents = float(mid_dollars * Decimal("100"))
        ref_mono = time.monotonic() if now_mono is None else float(now_mono)

        # Auto-rotate out of settled/finished zombie games (Polymarket US endDate often extends
        # hours/days past actual game completion while the book sits quietly at <=3c or >=97c).
        # Evaluated before staleness so a completely quiet 0.15c finished book still rotates out.
        if (
            self.cfg.settled_hold_seconds > 0.0
            and self.net_position == Decimal("0")
            and self._is_settled_extreme_mid(mid_cents)
        ):
            if self._settled_since_mono is None:
                self._settled_since_mono = ref_mono
            elif (ref_mono - self._settled_since_mono) >= float(self.cfg.settled_hold_seconds):
                return None, None, Decimal("0"), Decimal("0"), "settled"
        else:
            self._settled_since_mono = None

        if self.is_book_stale(now_mono=now_mono):
            return None, None, Decimal("0"), Decimal("0"), "stale_book"

        underwater = self._check_underwater_state(mid_cents)
        if underwater == "stop_loss":
            # Reduce-only IOC cross on the exit side
            abs_pos = abs(self.net_position)
            if self.net_position > 0:
                return None, best_bid, Decimal("0"), abs_pos, "stop_loss"
            return best_ask, None, abs_pos, Decimal("0"), "stop_loss"

        if mid_cents < self.cfg.danger_price_low_cents or mid_cents > self.cfg.danger_price_high_cents:
            # Inside danger band: allow only passive inventory-reducing side if holding position
            abs_pos = abs(self.net_position)
            if self.net_position > 0:
                return None, best_ask, Decimal("0"), abs_pos, "danger_band"
            if self.net_position < 0:
                return best_bid, None, abs_pos, Decimal("0"), "danger_band"
            return None, None, Decimal("0"), Decimal("0"), "danger_band"

        if underwater == "tighten":
            abs_pos = abs(self.net_position)
            if self.net_position > 0:
                return None, best_ask, Decimal("0"), abs_pos, "tighten"
            return best_bid, None, abs_pos, Decimal("0"), "tighten"

        # Adverse-selection pause flags (underwater stop_loss & tighten above intentionally bypass these).
        # When flat, withdraw both sides. When holding inventory, suppress ONLY the accumulating side
        # and keep the passive inventory-reducing exit side active (strictly capped to abs(net_position)).
        pause_mode: Optional[str] = None
        if (
            self.cfg.post_fill_pause_seconds > 0.0
            and self._last_fill_mono is not None
            and (ref_mono - self._last_fill_mono) < float(self.cfg.post_fill_pause_seconds)
        ):
            pause_mode = "post_fill_pause"
        elif ref_mono < self._velocity_quiesce_until_mono:
            pause_mode = "velocity_pause"

        if pause_mode is not None and self.net_position == Decimal("0"):
            return None, None, Decimal("0"), Decimal("0"), pause_mode

        # Avellaneda-Stoikov reservation price anchored on local L1/L2 microprice blended with
        # live Kalshi WS fair-value leader (Issue #119 Step 4A) + adaptive markout spread padding
        local_fair_cents = self._compute_fair_price_cents(self.orderbook, mid_cents)
        fair_cents = local_fair_cents
        fv_est = None
        if self.cfg.kalshi_anchor_enabled and self.kalshi_anchor_feed is not None:
            anchor_quote = self.kalshi_anchor_feed.get_quote(self.market_slug)
            fv_est = compute_blended_fair_value(
                kalshi_mid_cents=local_fair_cents,
                polymarket_book=anchor_quote,
                base_weight=self.cfg.kalshi_anchor_weight,
                max_age_seconds=self.cfg.kalshi_anchor_max_age_seconds,
                max_spread_cents=self.cfg.kalshi_anchor_max_spread_cents,
                max_divergence_cents=self.cfg.kalshi_anchor_max_divergence_cents,
                use_microprice=True,
                now=ref_mono,
            )
            if (
                not self.cfg.kalshi_anchor_shadow_mode
                and fv_est.reason == "blended"
                and fv_est.effective_weight > 0.0
            ):
                fair_cents = max(1.0, min(99.0, fv_est.fair_value_cents))
            if (
                fv_est.anchor_price_cents is not None
                and (
                    (ref_mono - self._last_kalshi_anchor_log_mono) >= 10.0
                    or abs(fv_est.anchor_price_cents - mid_cents) >= 1.0
                )
            ):
                self._last_kalshi_anchor_log_mono = ref_mono
                logger.info(
                    "[KALSHI ANCHOR] %s | PMFair=%.2fc | KalshiAnchor=%.2fc | Blended=%.2fc | Weight=%.3f | Shadow=%s | Reason=%s",
                    self.market_slug,
                    local_fair_cents,
                    fv_est.anchor_price_cents,
                    fv_est.fair_value_cents,
                    fv_est.effective_weight,
                    self.cfg.kalshi_anchor_shadow_mode,
                    fv_est.reason,
                )

        sigma = self._estimate_volatility_cents()
        q = float(self.net_position)
        reservation_cents = fair_cents - (q * self.cfg.gamma * (sigma ** 2))
        markout_pad = (
            self.markout_tracker.get_adaptive_spread_padding_cents(
                horizon_seconds=15.0,
                adverse_threshold_cents=self.cfg.markout_adverse_threshold_cents,
                max_padding_cents=self.cfg.markout_max_padding_cents,
            )
            if self.cfg.markout_adaptive_spread_enabled
            else 0
        )
        spread_cents = max(self.cfg.min_spread_cents, self.cfg.gamma * (sigma ** 2) + 2.0) + float(markout_pad)

        res_dollars = Decimal(str(round(reservation_cents / 100.0, 4)))
        half_spread_dollars = Decimal(str(round((spread_cents / 2.0) / 100.0, 4)))
        bid_px, ask_px = quantize_bid_ask(
            res_dollars,
            half_spread_dollars,
            self.cfg.tick_size,
            best_bid=best_bid,
            best_ask=best_ask,
        )

        # Fast passive inventory exit (PR #127 / #128): when holding non-zero inventory, pull ONLY
        # the reducing/closing side toward fair ± inventory_exit_offset_cents, bounded by
        # `avg_entry ± inventory_exit_max_loss_cents` so sudden 1-3s adverse spikes do not trigger
        # panic exits at the worst tick (underwater tighten / stop-loss handle genuine breakouts).
        # Runs BEFORE the Kalshi stale-side shield so favorable Kalshi jumps still ratchet exits.
        if self.cfg.fast_inventory_exit_enabled and self.net_position != Decimal("0"):
            tick = self.cfg.tick_size
            min_px = tick
            max_px = Decimal("1") - tick
            exit_offset_c = (
                max(0.0, float(self.cfg.inventory_exit_offset_cents))
                if math.isfinite(self.cfg.inventory_exit_offset_cents)
                else 0.0
            )
            max_loss_c = (
                max(0.0, float(self.cfg.inventory_exit_max_loss_cents))
                if math.isfinite(self.cfg.inventory_exit_max_loss_cents)
                else None
            )
            avg_entry_c = self._get_open_position_avg_entry_cents()
            fair_dec = Decimal(str(fair_cents))
            offset_dec = Decimal(str(exit_offset_c))
            if self.net_position > Decimal("0"):
                raw_exit = (fair_dec + offset_dec) / Decimal("100")
                fast_ask = (raw_exit / tick).to_integral_value(rounding=ROUND_CEILING) * tick
                floor_ask: Optional[Decimal] = None
                if avg_entry_c is not None and max_loss_c is not None:
                    raw_floor = (Decimal(str(avg_entry_c)) - Decimal(str(max_loss_c))) / Decimal("100")
                    floor_ask = (raw_floor / tick).to_integral_value(rounding=ROUND_CEILING) * tick
                merged_ask = fast_ask if ask_px is None else min(ask_px, fast_ask)
                if floor_ask is not None:
                    merged_ask = max(merged_ask, floor_ask)
                merged_ask = max(merged_ask, best_bid + tick)
                if min_px <= merged_ask <= max_px:
                    ask_px = merged_ask
                    if bid_px is not None and bid_px >= ask_px:
                        clamped_bid = ask_px - tick
                        bid_px = clamped_bid if clamped_bid >= min_px else None
            else:
                raw_exit = (fair_dec - offset_dec) / Decimal("100")
                fast_bid = (raw_exit / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
                ceil_bid: Optional[Decimal] = None
                if avg_entry_c is not None and max_loss_c is not None:
                    raw_ceil = (Decimal(str(avg_entry_c)) + Decimal(str(max_loss_c))) / Decimal("100")
                    ceil_bid = (raw_ceil / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
                merged_bid = fast_bid if bid_px is None else max(bid_px, fast_bid)
                if ceil_bid is not None:
                    merged_bid = min(merged_bid, ceil_bid)
                merged_bid = min(merged_bid, best_ask - tick)
                if min_px <= merged_bid <= max_px:
                    bid_px = merged_bid
                    if ask_px is not None and ask_px <= bid_px:
                        clamped_ask = bid_px + tick
                        ask_px = clamped_ask if clamped_ask <= max_px else None

        # Asymmetric Kalshi stale-side shield: widens or pulls our exposed side the instant
        # Kalshi diverges materially from Polymarket US before HFTs sweep our resting quote.
        if self.cfg.kalshi_shield_enabled and fv_est is not None:
            shield = apply_decimal_stale_side_shield(
                bid_px,
                ask_px,
                mid_cents,
                fv_est,
                tick_size=self.cfg.tick_size,
                net_position=self.net_position,
                widen_threshold_cents=self.cfg.kalshi_shield_widen_cents,
                pull_threshold_cents=self.cfg.kalshi_shield_pull_cents,
                buffer_cents=self.cfg.kalshi_shield_buffer_cents,
                shadow_mode=self.cfg.kalshi_anchor_shadow_mode,
            )
            self._last_shield_min_ask = shield.min_safe_ask
            self._last_shield_max_bid = shield.max_safe_bid
            if shield.action != "none":
                logger.info(
                    "[KALSHI SHIELD] %s | action=%s | div=%+.2fc | bid=%s->%s | ask=%s->%s",
                    self.market_slug,
                    shield.action,
                    shield.divergence_cents,
                    bid_px,
                    shield.bid,
                    ask_px,
                    shield.ask,
                )
                try:
                    SAFEGUARD_EVENTS_TOTAL.labels(
                        safeguard="kalshi_stale_side_shield",
                        ticker=self.market_slug,
                    ).inc()
                except Exception:
                    pass
                bid_px, ask_px = shield.bid, shield.ask

        # Size bounded by order_size, order_dollars, max_position_contracts, and max_quote_position_ratio
        max_single_quote = self.cfg.order_size
        if self.cfg.max_position_contracts > 0 and self.cfg.max_quote_position_ratio > 0:
            ratio_cap = max(
                Decimal("1"),
                Decimal(str(math.floor(float(self.cfg.max_position_contracts) * self.cfg.max_quote_position_ratio))),
            )
            max_single_quote = min(max_single_quote, ratio_cap)

        if pause_mode is not None:
            abs_pos = abs(self.net_position)
            exit_qty = min(max_single_quote, abs_pos)
            if self.net_position > 0:
                if ask_px is None or exit_qty <= Decimal("0"):
                    return None, None, Decimal("0"), Decimal("0"), pause_mode
                return None, ask_px, Decimal("0"), exit_qty, pause_mode
            if bid_px is None or exit_qty <= Decimal("0"):
                return None, None, Decimal("0"), Decimal("0"), pause_mode
            return bid_px, None, exit_qty, Decimal("0"), pause_mode

        bid_qty = Decimal("0")
        if bid_px is not None:
            headroom_long = self.cfg.max_position_contracts - self.net_position
            dollar_cap = (self.cfg.order_dollars / bid_px).to_integral_value(rounding=ROUND_FLOOR)
            bid_qty = max(Decimal("0"), min(max_single_quote, headroom_long, dollar_cap))

        ask_qty = Decimal("0")
        if ask_px is not None:
            headroom_short = self.cfg.max_position_contracts + self.net_position
            dollar_cap = (self.cfg.order_dollars / (Decimal("1") - ask_px)).to_integral_value(rounding=ROUND_FLOOR)
            ask_qty = max(Decimal("0"), min(max_single_quote, headroom_short, dollar_cap))

        if bid_qty <= Decimal("0"):
            bid_px = None
        if ask_qty <= Decimal("0"):
            ask_px = None
        return bid_px, ask_px, bid_qty, ask_qty, "normal"

    # ------------------------------------------------------------------
    # Execution Cycle, In-Flight Tracking & Reconciliation
    # ------------------------------------------------------------------

    async def _submit_order_tracked(self, request: NormalizedOrderRequest):
        """
        Executes gateway.place_order in a worker thread while tracking the task so
        shutdown/stop() can drain all in-flight submissions before sweeping cancellations.
        """
        task = asyncio.create_task(asyncio.to_thread(self.gateway.place_order, request))
        self._inflight_submissions.add(task)
        try:
            return await asyncio.shield(task)
        finally:
            if task.done():
                self._inflight_submissions.discard(task)
            else:
                task.add_done_callback(lambda t: self._inflight_submissions.discard(t))

    async def drain_inflight_submissions(self, timeout_seconds: Optional[float] = None) -> bool:
        """
        Waits for all in-flight order submission threads to finish.
        When `timeout_seconds` is None, waits until every in-flight submission completes.
        """
        pending = [t for t in list(self._inflight_submissions) if not t.done()]
        if not pending:
            return True
        if timeout_seconds is None:
            await asyncio.gather(*pending, return_exceptions=True)
            for t in pending:
                self._inflight_submissions.discard(t)
            return True
        done, still_pending = await asyncio.wait(pending, timeout=timeout_seconds)
        for t in done:
            self._inflight_submissions.discard(t)
        return len(still_pending) == 0

    async def _drain_and_sweep(self, reason: str) -> bool:
        """
        Drains all in-flight submissions and runs the final KillSwitch sweep AFTER every
        submission has completed. If the initial drain timeout elapses while a submission
        is still running, performs an immediate interim sweep for already-resting orders,
        waits for all remaining stragglers to complete, and then executes the final sweep.
        """
        drained_in_time = await self.drain_inflight_submissions(timeout_seconds=self.cfg.drain_timeout_seconds)
        if not drained_in_time:
            logger.warning(
                "In-flight submission drain exceeded %.2fs on %s (%s); performing interim sweep and waiting for stragglers.",
                self.cfg.drain_timeout_seconds,
                self.market_slug,
                reason,
            )
            if not self.cfg.dry_run:
                await self.kill_switch.trigger(reason=f"{reason}_interim")
            await self.drain_inflight_submissions(timeout_seconds=None)

        if self.cfg.dry_run:
            return True
        cleared = await self.kill_switch.trigger(reason=reason)
        if cleared:
            self.active_bid_id = self.active_bid_price = self.active_bid_qty = None
            self.active_ask_id = self.active_ask_price = self.active_ask_qty = None
        return cleared

    def _get_private_ws_epoch(self) -> int:
        if self.private_ws is None:
            return 0
        return int(getattr(self.private_ws, "connect_epoch", 1 if self.private_ws.is_connected else 0))

    def _is_private_ws_ready(self, expected_epoch: Optional[int] = None) -> bool:
        """Verifies private WS is connected, replayed, and synchronized to the current epoch."""
        if self.private_ws is None or self.cfg.dry_run:
            return True
        cur_epoch = self._get_private_ws_epoch()
        if not self.private_ws.is_connected or cur_epoch <= 0:
            return False
        if expected_epoch is not None:
            return cur_epoch == expected_epoch
        return cur_epoch == self._last_synced_private_epoch

    async def _reconcile_portfolio_state(self, max_attempts: int = 3) -> bool:
        """
        Periodically (or after a private WS reconnect) reconciles REST positions, balance,
        and open orders against local state. Coordinates with `_private_state_version` so
        a REST snapshot taken before a concurrent private WS fill/position update can never
        overwrite fresher local inventory; retries up to `max_attempts` on race detection.
        """
        try:
            for attempt in range(max(1, int(max_attempts))):
                version_before = self._private_state_version
                positions = await asyncio.to_thread(self.gateway.get_positions)
                if self._private_state_version != version_before:
                    logger.info(
                        "Private WS fill/position raced REST snapshot on %s (attempt %d/%d); retrying reconciliation.",
                        self.market_slug,
                        attempt + 1,
                        max_attempts,
                    )
                    continue

                matched_pos = Decimal("0")
                for pos in positions:
                    if pos.market_id == self.market_slug:
                        matched_pos = pos.net_quantity
                        break

                bal = await asyncio.to_thread(self.gateway.get_balance)

                if not self.cfg.dry_run:
                    open_orders = await asyncio.to_thread(self.gateway.get_open_orders, self.market_slug)
                    tracked_ids = {oid for oid in (self.active_bid_id, self.active_ask_id) if oid}
                    exchange_ids = {o.order_id for o in open_orders}
                    if exchange_ids != tracked_ids:
                        if exchange_ids - tracked_ids:
                            logger.warning(
                                "Reconciliation found untracked Polymarket US orders on %s: %s; sweeping.",
                                self.market_slug,
                                sorted(exchange_ids - tracked_ids),
                            )
                            await asyncio.to_thread(self.gateway.cancel_all_orders, self.market_slug)
                            remaining = await _verify_open_orders_cleared(
                                self.gateway, self.market_slug, self.cfg.cancel_verify_delays
                            )
                            if remaining:
                                self._ambiguous_order_latch = True
                                return False
                            self.active_bid_id = self.active_bid_price = self.active_bid_qty = None
                            self.active_ask_id = self.active_ask_price = self.active_ask_qty = None
                            # Sweeping untracked orders may have raced a partial fill; re-snapshot cleanly
                            continue
                        else:
                            if self.active_bid_id and self.active_bid_id not in exchange_ids:
                                self.active_bid_id = self.active_bid_price = self.active_bid_qty = None
                            if self.active_ask_id and self.active_ask_id not in exchange_ids:
                                self.active_ask_id = self.active_ask_price = self.active_ask_qty = None

                # Final version check before mutating local position/PnL state
                if self._private_state_version != version_before:
                    logger.info(
                        "Private WS state advanced during reconciliation on %s (attempt %d/%d); retrying.",
                        self.market_slug,
                        attempt + 1,
                        max_attempts,
                    )
                    continue

                if matched_pos != self.net_position:
                    logger.warning(
                        "REST reconciliation drift on %s: local=%s vs exchange=%s; syncing.",
                        self.market_slug,
                        self.net_position,
                        matched_pos,
                    )
                    self.net_position = matched_pos
                    self.pnl_tracker.reconcile_inventory(self.market_slug, float(matched_pos))

                self.available_dollars = bal.available_dollars
                self.total_equity_dollars = bal.total_equity_dollars
                self._last_reconcile_mono = time.monotonic()
                self._publish_metrics()
                return True

            logger.warning(
                "Portfolio reconciliation on %s raced concurrent private WS updates for %d attempts; failing closed.",
                self.market_slug,
                max_attempts,
            )
            return False
        except Exception as exc:
            logger.error("Portfolio reconciliation failed for %s: %s", self.market_slug, exc)
            return False

    async def execute_quote_cycle(self) -> str:
        """Runs a single quote evaluation + reconciliation/order update cycle."""
        if self._ambiguous_order_latch:
            if not await self._reconcile_ambiguous_orders():
                return "ambiguous_hold"

        # Private-feed gap & reconnect gating (live mode when private_ws is configured)
        if self.private_ws is not None and not self.cfg.dry_run:
            cur_epoch = self._get_private_ws_epoch()
            if not self.private_ws.is_connected or cur_epoch <= 0:
                was_synced = self._last_synced_private_epoch > 0
                self._last_synced_private_epoch = 0
                await self._sync_side("buy", None, Decimal("0"))
                await self._sync_side("sell", None, Decimal("0"))
                if was_synced:
                    await send_alert(
                        f"WARNING: Polymarket US private WS disconnected on {self.market_slug}; "
                        f"quoting paused and resting orders cancelled until reconnect + reconciliation."
                    )
                return "private_ws_gap"
            if cur_epoch != self._last_synced_private_epoch:
                reconciled = await self._reconcile_portfolio_state()
                # Recheck connection & epoch AFTER awaited reconciliation to prevent mid-reconcile drops/reconnects
                if not reconciled or not self._is_private_ws_ready(expected_epoch=cur_epoch):
                    self._last_synced_private_epoch = 0
                    await self._sync_side("buy", None, Decimal("0"))
                    await self._sync_side("sell", None, Decimal("0"))
                    return "private_ws_gap"
                self._last_synced_private_epoch = cur_epoch

        # Periodic REST inventory & balance reconciliation
        if (
            self.is_hydrated
            and self.cfg.reconcile_interval_seconds > 0
            and (time.monotonic() - self._last_reconcile_mono) >= self.cfg.reconcile_interval_seconds
        ):
            if not await self._reconcile_portfolio_state():
                if not self.cfg.dry_run:
                    await self._sync_side("buy", None, Decimal("0"))
                    await self._sync_side("sell", None, Decimal("0"))
                return "reconcile_failed"
            if self.private_ws is not None and not self.cfg.dry_run and not self._is_private_ws_ready():
                self._last_synced_private_epoch = 0
                await self._sync_side("buy", None, Decimal("0"))
                await self._sync_side("sell", None, Decimal("0"))
                return "private_ws_gap"

        # Evaluate due 5s/15s/30s fill markouts even when the orderbook has been quiet between WS ticks
        if (
            self.orderbook is not None
            and self.orderbook.best_bid is not None
            and self.orderbook.best_ask is not None
            and self.orderbook.best_bid < self.orderbook.best_ask
            and not self.is_book_stale()
        ):
            live_mid_cents = float((self.orderbook.best_bid + self.orderbook.best_ask) * Decimal("50"))
            self._evaluate_markouts(live_mid_cents)

        bid_px, ask_px, bid_qty, ask_qty, mode = self.compute_target_quotes()

        if mode in ("session_stop", "expiring", "settled"):
            cleared = True
            if not self.cfg.dry_run:
                cleared = await self._drain_and_sweep(reason=mode)
            if mode == "settled":
                # Recheck inventory after any awaited cancellation sweep; if a fill arrived in
                # flight, abort settled exit so this slot continues managing the open position.
                if self.net_position != Decimal("0"):
                    self._settled_since_mono = None
                    if not cleared:
                        self._ambiguous_order_latch = True
                    logger.warning(
                        "Aborting settled rotation for %s: inventory became non-zero (%s) during sweep (cleared=%s).",
                        self.market_slug,
                        self.net_position,
                        cleared,
                    )
                    return "settled_aborted_inventory"
                if not cleared:
                    self._ambiguous_order_latch = True
                    raise RuntimeError(
                        f"Fail-closed: could not confirm order cancellation on {mode} for {self.market_slug}."
                    )
                logger.info(
                    "Polymarket US slot %s appears settled/finished (flat at extreme mid for >=%.0fs); rotating slot.",
                    self.market_slug,
                    self.cfg.settled_hold_seconds,
                )
                return mode
            if mode == "session_stop":
                flatten_note = ""
                if cleared and not self.cfg.dry_run:
                    flatten_res = await self._flatten_until_flat_ioc(reason="session_stop", max_attempts=3)
                    if flatten_res != "already_flat":
                        flatten_note = f" | flatten: {flatten_res}"
                pooled = self._get_pooled_session_pnl_cents()
                cancel_note = "all open orders cancelled." if cleared else "OPEN ORDER CANCELLATION UNCONFIRMED!"
                await send_alert(
                    f"CRITICAL: Polymarket US SESSION STOP-LOSS triggered on {self.market_slug} "
                    f"(pooled PnL={pooled:+.1f}c <= -{self.cfg.max_session_loss_cents:.0f}c). "
                    f"Halting quoting — {cancel_note}{flatten_note}",
                    bypass_throttle=True,
                )
            if not cleared:
                self._ambiguous_order_latch = True
                raise RuntimeError(
                    f"Fail-closed: could not confirm order cancellation on {mode} for {self.market_slug}."
                )
            return mode

        if mode == "stop_loss":
            if self.cfg.dry_run:
                logger.warning(
                    "[DRY-RUN] Underwater stop-loss on %s: bid=%s (%s) ask=%s (%s)",
                    self.market_slug, bid_px, bid_qty, ask_px, ask_qty,
                )
                return mode
            cleared = await self._drain_and_sweep(reason="underwater_stop_loss")
            if not cleared:
                logger.error(
                    "Stop-loss cancellation verification failed for %s; refusing to submit IOC exit.",
                    self.market_slug,
                )
                self._ambiguous_order_latch = True
                return "ambiguous_hold"
            code, outcome_note = await self._flatten_open_position_ioc(reason="underwater_stop_loss")
            if code not in ("flat", "skipped_stale_book", "skipped_no_touch", "ambiguous_hold"):
                await send_alert(
                    f"WARNING: Polymarket US underwater stop-loss on {self.market_slug}: "
                    f"{outcome_note} (net_pos={self.net_position})."
                )
            return mode

        if self.cfg.dry_run:
            logger.info(
                "[DRY-RUN] %s (%s) | inv=%s | bid=%s (%s) | ask=%s (%s)",
                self.market_slug, mode, self.net_position, bid_px, bid_qty, ask_px, ask_qty,
            )
            self._write_heartbeat()
            self._publish_metrics()
            return mode

        reducing_only = mode in ("post_fill_pause", "velocity_pause", "tighten", "danger_band")
        shield_min_ask = self._last_shield_min_ask
        shield_max_bid = self._last_shield_max_bid
        # Always cancel any suppressed side first so fills during cancellation are reflected
        # before the reducing-only exit side re-checks live inventory and submits.
        if bid_px is not None and ask_px is None:
            await self._sync_side("sell", ask_px, ask_qty, reducing_only=reducing_only, shield_min_ask=shield_min_ask)
            await self._sync_side("buy", bid_px, bid_qty, reducing_only=reducing_only, shield_max_bid=shield_max_bid)
        else:
            await self._sync_side("buy", bid_px, bid_qty, reducing_only=reducing_only, shield_max_bid=shield_max_bid)
            await self._sync_side("sell", ask_px, ask_qty, reducing_only=reducing_only, shield_min_ask=shield_min_ask)
        self._write_heartbeat()
        self._publish_metrics()
        return mode

    async def _refresh_venue_position_for_flatten(self, max_attempts: int = 3) -> bool:
        """Refreshes ground-truth venue inventory via REST before sizing or confirming an IOC flatten."""
        try:
            for _ in range(max(1, int(max_attempts))):
                version_before = self._private_state_version
                positions = await asyncio.to_thread(self.gateway.get_positions)
                if not isinstance(positions, (list, tuple)):
                    return False
                if self._private_state_version != version_before:
                    continue
                matched_pos = Decimal("0")
                for pos in positions:
                    if getattr(pos, "market_id", None) == self.market_slug:
                        matched_pos = Decimal(str(pos.net_quantity))
                        break
                if matched_pos != self.net_position:
                    logger.info(
                        "Post-sweep REST position refresh on %s: local=%s -> venue=%s",
                        self.market_slug,
                        self.net_position,
                        matched_pos,
                    )
                    self.net_position = matched_pos
                    self.pnl_tracker.reconcile_inventory(self.market_slug, float(matched_pos))
                    self._private_state_version += 1
                return True
            logger.warning(
                "REST position refresh before flatten on %s raced private WS updates after %d attempts.",
                self.market_slug,
                max_attempts,
            )
            return False
        except Exception as exc:
            logger.warning("REST position refresh failed before flatten on %s: %s", self.market_slug, exc)
            return False

    async def _refresh_venue_orderbook_for_flatten(self) -> bool:
        """Refreshes the live orderbook via REST so stopped WS feeds do not leave a stale touch."""
        try:
            book = await asyncio.to_thread(self.gateway.get_orderbook, self.market_slug)
            if (
                not isinstance(book, NormalizedOrderbook)
                or book.best_bid is None
                or book.best_ask is None
                or book.best_bid >= book.best_ask
            ):
                return False
            self.orderbook = book
            now_mono = time.monotonic()
            self._last_bid_update_mono = now_mono
            self._last_ask_update_mono = now_mono
            self._bid_depth_real = bool(book.bids)
            self._ask_depth_real = bool(book.asks)
            return True
        except Exception as exc:
            logger.warning("REST orderbook refresh failed before flatten on %s: %s", self.market_slug, exc)
            return False

    async def _query_terminal_order_outcome(
        self,
        order_id: str,
    ) -> Optional[Tuple[str, Decimal]]:
        """
        Returns `(terminal_status, filled_qty)` where `terminal_status in ("filled", "partial", "rejected")`
        only when the order is conclusively confirmed terminal by either the private WS stream or
        `gateway.get_order(order_id)`. Returns None if non-terminal, unsupported, or inconclusive.
        """
        ws_outcome = self._order_terminal_outcomes.get(order_id)
        if ws_outcome is not None and ws_outcome[0] in ("filled", "partial", "rejected") and ws_outcome[1] is not None:
            return ws_outcome[0], ws_outcome[1]

        get_order_fn = getattr(self.gateway, "get_order", None)
        if not callable(get_order_fn):
            return None
        try:
            ord_res = await asyncio.to_thread(get_order_fn, order_id)
        except Exception as exc:
            logger.warning("REST get_order(%s) failed on %s: %s", order_id, self.market_slug, exc)
            return None
        if not isinstance(ord_res, NormalizedOrderResult):
            return None
        if ord_res.status in ("filled", "partial", "rejected") and ord_res.remaining_quantity <= Decimal("0"):
            filled = ord_res.filled_quantity if ord_res.filled_quantity is not None else Decimal("0")
            self._record_terminal_order_id(order_id, status=ord_res.status, filled_qty=filled)
            return ord_res.status, filled
        return None

    async def _reconcile_async_ioc_outcome(
        self,
        order_id: str,
        prev_abs_pos: Decimal,
        prev_sign: int,
        note: str,
        max_polls: int = 3,
    ) -> Tuple[str, str]:
        """
        Resolves Polymarket US's asynchronous IOC HTTP 200/201 ack (`{"id": ..., "executions": []}`)
        safely without risking duplicate IOC submissions on lagged REST position reads:
        - Never treats an unchanged REST position as proof of `rejected`/`partial` unless `order_id`
          is conclusively confirmed terminal (via private WS or `GET /v1/order/{id}`) AND REST
          `get_positions()` reflects that exact fill quantity within bounded polling.
        - Fails closed (`_ambiguous_order_latch = True`, returns `"unknown"`) on REST errors,
          unexpectedly resting orders, sign flips, unconfirmed order status, or stale positions.
        """
        delay = (
            max(0.0, float(self.cfg.ioc_reconcile_delay_seconds))
            if math.isfinite(self.cfg.ioc_reconcile_delay_seconds)
            else 0.0
        )
        polls = max(1, int(max_polls))
        last_reason = "order_status_unconfirmed"

        for _ in range(polls):
            if delay > 0.0:
                await asyncio.sleep(delay)

            try:
                open_orders = await asyncio.to_thread(self.gateway.get_open_orders, self.market_slug)
            except Exception as exc:
                logger.warning("Async IOC open-order check failed on %s: %s", self.market_slug, exc)
                self._ambiguous_order_latch = True
                return "unknown", f"{note} [open_order_check_failed]"

            if not isinstance(open_orders, (list, tuple)):
                self._ambiguous_order_latch = True
                return "unknown", f"{note} [open_order_check_invalid]"

            still_open = any(getattr(o, "order_id", None) == order_id for o in open_orders)
            if still_open:
                last_reason = "still_open"
                continue

            term_outcome = await self._query_terminal_order_outcome(order_id)

            if not await self._refresh_venue_position_for_flatten():
                self._ambiguous_order_latch = True
                return "unknown", f"{note} [pos_reconcile_failed]"

            if self.net_position == Decimal("0"):
                return "filled", f"{note} -> reconciled_flat"

            cur_sign = 1 if self.net_position > Decimal("0") else -1
            if cur_sign != prev_sign:
                logger.error(
                    "Async IOC reconciliation on %s saw unexpected position sign flip (prev_sign=%d -> pos=%s); latching ambiguous.",
                    self.market_slug,
                    prev_sign,
                    self.net_position,
                )
                self._ambiguous_order_latch = True
                return "unknown", f"{note} [unexpected_reversal]"

            if term_outcome is None:
                last_reason = "order_status_unconfirmed"
                continue

            term_status, term_filled = term_outcome
            expected_rem_abs = max(Decimal("0"), prev_abs_pos - term_filled)
            if term_filled > Decimal("0") and abs(self.net_position) > expected_rem_abs:
                # Order filled (or partially filled), but REST get_positions() has not yet caught up.
                last_reason = "stale_position_after_fill"
                continue

            if term_filled > Decimal("0") or abs(self.net_position) < prev_abs_pos:
                return "partial", f"{note} -> reconciled_partial(rem={self.net_position})"
            if term_status == "rejected" and term_filled == Decimal("0"):
                return "rejected", f"{note} -> reconciled_unfilled"
            last_reason = "order_status_unconfirmed"

        logger.error(
            "Async IOC %s reconciliation on %s inconclusive (%s) after %d polls; latching ambiguous.",
            order_id,
            self.market_slug,
            last_reason,
            polls,
        )
        self._ambiguous_order_latch = True
        return "unknown", f"{note} [{last_reason}]"

    async def _flatten_open_position_ioc(
        self,
        reason: str,
        *,
        refresh_book: bool = False,
        slippage_cents: Optional[float] = None,
    ) -> Tuple[str, str]:
        """
        Submits a single reduce-only IOC order crossing the opposing touch (with an optional
        slippage buffer so fast moves do not leave the IOC unfilled) to flatten any open
        inventory on `self.market_slug`. Callers MUST confirm resting orders are swept first.
        Returns `(status_code, human_note)`.
        """
        if self._ambiguous_order_latch:
            logger.warning("Refusing %s IOC on %s: ambiguous order latch is active.", reason, self.market_slug)
            return "ambiguous_hold", "blocked_ambiguous_order"
        if self.net_position == Decimal("0"):
            logger.info("Position already flat after %s sweep on %s; skipping IOC exit.", reason, self.market_slug)
            return "flat", "already_flat"
        if refresh_book:
            if not await self._refresh_venue_orderbook_for_flatten():
                logger.warning(
                    "Skipping %s IOC on %s: REST orderbook refresh failed before flatten.",
                    reason,
                    self.market_slug,
                )
                return "skipped_stale_book", "skipped_stale_book"
        if self.orderbook is None or self.is_book_stale():
            logger.warning("Skipping %s IOC on %s: orderbook missing or stale after sweep.", reason, self.market_slug)
            return "skipped_stale_book", "skipped_stale_book"
        exit_action = "sell" if self.net_position > 0 else "buy"
        touch_px = self.orderbook.best_bid if self.net_position > 0 else self.orderbook.best_ask
        exit_qty = abs(self.net_position)
        if touch_px is None or exit_qty <= Decimal("0"):
            return "skipped_no_touch", "skipped_no_touch"

        raw_slip = self.cfg.ioc_flatten_slippage_cents if slippage_cents is None else slippage_cents
        slip_c = min(15.0, max(0.0, float(raw_slip))) if math.isfinite(raw_slip) else 0.0
        slip_dollars = Decimal(str(slip_c)) / Decimal("100")
        tick = self.cfg.tick_size
        min_px = tick
        max_px = Decimal("1") - tick
        if self.net_position > 0:
            raw_exit = touch_px - slip_dollars
            exit_px = (raw_exit / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
        else:
            raw_exit = touch_px + slip_dollars
            exit_px = (raw_exit / tick).to_integral_value(rounding=ROUND_CEILING) * tick
        exit_px = max(min_px, min(max_px, exit_px))

        prev_abs_pos = abs(self.net_position)
        prev_sign = 1 if self.net_position > Decimal("0") else -1
        try:
            res = await self._submit_order_tracked(
                NormalizedOrderRequest(
                    market_id=self.market_slug,
                    action=exit_action,
                    side="yes",
                    price_dollars=exit_px,
                    quantity=exit_qty,
                    order_type="limit",
                    time_in_force="ioc",
                    post_only=False,
                    reduce_only=True,
                )
            )
            note = f"submitted reduce-only IOC {exit_action.upper()} {exit_qty} YES @ ${exit_px} (status={res.status})"
            if res.status == "unknown":
                if res.order_id:
                    return await self._reconcile_async_ioc_outcome(
                        res.order_id, prev_abs_pos, prev_sign, note
                    )
                self._ambiguous_order_latch = True
                return "unknown", note
            filled_qty = res.filled_quantity or Decimal("0")
            rem_qty = res.remaining_quantity if res.remaining_quantity is not None else max(Decimal("0"), exit_qty - filled_qty)
            if res.status == "filled" and rem_qty <= Decimal("0") and filled_qty >= exit_qty:
                return "filled", note
            if filled_qty > Decimal("0"):
                return "partial", note
            return "rejected", note
        except Exception as exc:
            logger.error("%s IOC submission raised for %s: %s", reason, self.market_slug, exc)
            self._ambiguous_order_latch = True
            return "unknown", f"submitted reduce-only IOC {exit_action.upper()} {exit_qty} YES @ ${exit_px} (error={exc})"

    async def _flatten_until_flat_ioc(
        self,
        reason: str = "session_stop",
        max_attempts: int = 3,
        *,
        mark_session_stop_flattened: bool = True,
    ) -> str:
        """
        Bounded post-sweep IOC flatten loop: reconciles venue inventory via REST before each
        attempt, refreshes the REST orderbook, escalates IOC slippage on retries (`1x -> 2x -> 3x`),
        and only sets `_session_stop_flattened = True` (when `mark_session_stop_flattened=True`)
        once REST confirms `net_position == 0`.
        """
        attempts = max(1, int(max_attempts))
        base_slip = (
            max(0.0, float(self.cfg.ioc_flatten_slippage_cents))
            if math.isfinite(self.cfg.ioc_flatten_slippage_cents)
            else 0.0
        )
        last_note = "already_flat"
        for attempt in range(attempts):
            if not await self._refresh_venue_position_for_flatten():
                return "position_reconcile_failed"
            if self.net_position == Decimal("0"):
                if mark_session_stop_flattened:
                    self._session_stop_flattened = True
                return "already_flat" if attempt == 0 else last_note

            attempt_slip = min(15.0, base_slip * (attempt + 1))
            code, last_note = await self._flatten_open_position_ioc(
                reason=reason,
                refresh_book=True,
                slippage_cents=attempt_slip,
            )
            if code in ("unknown", "ambiguous_hold", "skipped_stale_book", "skipped_no_touch"):
                return last_note
            if code == "filled":
                if not await self._refresh_venue_position_for_flatten():
                    return "position_reconcile_failed"
                if self.net_position == Decimal("0"):
                    if mark_session_stop_flattened:
                        self._session_stop_flattened = True
                    return last_note

        # Final post-attempt venue position check to confirm whether the last IOC flattened cleanly
        if await self._refresh_venue_position_for_flatten() and self.net_position == Decimal("0"):
            if mark_session_stop_flattened:
                self._session_stop_flattened = True
            return last_note
        return f"incomplete_after_{attempts}_attempts (remaining_pos={self.net_position}; last={last_note})"

    async def flatten_position_on_halt(
        self,
        reason: str = "session_stop",
        max_attempts: int = 3,
    ) -> str:
        """
        Safely sweeps resting orders, reconciles post-sweep venue inventory and orderbook via
        REST, and performs bounded reduce-only IOC recovery attempts until venue inventory is
        confirmed flat (without blindly retrying ambiguous/unknown submissions).
        """
        if self.cfg.dry_run:
            return "dry_run"
        if self._session_stop_flattened:
            return "already_flattened"
        if self._ambiguous_order_latch:
            return "blocked_ambiguous_order"

        cleared = await self._drain_and_sweep(reason=f"{reason}_flatten")
        if not cleared:
            logger.error(
                "Halt flatten cancel verification failed for %s (%s); refusing to submit IOC exit.",
                self.market_slug,
                reason,
            )
            self._ambiguous_order_latch = True
            return "cancel_unconfirmed"

        return await self._flatten_until_flat_ioc(reason=reason, max_attempts=max_attempts)

    def _clamp_reducing_qty(self, action: str, target_qty: Decimal) -> Decimal:
        """Clamps a reducing-only order quantity against current live inventory."""
        if target_qty <= Decimal("0"):
            return Decimal("0")
        if action == "sell":
            if self.net_position <= Decimal("0"):
                return Decimal("0")
            return min(target_qty, self.net_position)
        if self.net_position >= Decimal("0"):
            return Decimal("0")
        return min(target_qty, abs(self.net_position))

    async def _sync_side(
        self,
        action: str,
        target_px: Optional[Decimal],
        target_qty: Decimal,
        reducing_only: bool = False,
        shield_min_ask: Optional[Decimal] = None,
        shield_max_bid: Optional[Decimal] = None,
    ) -> None:
        is_bid = action == "buy"
        cur_id = self.active_bid_id if is_bid else self.active_ask_id
        cur_px = self.active_bid_price if is_bid else self.active_ask_price
        cur_qty = self.active_bid_qty if is_bid else self.active_ask_qty

        if reducing_only and target_px is not None:
            target_qty = self._clamp_reducing_qty(action, target_qty)
            if target_qty <= Decimal("0"):
                target_px = None

        if target_px is None or target_qty <= Decimal("0"):
            if cur_id is not None:
                try:
                    cancelled = await asyncio.to_thread(self.gateway.cancel_order, cur_id, self.market_slug)
                except Exception as exc:
                    logger.error("Cancel failed for %s (%s): %s; engaging ambiguous-order latch.", cur_id, self.market_slug, exc)
                    self._ambiguous_order_latch = True
                    return
                if not cancelled:
                    logger.warning("Cancel unconfirmed for %s (%s); engaging ambiguous-order latch.", cur_id, self.market_slug)
                    self._ambiguous_order_latch = True
                    return
                if is_bid:
                    self.active_bid_id = self.active_bid_price = self.active_bid_qty = None
                else:
                    self.active_ask_id = self.active_ask_price = self.active_ask_qty = None
            return

        violates_shield = (
            cur_px is not None
            and (
                (is_bid and shield_max_bid is not None and cur_px > shield_max_bid)
                or (not is_bid and shield_min_ask is not None and cur_px < shield_min_ask)
            )
        )
        is_reducing_side = (
            (is_bid and self.net_position < Decimal("0"))
            or (not is_bid and self.net_position > Decimal("0"))
        )
        effective_tolerance = (
            min(self.cfg.replace_tolerance_dollars, self.cfg.exit_replace_tolerance_dollars)
            if (is_reducing_side and self.cfg.fast_inventory_exit_enabled)
            else self.cfg.replace_tolerance_dollars
        )
        if (
            cur_id is not None
            and cur_px is not None
            and cur_qty == target_qty
            and not violates_shield
            and (cur_px == target_px or abs(cur_px - target_px) < effective_tolerance)
        ):
            return

        if cur_id is not None:
            try:
                cancelled = await asyncio.to_thread(self.gateway.cancel_order, cur_id, self.market_slug)
            except Exception as exc:
                logger.error("Replace-cancel failed for %s (%s): %s; engaging ambiguous-order latch.", cur_id, self.market_slug, exc)
                self._ambiguous_order_latch = True
                return
            if not cancelled:
                logger.warning("Replace-cancel unconfirmed for %s (%s); engaging ambiguous-order latch.", cur_id, self.market_slug)
                self._ambiguous_order_latch = True
                return
            if is_bid:
                self.active_bid_id = self.active_bid_price = self.active_bid_qty = None
            else:
                self.active_ask_id = self.active_ask_price = self.active_ask_qty = None

        # Re-verify reducing-only inventory AFTER any awaited cancellation so fills that landed
        # mid-cancel never cause a pause/tighten exit to overshoot or open an opposite position.
        if reducing_only:
            target_qty = self._clamp_reducing_qty(action, target_qty)
            if target_qty <= Decimal("0"):
                logger.info(
                    "Suppressing reducing-only %s submission on %s after cancel: live net_position=%s.",
                    action,
                    self.market_slug,
                    self.net_position,
                )
                return

        # Final connection/epoch verification immediately prior to order submission
        if not self._is_private_ws_ready():
            logger.warning(
                "Aborting %s submission on %s: private WS disconnected or epoch changed before submit.",
                action,
                self.market_slug,
            )
            self._last_synced_private_epoch = 0
            return

        try:
            res = await self._submit_order_tracked(
                NormalizedOrderRequest(
                    market_id=self.market_slug,
                    action=action,
                    side="yes",
                    price_dollars=target_px,
                    quantity=target_qty,
                    order_type="limit",
                    time_in_force="gtc",
                    post_only=True,
                )
            )
        except Exception as exc:
            logger.error("Place order raised on %s (%s): %s; engaging ambiguous-order latch.", self.market_slug, action, exc)
            self._ambiguous_order_latch = True
            return

        if res.status == "unknown":
            self._ambiguous_order_latch = True
            return
        if res.status in ("resting", "partial") and res.order_id:
            if res.order_id in self._terminal_order_id_set:
                logger.info(
                    "Skipping active tracking for %s on %s: terminal private WS update already received.",
                    res.order_id,
                    self.market_slug,
                )
                return
            logger.info(
                "Placed %s %s YES @ $%s on %s (id=%s, status=%s, rem=%s)",
                action.upper(),
                target_qty,
                target_px,
                self.market_slug,
                res.order_id,
                res.status,
                res.remaining_quantity,
            )
            if is_bid:
                self.active_bid_id = res.order_id
                self.active_bid_price = target_px
                self.active_bid_qty = res.remaining_quantity
            else:
                self.active_ask_id = res.order_id
                self.active_ask_price = target_px
                self.active_ask_qty = res.remaining_quantity

    async def _reconcile_ambiguous_orders(self, max_attempts: int = 3) -> bool:
        try:
            open_orders = await asyncio.to_thread(self.gateway.get_open_orders, self.market_slug)
            if open_orders:
                await asyncio.to_thread(self.gateway.cancel_all_orders, self.market_slug)
                remaining = await _verify_open_orders_cleared(
                    self.gateway, self.market_slug, self.cfg.cancel_verify_delays
                )
                if remaining:
                    logger.error(
                        "Ambiguous order reconciliation incomplete for %s: %d orders still open.",
                        self.market_slug,
                        len(remaining),
                    )
                    return False
            for attempt in range(max(1, int(max_attempts))):
                version_before = self._private_state_version
                positions = await asyncio.to_thread(self.gateway.get_positions)
                if self._private_state_version != version_before:
                    logger.info(
                        "Private WS fill/position raced ambiguous-order position snapshot on %s (attempt %d/%d); retrying.",
                        self.market_slug,
                        attempt + 1,
                        max_attempts,
                    )
                    continue
                matched_pos = Decimal("0")
                for pos in positions:
                    if pos.market_id == self.market_slug:
                        matched_pos = pos.net_quantity
                        break
                self.net_position = matched_pos
                self.pnl_tracker.reconcile_inventory(self.market_slug, float(matched_pos))
                self.active_bid_id = self.active_bid_price = self.active_bid_qty = None
                self.active_ask_id = self.active_ask_price = self.active_ask_qty = None
                self._ambiguous_order_latch = False
                self._publish_metrics()
                return True
            return False
        except Exception as exc:
            logger.error("Ambiguous order reconciliation failed for %s: %s", self.market_slug, exc)
            return False

    def _publish_metrics(self) -> None:
        try:
            BOT_INVENTORY_NET_POSITION.labels(ticker=self.market_slug).set(float(self.net_position))
            KALSHI_REALIZED_PNL_CENTS.labels(ticker=self.market_slug).set(
                self.pnl_tracker.get_realized_pnl(self.market_slug)
            )
            KALSHI_UNREALIZED_PNL_CENTS.labels(ticker=self.market_slug).set(
                self.pnl_tracker.get_unrealized_pnl(self.market_slug)
            )
            KALSHI_PORTFOLIO_VALUE_CENTS.set(float(self.total_equity_dollars * Decimal("100")))
            if self.orderbook and self.orderbook.best_bid is not None and self.orderbook.best_ask is not None:
                mid_c = float((self.orderbook.best_bid + self.orderbook.best_ask) * Decimal("50"))
                KALSHI_MID_PRICE_CENTS.labels(ticker=self.market_slug).set(mid_c)
        except Exception:
            pass

    def _write_heartbeat(self) -> None:
        if not self.heartbeat_path:
            return
        try:
            with open(self.heartbeat_path, "w", encoding="utf-8") as fh:
                fh.write(str(time.time()))
        except OSError:
            pass

    async def start(self) -> None:
        """Runs startup hydration, WS feeds, and the periodic quoting loop until stopped."""
        if not await self.hydrate_state():
            await send_alert(
                f"CRITICAL: Polymarket US startup hydration failed for {self.market_slug}; failing closed."
            )
            raise RuntimeError(f"Fail-closed: Polymarket US hydration failed for {self.market_slug}.")

        self._running = True
        self._stop_event.clear()

        self.public_ws.add_message_handler(self.handle_public_ws_message)
        self.public_ws.register_subscription("SUBSCRIPTION_TYPE_MARKET_DATA", [self.market_slug])
        ws_tasks = [asyncio.create_task(self.public_ws.run())]

        if self.private_ws is not None:
            self.private_ws.add_message_handler(self.handle_private_ws_message)
            self.private_ws.register_subscription("SUBSCRIPTION_TYPE_ORDER")
            self.private_ws.register_subscription("SUBSCRIPTION_TYPE_POSITION")
            self.private_ws.register_subscription("SUBSCRIPTION_TYPE_ACCOUNT_BALANCE")
            ws_tasks.append(asyncio.create_task(self.private_ws.run()))

        body_exc: Optional[BaseException] = None
        try:
            while self._running and not self._stop_event.is_set():
                mode = await self.execute_quote_cycle()
                if mode in ("session_stop", "expiring", "settled"):
                    break
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=self.cfg.quote_interval_seconds)
                except asyncio.TimeoutError:
                    pass
        except BaseException as exc:
            body_exc = exc
            raise
        finally:
            stopped_clean = await self.stop()
            for task in ws_tasks:
                task.cancel()
            await asyncio.gather(*ws_tasks, return_exceptions=True)
            if not stopped_clean and body_exc is None:
                raise RuntimeError(
                    f"Shutdown failed: active Polymarket US orders could not be confirmed cancelled for {self.market_slug}."
                )

    async def stop(self) -> bool:
        """Drains all in-flight submissions, stops WS feeds, and confirms all open orders are cancelled."""
        self._running = False
        self._stop_event.set()
        await self.public_ws.stop()
        if self.private_ws is not None:
            await self.private_ws.stop()
        return await self._drain_and_sweep(reason="shutdown")
