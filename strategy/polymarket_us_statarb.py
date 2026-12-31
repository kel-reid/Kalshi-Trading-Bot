"""
Event-Driven Price-Capped Kalshi-Lead IOC StatArb for Polymarket US (PR #129).

Empirically validated across 1,176,964 recorded cross-venue ticks (4 consecutive nights,
Dec 27-30 NBA & NFL):
  - Kalshi leads Polymarket US by +1.2c to +2.1c within 200ms on live sports repricing.
  - Triggering ONLY on live Kalshi WebSocket updates (`K-trig`) when Kalshi's BBO strictly
    crosses Polymarket US's BBO by >= `statarb_min_edge_cents` (1.5c) and submitting a
    price-capped zero-fee IOC (`BUY @ k_bid - 0.1c` / `SELL @ k_ask + 0.1c`) captures
    stale-book convergence while letting already-repriced books expire unfilled at $0 cost.
  - Positions are exited deterministically via reduce-only crossing IOC after
    `statarb_hold_seconds` (5.0s), inheriting all fail-closed hydration, authoritative
    `GET /v1/order/{id}` async IOC reconciliation, pooled session stop-loss, and REST-verified
    halt flattening safeguards from `PolymarketUSMarketMaker`.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import datetime
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import logging
import math
import time
from typing import Any, Optional, Tuple

from data.kalshi_anchor_feed import KalshiAnchorQuote
from data.pnl_tracker import PnLTracker
from execution.exchange_gateway import ExchangeGateway, NormalizedOrderRequest
from strategy.polymarket_us_market_maker import (
    PolymarketUSBotConfig,
    PolymarketUSMarketMaker,
)
from utils.alerting import send_alert

logger = logging.getLogger("PolymarketUSStatArb")


@dataclass(frozen=True)
class PolymarketUSStatArbConfig(PolymarketUSBotConfig):
    """Configuration for event-driven Kalshi-lead IOC StatArb on Polymarket US."""

    # Faster lifecycle/exit loop cadence so 5.0s hold exits fire promptly
    quote_interval_seconds: float = 0.25
    # StatArb entry & exit parameters (validated across 4 nights / 1.18M cross-venue ticks)
    statarb_min_edge_cents: float = 1.5
    statarb_hold_seconds: float = 5.0
    statarb_cooldown_seconds: float = 5.0
    statarb_miss_cooldown_seconds: float = 0.5
    statarb_max_kalshi_spread_cents: float = 3.0
    statarb_max_quote_age_seconds: float = 2.0
    statarb_price_low_cents: float = 20.0
    statarb_price_high_cents: float = 80.0
    statarb_min_touch_depth: Decimal = Decimal("5")
    statarb_cap_offset_cents: float = 0.1


@dataclass(frozen=True)
class StatArbSignal:
    """Validated price-capped Kalshi-lead IOC entry signal."""

    action: str  # "buy" | "sell"
    limit_price_dollars: Decimal
    quantity: Decimal
    edge_cents: float
    kalshi_bid_cents: float
    kalshi_ask_cents: float
    pm_bid_cents: float
    pm_ask_cents: float
    touch_depth: Decimal


class PolymarketUSStatArb(PolymarketUSMarketMaker):
    """
    Event-driven Kalshi-lead IOC StatArb slot built on `PolymarketUSMarketMaker`'s hardened
    hydration, WS lifecycle, authoritative async IOC reconciliation, and pooled risk controls.
    Never places resting GTC quotes.
    """

    def __init__(
        self,
        gateway: ExchangeGateway,
        cfg: PolymarketUSStatArbConfig,
        *,
        pnl_tracker: Optional[PnLTracker] = None,
        public_ws: Optional[Any] = None,
        private_ws: Optional[Any] = None,
        kalshi_anchor_feed: Optional[Any] = None,
        heartbeat_path: Optional[str] = None,
    ) -> None:
        super().__init__(
            gateway,
            cfg,
            pnl_tracker=pnl_tracker,
            public_ws=public_ws,
            private_ws=private_ws,
            kalshi_anchor_feed=kalshi_anchor_feed,
            heartbeat_path=heartbeat_path,
        )
        self.statarb_cfg: PolymarketUSStatArbConfig = cfg
        self._trade_lock = asyncio.Lock()
        self._entry_task: Optional[asyncio.Task] = None
        self._position_opened_mono: Optional[float] = None
        self._cooldown_until_mono: float = 0.0
        self._signals_seen: int = 0
        self._entries_filled: int = 0
        self._entries_missed: int = 0

    def evaluate_entry_signal(
        self,
        kalshi_quote: Optional[KalshiAnchorQuote],
        *,
        now: Optional[datetime.datetime] = None,
        now_mono: Optional[float] = None,
    ) -> Optional[StatArbSignal]:
        """
        Pure, deterministic signal evaluation triggered by live Kalshi WS updates.
        Returns a `StatArbSignal` only when every freshness, spread, probability-band,
        crossing-edge, depth, and risk guardrail passes.
        """
        if kalshi_quote is None:
            return None
        if (
            not self.is_hydrated
            or self._ambiguous_order_latch
            or self._session_stop_triggered
            or self._stop_event.is_set()
        ):
            return None
        if self.net_position != Decimal("0"):
            return None

        ref_mono = time.monotonic() if now_mono is None else float(now_mono)
        if ref_mono < self._cooldown_until_mono:
            return None

        if self._get_pooled_session_pnl_cents(now_mono=ref_mono) <= -float(self.cfg.max_session_loss_cents):
            return None

        ref_now = now or datetime.datetime.now(datetime.timezone.utc)
        if self.cfg.end_time is not None:
            mins_left = (self.cfg.end_time - ref_now).total_seconds() / 60.0
            if mins_left <= float(self.cfg.expiration_buffer_minutes):
                return None

        max_age = max(0.0, float(self.statarb_cfg.statarb_max_quote_age_seconds))
        if kalshi_quote.age_seconds(ref_mono) > max_age:
            return None

        if (
            self.orderbook is None
            or self.orderbook.best_bid is None
            or self.orderbook.best_ask is None
            or not (self._bid_depth_real and self._ask_depth_real)
            or self._last_bid_update_mono is None
            or self._last_ask_update_mono is None
        ):
            return None
        if (ref_mono - self._last_bid_update_mono) > max_age or (ref_mono - self._last_ask_update_mono) > max_age:
            return None

        best_bid = self.orderbook.best_bid
        best_ask = self.orderbook.best_ask
        if best_bid >= best_ask:
            return None

        max_k_spread = max(0.0, float(self.statarb_cfg.statarb_max_kalshi_spread_cents))
        if not (0.0 < kalshi_quote.spread_cents <= max_k_spread):
            return None

        pm_bid_c = float(best_bid * Decimal("100"))
        pm_ask_c = float(best_ask * Decimal("100"))
        pm_mid_c = 0.5 * (pm_bid_c + pm_ask_c)
        if pm_mid_c < float(self.statarb_cfg.statarb_price_low_cents) or pm_mid_c > float(
            self.statarb_cfg.statarb_price_high_cents
        ):
            return None

        min_edge_c = max(0.0, float(self.statarb_cfg.statarb_min_edge_cents))
        cap_offset_c = max(0.0, float(self.statarb_cfg.statarb_cap_offset_cents))
        buy_edge = kalshi_quote.best_bid_cents - pm_ask_c
        sell_edge = pm_bid_c - kalshi_quote.best_ask_cents

        tick = self.cfg.tick_size
        min_px = tick
        max_px = Decimal("1") - tick

        if buy_edge >= min_edge_c and buy_edge >= sell_edge:
            action = "buy"
            edge_c = buy_edge
            raw_cap = (Decimal(str(kalshi_quote.best_bid_cents)) - Decimal(str(cap_offset_c))) / Decimal("100")
            limit_px = (raw_cap / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
            limit_px = max(min_px, min(max_px, limit_px))
            if limit_px < best_ask:
                return None
            top_ask = min(self.orderbook.asks, key=lambda lvl: lvl.price_dollars)
            touch_depth = top_ask.quantity
            dollar_cap = (self.cfg.order_dollars / limit_px).to_integral_value(rounding=ROUND_FLOOR)
        elif sell_edge >= min_edge_c:
            action = "sell"
            edge_c = sell_edge
            raw_cap = (Decimal(str(kalshi_quote.best_ask_cents)) + Decimal(str(cap_offset_c))) / Decimal("100")
            limit_px = (raw_cap / tick).to_integral_value(rounding=ROUND_CEILING) * tick
            limit_px = max(min_px, min(max_px, limit_px))
            if limit_px > best_bid:
                return None
            top_bid = max(self.orderbook.bids, key=lambda lvl: lvl.price_dollars)
            touch_depth = top_bid.quantity
            dollar_cap = (self.cfg.order_dollars / (Decimal("1") - limit_px)).to_integral_value(rounding=ROUND_FLOOR)
        else:
            return None

        qty = min(self.cfg.order_size, self.cfg.max_position_contracts, dollar_cap)
        if qty < Decimal("1"):
            return None
        req_depth = max(qty, self.statarb_cfg.statarb_min_touch_depth)
        if touch_depth < req_depth:
            return None

        return StatArbSignal(
            action=action,
            limit_price_dollars=limit_px,
            quantity=qty,
            edge_cents=round(edge_c, 4),
            kalshi_bid_cents=kalshi_quote.best_bid_cents,
            kalshi_ask_cents=kalshi_quote.best_ask_cents,
            pm_bid_cents=pm_bid_c,
            pm_ask_cents=pm_ask_c,
            touch_depth=touch_depth,
        )

    def _on_kalshi_quote_update(self, quote: KalshiAnchorQuote) -> None:
        """
        Synchronous callback invoked by `KalshiAnchorFeed` immediately on each Kalshi WS tick.
        Schedules at most one async entry task at a time to prevent concurrent burst entries.
        """
        if not self._running or self._stop_event.is_set():
            return
        if self._trade_lock.locked():
            return
        if self._entry_task is not None and not self._entry_task.done():
            return
        signal = self.evaluate_entry_signal(quote)
        if signal is None:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        self._entry_task = loop.create_task(self._execute_entry_signal(signal))

    async def _reconcile_async_entry_ioc(
        self,
        order_id: str,
        expected_sign: int,
        note: str,
        max_polls: int = 3,
    ) -> Tuple[str, str]:
        """
        Resolves Polymarket US's async HTTP 200 IOC entry ack (`status="unknown"` with `order_id`)
        using authoritative terminal order status (`GET /v1/order/{id}` or private WS) plus REST
        `get_positions()`. Fails closed (`_ambiguous_order_latch = True`) on any inconclusive state.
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
                logger.warning("StatArb async entry open-order check failed on %s: %s", self.market_slug, exc)
                self._ambiguous_order_latch = True
                return "unknown", f"{note} [open_order_check_failed]"
            if not isinstance(open_orders, (list, tuple)):
                self._ambiguous_order_latch = True
                return "unknown", f"{note} [open_order_check_invalid]"

            if any(getattr(o, "order_id", None) == order_id for o in open_orders):
                last_reason = "still_open"
                continue

            term_outcome = await self._query_terminal_order_outcome(order_id)
            if not await self._refresh_venue_position_for_flatten():
                self._ambiguous_order_latch = True
                return "unknown", f"{note} [pos_reconcile_failed]"

            if term_outcome is None:
                last_reason = "order_status_unconfirmed"
                continue

            term_status, term_filled = term_outcome
            if term_filled > Decimal("0"):
                if self.net_position == Decimal("0"):
                    last_reason = "stale_position_after_entry_fill"
                    continue
                cur_sign = 1 if self.net_position > Decimal("0") else -1
                if cur_sign != expected_sign:
                    self._ambiguous_order_latch = True
                    return "unknown", f"{note} [unexpected_entry_direction]"
                return ("filled" if term_status == "filled" else "partial"), f"{note} -> reconciled_entry(pos={self.net_position})"

            if term_status == "rejected" and term_filled == Decimal("0"):
                if self.net_position == Decimal("0"):
                    return "rejected", f"{note} -> reconciled_unfilled"
                last_reason = "unexpected_nonzero_position_on_unfilled"
                continue

            last_reason = "order_status_unconfirmed"

        logger.error(
            "StatArb async entry IOC %s reconciliation on %s inconclusive (%s) after %d polls; latching ambiguous.",
            order_id,
            self.market_slug,
            last_reason,
            polls,
        )
        self._ambiguous_order_latch = True
        return "unknown", f"{note} [{last_reason}]"

    async def _execute_entry_signal(self, signal: StatArbSignal) -> str:
        """Executes a single price-capped entry IOC under `_trade_lock`."""
        async with self._trade_lock:
            now_m = time.monotonic()
            if (
                not self.is_hydrated
                or self._ambiguous_order_latch
                or self._session_stop_triggered
                or self._stop_event.is_set()
                or self.net_position != Decimal("0")
                or now_m < self._cooldown_until_mono
            ):
                return "skipped"

            if self._get_pooled_session_pnl_cents(now_mono=now_m) <= -float(self.cfg.max_session_loss_cents):
                self._session_stop_triggered = True
                return "session_stop"

            self._signals_seen += 1
            if self.cfg.dry_run:
                self._cooldown_until_mono = now_m + float(self.statarb_cfg.statarb_cooldown_seconds)
                logger.info(
                    "[DRY-RUN STATARB] %s | %s %s YES @ cap=$%s | edge=%+.2fc | K=%.1f/%.1f | PM=%.1f/%.1f (depth=%s)",
                    self.market_slug,
                    signal.action.upper(),
                    signal.quantity,
                    signal.limit_price_dollars,
                    signal.edge_cents,
                    signal.kalshi_bid_cents,
                    signal.kalshi_ask_cents,
                    signal.pm_bid_cents,
                    signal.pm_ask_cents,
                    signal.touch_depth,
                )
                return "dry_run_signal"

            expected_sign = 1 if signal.action == "buy" else -1
            req = NormalizedOrderRequest(
                market_id=self.market_slug,
                action=signal.action,
                side="yes",
                price_dollars=signal.limit_price_dollars,
                quantity=signal.quantity,
                order_type="limit",
                time_in_force="ioc",
                post_only=False,
                reduce_only=False,
            )
            try:
                res = await self._submit_order_tracked(req)
            except Exception as exc:
                logger.error("StatArb entry IOC raised on %s: %s; latching ambiguous.", self.market_slug, exc)
                self._ambiguous_order_latch = True
                return "unknown"

            note = (
                f"StatArb IOC {signal.action.upper()} {signal.quantity} YES @ cap=${signal.limit_price_dollars} "
                f"(edge={signal.edge_cents:+.2f}c, status={res.status})"
            )
            if res.status == "unknown":
                if res.order_id:
                    code, note = await self._reconcile_async_entry_ioc(res.order_id, expected_sign, note)
                else:
                    self._ambiguous_order_latch = True
                    code = "unknown"
            else:
                filled_qty = res.filled_quantity or Decimal("0")
                if res.status == "filled" or filled_qty > Decimal("0"):
                    code = "filled" if res.status == "filled" else "partial"
                else:
                    code = "rejected"

            if code in ("filled", "partial"):
                # Confirm ground-truth venue position so hold exit sizes accurately even if private WS lagged
                if self.net_position == Decimal("0"):
                    await self._refresh_venue_position_for_flatten()
                if self.net_position != Decimal("0"):
                    self._entries_filled += 1
                    self._position_opened_mono = time.monotonic()
                    logger.info("[STATARB ENTRY] %s | %s | net_pos=%s", self.market_slug, note, self.net_position)
                    return code
                # Fill reported, but REST still 0 -> fail closed rather than losing track of open inventory
                self._ambiguous_order_latch = True
                return "unknown"

            if code == "rejected":
                self._entries_missed += 1
                self._cooldown_until_mono = time.monotonic() + float(self.statarb_cfg.statarb_miss_cooldown_seconds)
                logger.info("[STATARB MISS] %s | %s (expired unfilled @ $0 cost)", self.market_slug, note)
                return "rejected"

            logger.warning("[STATARB AMBIGUOUS] %s | %s", self.market_slug, note)
            return "unknown"

    async def execute_quote_cycle(self) -> str:
        """
        Lifecycle, risk, and timed-exit monitor loop (runs every `quote_interval_seconds=0.25s`).
        Never places resting quotes; handles ambiguous-latch recovery, pooled session stop,
        settled/expiring rotation, and deterministic 5-second reduce-only IOC exits.
        """
        if not self.is_hydrated:
            return "not_hydrated"

        now_m = time.monotonic()
        if self._ambiguous_order_latch:
            if await self._reconcile_ambiguous_orders():
                logger.info("StatArb ambiguous-order latch cleared on %s.", self.market_slug)
            else:
                self._write_heartbeat()
                self._publish_metrics()
                return "ambiguous_hold"

        if (now_m - self._last_reconcile_mono) >= float(self.cfg.reconcile_interval_seconds):
            if not self._trade_lock.locked():
                await self.reconcile_state()

        # 1. Pooled session stop-loss (highest priority)
        if self._get_pooled_session_pnl_cents(now_mono=now_m) <= -float(self.cfg.max_session_loss_cents):
            self._session_stop_triggered = True
            async with self._trade_lock:
                cleared = await self._drain_and_sweep(reason="session_stop")
                flatten_note = ""
                if cleared and not self.cfg.dry_run:
                    flatten_res = await self._flatten_until_flat_ioc(
                        reason="session_stop",
                        max_attempts=3,
                        mark_session_stop_flattened=True,
                    )
                    if flatten_res != "already_flat":
                        flatten_note = f" | flatten: {flatten_res}"
                pooled = self._get_pooled_session_pnl_cents()
                cancel_note = "all open orders cancelled." if cleared else "OPEN ORDER CANCELLATION UNCONFIRMED!"
                await send_alert(
                    f"CRITICAL: Polymarket US StatArb SESSION STOP-LOSS triggered on {self.market_slug} "
                    f"(pooled PnL={pooled:+.1f}c <= -{self.cfg.max_session_loss_cents:.0f}c). "
                    f"Halting — {cancel_note}{flatten_note}",
                    bypass_throttle=True,
                )
                if not cleared:
                    self._ambiguous_order_latch = True
                    raise RuntimeError(
                        f"Fail-closed: could not confirm order cancellation on session_stop for {self.market_slug}."
                    )
            return "session_stop"

        # 2. Expiring cutoff check
        ref_now = datetime.datetime.now(datetime.timezone.utc)
        is_expiring = False
        if self.cfg.end_time is not None:
            mins_left = (self.cfg.end_time - ref_now).total_seconds() / 60.0
            if mins_left <= float(self.cfg.expiration_buffer_minutes):
                is_expiring = True

        # 3. Manage any open position (timed 5s exit, emergency stop-loss, expiry flatten, or orphan exit)
        if self.net_position != Decimal("0"):
            mid_cents: Optional[float] = None
            if (
                self.orderbook is not None
                and self.orderbook.best_bid is not None
                and self.orderbook.best_ask is not None
            ):
                mid_cents = float(((self.orderbook.best_bid + self.orderbook.best_ask) / Decimal("2")) * Decimal("100"))

            exit_reason: Optional[str] = None
            if self._position_opened_mono is None:
                exit_reason = "statarb_orphan_exit"
            elif is_expiring:
                exit_reason = "statarb_expiry_exit"
            elif mid_cents is not None and self._check_underwater_state(mid_cents) == "stop_loss":
                exit_reason = "statarb_stop_loss"
            elif (now_m - self._position_opened_mono) >= float(self.statarb_cfg.statarb_hold_seconds):
                exit_reason = "statarb_hold_exit"

            if exit_reason is not None:
                async with self._trade_lock:
                    if self.net_position != Decimal("0") and not self.cfg.dry_run:
                        cleared = await self._drain_and_sweep(reason=exit_reason)
                        if not cleared:
                            self._ambiguous_order_latch = True
                            return "ambiguous_hold"
                        exit_res = await self._flatten_until_flat_ioc(
                            reason=exit_reason,
                            max_attempts=3,
                            mark_session_stop_flattened=False,
                        )
                        logger.info("[STATARB EXIT] %s (%s): %s | net_pos=%s", self.market_slug, exit_reason, exit_res, self.net_position)
                        if self.net_position == Decimal("0"):
                            self._position_opened_mono = None
                            self._cooldown_until_mono = time.monotonic() + float(self.statarb_cfg.statarb_cooldown_seconds)
                self._write_heartbeat()
                self._publish_metrics()
                return "expiring" if (is_expiring and self.net_position == Decimal("0")) else exit_reason

            self._write_heartbeat()
            self._publish_metrics()
            return "holding"

        if is_expiring:
            await self._drain_and_sweep(reason="expiring")
            return "expiring"

        # 4. Settled zombie-game rotation when flat at extreme prices (<=3c or >=97c)
        if (
            self.cfg.settled_hold_seconds > 0.0
            and self.orderbook is not None
            and self.orderbook.best_bid is not None
            and self.orderbook.best_ask is not None
        ):
            mid_c = float(((self.orderbook.best_bid + self.orderbook.best_ask) / Decimal("2")) * Decimal("100"))
            if self._is_settled_extreme_mid(mid_c):
                if self._settled_since_mono is None:
                    self._settled_since_mono = now_m
                elif (now_m - self._settled_since_mono) >= float(self.cfg.settled_hold_seconds):
                    await self._drain_and_sweep(reason="settled")
                    logger.info(
                        "Polymarket US StatArb slot %s appears settled/finished (flat at extreme mid for >=%.0fs); rotating.",
                        self.market_slug,
                        self.cfg.settled_hold_seconds,
                    )
                    return "settled"
            else:
                self._settled_since_mono = None

        self._write_heartbeat()
        self._publish_metrics()
        return "watching"

    async def start(self) -> None:
        """Registers the live Kalshi WS quote listener before starting the base WS & monitor loop."""
        if self.kalshi_anchor_feed is not None and hasattr(self.kalshi_anchor_feed, "add_quote_listener"):
            self.kalshi_anchor_feed.add_quote_listener(self.market_slug, self._on_kalshi_quote_update)
        try:
            await super().start()
        finally:
            if self.kalshi_anchor_feed is not None and hasattr(self.kalshi_anchor_feed, "remove_quote_listener"):
                self.kalshi_anchor_feed.remove_quote_listener(self.market_slug, self._on_kalshi_quote_update)
            if self._entry_task is not None and not self._entry_task.done():
                self._entry_task.cancel()
                try:
                    await self._entry_task
                except (asyncio.CancelledError, Exception):
                    pass
                self._entry_task = None
