"""
Read-Only Kalshi WebSocket Fair-Value Anchor Feed for Polymarket US (Issue #119 Step 4A).

Empirically, Kalshi leads Polymarket US on live sports repricing (+2.11c / 71.4% 5s
convergence when |PM_US - Kalshi| >= 1.5c). This module provides:
  1. Reverse pairing from Polymarket US moneyline candidates to their unambiguous
     1-to-1 Kalshi sports ticker + team orientation (`target_is_long`).
  2. A single shared read-only Kalshi WebSocket + L2 OrderbookManager streaming live
     top-of-book & L1 microprice quotes aligned strictly to Polymarket US's LONG/YES
     outcome perspective (inverting `(100 - ask, 100 - bid)` when `target_is_long=False`).
  3. Graceful degradation when Kalshi credentials are absent or WS is disconnected.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import logging
import math
import os
from pathlib import Path
import time
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from data.cross_venue_shadow import PolymarketUSMatch
from data.orderbook_manager import OrderbookManager
from strategy.fair_value import compute_orderbook_microprice
from utils.polymarket_us_discovery import (
    PolymarketUSMarketCandidate,
    match_kalshi_to_polymarket_us,
)
from utils.sports_router import is_allowed_ncaaf_market

logger = logging.getLogger("KalshiAnchorFeed")

LEAGUE_TO_KALSHI_SERIES: Dict[str, str] = {
    "nba": "KXNBAGAME",
    "nfl": "KXNFLGAME",
    "mlb": "KXMLBGAME",
    "ncaaf": "KXNCAAFGAME",
}


class _NullWsClient:
    """No-op WebSocket stub so OrderbookManager is driven synchronously by KalshiAnchorFeed."""

    def add_message_handler(self, handler: Any) -> None:
        return None


@dataclass(frozen=True)
class KalshiAnchorQuote:
    """
    Live Kalshi top-of-book quote aligned to a Polymarket US market's LONG/YES outcome.
    Implements the exact duck-typed contract expected by `compute_blended_fair_value()`.
    """

    kalshi_ticker: str
    pm_slug: str
    target_is_long: bool
    best_bid_cents: float
    best_ask_cents: float
    best_bid_size: float
    best_ask_size: float
    mid_cents: float
    microprice_cents: float
    spread_cents: float
    updated_mono: float

    def age_seconds(self, now: Optional[float] = None) -> float:
        ref = time.monotonic() if now is None else float(now)
        return max(0.0, ref - self.updated_mono)


def has_kalshi_ws_credentials() -> bool:
    """Returns True when Kalshi API key and RSA private key are available for read-only WS auth."""
    api_key = (os.getenv("KALSHI_API_KEY") or "").strip()
    if not api_key:
        return False
    if (os.getenv("KALSHI_PRIVATE_KEY") or "").strip():
        return True
    try:
        from config import PRIVATE_KEY_PATH

        return Path(PRIVATE_KEY_PATH).exists()
    except Exception:
        return False


def align_kalshi_top_of_book_to_pm_us(
    best_bid: Optional[Tuple[float, float]],
    best_ask: Optional[Tuple[float, float]],
    *,
    kalshi_ticker: str,
    pm_slug: str,
    target_is_long: bool,
    updated_mono: float,
    microprice_max_shift_cents: float = 1.5,
) -> Optional[KalshiAnchorQuote]:
    """
    Converts a Kalshi L1 `(best_bid, best_ask)` pair (in cents) into a `KalshiAnchorQuote`
    aligned strictly to Polymarket US's LONG/YES perspective.

    When `target_is_long` is False (Kalshi YES represents Polymarket US's SHORT team),
    prices are inverted via `(100 - k_ask, 100 - k_bid)` and sizes are swapped so both
    venues represent the exact same team winning.
    """
    if not best_bid or not best_ask or len(best_bid) < 2 or len(best_ask) < 2:
        return None
    try:
        k_bid = float(best_bid[0])
        k_bid_sz = float(best_bid[1])
        k_ask = float(best_ask[0])
        k_ask_sz = float(best_ask[1])
    except (ValueError, TypeError):
        return None
    if not (
        math.isfinite(k_bid)
        and math.isfinite(k_ask)
        and math.isfinite(k_bid_sz)
        and math.isfinite(k_ask_sz)
    ):
        return None
    if not (0.0 < k_bid < k_ask < 100.0):
        return None
    if k_bid_sz <= 0.0 or k_ask_sz <= 0.0:
        return None

    if target_is_long:
        bid_c, ask_c = round(k_bid, 4), round(k_ask, 4)
        bid_sz, ask_sz = k_bid_sz, k_ask_sz
    else:
        bid_c, ask_c = round(100.0 - k_ask, 4), round(100.0 - k_bid, 4)
        bid_sz, ask_sz = k_ask_sz, k_bid_sz

    if not (0.0 < bid_c < ask_c < 100.0):
        return None

    mid_c = round((bid_c + ask_c) / 2.0, 4)
    spread_c = round(ask_c - bid_c, 4)
    micro = compute_orderbook_microprice(
        (bid_c, bid_sz),
        (ask_c, ask_sz),
        max_shift_cents=microprice_max_shift_cents,
    )
    micro_c = micro if micro is not None else mid_c

    return KalshiAnchorQuote(
        kalshi_ticker=kalshi_ticker,
        pm_slug=pm_slug,
        target_is_long=target_is_long,
        best_bid_cents=bid_c,
        best_ask_cents=ask_c,
        best_bid_size=bid_sz,
        best_ask_size=ask_sz,
        mid_cents=mid_c,
        microprice_cents=micro_c,
        spread_cents=spread_c,
        updated_mono=float(updated_mono),
    )


def discover_kalshi_matches_for_polymarket_candidates(
    candidates: Sequence[PolymarketUSMarketCandidate],
    *,
    markets_fetcher: Optional[Callable[..., List[Dict[str, Any]]]] = None,
) -> Dict[str, PolymarketUSMatch]:
    """
    Reverse-maps Polymarket US moneyline candidates to their unambiguous Kalshi sports
    tickers (`{pm_slug: PolymarketUSMatch}`).

    Queries Kalshi's open event markets once per unique league present in `candidates`.
    Because each Kalshi game has two opposing moneyline tickers (one per team), this
    matcher prefers an unambiguous `target_is_long=True` ticker (direct orientation) and
    falls back to an unambiguous `target_is_long=False` ticker (inverted orientation),
    failing closed (omitting the slug) whenever zero or multiple same-side tickers match.
    """
    if not candidates:
        return {}

    if markets_fetcher is None:
        from utils.market_api import fetch_eligible_markets

        markets_fetcher = fetch_eligible_markets

    tickers_by_league: Dict[str, List[str]] = {}
    for cand in candidates:
        league = (cand.league or "").strip().lower()
        series = LEAGUE_TO_KALSHI_SERIES.get(league)
        if not series or league in tickers_by_league:
            continue
        try:
            raw_markets = markets_fetcher(limit=200, series_ticker=series) or []
        except Exception as exc:
            logger.warning("Kalshi anchor discovery failed for series %s: %s", series, exc)
            raw_markets = []
        seen: set[str] = set()
        tickers: List[str] = []
        for m in raw_markets:
            if not isinstance(m, dict):
                continue
            if series == "KXNCAAFGAME" and not is_allowed_ncaaf_market(m):
                continue
            t = str(m.get("ticker") or "").strip()
            if t and t not in seen:
                seen.add(t)
                tickers.append(t)
        tickers_by_league[league] = tickers

    results: Dict[str, PolymarketUSMatch] = {}
    for cand in candidates:
        league = (cand.league or "").strip().lower()
        kalshi_tickers = tickers_by_league.get(league)
        if not kalshi_tickers:
            continue

        direct_matches: List[PolymarketUSMatch] = []
        inverted_matches: List[PolymarketUSMatch] = []
        for ticker in kalshi_tickers:
            m = match_kalshi_to_polymarket_us(ticker, [cand])
            if m is None:
                continue
            if m.target_is_long:
                direct_matches.append(m)
            else:
                inverted_matches.append(m)

        # Fail closed on ambiguity: require a unique direct match, or (if no direct match
        # exists) a unique inverted match.
        if len(direct_matches) == 1:
            results[cand.slug] = direct_matches[0]
        elif len(direct_matches) == 0 and len(inverted_matches) == 1:
            results[cand.slug] = inverted_matches[0]
        elif len(direct_matches) > 1 or len(inverted_matches) > 1:
            logger.warning(
                "Ambiguous Kalshi anchor match for %s (direct=%d, inverted=%d); skipping anchor.",
                cand.slug,
                len(direct_matches),
                len(inverted_matches),
            )

    return results


async def discover_kalshi_matches_for_polymarket_candidates_async(
    candidates: Sequence[PolymarketUSMarketCandidate],
    *,
    markets_fetcher: Optional[Callable[..., List[Dict[str, Any]]]] = None,
) -> Dict[str, PolymarketUSMatch]:
    """Async wrapper around discover_kalshi_matches_for_polymarket_candidates."""
    return await asyncio.to_thread(
        discover_kalshi_matches_for_polymarket_candidates,
        candidates,
        markets_fetcher=markets_fetcher,
    )


class KalshiAnchorFeed:
    """
    Shared read-only Kalshi WebSocket feed maintaining aligned L1 top-of-book & microprice
    anchors for active Polymarket US quoting slots.
    """

    def __init__(
        self,
        *,
        ws_client: Optional[Any] = None,
        mono_clock: Optional[Callable[[], float]] = None,
        microprice_max_shift_cents: float = 1.5,
        resync_cooldown_seconds: float = 5.0,
    ) -> None:
        if ws_client is None:
            from data.websocket_client import KalshiWebsocketClient

            ws_client = KalshiWebsocketClient()
        self.ws_client = ws_client
        self._mono_clock = mono_clock or time.monotonic
        self.microprice_max_shift_cents = max(0.0, float(microprice_max_shift_cents))

        # Own an isolated OrderbookManager driven strictly in order by our single WS handler
        self.ob_manager = OrderbookManager(_NullWsClient())
        self.ws_client.add_message_handler(self._handle_ws_message)

        self._matches_by_slug: Dict[str, PolymarketUSMatch] = {}
        self._slugs_by_ticker: Dict[str, List[str]] = {}
        self._quotes_by_slug: Dict[str, KalshiAnchorQuote] = {}
        self._quote_listeners_by_slug: Dict[str, List[Callable[[KalshiAnchorQuote], None]]] = {}
        self._last_msg_mono_by_ticker: Dict[str, float] = {}
        self._subscribed_tickers: set[str] = set()
        self._seq_by_sid: Dict[int, int] = {}
        self._tickers_by_sid: Dict[int, set[str]] = {}
        self._desynced_sids: set[int] = set()
        self._desynced_tickers: set[str] = set()
        self._resyncing_sids: set[int] = set()
        self._pending_resync_tickers_by_sid: Dict[int, set[str]] = {}
        self._last_resync_mono_by_sid: Dict[int, float] = {}
        self._resync_cooldown_seconds: float = max(0.0, float(resync_cooldown_seconds))
        self._last_ws_generation: Optional[int] = None
        self._resync_tasks: set[asyncio.Task] = set()
        self._ws_task: Optional[asyncio.Task] = None

    @property
    def active_matches(self) -> Dict[str, PolymarketUSMatch]:
        return dict(self._matches_by_slug)

    def get_quote(self, pm_slug: str) -> Optional[KalshiAnchorQuote]:
        """Returns the latest aligned Kalshi anchor quote for `pm_slug`, or None."""
        return self._quotes_by_slug.get(pm_slug)

    def get_match(self, pm_slug: str) -> Optional[PolymarketUSMatch]:
        """Returns the attached `PolymarketUSMatch` for `pm_slug`, or None."""
        return self._matches_by_slug.get(pm_slug)

    def add_quote_listener(
        self,
        pm_slug: str,
        callback: Callable[[KalshiAnchorQuote], None],
    ) -> None:
        """Registers a synchronous callback fired immediately on live Kalshi WS quote updates for `pm_slug`."""
        if not pm_slug or not callable(callback):
            return
        listeners = self._quote_listeners_by_slug.setdefault(pm_slug, [])
        if callback not in listeners:
            listeners.append(callback)

    def remove_quote_listener(
        self,
        pm_slug: str,
        callback: Callable[[KalshiAnchorQuote], None],
    ) -> None:
        """Unregisters a previously added quote listener for `pm_slug`."""
        listeners = self._quote_listeners_by_slug.get(pm_slug)
        if not listeners:
            return
        if callback in listeners:
            listeners.remove(callback)
        if not listeners:
            self._quote_listeners_by_slug.pop(pm_slug, None)

    async def start(self) -> None:
        """Starts the background Kalshi WebSocket connection loop (idempotent)."""
        if self._ws_task is not None and not self._ws_task.done():
            return
        self._ws_task = asyncio.create_task(self.ws_client.connect())

    def _cancel_pending_resyncs(self) -> List[asyncio.Task]:
        tasks = list(self._resync_tasks)
        for task in tasks:
            task.cancel()
        self._resync_tasks.clear()
        self._resyncing_sids.clear()
        self._pending_resync_tickers_by_sid.clear()
        self._last_resync_mono_by_sid.clear()
        return tasks

    async def stop(self) -> None:
        """Stops the background Kalshi WebSocket task and closes any active socket."""
        cancelled_tasks = self._cancel_pending_resyncs()
        if cancelled_tasks:
            await asyncio.gather(*cancelled_tasks, return_exceptions=True)

        ws_conn = getattr(self.ws_client, "ws_connection", None)
        if ws_conn is not None:
            try:
                await ws_conn.close()
            except Exception:
                pass
        if self._ws_task is not None:
            self._ws_task.cancel()
            try:
                await self._ws_task
            except (asyncio.CancelledError, Exception):
                pass
            self._ws_task = None

    async def attach_match(self, match: PolymarketUSMatch) -> None:
        """Attaches a Polymarket US slot to its paired Kalshi ticker and subscribes on WS."""
        if not match or not match.pm_slug or not match.kalshi_ticker:
            return
        existing = self._matches_by_slug.get(match.pm_slug)
        if existing is not None:
            if existing.kalshi_ticker == match.kalshi_ticker and existing.target_is_long == match.target_is_long:
                return
            await self.detach_slug(match.pm_slug)

        ticker = match.kalshi_ticker
        self._matches_by_slug[match.pm_slug] = match
        slugs = self._slugs_by_ticker.setdefault(ticker, [])
        added_slug = False
        if match.pm_slug not in slugs:
            slugs.append(match.pm_slug)
            added_slug = True

        if ticker not in self._subscribed_tickers:
            created_book = ticker not in self.ob_manager.books
            if created_book:
                self.ob_manager.books[ticker] = {"yes": {}, "no": {}}
            try:
                await self.ws_client.subscribe(["orderbook_delta"], [ticker])
            except Exception:
                # Roll back attachment state so callers can retry cleanly
                self._matches_by_slug.pop(match.pm_slug, None)
                self._quotes_by_slug.pop(match.pm_slug, None)
                if added_slug and match.pm_slug in slugs:
                    slugs.remove(match.pm_slug)
                if not slugs:
                    self._slugs_by_ticker.pop(ticker, None)
                    self._last_msg_mono_by_ticker.pop(ticker, None)
                    if created_book:
                        self.ob_manager.books.pop(ticker, None)
                raise
            self._subscribed_tickers.add(ticker)
            logger.info(
                "[KALSHI ANCHOR] Subscribed %s -> %s (target_is_long=%s, long=%s vs short=%s)",
                match.pm_slug,
                ticker,
                match.target_is_long,
                match.long_team,
                match.short_team,
            )
        else:
            # Ticker already subscribed; build quote for the newly attached slug using the
            # ticker's recorded last Kalshi WS message timestamp (never fabricating freshness).
            self._refresh_ticker_quotes(ticker, target_slugs=(match.pm_slug,), notify_listeners=False)

    def _remove_ticker_from_sid_tracking(self, kalshi_ticker: str) -> None:
        empty_sids: List[int] = []
        for sid, tickers in self._tickers_by_sid.items():
            tickers.discard(kalshi_ticker)
            if not tickers:
                empty_sids.append(sid)
        for sid in empty_sids:
            self._tickers_by_sid.pop(sid, None)
            self._seq_by_sid.pop(sid, None)
            self._desynced_sids.discard(sid)
            self._pending_resync_tickers_by_sid.pop(sid, None)
            self._last_resync_mono_by_sid.pop(sid, None)

    async def detach_slug(self, pm_slug: str) -> None:
        """Detaches a retired Polymarket US slot and unsubscribes its Kalshi ticker if unused."""
        match = self._matches_by_slug.pop(pm_slug, None)
        self._quotes_by_slug.pop(pm_slug, None)
        if match is None:
            return
        slugs = self._slugs_by_ticker.get(match.kalshi_ticker)
        if slugs is not None:
            if pm_slug in slugs:
                slugs.remove(pm_slug)
            if not slugs:
                self._slugs_by_ticker.pop(match.kalshi_ticker, None)
                self._last_msg_mono_by_ticker.pop(match.kalshi_ticker, None)
                self._desynced_tickers.discard(match.kalshi_ticker)
                self._remove_ticker_from_sid_tracking(match.kalshi_ticker)
                if match.kalshi_ticker in self._subscribed_tickers:
                    self._subscribed_tickers.discard(match.kalshi_ticker)
                    self.ob_manager.books.pop(match.kalshi_ticker, None)
                    try:
                        await self.ws_client.unsubscribe(["orderbook_delta"], [match.kalshi_ticker])
                    except Exception as exc:
                        logger.debug("Kalshi anchor unsubscribe error for %s: %s", match.kalshi_ticker, exc)

    def _invalidate_ticker(self, kalshi_ticker: str) -> None:
        """Clears cached book, timestamp, and derived quotes for a desynchronized ticker."""
        self._last_msg_mono_by_ticker.pop(kalshi_ticker, None)
        if kalshi_ticker in self._slugs_by_ticker:
            self._desynced_tickers.add(kalshi_ticker)
            self.ob_manager.books[kalshi_ticker] = {"yes": {}, "no": {}}
            for pm_slug in list(self._slugs_by_ticker.get(kalshi_ticker, ())):
                self._quotes_by_slug.pop(pm_slug, None)
        else:
            self._desynced_tickers.discard(kalshi_ticker)
            self.ob_manager.books.pop(kalshi_ticker, None)

    async def _resync_sid(
        self,
        sid: int,
        *,
        delay: float = 0.0,
        expected_generation: Optional[int] = None,
    ) -> None:
        try:
            if delay > 0.0:
                await asyncio.sleep(delay)
            if expected_generation is not None and self._last_ws_generation != expected_generation:
                return
            pending_tickers = sorted(self._pending_resync_tickers_by_sid.pop(sid, set()))
            active_tickers = [
                t
                for t in pending_tickers
                if t in self._subscribed_tickers and (sid in self._desynced_sids or t in self._desynced_tickers)
            ]
            if not active_tickers:
                return
            self._last_resync_mono_by_sid[sid] = float(self._mono_clock())
            ws_conn = getattr(self.ws_client, "ws_connection", None)
            if ws_conn is not None:
                # Closing the dedicated read-only socket forces a clean reconnect and
                # fresh orderbook_snapshot replay for every active subscription.
                await ws_conn.close()
                return
            for ticker in active_tickers:
                try:
                    await self.ws_client.unsubscribe(["orderbook_delta"], [ticker])
                except Exception as unsub_exc:
                    logger.debug("Kalshi anchor resync unsubscribe error for %s (sid=%s): %s", ticker, sid, unsub_exc)
            for ticker in active_tickers:
                if ticker in self._subscribed_tickers:
                    await self.ws_client.subscribe(["orderbook_delta"], [ticker])
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[KALSHI ANCHOR] Resync failed for sid=%s: %s", sid, exc)
        finally:
            self._resyncing_sids.discard(sid)
            remaining = self._pending_resync_tickers_by_sid.get(sid)
            if remaining and (expected_generation is None or self._last_ws_generation == expected_generation):
                self._schedule_resync(sid, sorted(remaining))

    def _schedule_resync(self, sid: int, affected_tickers: List[str]) -> None:
        if not affected_tickers:
            return
        self._pending_resync_tickers_by_sid.setdefault(sid, set()).update(affected_tickers)
        if sid in self._resyncing_sids:
            return
        now_mono = float(self._mono_clock())
        last_resync = self._last_resync_mono_by_sid.get(sid)
        delay = 0.0
        if last_resync is not None:
            delay = max(0.0, self._resync_cooldown_seconds - (now_mono - last_resync))
        self._resyncing_sids.add(sid)
        task = asyncio.create_task(
            self._resync_sid(sid, delay=delay, expected_generation=self._last_ws_generation)
        )
        self._resync_tasks.add(task)
        task.add_done_callback(self._resync_tasks.discard)

    def _refresh_ticker_quotes(
        self,
        kalshi_ticker: str,
        *,
        updated_mono: Optional[float] = None,
        target_slugs: Optional[Sequence[str]] = None,
        notify_listeners: bool = True,
    ) -> None:
        slugs = list(target_slugs) if target_slugs is not None else list(self._slugs_by_ticker.get(kalshi_ticker) or ())
        if not slugs:
            return
        ts = updated_mono if updated_mono is not None else self._last_msg_mono_by_ticker.get(kalshi_ticker)
        if ts is None:
            for pm_slug in slugs:
                self._quotes_by_slug.pop(pm_slug, None)
            return
        best_bid = self.ob_manager.get_best_bid(kalshi_ticker)
        best_ask = self.ob_manager.get_best_ask(kalshi_ticker)
        for pm_slug in slugs:
            match = self._matches_by_slug.get(pm_slug)
            if match is None:
                continue
            quote = align_kalshi_top_of_book_to_pm_us(
                best_bid,
                best_ask,
                kalshi_ticker=kalshi_ticker,
                pm_slug=pm_slug,
                target_is_long=match.target_is_long,
                updated_mono=ts,
                microprice_max_shift_cents=self.microprice_max_shift_cents,
            )
            if quote is not None:
                self._quotes_by_slug[pm_slug] = quote
                if notify_listeners:
                    for listener in list(self._quote_listeners_by_slug.get(pm_slug, ())):
                        try:
                            listener(quote)
                        except Exception as exc:
                            logger.warning(
                                "[KALSHI ANCHOR] Quote listener raised for %s: %s",
                                pm_slug,
                                exc,
                            )
            else:
                self._quotes_by_slug.pop(pm_slug, None)

    async def _handle_ws_message(self, message: Dict[str, Any]) -> None:
        if not isinstance(message, dict):
            return

        # Reset per-connection sequence state whenever the underlying WS reconnects.
        conn_gen = getattr(self.ws_client, "connection_generation", None)
        if isinstance(conn_gen, int) and not isinstance(conn_gen, bool):
            if self._last_ws_generation is None:
                self._last_ws_generation = conn_gen
            elif conn_gen != self._last_ws_generation:
                self._last_ws_generation = conn_gen
                self._cancel_pending_resyncs()
                self._seq_by_sid.clear()
                self._tickers_by_sid.clear()
                self._desynced_sids.clear()
                for tracked_ticker in list(self._slugs_by_ticker.keys()):
                    self._invalidate_ticker(tracked_ticker)

        raw_sid = message.get("sid")
        raw_seq = message.get("seq")
        has_seq = (
            isinstance(raw_sid, int)
            and not isinstance(raw_sid, bool)
            and isinstance(raw_seq, int)
            and not isinstance(raw_seq, bool)
        )

        msg_type = message.get("type")
        if msg_type not in ("orderbook_snapshot", "orderbook_delta"):
            # Kalshi V2 WS control frames (e.g., type="ok" when adding a market to an
            # existing orderbook_delta sid) consume sequence numbers on that sid.
            # Track them so subsequent snapshots/deltas remain contiguous.
            if has_seq and raw_sid not in self._desynced_sids:
                last_seq = self._seq_by_sid.get(raw_sid)
                if last_seq is None or raw_seq == last_seq + 1:
                    self._seq_by_sid[raw_sid] = raw_seq
                else:
                    affected_tickers = sorted(self._tickers_by_sid.get(raw_sid) or set())
                    if affected_tickers:
                        self._desynced_sids.add(raw_sid)
                        self._seq_by_sid.pop(raw_sid, None)
                        for affected in affected_tickers:
                            self._invalidate_ticker(affected)
                        logger.warning(
                            "[KALSHI ANCHOR] Sequence gap on control frame (%s) sid=%s "
                            "(expected=%s, got=%s); invalidated %s and resyncing.",
                            msg_type,
                            raw_sid,
                            last_seq + 1,
                            raw_seq,
                            affected_tickers,
                        )
                        self._schedule_resync(raw_sid, affected_tickers)
            return

        msg = message.get("msg")
        if not isinstance(msg, dict):
            return
        ticker = str(msg.get("market_ticker") or "").strip()
        if not ticker or ticker not in self._slugs_by_ticker:
            return

        if msg_type == "orderbook_snapshot":
            self._desynced_tickers.discard(ticker)
            if has_seq:
                # Re-associate ticker cleanly with the latest subscription ID
                for old_sid, old_tickers in list(self._tickers_by_sid.items()):
                    if old_sid != raw_sid and ticker in old_tickers:
                        old_tickers.discard(ticker)
                        if not old_tickers:
                            self._tickers_by_sid.pop(old_sid, None)
                            self._seq_by_sid.pop(old_sid, None)
                            self._desynced_sids.discard(old_sid)

                # Validate sequence continuity before advancing on a shared subscription:
                # if a delta was missed immediately prior to this snapshot, every other
                # ticker on raw_sid may have an incomplete book and must be invalidated.
                last_seq = self._seq_by_sid.get(raw_sid)
                if last_seq is not None and raw_seq != last_seq + 1:
                    other_tickers = sorted((self._tickers_by_sid.get(raw_sid) or set()) - {ticker})
                    for other in other_tickers:
                        self._invalidate_ticker(other)
                    if other_tickers and raw_seq != 1:
                        logger.warning(
                            "[KALSHI ANCHOR] Sequence gap before snapshot on sid=%s (expected=%s, got=%s); "
                            "invalidated %s and resyncing.",
                            raw_sid,
                            last_seq + 1,
                            raw_seq,
                            other_tickers,
                        )
                        self._schedule_resync(raw_sid, other_tickers)

                self._desynced_sids.discard(raw_sid)
                self._seq_by_sid[raw_sid] = raw_seq
                self._tickers_by_sid.setdefault(raw_sid, set()).add(ticker)
            # Execute synchronously (no await) so queued WS tasks cannot overtake each other
            self.ob_manager._handle_snapshot(msg)
            now_mono = float(self._mono_clock())
            self._last_msg_mono_by_ticker[ticker] = now_mono
            self._refresh_ticker_quotes(ticker, updated_mono=now_mono)
            return

        # orderbook_delta
        if has_seq:
            self._tickers_by_sid.setdefault(raw_sid, set()).add(ticker)
            if raw_sid in self._desynced_sids:
                # Suppress deltas until a fresh snapshot restores book integrity
                self._invalidate_ticker(ticker)
                return
            last_seq = self._seq_by_sid.get(raw_sid)
            if last_seq is None or raw_seq != last_seq + 1:
                self._desynced_sids.add(raw_sid)
                self._seq_by_sid.pop(raw_sid, None)
                affected_tickers = sorted((self._tickers_by_sid.get(raw_sid) or set()) | {ticker})
                for affected in affected_tickers:
                    self._invalidate_ticker(affected)
                logger.warning(
                    "[KALSHI ANCHOR] Sequence gap on sid=%s (expected=%s, got=%s); invalidated %s and resyncing.",
                    raw_sid,
                    None if last_seq is None else last_seq + 1,
                    raw_seq,
                    affected_tickers,
                )
                self._schedule_resync(raw_sid, affected_tickers)
                return
            self._seq_by_sid[raw_sid] = raw_seq

        if ticker in self._desynced_tickers:
            # Keep ticker invalidated until its own fresh orderbook_snapshot arrives
            self._invalidate_ticker(ticker)
            return

        self.ob_manager._handle_delta(msg)
        now_mono = float(self._mono_clock())
        self._last_msg_mono_by_ticker[ticker] = now_mono
        self._refresh_ticker_quotes(ticker, updated_mono=now_mono)
