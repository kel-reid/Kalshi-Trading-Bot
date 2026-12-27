"""
Cross-Venue Shadow Spread & Arbitrage Logger (Kalshi <-> Polymarket US).

Computes strictly freshness-gated, orientation-aligned, fee-adjusted cross-venue
spreads and edge metrics between paired Kalshi and Polymarket US sports markets:
  1. Pure Cross-Venue Arbitrage (Taker-Taker on both venues, net of Kalshi 0.07
     and Polymarket US API 0.0695 quadratic taker fees).
  2. Hedged Market Making — Make on Kalshi (0.0175 quadratic maker fee),
     hedge taker on Polymarket US (0.0695 API taker fee).
  3. Hedged Market Making — Make on Polymarket US (0c maker fee),
     hedge taker on Kalshi (0.07 quadratic taker fee).

Strict Read-Only Guarantee:
    Never submits orders, mutates inventory, or touches execution modules.
"""

from __future__ import annotations

from dataclasses import dataclass
import datetime
from decimal import Decimal, InvalidOperation
import math
from typing import Any, Dict, Optional, Sequence, Tuple

from strategy.dynamic_spread import (
    DEFAULT_KALSHI_FEE_RATE,
    DEFAULT_KALSHI_MAKER_FEE_RATE,
    calculate_fee_cents,
)


@dataclass(frozen=True)
class PolymarketUSMatch:
    """Resolved 1-to-1 pairing between a Kalshi sports ticker and a Polymarket US market."""

    kalshi_ticker: str
    pm_slug: str
    league: str
    target_is_long: bool
    long_team: str
    short_team: str
    tick_size: Decimal
    fee_coefficient: float
    game_start_time: Optional[datetime.datetime]
    end_time: Optional[datetime.datetime]


def _to_decimal(raw: Any) -> Optional[Decimal]:
    if isinstance(raw, dict):
        raw = raw.get("value")
    if raw is None or isinstance(raw, bool):
        return None
    try:
        val = Decimal(str(raw).strip())
        return val if val.is_finite() else None
    except (InvalidOperation, ValueError, TypeError):
        return None


def _first_valid_decimal(obj: Dict[str, Any], keys: Sequence[str]) -> Optional[Decimal]:
    for key in keys:
        if key in obj and obj[key] is not None:
            val = _to_decimal(obj[key])
            if val is not None:
                return val
    return None

# Empirically verified Polymarket US API fee schedule:
#   - API Taker fee: 0.0695 * C * p * (1 - p)
#   - Maker fee: $0.00 (0c)
DEFAULT_PM_US_API_TAKER_FEE_RATE: float = 0.0695
DEFAULT_PM_US_MAKER_FEE_RATE: float = 0.0

CROSS_VENUE_FIELDS: Tuple[str, ...] = (
    "ts_ms",
    "kalshi_ticker",
    "pm_slug",
    "league",
    "target_is_long",
    "trigger_venue",
    "k_bid",
    "k_bid_size",
    "k_ask",
    "k_ask_size",
    "k_mid",
    "k_spread",
    "k_age_ms",
    "pm_bid",
    "pm_bid_size",
    "pm_ask",
    "pm_ask_size",
    "pm_mid",
    "pm_spread",
    "pm_age_ms",
    "mid_diff_cents",
    "arb_buy_k_sell_pm_gross",
    "arb_buy_k_sell_pm_net",
    "arb_buy_pm_sell_k_gross",
    "arb_buy_pm_sell_k_net",
    "best_taker_arb_net",
    "mm_k_buy_hedge_pm_net",
    "mm_k_sell_hedge_pm_net",
    "best_make_k_hedge_pm_net",
    "mm_pm_buy_hedge_k_net",
    "mm_pm_sell_hedge_k_net",
    "best_make_pm_hedge_k_net",
)


@dataclass(frozen=True)
class VenueTopOfBook:
    """Normalized top-of-book quote in cents (0 < bid < ask < 100) with monotonic freshness."""

    bid_cents: float
    ask_cents: float
    bid_size: float
    ask_size: float
    updated_mono: float

    @property
    def is_valid(self) -> bool:
        return (
            math.isfinite(self.bid_cents)
            and math.isfinite(self.ask_cents)
            and math.isfinite(self.bid_size)
            and math.isfinite(self.ask_size)
            and math.isfinite(self.updated_mono)
            and 0.0 < self.bid_cents < self.ask_cents < 100.0
            and self.bid_size >= 0.0
            and self.ask_size >= 0.0
        )

    @property
    def mid_cents(self) -> float:
        return round((self.bid_cents + self.ask_cents) / 2.0, 4)

    @property
    def spread_cents(self) -> float:
        return round(self.ask_cents - self.bid_cents, 4)


def align_polymarket_us_book(
    raw_bid_cents: Optional[float],
    raw_ask_cents: Optional[float],
    raw_bid_size: float,
    raw_ask_size: float,
    *,
    target_is_long: bool,
    updated_mono: float,
) -> Optional[VenueTopOfBook]:
    """
    Aligns a raw Polymarket US LONG-side top-of-book quote to match the paired Kalshi YES
    outcome. When `target_is_long` is False, inverts prices via (100 - ask, 100 - bid)
    and swaps bid/ask sizes so both venues represent the exact same team winning.
    """
    if (
        raw_bid_cents is None
        or raw_ask_cents is None
        or isinstance(raw_bid_cents, bool)
        or isinstance(raw_ask_cents, bool)
        or not math.isfinite(raw_bid_cents)
        or not math.isfinite(raw_ask_cents)
        or not (0.0 < raw_bid_cents < raw_ask_cents < 100.0)
    ):
        return None

    bid_sz = float(raw_bid_size) if math.isfinite(raw_bid_size) and raw_bid_size >= 0.0 else 0.0
    ask_sz = float(raw_ask_size) if math.isfinite(raw_ask_size) and raw_ask_size >= 0.0 else 0.0

    if target_is_long:
        book = VenueTopOfBook(
            bid_cents=round(float(raw_bid_cents), 4),
            ask_cents=round(float(raw_ask_cents), 4),
            bid_size=bid_sz,
            ask_size=ask_sz,
            updated_mono=float(updated_mono),
        )
    else:
        book = VenueTopOfBook(
            bid_cents=round(100.0 - float(raw_ask_cents), 4),
            ask_cents=round(100.0 - float(raw_bid_cents), 4),
            bid_size=ask_sz,
            ask_size=bid_sz,
            updated_mono=float(updated_mono),
        )
    return book if book.is_valid else None


def parse_polymarket_us_ws_bbo(
    msg: Dict[str, Any],
) -> Optional[Tuple[str, Optional[float], Optional[float], float, float, bool, bool]]:
    """
    Parses a Polymarket US public WS `marketData` or `marketDataLite` frame into:
        (slug, best_bid_cents, best_ask_cents, best_bid_size, best_ask_size, has_bid, has_ask)
    Returns None if the message is not a valid market-data frame with a marketSlug.
    """
    if not isinstance(msg, dict):
        return None
    data = msg.get("marketData") or msg.get("marketDataLite") or msg
    if not isinstance(data, dict):
        return None
    slug = str(data.get("marketSlug") or msg.get("marketSlug") or "").strip()
    if not slug:
        return None

    bids_raw = data.get("bids")
    asks_raw = data.get("offers") if "offers" in data else data.get("asks")
    if isinstance(bids_raw, list) or isinstance(asks_raw, list):
        has_bid = isinstance(bids_raw, list)
        has_ask = isinstance(asks_raw, list)
        best_bid_c: Optional[float] = None
        best_bid_sz = 0.0
        best_ask_c: Optional[float] = None
        best_ask_sz = 0.0

        if has_bid:
            parsed_bids = []
            for lvl in bids_raw:
                if not isinstance(lvl, dict):
                    continue
                px = _to_decimal(lvl.get("px") if "px" in lvl else lvl.get("price"))
                qty = _to_decimal(lvl.get("qty") if "qty" in lvl else lvl.get("size", lvl.get("quantity")))
                if px is not None and qty is not None and Decimal("0") < px < Decimal("1") and qty > Decimal("0"):
                    parsed_bids.append((px, qty))
            if parsed_bids:
                top_b = max(parsed_bids, key=lambda kv: kv[0])
                best_bid_c = round(float(top_b[0] * Decimal("100")), 4)
                best_bid_sz = float(top_b[1])

        if has_ask:
            parsed_asks = []
            for lvl in asks_raw:
                if not isinstance(lvl, dict):
                    continue
                px = _to_decimal(lvl.get("px") if "px" in lvl else lvl.get("price"))
                qty = _to_decimal(lvl.get("qty") if "qty" in lvl else lvl.get("size", lvl.get("quantity")))
                if px is not None and qty is not None and Decimal("0") < px < Decimal("1") and qty > Decimal("0"):
                    parsed_asks.append((px, qty))
            if parsed_asks:
                top_a = min(parsed_asks, key=lambda kv: kv[0])
                best_ask_c = round(float(top_a[0] * Decimal("100")), 4)
                best_ask_sz = float(top_a[1])

        return slug, best_bid_c, best_ask_c, best_bid_sz, best_ask_sz, has_bid, has_ask

    best_bid = _first_valid_decimal(data, ("bestBid", "best_bid"))
    best_ask = _first_valid_decimal(data, ("bestAsk", "bestOffer", "best_ask"))
    if best_bid is not None or best_ask is not None:
        has_bid = best_bid is not None
        has_ask = best_ask is not None
        bid_c = (
            round(float(best_bid * Decimal("100")), 4)
            if best_bid is not None and Decimal("0") < best_bid < Decimal("1")
            else None
        )
        ask_c = (
            round(float(best_ask * Decimal("100")), 4)
            if best_ask is not None and Decimal("0") < best_ask < Decimal("1")
            else None
        )
        return slug, bid_c, ask_c, 0.0, 0.0, has_bid, has_ask

    return None


def _kalshi_fee_cents(price_cents: float, fee_rate: float) -> float:
    """Kalshi quadratic fee in cents (clamped to Kalshi's [1, 99]c domain via calculate_fee_cents)."""
    if not math.isfinite(fee_rate) or fee_rate <= 0.0:
        return 0.0
    return calculate_fee_cents(price_cents, fee_rate=fee_rate)


def _pm_us_fee_cents(price_cents: float, fee_rate: float) -> float:
    """
    Polymarket US quadratic fee in cents over its full sub-cent price domain (0, 100):
        fee_cents = fee_rate * p * (100 - p) / 100
    Does not clamp sub-cent prices (<1c or >99c) to [1, 99].
    """
    if (
        not isinstance(price_cents, (int, float))
        or isinstance(price_cents, bool)
        or not math.isfinite(price_cents)
        or price_cents <= 0.0
        or price_cents >= 100.0
    ):
        return 0.0
    if not math.isfinite(fee_rate) or fee_rate <= 0.0:
        return 0.0
    return max(0.0, round(fee_rate * float(price_cents) * (100.0 - float(price_cents)) / 100.0, 4))


def compute_cross_venue_snapshot(
    ts_ms: int,
    match: PolymarketUSMatch,
    kalshi_book: Optional[VenueTopOfBook],
    pm_book: Optional[VenueTopOfBook],
    *,
    trigger_venue: str,
    now_mono: float,
    max_age_seconds: float = 10.0,
    kalshi_taker_fee_rate: float = DEFAULT_KALSHI_FEE_RATE,
    kalshi_maker_fee_rate: float = DEFAULT_KALSHI_MAKER_FEE_RATE,
    pm_taker_fee_rate: float = DEFAULT_PM_US_API_TAKER_FEE_RATE,
    pm_maker_fee_rate: float = DEFAULT_PM_US_MAKER_FEE_RATE,
) -> Optional[Dict[str, Any]]:
    """
    Computes a freshness-gated, fee-adjusted cross-venue comparison snapshot.
    Returns None if either venue lacks a valid two-sided non-crossed book or exceeds `max_age_seconds`.
    """
    if kalshi_book is None or pm_book is None:
        return None
    if not kalshi_book.is_valid or not pm_book.is_valid:
        return None

    k_age_s = max(0.0, float(now_mono) - kalshi_book.updated_mono)
    pm_age_s = max(0.0, float(now_mono) - pm_book.updated_mono)
    if k_age_s > max_age_seconds or pm_age_s > max_age_seconds:
        return None

    k_bid = kalshi_book.bid_cents
    k_ask = kalshi_book.ask_cents
    k_mid = kalshi_book.mid_cents
    k_spread = kalshi_book.spread_cents

    pm_bid = pm_book.bid_cents
    pm_ask = pm_book.ask_cents
    pm_mid = pm_book.mid_cents
    pm_spread = pm_book.spread_cents

    mid_diff = round(pm_mid - k_mid, 4)

    # 1. Pure Cross-Venue Arbitrage (Taker on both venues)
    # Direction A: Buy Kalshi YES @ k_ask + Sell PM-US YES @ pm_bid
    arb_buy_k_gross = round(pm_bid - k_ask, 4)
    arb_buy_k_net = round(
        arb_buy_k_gross
        - _kalshi_fee_cents(k_ask, kalshi_taker_fee_rate)
        - _pm_us_fee_cents(pm_bid, pm_taker_fee_rate),
        4,
    )
    # Direction B: Buy PM-US YES @ pm_ask + Sell Kalshi YES @ k_bid (equiv. Buy Kalshi NO @ 100 - k_bid)
    arb_buy_pm_gross = round(k_bid - pm_ask, 4)
    arb_buy_pm_net = round(
        arb_buy_pm_gross
        - _kalshi_fee_cents(100.0 - k_bid, kalshi_taker_fee_rate)
        - _pm_us_fee_cents(pm_ask, pm_taker_fee_rate),
        4,
    )
    best_taker_arb_net = round(max(arb_buy_k_net, arb_buy_pm_net), 4)

    # 2. Hedged Market Making: Make on Kalshi (maker fee) -> Hedge Taker on Polymarket US (API taker fee)
    mm_k_buy_hedge_pm = round(
        (pm_bid - k_bid)
        - _kalshi_fee_cents(k_bid, kalshi_maker_fee_rate)
        - _pm_us_fee_cents(pm_bid, pm_taker_fee_rate),
        4,
    )
    mm_k_sell_hedge_pm = round(
        (k_ask - pm_ask)
        - _kalshi_fee_cents(100.0 - k_ask, kalshi_maker_fee_rate)
        - _pm_us_fee_cents(pm_ask, pm_taker_fee_rate),
        4,
    )
    best_make_k_hedge_pm = round(max(mm_k_buy_hedge_pm, mm_k_sell_hedge_pm), 4)

    # 3. Hedged Market Making: Make on Polymarket US (0c maker fee) -> Hedge Taker on Kalshi (taker fee)
    mm_pm_buy_hedge_k = round(
        (k_bid - pm_bid)
        - _pm_us_fee_cents(pm_bid, pm_maker_fee_rate)
        - _kalshi_fee_cents(100.0 - k_bid, kalshi_taker_fee_rate),
        4,
    )
    mm_pm_sell_hedge_k = round(
        (pm_ask - k_ask)
        - _pm_us_fee_cents(pm_ask, pm_maker_fee_rate)
        - _kalshi_fee_cents(k_ask, kalshi_taker_fee_rate),
        4,
    )
    best_make_pm_hedge_k = round(max(mm_pm_buy_hedge_k, mm_pm_sell_hedge_k), 4)

    return {
        "ts_ms": int(ts_ms),
        "kalshi_ticker": match.kalshi_ticker,
        "pm_slug": match.pm_slug,
        "league": match.league,
        "target_is_long": bool(match.target_is_long),
        "trigger_venue": str(trigger_venue),
        "k_bid": k_bid,
        "k_bid_size": kalshi_book.bid_size,
        "k_ask": k_ask,
        "k_ask_size": kalshi_book.ask_size,
        "k_mid": k_mid,
        "k_spread": k_spread,
        "k_age_ms": round(k_age_s * 1000.0),
        "pm_bid": pm_bid,
        "pm_bid_size": pm_book.bid_size,
        "pm_ask": pm_ask,
        "pm_ask_size": pm_book.ask_size,
        "pm_mid": pm_mid,
        "pm_spread": pm_spread,
        "pm_age_ms": round(pm_age_s * 1000.0),
        "mid_diff_cents": mid_diff,
        "arb_buy_k_sell_pm_gross": arb_buy_k_gross,
        "arb_buy_k_sell_pm_net": arb_buy_k_net,
        "arb_buy_pm_sell_k_gross": arb_buy_pm_gross,
        "arb_buy_pm_sell_k_net": arb_buy_pm_net,
        "best_taker_arb_net": best_taker_arb_net,
        "mm_k_buy_hedge_pm_net": mm_k_buy_hedge_pm,
        "mm_k_sell_hedge_pm_net": mm_k_sell_hedge_pm,
        "best_make_k_hedge_pm_net": best_make_k_hedge_pm,
        "mm_pm_buy_hedge_k_net": mm_pm_buy_hedge_k,
        "mm_pm_sell_hedge_k_net": mm_pm_sell_hedge_k,
        "best_make_pm_hedge_k_net": best_make_pm_hedge_k,
    }
