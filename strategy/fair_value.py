"""
Hybrid Fair-Value Blending Engine

Combines Kalshi orderbook midpoint with an external Polymarket CLOB anchor
(microprice or midpoint) using smooth staleness and spread-width decay.
Automatically falls back to pure Kalshi mid (weight = 0.0) whenever the
external anchor is missing, stale, wide-spread, or invalid.
"""

import math
from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from typing import Any, Optional, Sequence


@dataclass(frozen=True)
class FairValueEstimate:
    """Result of blending Kalshi mid with an optional external Polymarket anchor."""

    kalshi_mid_cents: float
    fair_value_cents: float
    anchor_price_cents: Optional[float]
    effective_weight: float
    reason: str


@dataclass(frozen=True)
class ShieldResult:
    """Result of applying the Polymarket asymmetric stale-side adverse-selection shield."""

    bid: Optional[int]
    ask: Optional[int]
    action: str
    divergence_cents: float
    min_safe_ask: Optional[int] = None
    max_safe_bid: Optional[int] = None


@dataclass(frozen=True)
class DecimalShieldResult:
    """Sub-cent Decimal result of applying an asymmetric stale-side shield (e.g., Kalshi -> PM-US)."""

    bid: Optional[Decimal]
    ask: Optional[Decimal]
    action: str
    divergence_cents: float
    min_safe_ask: Optional[Decimal] = None
    max_safe_bid: Optional[Decimal] = None


def compute_orderbook_microprice(
    best_bid: Optional[Sequence[Any]],
    best_ask: Optional[Sequence[Any]],
    max_shift_cents: Optional[float] = 1.5,
) -> Optional[float]:
    """
    Computes L1 volume-imbalance-weighted microprice in cents:
        micro = (bid_price * ask_qty + ask_price * bid_qty) / (bid_qty + ask_qty)

    When bid_qty == ask_qty, microprice equals the exact arithmetic midpoint.
    When ask_qty >> bid_qty (heavy selling pressure), microprice shifts toward
    the bid; when bid_qty >> ask_qty (heavy buying pressure), it shifts toward
    the ask. Optionally caps the shift from raw midpoint by ``max_shift_cents``
    to prevent wide illiquid spreads from overreacting to small L1 dust orders.
    """
    if not best_bid or not best_ask or len(best_bid) < 1 or len(best_ask) < 1:
        return None
    try:
        bid_p = float(best_bid[0])
        ask_p = float(best_ask[0])
    except (ValueError, TypeError):
        return None
    if not (math.isfinite(bid_p) and math.isfinite(ask_p)):
        return None

    raw_mid = (bid_p + ask_p) / 2.0
    if bid_p > ask_p:
        return round(raw_mid, 4)

    bid_q: Optional[float] = None
    ask_q: Optional[float] = None
    if len(best_bid) >= 2 and len(best_ask) >= 2:
        try:
            if not isinstance(best_bid[1], bool) and not isinstance(best_ask[1], bool):
                bid_q = float(best_bid[1])
                ask_q = float(best_ask[1])
        except (ValueError, TypeError):
            bid_q = None
            ask_q = None

    if (
        bid_q is None
        or ask_q is None
        or not math.isfinite(bid_q)
        or not math.isfinite(ask_q)
        or bid_q <= 0.0
        or ask_q <= 0.0
    ):
        return round(raw_mid, 4)

    raw_micro = (bid_p * ask_q + ask_p * bid_q) / (bid_q + ask_q)
    if max_shift_cents is not None:
        try:
            cap = float(max_shift_cents)
        except (ValueError, TypeError):
            cap = None
        if cap is not None and math.isfinite(cap) and cap >= 0.0:
            shift = max(-cap, min(cap, raw_micro - raw_mid))
            raw_micro = raw_mid + shift

    clamped = max(bid_p, min(ask_p, raw_micro))
    return round(clamped, 4)


def apply_polymarket_stale_side_shield(
    optimal_bid: Optional[int],
    optimal_ask: Optional[int],
    kalshi_ref_cents: float,
    fair_value_estimate: Optional[FairValueEstimate],
    inventory: int = 0,
    widen_threshold_cents: float = 1.5,
    pull_threshold_cents: float = 3.0,
    buffer_cents: float = 1.5,
    shadow_mode: bool = False,
) -> ShieldResult:
    """
    Asymmetrically protects resting quotes when a fresh, tight Polymarket anchor
    diverges materially from Kalshi's reference price:

    - Positive divergence (Polymarket > Kalshi): our ASK is stale/exposed.
      * >= pull_threshold_cents: pull ASK completely if flat/short (inventory <= 0);
        if long (inventory > 0), ratchet exit ASK above ``anchor + buffer_cents``.
      * >= widen_threshold_cents: widen ASK to at least ``ceil(anchor + buffer_cents)``.
    - Negative divergence (Polymarket < Kalshi): our BID is stale/exposed.
      * <= -pull_threshold_cents: pull BID completely if flat/long (inventory >= 0);
        if short (inventory < 0), ratchet covering BID below ``anchor - buffer_cents``.
      * <= -widen_threshold_cents: widen BID to at most ``floor(anchor - buffer_cents)``.

    Strictly inactive in shadow mode or whenever the Polymarket anchor is missing,
    stale, wide-spread, or carries zero effective weight. Only ever moves quotes
    further away from crossing (ask up, bid down) or pulls them to None.
    """
    if (
        shadow_mode
        or fair_value_estimate is None
        or fair_value_estimate.reason != "blended"
        or fair_value_estimate.effective_weight <= 0.0
        or fair_value_estimate.anchor_price_cents is None
        or not math.isfinite(fair_value_estimate.anchor_price_cents)
        or not math.isfinite(kalshi_ref_cents)
    ):
        return ShieldResult(
            bid=optimal_bid,
            ask=optimal_ask,
            action="none",
            divergence_cents=0.0,
        )

    widen_th = max(0.0, float(widen_threshold_cents)) if math.isfinite(widen_threshold_cents) else 0.0
    pull_th = max(0.0, float(pull_threshold_cents)) if math.isfinite(pull_threshold_cents) else 0.0
    buf = max(0.0, float(buffer_cents)) if math.isfinite(buffer_cents) else 0.0

    if widen_th <= 0.0 and pull_th <= 0.0:
        return ShieldResult(
            bid=optimal_bid,
            ask=optimal_ask,
            action="none",
            divergence_cents=0.0,
        )

    anchor = fair_value_estimate.anchor_price_cents
    divergence = round(anchor - kalshi_ref_cents, 4)

    # Positive divergence: Polymarket is higher -> ASK is exposed to sniping
    if divergence > 0.0 and optimal_ask is not None:
        if pull_th > 0.0 and divergence >= pull_th:
            min_safe_ask = min(99, math.ceil(anchor + buf))
            if inventory <= 0:
                return ShieldResult(
                    bid=optimal_bid,
                    ask=None,
                    action="pull_ask",
                    divergence_cents=divergence,
                    min_safe_ask=min_safe_ask,
                )
            safe_ask = max(optimal_ask, min_safe_ask)
            if safe_ask > optimal_ask:
                return ShieldResult(
                    bid=optimal_bid,
                    ask=safe_ask,
                    action="ratchet_exit_ask",
                    divergence_cents=divergence,
                    min_safe_ask=min_safe_ask,
                )
            return ShieldResult(
                bid=optimal_bid,
                ask=optimal_ask,
                action="none",
                divergence_cents=divergence,
                min_safe_ask=min_safe_ask,
            )

        if widen_th > 0.0 and divergence >= widen_th:
            min_safe_ask = min(99, math.ceil(anchor + buf))
            safe_ask = max(optimal_ask, min_safe_ask)
            if safe_ask > optimal_ask:
                return ShieldResult(
                    bid=optimal_bid,
                    ask=safe_ask,
                    action="widen_ask",
                    divergence_cents=divergence,
                    min_safe_ask=min_safe_ask,
                )
            return ShieldResult(
                bid=optimal_bid,
                ask=optimal_ask,
                action="none",
                divergence_cents=divergence,
                min_safe_ask=min_safe_ask,
            )

    # Negative divergence: Polymarket is lower -> BID is exposed to toxic dumps
    elif divergence < 0.0 and optimal_bid is not None:
        abs_div = abs(divergence)
        if pull_th > 0.0 and abs_div >= pull_th:
            max_safe_bid = max(1, math.floor(anchor - buf))
            if inventory >= 0:
                return ShieldResult(
                    bid=None,
                    ask=optimal_ask,
                    action="pull_bid",
                    divergence_cents=divergence,
                    max_safe_bid=max_safe_bid,
                )
            safe_bid = min(optimal_bid, max_safe_bid)
            if safe_bid < optimal_bid:
                return ShieldResult(
                    bid=safe_bid,
                    ask=optimal_ask,
                    action="ratchet_exit_bid",
                    divergence_cents=divergence,
                    max_safe_bid=max_safe_bid,
                )
            return ShieldResult(
                bid=optimal_bid,
                ask=optimal_ask,
                action="none",
                divergence_cents=divergence,
                max_safe_bid=max_safe_bid,
            )

        if widen_th > 0.0 and abs_div >= widen_th:
            max_safe_bid = max(1, math.floor(anchor - buf))
            safe_bid = min(optimal_bid, max_safe_bid)
            if safe_bid < optimal_bid:
                return ShieldResult(
                    bid=safe_bid,
                    ask=optimal_ask,
                    action="widen_bid",
                    divergence_cents=divergence,
                    max_safe_bid=max_safe_bid,
                )
            return ShieldResult(
                bid=optimal_bid,
                ask=optimal_ask,
                action="none",
                divergence_cents=divergence,
                max_safe_bid=max_safe_bid,
            )

    return ShieldResult(
        bid=optimal_bid,
        ask=optimal_ask,
        action="none",
        divergence_cents=divergence,
    )


def apply_decimal_stale_side_shield(
    optimal_bid: Optional[Decimal],
    optimal_ask: Optional[Decimal],
    local_ref_cents: float,
    fair_value_estimate: Optional[FairValueEstimate],
    *,
    tick_size: Decimal = Decimal("0.001"),
    net_position: Decimal = Decimal("0"),
    widen_threshold_cents: float = 1.0,
    pull_threshold_cents: float = 1.5,
    buffer_cents: float = 1.0,
    shadow_mode: bool = False,
) -> DecimalShieldResult:
    """
    Sub-cent Decimal mirror of `apply_polymarket_stale_side_shield` for Polymarket US
    quoting anchored to a faster external leader (Kalshi):

    - Positive divergence (external anchor > local_ref_cents): our ASK is stale/exposed.
      * >= pull_threshold_cents: pull ASK to None if flat/short (net_position <= 0);
        if long (net_position > 0), ratchet exit ASK up to >= ceil_tick(anchor + buffer).
      * >= widen_threshold_cents: widen ASK up to >= ceil_tick(anchor + buffer).
    - Negative divergence (external anchor < local_ref_cents): our BID is stale/exposed.
      * <= -pull_threshold_cents: pull BID to None if flat/long (net_position >= 0);
        if short (net_position < 0), ratchet covering BID down to <= floor_tick(anchor - buffer).
      * <= -widen_threshold_cents: widen BID down to <= floor_tick(anchor - buffer).

    Strictly inactive in shadow mode or whenever the external anchor is missing, stale,
    wide-spread, or carries zero effective weight. Only ever moves quotes away from crossing
    (ask up, bid down) or pulls them to None.
    """
    if (
        shadow_mode
        or fair_value_estimate is None
        or fair_value_estimate.reason != "blended"
        or fair_value_estimate.effective_weight <= 0.0
        or fair_value_estimate.anchor_price_cents is None
        or not math.isfinite(fair_value_estimate.anchor_price_cents)
        or not math.isfinite(local_ref_cents)
        or tick_size <= Decimal("0")
        or tick_size >= Decimal("1")
    ):
        return DecimalShieldResult(
            bid=optimal_bid,
            ask=optimal_ask,
            action="none",
            divergence_cents=0.0,
        )

    widen_th = max(0.0, float(widen_threshold_cents)) if math.isfinite(widen_threshold_cents) else 0.0
    pull_th = max(0.0, float(pull_threshold_cents)) if math.isfinite(pull_threshold_cents) else 0.0
    buf = max(0.0, float(buffer_cents)) if math.isfinite(buffer_cents) else 0.0

    if widen_th <= 0.0 and pull_th <= 0.0:
        return DecimalShieldResult(
            bid=optimal_bid,
            ask=optimal_ask,
            action="none",
            divergence_cents=0.0,
        )

    min_px = tick_size
    max_px = Decimal("1") - tick_size

    def _ceil_tick(cents: Decimal) -> Decimal:
        raw = cents / Decimal("100")
        q = (raw / tick_size).to_integral_value(rounding=ROUND_CEILING) * tick_size
        return max(min_px, min(max_px, q))

    def _floor_tick(cents: Decimal) -> Decimal:
        raw = cents / Decimal("100")
        q = (raw / tick_size).to_integral_value(rounding=ROUND_FLOOR) * tick_size
        return max(min_px, min(max_px, q))

    anchor = fair_value_estimate.anchor_price_cents
    anchor_dec = Decimal(str(anchor))
    buf_dec = Decimal(str(buf))
    divergence = round(anchor - local_ref_cents, 4)

    # Positive divergence: Kalshi is higher -> PM-US ASK is exposed to sniping
    if divergence > 0.0 and optimal_ask is not None:
        if pull_th > 0.0 and divergence >= pull_th:
            min_safe_ask = _ceil_tick(anchor_dec + buf_dec)
            if net_position <= Decimal("0"):
                return DecimalShieldResult(
                    bid=optimal_bid,
                    ask=None,
                    action="pull_ask",
                    divergence_cents=divergence,
                    min_safe_ask=min_safe_ask,
                )
            safe_ask = max(optimal_ask, min_safe_ask)
            if safe_ask > optimal_ask:
                return DecimalShieldResult(
                    bid=optimal_bid,
                    ask=safe_ask,
                    action="ratchet_exit_ask",
                    divergence_cents=divergence,
                    min_safe_ask=min_safe_ask,
                )
            return DecimalShieldResult(
                bid=optimal_bid,
                ask=optimal_ask,
                action="none",
                divergence_cents=divergence,
                min_safe_ask=min_safe_ask,
            )

        if widen_th > 0.0 and divergence >= widen_th:
            min_safe_ask = _ceil_tick(anchor_dec + buf_dec)
            safe_ask = max(optimal_ask, min_safe_ask)
            if safe_ask > optimal_ask:
                return DecimalShieldResult(
                    bid=optimal_bid,
                    ask=safe_ask,
                    action="widen_ask",
                    divergence_cents=divergence,
                    min_safe_ask=min_safe_ask,
                )
            return DecimalShieldResult(
                bid=optimal_bid,
                ask=optimal_ask,
                action="none",
                divergence_cents=divergence,
                min_safe_ask=min_safe_ask,
            )

    # Negative divergence: Kalshi is lower -> PM-US BID is exposed to toxic dumps
    elif divergence < 0.0 and optimal_bid is not None:
        abs_div = abs(divergence)
        if pull_th > 0.0 and abs_div >= pull_th:
            max_safe_bid = _floor_tick(anchor_dec - buf_dec)
            if net_position >= Decimal("0"):
                return DecimalShieldResult(
                    bid=None,
                    ask=optimal_ask,
                    action="pull_bid",
                    divergence_cents=divergence,
                    max_safe_bid=max_safe_bid,
                )
            safe_bid = min(optimal_bid, max_safe_bid)
            if safe_bid < optimal_bid:
                return DecimalShieldResult(
                    bid=safe_bid,
                    ask=optimal_ask,
                    action="ratchet_exit_bid",
                    divergence_cents=divergence,
                    max_safe_bid=max_safe_bid,
                )
            return DecimalShieldResult(
                bid=optimal_bid,
                ask=optimal_ask,
                action="none",
                divergence_cents=divergence,
                max_safe_bid=max_safe_bid,
            )

        if widen_th > 0.0 and abs_div >= widen_th:
            max_safe_bid = _floor_tick(anchor_dec - buf_dec)
            safe_bid = min(optimal_bid, max_safe_bid)
            if safe_bid < optimal_bid:
                return DecimalShieldResult(
                    bid=safe_bid,
                    ask=optimal_ask,
                    action="widen_bid",
                    divergence_cents=divergence,
                    max_safe_bid=max_safe_bid,
                )
            return DecimalShieldResult(
                bid=optimal_bid,
                ask=optimal_ask,
                action="none",
                divergence_cents=divergence,
                max_safe_bid=max_safe_bid,
            )

    return DecimalShieldResult(
        bid=optimal_bid,
        ask=optimal_ask,
        action="none",
        divergence_cents=divergence,
    )


def compute_blended_fair_value(
    kalshi_mid_cents: float,
    polymarket_book: Optional[Any],
    base_weight: float = 0.35,
    max_age_seconds: float = 3.0,
    max_spread_cents: float = 6.0,
    max_divergence_cents: float = 15.0,
    use_microprice: bool = True,
    now: Optional[float] = None,
) -> FairValueEstimate:
    """
    Computes a blended fair-value estimate in cents (0.0-100.0).

    The effective anchor weight decays linearly with quote age (up to
    ``max_age_seconds``) and Polymarket spread width (up to
    ``max_spread_cents``), dropping to 0.0 when either limit is exceeded.
    """
    clamped_base = max(0.0, min(1.0, float(base_weight)))
    if clamped_base <= 0.0:
        return FairValueEstimate(
            kalshi_mid_cents=kalshi_mid_cents,
            fair_value_cents=kalshi_mid_cents,
            anchor_price_cents=None,
            effective_weight=0.0,
            reason="disabled",
        )

    if polymarket_book is None:
        return FairValueEstimate(
            kalshi_mid_cents=kalshi_mid_cents,
            fair_value_cents=kalshi_mid_cents,
            anchor_price_cents=None,
            effective_weight=0.0,
            reason="no_anchor",
        )

    anchor = (
        getattr(polymarket_book, "microprice_cents", None)
        if use_microprice
        else getattr(polymarket_book, "mid_cents", None)
    )
    if anchor is None:
        anchor = getattr(polymarket_book, "mid_cents", None)

    if anchor is None or not math.isfinite(anchor) or anchor < 1.0 or anchor > 99.0:
        return FairValueEstimate(
            kalshi_mid_cents=kalshi_mid_cents,
            fair_value_cents=kalshi_mid_cents,
            anchor_price_cents=None,
            effective_weight=0.0,
            reason="invalid_anchor",
        )

    age = polymarket_book.age_seconds(now=now)
    if not math.isfinite(age) or max_age_seconds <= 0.0 or age > max_age_seconds:
        return FairValueEstimate(
            kalshi_mid_cents=kalshi_mid_cents,
            fair_value_cents=kalshi_mid_cents,
            anchor_price_cents=anchor,
            effective_weight=0.0,
            reason="stale",
        )

    spread = getattr(polymarket_book, "spread_cents", None)
    if spread is None or not math.isfinite(spread) or max_spread_cents <= 0.0 or spread > max_spread_cents:
        return FairValueEstimate(
            kalshi_mid_cents=kalshi_mid_cents,
            fair_value_cents=kalshi_mid_cents,
            anchor_price_cents=anchor,
            effective_weight=0.0,
            reason="wide_spread",
        )

    age_factor = max(0.0, min(1.0, 1.0 - (age / max_age_seconds)))
    spread_factor = max(0.0, min(1.0, 1.0 - (spread / max_spread_cents)))
    effective_weight = max(0.0, min(1.0, clamped_base * age_factor * spread_factor))

    delta = anchor - kalshi_mid_cents
    if max_divergence_cents > 0.0:
        delta = max(-max_divergence_cents, min(max_divergence_cents, delta))

    blended = round(kalshi_mid_cents + (effective_weight * delta), 4)
    return FairValueEstimate(
        kalshi_mid_cents=kalshi_mid_cents,
        fair_value_cents=blended,
        anchor_price_cents=anchor,
        effective_weight=round(effective_weight, 6),
        reason="blended",
    )
