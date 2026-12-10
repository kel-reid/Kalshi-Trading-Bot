"""
Hybrid Fair-Value Blending Engine

Combines Kalshi orderbook midpoint with an external Polymarket CLOB anchor
(microprice or midpoint) using smooth staleness and spread-width decay.
Automatically falls back to pure Kalshi mid (weight = 0.0) whenever the
external anchor is missing, stale, wide-spread, or invalid.
"""

import math
from dataclasses import dataclass
from typing import Any, Optional


@dataclass(frozen=True)
class FairValueEstimate:
    """Result of blending Kalshi mid with an optional external Polymarket anchor."""

    kalshi_mid_cents: float
    fair_value_cents: float
    anchor_price_cents: Optional[float]
    effective_weight: float
    reason: str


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
