"""
Real-Time Fill Markout Tracker (5s / 15s / 30s Horizons)

Measures post-fill adverse selection by comparing each execution fill price
against the Kalshi orderbook arithmetic midpoint 5s, 15s, and 30s after the fill:
- BUY YES (or SELL NO): markout = mid(t + horizon) - yes_fill_price
- SELL YES (or BUY NO): markout = yes_fill_price - mid(t + horizon)

Provides volume-weighted rolling markouts for Prometheus observability and
optional adaptive spread padding when fills turn persistently toxic.
"""

from collections import deque
from dataclasses import dataclass, field
import math
import time
from typing import Deque, Dict, List, Optional, Sequence, Set, Tuple


DEFAULT_MARKOUT_HORIZONS: Tuple[float, ...] = (5.0, 15.0, 30.0)


@dataclass(frozen=True)
class MarkoutSample:
    """A single settled post-fill markout observation."""

    ticker: str
    horizon_seconds: float
    markout_cents: float
    count: float
    fill_price_cents: float
    eval_mid_cents: float
    fill_timestamp: float
    settled_timestamp: float


@dataclass
class _PendingFill:
    ticker: str
    direction: int  # +1 for long YES, -1 for short YES
    yes_fill_price: float
    count: float
    timestamp: float
    remaining_horizons: Set[float] = field(default_factory=set)


class FillMarkoutTracker:
    """
    Tracks pending fills and evaluates markouts as orderbook midpoints arrive.
    Bounded memory per market and cleanly resettable on market rotation.
    """

    def __init__(
        self,
        horizons: Sequence[float] = DEFAULT_MARKOUT_HORIZONS,
        rolling_window_size: int = 20,
        max_age_seconds: float = 1800.0,
        min_samples: int = 3,
        max_seen_ids: int = 500,
    ):
        clean_horizons = sorted(
            {
                float(h)
                for h in horizons
                if isinstance(h, (int, float)) and not isinstance(h, bool) and math.isfinite(h) and h > 0.0
            }
        )
        self.horizons: Tuple[float, ...] = tuple(clean_horizons) if clean_horizons else DEFAULT_MARKOUT_HORIZONS
        self.min_samples = max(1, int(min_samples))
        self.rolling_window_size = max(self.min_samples, int(rolling_window_size))
        self.max_age_seconds = max(30.0, float(max_age_seconds)) if math.isfinite(max_age_seconds) else 1800.0
        self._max_seen_ids = max(10, int(max_seen_ids))

        self._pending: List[_PendingFill] = []
        self._settled: Dict[float, Deque[MarkoutSample]] = {
            h: deque(maxlen=self.rolling_window_size) for h in self.horizons
        }
        self._seen_ids_order: Deque[str] = deque()
        self._seen_ids_set: Set[str] = set()

    def record_fill(
        self,
        ticker: str,
        action: str,
        side: str,
        fill_price_cents: float,
        count: float,
        timestamp: Optional[float] = None,
        fill_identity: Optional[str] = None,
    ) -> bool:
        """
        Register a fill for future markout evaluation.
        Returns True if accepted, False if malformed or duplicate.
        """
        if not isinstance(ticker, str) or not ticker.strip():
            return False
        if not isinstance(action, str) or not isinstance(side, str):
            return False
        act = action.strip().lower()
        sd = side.strip().lower()
        if act not in ("buy", "sell") or sd not in ("yes", "no"):
            return False
        if (
            isinstance(fill_price_cents, bool)
            or not isinstance(fill_price_cents, (int, float))
            or not math.isfinite(fill_price_cents)
            or fill_price_cents <= 0.0
            or fill_price_cents >= 100.0
        ):
            return False
        if (
            isinstance(count, bool)
            or not isinstance(count, (int, float))
            or not math.isfinite(count)
            or count <= 0.0
        ):
            return False

        if fill_identity is not None and isinstance(fill_identity, str) and fill_identity.strip():
            ident = fill_identity.strip()
            if ident in self._seen_ids_set:
                return False
            self._seen_ids_set.add(ident)
            self._seen_ids_order.append(ident)
            while len(self._seen_ids_order) > self._max_seen_ids:
                evicted = self._seen_ids_order.popleft()
                self._seen_ids_set.discard(evicted)

        now = (
            float(timestamp)
            if isinstance(timestamp, (int, float)) and not isinstance(timestamp, bool) and math.isfinite(timestamp)
            else time.time()
        )
        if sd == "yes":
            direction = 1 if act == "buy" else -1
            yes_price = float(fill_price_cents)
        else:
            direction = -1 if act == "buy" else 1
            yes_price = round(100.0 - float(fill_price_cents), 4)

        self._pending.append(
            _PendingFill(
                ticker=ticker.strip(),
                direction=direction,
                yes_fill_price=yes_price,
                count=float(count),
                timestamp=now,
                remaining_horizons=set(self.horizons),
            )
        )
        return True

    def on_mid_price(
        self,
        ticker: str,
        mid_price_cents: float,
        now: Optional[float] = None,
    ) -> List[MarkoutSample]:
        """
        Evaluate any pending fills for ``ticker`` whose horizon has elapsed.
        Returns the list of newly settled MarkoutSample records.
        """
        if (
            not isinstance(ticker, str)
            or not ticker.strip()
            or isinstance(mid_price_cents, bool)
            or not isinstance(mid_price_cents, (int, float))
            or not math.isfinite(mid_price_cents)
            or mid_price_cents <= 0.0
            or mid_price_cents >= 100.0
        ):
            return []

        eval_now = (
            float(now)
            if isinstance(now, (int, float)) and not isinstance(now, bool) and math.isfinite(now)
            else time.time()
        )
        clean_ticker = ticker.strip()
        settled_now: List[MarkoutSample] = []
        still_pending: List[_PendingFill] = []

        for pending in self._pending:
            if pending.ticker != clean_ticker:
                still_pending.append(pending)
                continue
            elapsed = eval_now - pending.timestamp
            due = sorted(h for h in pending.remaining_horizons if elapsed >= h)
            for h in due:
                markout = round(pending.direction * (float(mid_price_cents) - pending.yes_fill_price), 4)
                sample = MarkoutSample(
                    ticker=clean_ticker,
                    horizon_seconds=h,
                    markout_cents=markout,
                    count=pending.count,
                    fill_price_cents=pending.yes_fill_price,
                    eval_mid_cents=float(mid_price_cents),
                    fill_timestamp=pending.timestamp,
                    settled_timestamp=eval_now,
                )
                self._settled[h].append(sample)
                settled_now.append(sample)
                pending.remaining_horizons.discard(h)

            if pending.remaining_horizons:
                still_pending.append(pending)

        self._pending = still_pending
        self._prune_settled(eval_now)
        return settled_now

    def _prune_settled(self, now: float) -> None:
        cutoff = now - self.max_age_seconds
        for samples in self._settled.values():
            while samples and samples[0].settled_timestamp < cutoff:
                samples.popleft()

    def get_rolling_markout(
        self,
        horizon_seconds: float = 15.0,
        now: Optional[float] = None,
    ) -> Optional[float]:
        """
        Returns volume-weighted rolling mean markout in cents for ``horizon_seconds``,
        or None if fewer than ``min_samples`` valid samples exist within ``max_age_seconds``.
        """
        eval_now = (
            float(now)
            if isinstance(now, (int, float)) and not isinstance(now, bool) and math.isfinite(now)
            else time.time()
        )
        self._prune_settled(eval_now)
        samples = self._settled.get(float(horizon_seconds))
        if not samples or len(samples) < self.min_samples:
            return None

        total_qty = sum(s.count for s in samples)
        if total_qty <= 0.0:
            return None
        weighted_sum = sum(s.markout_cents * s.count for s in samples)
        return round(weighted_sum / total_qty, 4)

    def get_adaptive_spread_padding_cents(
        self,
        horizon_seconds: float = 15.0,
        adverse_threshold_cents: float = -1.0,
        max_padding_cents: int = 4,
        now: Optional[float] = None,
    ) -> int:
        """
        Returns integer-cent spread widening when rolling markout is worse than
        ``adverse_threshold_cents`` (e.g. -1.0c). Returns 0 when healthy or insufficient data.
        """
        if max_padding_cents <= 0:
            return 0
        rolling = self.get_rolling_markout(horizon_seconds=horizon_seconds, now=now)
        if rolling is None or rolling >= adverse_threshold_cents:
            return 0
        excess_adverse = abs(rolling - adverse_threshold_cents)
        return min(int(max_padding_cents), max(1, math.ceil(excess_adverse)))

    def pending_count(self) -> int:
        return len(self._pending)

    def settled_count(self, horizon_seconds: float = 15.0) -> int:
        samples = self._settled.get(float(horizon_seconds))
        return len(samples) if samples is not None else 0

    def reset(self) -> None:
        self._pending.clear()
        for samples in self._settled.values():
            samples.clear()
        self._seen_ids_order.clear()
        self._seen_ids_set.clear()
