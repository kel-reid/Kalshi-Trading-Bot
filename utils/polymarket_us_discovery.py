"""
Polymarket US Sports Market Discovery Utility.

Queries the public Polymarket US gateway (gateway.polymarket.us) to discover,
filter, and rank active sports prediction markets (NBA, NFL, NHL, MLB, NCAA)
by expiry window, liquidity/volume, and BBO quality for Avellaneda-Stoikov quoting.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import datetime
from decimal import Decimal, InvalidOperation
import logging
import re
from typing import Any, Dict, List, Optional, Sequence

from execution.polymarket_us_client import PolymarketUSClient

logger = logging.getLogger("PolymarketUSDiscovery")

_LEAGUE_PATTERNS = {
    "nba": re.compile(r"(?<![a-z0-9])nba(?![a-z0-9])", re.IGNORECASE),
    "nfl": re.compile(r"(?<![a-z0-9])nfl(?![a-z0-9])", re.IGNORECASE),
    "nhl": re.compile(r"(?<![a-z0-9])nhl(?![a-z0-9])", re.IGNORECASE),
    "mlb": re.compile(r"(?<![a-z0-9])mlb(?![a-z0-9])", re.IGNORECASE),
    "ncaab": re.compile(r"(?<![a-z0-9])(?:ncaab|cbb)(?![a-z0-9])", re.IGNORECASE),
    "ncaaf": re.compile(r"(?<![a-z0-9])(?:ncaaf|cfb)(?![a-z0-9])", re.IGNORECASE),
}

_ACTIVE_STATUSES = {
    "open",
    "active",
    "trading",
    "market_status_open",
    "market_status_active",
    "market_status_trading",
}


_MONEYLINE_MARKET_TYPES = {
    "moneyline",
    "sports_market_type_moneyline",
    "basketball_team_full_game_winner",
    "football_team_full_game_winner",
    "hockey_team_full_game_winner",
    "baseball_team_full_game_winner",
}


@dataclass
class PolymarketUSMarketCandidate:
    """Normalized Polymarket US market candidate returned by discovery."""

    slug: str
    title: str
    league: str
    end_time: Optional[datetime.datetime] = None
    game_start_time: Optional[datetime.datetime] = None
    tick_size: Decimal = Decimal("0.01")
    volume_dollars: Decimal = Decimal("0")
    liquidity_dollars: Decimal = Decimal("0")
    best_bid: Optional[Decimal] = None
    best_ask: Optional[Decimal] = None
    active: bool = True
    raw: Dict[str, Any] = field(default_factory=dict)

    @property
    def midpoint(self) -> Optional[Decimal]:
        if self.best_bid is not None and self.best_ask is not None:
            return (self.best_bid + self.best_ask) / Decimal("2")
        return None

    @property
    def spread_dollars(self) -> Optional[Decimal]:
        if self.best_bid is not None and self.best_ask is not None:
            return self.best_ask - self.best_bid
        return None


def _parse_decimal(raw: Any, default: Decimal = Decimal("0")) -> Decimal:
    if isinstance(raw, dict):
        raw = raw.get("value")
    if raw is None or isinstance(raw, bool):
        return default
    try:
        val = Decimal(str(raw).strip())
        return val if val.is_finite() else default
    except (InvalidOperation, ValueError, TypeError):
        return default


def _parse_iso_datetime(raw: Any) -> Optional[datetime.datetime]:
    if isinstance(raw, datetime.datetime):
        return raw if raw.tzinfo is not None else raw.replace(tzinfo=datetime.timezone.utc)
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=datetime.timezone.utc)
    return dt.astimezone(datetime.timezone.utc)


def classify_sports_league(
    slug: str,
    title: str = "",
    category: str = "",
    tags: Optional[Sequence[Any]] = None,
) -> Optional[str]:
    """Classifies a Polymarket US market/event into a sports league code, or None if non-sports."""
    tag_strs: List[str] = []
    if tags:
        for t in tags:
            if isinstance(t, str):
                tag_strs.append(t)
            elif isinstance(t, dict):
                for k in ("slug", "label", "name"):
                    if t.get(k):
                        tag_strs.append(str(t[k]))

    haystack = " ".join([slug or "", title or "", category or "", *tag_strs])
    for league, pattern in _LEAGUE_PATTERNS.items():
        if pattern.search(haystack):
            return league
    return None


def _is_market_active(market: Dict[str, Any], event: Optional[Dict[str, Any]] = None) -> bool:
    """Checks multi-value active/open predicates without rejecting vendor status variants."""
    if market.get("closed") is True or market.get("archived") is True:
        return False
    if event and (event.get("closed") is True or event.get("archived") is True):
        return False

    status = market.get("status")
    if isinstance(status, str) and status.strip():
        if status.strip().lower() not in _ACTIVE_STATUSES:
            return False

    active_flag = market.get("active")
    if active_flag is False:
        return False
    return True


def extract_markets_from_events(
    events: Sequence[Dict[str, Any]],
    *,
    leagues: Optional[Sequence[str]] = ("nba", "nfl"),
    min_minutes_to_expiry: int = 25,
    max_hours_to_expiry: Optional[float] = 72.0,
    moneyline_only: bool = False,
    now: Optional[datetime.datetime] = None,
) -> List[PolymarketUSMarketCandidate]:
    """
    Extracts and filters active sports market candidates from Polymarket US event payloads.
    Uses the earlier of event.endDate and market.endDate when both exist, because Polymarket US
    market.endDate often carries a ~14-day post-game settlement buffer while event.endDate
    tracks the actual game window.
    """
    ref_now = now or datetime.datetime.now(datetime.timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=datetime.timezone.utc)

    allowed_leagues = {lg.strip().lower() for lg in leagues if lg and lg.strip()} if leagues else None
    seen_slugs = set()
    candidates: List[PolymarketUSMarketCandidate] = []

    for event in events:
        if not isinstance(event, dict):
            continue
        event_title = str(event.get("title") or event.get("name") or "").strip()
        event_slug = str(event.get("slug") or "").strip()
        event_category = str(event.get("category") or event.get("seriesSlug") or "").strip()
        event_tags = event.get("tags") if isinstance(event.get("tags"), list) else []
        event_end = _parse_iso_datetime(
            event.get("endDate") or event.get("endTime") or event.get("closeTime") or event.get("end_date")
        )
        event_start = _parse_iso_datetime(event.get("startTime") or event.get("startDate"))

        nested = event.get("markets")
        raw_markets = nested if isinstance(nested, list) and nested else [event]

        for mkt in raw_markets:
            if not isinstance(mkt, dict):
                continue
            if not _is_market_active(mkt, event=event if mkt is not event else None):
                continue

            slug = str(mkt.get("slug") or mkt.get("marketSlug") or event_slug).strip()
            if not slug or slug in seen_slugs:
                continue

            if moneyline_only:
                mtype_v2 = str(mkt.get("sportsMarketTypeV2") or "").strip().lower()
                mtype_v1 = str(mkt.get("sportsMarketType") or "").strip().lower()
                if (mtype_v2 or mtype_v1) and (
                    mtype_v2 not in _MONEYLINE_MARKET_TYPES and mtype_v1 not in _MONEYLINE_MARKET_TYPES
                ):
                    continue

            title = str(mkt.get("question") or mkt.get("title") or event_title or slug).strip()
            league = classify_sports_league(
                slug=slug,
                title=f"{event_title} {title}",
                category=str(mkt.get("category") or event_category),
                tags=event_tags,
            )
            if league is None:
                continue
            if allowed_leagues is not None and league not in allowed_leagues:
                continue

            mkt_end = _parse_iso_datetime(
                mkt.get("endDate") or mkt.get("endTime") or mkt.get("closeTime") or mkt.get("end_date")
            )
            if event_end is not None and mkt_end is not None:
                end_time = min(event_end, mkt_end)
            else:
                end_time = event_end or mkt_end

            if end_time is None:
                if min_minutes_to_expiry > 0 or max_hours_to_expiry is not None:
                    continue
            else:
                mins_left = (end_time - ref_now).total_seconds() / 60.0
                if mins_left < float(min_minutes_to_expiry):
                    continue
                if max_hours_to_expiry is not None and mins_left > float(max_hours_to_expiry) * 60.0:
                    continue

            game_start = _parse_iso_datetime(mkt.get("gameStartTime")) or event_start
            tick_size = _parse_decimal(mkt.get("orderPriceMinTickSize"), default=Decimal("0.01"))
            if tick_size <= Decimal("0") or tick_size >= Decimal("1"):
                tick_size = Decimal("0.01")

            vol = _parse_decimal(mkt.get("volume") or mkt.get("volume24hr") or event.get("volume"))
            liq = _parse_decimal(mkt.get("liquidity") or event.get("liquidity"))

            seen_slugs.add(slug)
            candidates.append(
                PolymarketUSMarketCandidate(
                    slug=slug,
                    title=title,
                    league=league,
                    end_time=end_time,
                    game_start_time=game_start,
                    tick_size=tick_size,
                    volume_dollars=vol,
                    liquidity_dollars=liq,
                    active=True,
                    raw=mkt,
                )
            )

    return candidates


def rank_polymarket_us_markets(
    candidates: Sequence[PolymarketUSMarketCandidate],
    *,
    max_results: int = 5,
    imminent_hours: float = 18.0,
    min_midpoint: Decimal = Decimal("0.25"),
    max_midpoint: Decimal = Decimal("0.75"),
    max_spread: Decimal = Decimal("0.15"),
    require_bbo: bool = False,
    now: Optional[datetime.datetime] = None,
) -> List[PolymarketUSMarketCandidate]:
    """
    Filters candidates by BBO health (when BBO is populated or require_bbo=True) and ranks
    them prioritizing imminent games first, then highest liquidity and volume.
    """
    ref_now = now or datetime.datetime.now(datetime.timezone.utc)
    if ref_now.tzinfo is None:
        ref_now = ref_now.replace(tzinfo=datetime.timezone.utc)

    filtered: List[PolymarketUSMarketCandidate] = []
    for c in candidates:
        mid = c.midpoint
        spread = c.spread_dollars
        if mid is None or spread is None:
            if require_bbo:
                continue
        else:
            if spread < Decimal("0") or spread > max_spread:
                continue
            if mid < min_midpoint or mid > max_midpoint:
                continue
        filtered.append(c)

    def _sort_key(c: PolymarketUSMarketCandidate):
        if c.end_time is not None:
            hours_away = max(0.0, (c.end_time - ref_now).total_seconds() / 3600.0)
            is_imminent = 0 if hours_away <= imminent_hours else 1
        else:
            hours_away = 1e9
            is_imminent = 1
        return (is_imminent, -float(c.liquidity_dollars), -float(c.volume_dollars), hours_away, c.slug)

    filtered.sort(key=_sort_key)
    return filtered[: max(0, int(max_results))]


def discover_polymarket_us_markets(
    client: PolymarketUSClient,
    *,
    leagues: Sequence[str] = ("nba", "nfl"),
    limit: int = 5,
    min_minutes_to_expiry: int = 25,
    max_hours_to_expiry: Optional[float] = 72.0,
    moneyline_only: bool = False,
    enrich_bbo: bool = True,
    max_bbo_probes: int = 20,
    page_size: int = 100,
    max_event_pages: int = 25,
    now: Optional[datetime.datetime] = None,
) -> List[PolymarketUSMarketCandidate]:
    """
    End-to-end read-only discovery: paginates active events from gateway.polymarket.us,
    filters sports candidates, optionally enriches top candidates with live BBO, and ranks them.
    """
    resolved_page_size = max(1, int(page_size))
    resolved_max_pages = max(1, int(max_event_pages))
    events: List[Dict[str, Any]] = []
    for page_idx in range(resolved_max_pages):
        page = client.list_events(
            params={
                "active": "true",
                "closed": "false",
                "limit": resolved_page_size,
                "offset": page_idx * resolved_page_size,
            }
        )
        if not page:
            break
        events.extend(page)
        if len(page) < resolved_page_size:
            break

    candidates = extract_markets_from_events(
        events,
        leagues=leagues,
        min_minutes_to_expiry=min_minutes_to_expiry,
        max_hours_to_expiry=max_hours_to_expiry,
        moneyline_only=moneyline_only,
        now=now,
    )

    # Pre-rank by liquidity/volume/imminence before probing BBO so we bound HTTP calls
    probe_limit = min(max(limit, max_bbo_probes), max(limit * 2, 8))
    pre_ranked = rank_polymarket_us_markets(
        candidates,
        max_results=probe_limit,
        require_bbo=False,
        now=now,
    )

    if enrich_bbo:
        healthy_found = 0
        for cand in pre_ranked:
            try:
                bid, ask = client.get_bbo(cand.slug)
                cand.best_bid = bid
                cand.best_ask = ask
                if (
                    bid is not None
                    and ask is not None
                    and Decimal("0.25") <= (bid + ask) / Decimal("2") <= Decimal("0.75")
                    and Decimal("0") <= (ask - bid) <= Decimal("0.15")
                ):
                    healthy_found += 1
                    if healthy_found >= max(limit, 1):
                        break
            except Exception as exc:
                logger.debug("BBO lookup skipped for %s: %s", cand.slug, exc)

    return rank_polymarket_us_markets(
        pre_ranked,
        max_results=limit,
        require_bbo=enrich_bbo,
        now=now,
    )
