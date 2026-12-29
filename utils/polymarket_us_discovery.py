"""
Polymarket US Sports Market Discovery Utility.

Queries the public Polymarket US gateway (gateway.polymarket.us) to discover,
filter, and rank active sports prediction markets (NBA, NFL, NHL, MLB, NCAA)
by expiry window, liquidity/volume, and BBO quality for Avellaneda-Stoikov quoting.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import datetime
from decimal import Decimal, InvalidOperation
import logging
import re
from typing import Any, Dict, List, Optional, Sequence, Tuple

from data.cross_venue_shadow import PolymarketUSMatch
from execution.polymarket_us_client import PolymarketUSClient
from utils.polymarket_discovery import _outcome_matches_team, parse_kalshi_sports_ticker

logger = logging.getLogger("PolymarketUSDiscovery")

_SLUG_LEAGUE_ALIASES = {
    "nba": "nba",
    "nfl": "nfl",
    "nhl": "nhl",
    "mlb": "mlb",
    "ncaab": "ncaab",
    "cbb": "ncaab",
    "ncaaf": "ncaaf",
    "cfb": "ncaaf",
}

_EXCLUDED_LEAGUE_PATTERN = re.compile(
    r"(?<![a-z0-9])(?:wcbb|wnba|ncaaw|wbb|nwsl|pwhl)(?![a-z0-9])|\bwomen'?s\b",
    re.IGNORECASE,
)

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
    """
    Classifies a Polymarket US market/event into a supported sports league code, or None.

    Parses Polymarket US's structured slug prefix (`aec-<league>-<away>-<home>-<date>`)
    strictly before any substring fallback so team abbreviations inside other sports
    (e.g. `aec-wcbb-tarl-nfl-2026-12-29` for North Florida in women's college basketball)
    never collide with NFL/NBA/etc. Explicitly excludes women's basketball (`wcbb`, `wnba`,
    `ncaaw`, `wbb`) and other unsupported leagues.
    """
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
    if _EXCLUDED_LEAGUE_PATTERN.search(haystack):
        return None

    slug_norm = (slug or "").strip().lower()
    if slug_norm:
        slug_parts = [p for p in slug_norm.split("-") if p]
        # Structured Polymarket US sports slugs: aec-<league>-<away>-<home>-<date>
        if len(slug_parts) >= 2 and slug_parts[0] == "aec":
            return _SLUG_LEAGUE_ALIASES.get(slug_parts[1])
        # Direct league-prefixed slugs (e.g. nba-..., nfl-..., wcbb-...)
        if len(slug_parts) >= 2 and slug_parts[0] in _SLUG_LEAGUE_ALIASES:
            return _SLUG_LEAGUE_ALIASES[slug_parts[0]]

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


def _compact_market_raw(mkt: Dict[str, Any]) -> Dict[str, Any]:
    """
    Retains only the minimal market metadata required by downstream matchers
    (`slug`, `feeCoefficient`, and stripped `marketSides`), discarding multi-KB
    icon URLs, RFQ configs, and provider arrays to keep discovery RAM tiny.
    """
    compact: Dict[str, Any] = {}
    if "slug" in mkt:
        compact["slug"] = mkt["slug"]
    if "feeCoefficient" in mkt:
        compact["feeCoefficient"] = mkt["feeCoefficient"]
    raw_sides = mkt.get("marketSides")
    if isinstance(raw_sides, list) and all(isinstance(side, dict) for side in raw_sides):
        compact_sides: List[Dict[str, Any]] = []
        for side in raw_sides:
            entry: Dict[str, Any] = {
                "description": side.get("description"),
                "long": side.get("long"),
            }
            team = side.get("team")
            if isinstance(team, dict):
                entry["team"] = {
                    k: team[k]
                    for k in ("name", "alias", "safeName", "displayAbbreviation", "abbreviation")
                    if k in team
                }
            compact_sides.append(entry)
        compact["marketSides"] = compact_sides
    return compact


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
            # Also inspect structured team.league metadata on marketSides so unsupported
            # leagues (e.g., wcbb / wnba) are rejected even if absent from title/tags.
            side_leagues: List[str] = []
            raw_sides = mkt.get("marketSides")
            if isinstance(raw_sides, list):
                for side in raw_sides:
                    if isinstance(side, dict):
                        team = side.get("team")
                        if isinstance(team, dict) and team.get("league"):
                            side_leagues.append(str(team["league"]).strip())
            combined_category = " ".join(
                p for p in [str(mkt.get("category") or event_category).strip(), *side_leagues] if p
            )
            league = classify_sports_league(
                slug=slug,
                title=f"{event_title} {title}",
                category=combined_category,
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
                    raw=_compact_market_raw(mkt),
                )
            )

    return candidates


def rank_polymarket_us_markets(
    candidates: Sequence[PolymarketUSMarketCandidate],
    *,
    max_results: int = 5,
    imminent_hours: float = 4.0,
    same_day_hours: float = 18.0,
    stale_start_hours: float = 8.0,
    min_midpoint: Decimal = Decimal("0.25"),
    max_midpoint: Decimal = Decimal("0.75"),
    max_spread: Decimal = Decimal("0.15"),
    require_bbo: bool = False,
    now: Optional[datetime.datetime] = None,
) -> List[PolymarketUSMarketCandidate]:
    """
    Filters candidates by BBO health (when BBO is populated or require_bbo=True) and ranks
    them prioritizing live/imminent games (started within stale_start_hours or starting
    within imminent_hours) ahead of later same-day games (<= same_day_hours) and distant
    or long-past games, then by highest liquidity and volume within each urgency tier.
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

    resolved_same_day = max(float(imminent_hours), float(same_day_hours))

    def _sort_key(c: PolymarketUSMarketCandidate):
        if c.game_start_time is not None:
            start_dt = c.game_start_time
            if start_dt.tzinfo is None:
                start_dt = start_dt.replace(tzinfo=datetime.timezone.utc)
            start_delta = (start_dt - ref_now).total_seconds() / 3600.0
            hours_away = max(0.0, start_delta)
            if -float(stale_start_hours) <= start_delta <= float(imminent_hours):
                urgency = 0
            elif float(imminent_hours) < start_delta <= resolved_same_day:
                urgency = 1
            else:
                urgency = 2
        elif c.end_time is not None:
            end_dt = c.end_time
            if end_dt.tzinfo is None:
                end_dt = end_dt.replace(tzinfo=datetime.timezone.utc)
            hours_away = max(0.0, (end_dt - ref_now).total_seconds() / 3600.0)
            if hours_away <= float(imminent_hours):
                urgency = 0
            elif hours_away <= resolved_same_day:
                urgency = 1
            else:
                urgency = 2
        else:
            hours_away = 1e9
            urgency = 2
        return (urgency, -float(c.liquidity_dollars), -float(c.volume_dollars), hours_away, c.slug)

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
    candidates: List[PolymarketUSMarketCandidate] = []
    seen_slugs = set()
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
        # Stream-filter each page immediately so raw event JSON is never accumulated across all pages
        for cand in extract_markets_from_events(
            page,
            leagues=leagues,
            min_minutes_to_expiry=min_minutes_to_expiry,
            max_hours_to_expiry=max_hours_to_expiry,
            moneyline_only=moneyline_only,
            now=now,
        ):
            if cand.slug not in seen_slugs:
                seen_slugs.add(cand.slug)
                candidates.append(cand)
        if len(page) < resolved_page_size:
            break

    # Pre-rank up to the full max_bbo_probes budget so finished/extreme-mid games cannot
    # exhaust a narrow shortlist; BBO probing still early-stops as soon as `limit` healthy
    # candidates are confirmed, avoiding extra HTTP calls in the common case.
    probe_limit = max(limit, max_bbo_probes)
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


def _extract_pm_us_side_text(side: Dict[str, Any]) -> Tuple[str, str]:
    """
    Returns (display_label, matching_haystack) for a Polymarket US `marketSides` entry.
    Combines description and nested `team` metadata (name, alias, safeName, abbreviations).
    """
    parts: List[str] = []
    desc = str(side.get("description") or "").strip()
    if desc:
        parts.append(desc)
    team = side.get("team")
    label = desc
    if isinstance(team, dict):
        for key in ("name", "alias", "safeName", "displayAbbreviation", "abbreviation"):
            val = str(team.get(key) or "").strip()
            if val:
                parts.append(val)
        label = str(team.get("name") or team.get("safeName") or desc or "").strip()
    return label, " ".join(parts)


def match_kalshi_to_polymarket_us(
    kalshi_ticker: str,
    candidates: Sequence[PolymarketUSMarketCandidate],
) -> Optional[PolymarketUSMatch]:
    """
    Matches a Kalshi sports moneyline ticker (e.g. KXNBAGAME-26DEC27ATLSAS-ATL) to an
    equivalent Polymarket US moneyline candidate using explicit `marketSides` (`long: true/false`)
    metadata, league-scoped team aliases, and ±1 day date proximity.

    Fails closed (returns None) if `marketSides` lacks an unambiguous long/short pair,
    if either team fails to match uniquely, or if multiple candidates match.
    """
    parsed = parse_kalshi_sports_ticker(kalshi_ticker)
    if parsed is None or not parsed.opposing_team_code or parsed.game_date is None:
        return None

    matches: List[PolymarketUSMatch] = []
    for cand in candidates:
        if cand.league.lower() != parsed.league.lower():
            continue

        raw_sides = cand.raw.get("marketSides") if isinstance(cand.raw, dict) else None
        if not isinstance(raw_sides, list) or len(raw_sides) != 2:
            continue

        long_sides = [s for s in raw_sides if isinstance(s, dict) and s.get("long") is True]
        short_sides = [s for s in raw_sides if isinstance(s, dict) and s.get("long") is False]
        if len(long_sides) != 1 or len(short_sides) != 1:
            continue

        long_label, long_text = _extract_pm_us_side_text(long_sides[0])
        short_label, short_text = _extract_pm_us_side_text(short_sides[0])
        if not long_text or not short_text:
            continue

        long_is_target = _outcome_matches_team(long_text, parsed.target_team_code, league=parsed.league)
        short_is_target = _outcome_matches_team(short_text, parsed.target_team_code, league=parsed.league)
        long_is_opp = _outcome_matches_team(long_text, parsed.opposing_team_code, league=parsed.league)
        short_is_opp = _outcome_matches_team(short_text, parsed.opposing_team_code, league=parsed.league)

        # Require exact opposite-side matching with zero ambiguity
        if long_is_target and short_is_opp and not short_is_target and not long_is_opp:
            target_is_long = True
        elif short_is_target and long_is_opp and not long_is_target and not short_is_opp:
            target_is_long = False
        else:
            continue

        ref_dt = cand.game_start_time or cand.end_time
        if ref_dt is None or abs((ref_dt.date() - parsed.game_date).days) > 1:
            continue

        raw_fee = cand.raw.get("feeCoefficient") if isinstance(cand.raw, dict) else None
        try:
            fee_coeff = float(raw_fee) if raw_fee is not None and not isinstance(raw_fee, bool) else 0.0695
        except (ValueError, TypeError):
            fee_coeff = 0.0695

        matches.append(
            PolymarketUSMatch(
                kalshi_ticker=parsed.ticker,
                pm_slug=cand.slug,
                league=cand.league,
                target_is_long=target_is_long,
                long_team=long_label,
                short_team=short_label,
                tick_size=cand.tick_size,
                fee_coefficient=fee_coeff,
                game_start_time=cand.game_start_time,
                end_time=cand.end_time,
            )
        )

    if len(matches) != 1:
        return None
    return matches[0]


def discover_polymarket_us_matches(
    client: Optional[PolymarketUSClient],
    kalshi_tickers: Sequence[str],
    *,
    gateway_base_url: Optional[str] = None,
    min_minutes_to_expiry: int = 0,
    max_hours_to_expiry: Optional[float] = 168.0,
    now: Optional[datetime.datetime] = None,
) -> Dict[str, PolymarketUSMatch]:
    """
    Performs a single paginated Polymarket US discovery scan across the leagues present in
    `kalshi_tickers` and returns `{kalshi_ticker: PolymarketUSMatch}` for unambiguous matches.
    Uses a strictly read-only public gateway client when `client` is None.
    """
    needed_leagues = sorted(
        {
            parsed.league
            for t in kalshi_tickers
            for parsed in (parse_kalshi_sports_ticker(t),)
            if parsed is not None
        }
    )
    if not needed_leagues:
        return {}

    resolved_client = client or PolymarketUSClient(
        auth=None,
        gateway_base_url=gateway_base_url or "https://gateway.polymarket.us",
    )

    candidates = discover_polymarket_us_markets(
        resolved_client,
        leagues=needed_leagues,
        limit=200,
        min_minutes_to_expiry=min_minutes_to_expiry,
        max_hours_to_expiry=max_hours_to_expiry,
        moneyline_only=True,
        enrich_bbo=False,
        now=now,
    )
    matched: Dict[str, PolymarketUSMatch] = {}
    for ticker in kalshi_tickers:
        match = match_kalshi_to_polymarket_us(ticker, candidates)
        if match is not None:
            matched[ticker] = match
    return matched


async def discover_polymarket_us_matches_async(
    client: Optional[PolymarketUSClient],
    kalshi_tickers: Sequence[str],
    *,
    gateway_base_url: Optional[str] = None,
    min_minutes_to_expiry: int = 0,
    max_hours_to_expiry: Optional[float] = 168.0,
    now: Optional[datetime.datetime] = None,
) -> Dict[str, PolymarketUSMatch]:
    """Async wrapper around discover_polymarket_us_matches."""
    return await asyncio.to_thread(
        discover_polymarket_us_matches,
        client,
        kalshi_tickers,
        gateway_base_url=gateway_base_url,
        min_minutes_to_expiry=min_minutes_to_expiry,
        max_hours_to_expiry=max_hours_to_expiry,
        now=now,
    )


def fetch_polymarket_us_top_of_book(
    slug: str,
    *,
    client: Optional[PolymarketUSClient] = None,
    gateway_base_url: Optional[str] = None,
) -> Optional[Tuple[float, float, float, float]]:
    """
    Read-only public REST top-of-book fetch returning
    `(best_bid_cents, best_ask_cents, best_bid_size, best_ask_size)` or None.
    """
    resolved_client = client or PolymarketUSClient(
        auth=None,
        gateway_base_url=gateway_base_url or "https://gateway.polymarket.us",
    )
    book = resolved_client.get_orderbook(slug)
    if (
        book is None
        or book.best_bid is None
        or book.best_ask is None
        or book.best_bid >= book.best_ask
    ):
        return None
    top_b = max(book.bids, key=lambda lvl: lvl.price_dollars) if book.bids else None
    top_a = min(book.asks, key=lambda lvl: lvl.price_dollars) if book.asks else None
    return (
        round(float(book.best_bid * Decimal("100")), 4),
        round(float(book.best_ask * Decimal("100")), 4),
        float(top_b.quantity) if top_b is not None else 0.0,
        float(top_a.quantity) if top_a is not None else 0.0,
    )


async def fetch_polymarket_us_top_of_book_async(
    slug: str,
    *,
    client: Optional[PolymarketUSClient] = None,
    gateway_base_url: Optional[str] = None,
) -> Optional[Tuple[float, float, float, float]]:
    """Async wrapper around fetch_polymarket_us_top_of_book."""
    return await asyncio.to_thread(
        fetch_polymarket_us_top_of_book,
        slug,
        client=client,
        gateway_base_url=gateway_base_url,
    )
