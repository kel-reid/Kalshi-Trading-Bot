"""
Polymarket Gamma Discovery & Kalshi Event Matcher (Read-Only)

Maps active Kalshi sports markets (e.g. KXNFLGAME-26DEC10MINNE-MIN,
KXNBAGAME-26NOV29PHXUTA-PHX) to equivalent Polymarket CLOB binary markets and
resolves the exact clobTokenId corresponding to the Kalshi target outcome.
"""

import asyncio
import datetime
import json
import logging
import re
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

import certifi
import requests

logger = logging.getLogger("PolymarketDiscovery")

POLYMARKET_GAMMA_URL = "https://gamma-api.polymarket.com"

_MONTH_MAP = {
    "JAN": 1, "FEB": 2, "MAR": 3, "APR": 4, "MAY": 5, "JUN": 6,
    "JUL": 7, "AUG": 8, "SEP": 9, "OCT": 10, "NOV": 11, "DEC": 12,
}

# Canonical Kalshi team abbreviation -> matching aliases in Polymarket outcomes/questions.
TEAM_ALIASES: Dict[str, Tuple[str, ...]] = {
    # NFL
    "ARI": ("cardinals", "arizona"),
    "ATL": ("falcons", "atlanta"),
    "BAL": ("ravens", "baltimore"),
    "BUF": ("bills", "buffalo"),
    "CAR": ("panthers", "carolina"),
    "CHI": ("bears", "chicago"),
    "CIN": ("bengals", "cincinnati"),
    "CLE": ("browns", "cleveland"),
    "DAL": ("cowboys", "dallas"),
    "DEN": ("broncos", "denver"),
    "DET": ("lions", "detroit"),
    "GB": ("packers", "green bay"),
    "HOU": ("texans", "houston"),
    "IND": ("colts", "indianapolis"),
    "JAC": ("jaguars", "jacksonville"),
    "JAX": ("jaguars", "jacksonville"),
    "KC": ("chiefs", "kansas city"),
    "LA": ("rams", "los angeles rams"),
    "LAC": ("chargers", "los angeles chargers"),
    "LAR": ("rams", "los angeles rams"),
    "LV": ("raiders", "las vegas"),
    "MIA": ("dolphins", "miami"),
    "MIN": ("vikings", "minnesota"),
    "NE": ("patriots", "new england"),
    "NO": ("saints", "new orleans"),
    "NYG": ("giants", "new york giants"),
    "NYJ": ("jets", "new york jets"),
    "PHI": ("eagles", "philadelphia"),
    "PIT": ("steelers", "pittsburgh"),
    "SEA": ("seahawks", "seattle"),
    "SF": ("49ers", "san francisco"),
    "TB": ("buccaneers", "tampa bay"),
    "TEN": ("titans", "tennessee"),
    "WAS": ("commanders", "washington"),
    # NBA
    "BKN": ("nets", "brooklyn"),
    "BOS": ("celtics", "boston"),
    "CHA": ("hornets", "charlotte"),
    "GSW": ("warriors", "golden state"),
    "GS": ("warriors", "golden state"),
    "LAL": ("lakers", "los angeles lakers"),
    "MEM": ("grizzlies", "memphis"),
    "MIL": ("bucks", "milwaukee"),
    "NOP": ("pelicans", "new orleans"),
    "NYK": ("knicks", "new york knicks"),
    "OKC": ("thunder", "oklahoma city"),
    "ORL": ("magic", "orlando"),
    "PHX": ("suns", "phoenix"),
    "POR": ("trail blazers", "blazers", "portland"),
    "SAC": ("kings", "sacramento"),
    "SAS": ("spurs", "san antonio"),
    "SA": ("spurs", "san antonio"),
    "TOR": ("raptors", "toronto"),
    "UTA": ("jazz", "utah"),
}

_LEAGUE_PREFIXES = {
    "KXNFLGAME": "nfl",
    "KXNBAGAME": "nba",
    "KXMLBGAME": "mlb",
}


@dataclass(frozen=True)
class KalshiSportsTicker:
    """Parsed metadata from a Kalshi sports game ticker."""

    ticker: str
    league: str
    game_date: Optional[datetime.date]
    matchup_code: str
    target_team_code: str
    opposing_team_code: Optional[str]


@dataclass(frozen=True)
class PolymarketMatch:
    """Resolved Polymarket market and outcome token mapping for a Kalshi contract."""

    kalshi_ticker: str
    condition_id: str
    question: str
    slug: str
    target_outcome: str
    opposing_outcome: str
    target_token_id: str
    opposing_token_id: str
    game_start_time: Optional[datetime.datetime]
    end_date: Optional[datetime.datetime]
    sports_market_type: Optional[str]


def _parse_json_list(raw: Any) -> List[str]:
    """Parses Polymarket Gamma fields that may arrive as JSON strings or native lists."""
    if isinstance(raw, list):
        return [str(x) for x in raw]
    if isinstance(raw, str):
        text = raw.strip()
        if not text:
            return []
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                return [str(x) for x in parsed]
        except (ValueError, TypeError):
            return []
    return []


def _parse_iso_datetime(raw: Any) -> Optional[datetime.datetime]:
    """Parses ISO-8601 or space-separated UTC timestamps into aware UTC datetimes."""
    if not raw or not isinstance(raw, str):
        return None
    normalized = raw.strip().replace("Z", "+00:00")
    if re.match(r"^\d{4}-\d{2}-\d{2} ", normalized):
        normalized = normalized.replace(" ", "T", 1)
    if re.search(r"[+-]\d{2}$", normalized):
        normalized = f"{normalized}:00"
    try:
        dt = datetime.datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=datetime.timezone.utc)
        return dt.astimezone(datetime.timezone.utc)
    except ValueError:
        return None


def parse_kalshi_sports_ticker(ticker: str) -> Optional[KalshiSportsTicker]:
    """
    Parses a Kalshi sports moneyline ticker such as KXNFLGAME-26DEC10MINNE-MIN
    into league, date, matchup code, target team code, and opposing team code.
    """
    if not ticker or not isinstance(ticker, str):
        return None
    parts = ticker.strip().upper().split("-")
    if len(parts) < 3:
        return None
    prefix, event_part, target_team = parts[0], parts[1], parts[2]
    league = _LEAGUE_PREFIXES.get(prefix)
    if not league:
        return None

    m = re.match(r"^(\d{2})([A-Z]{3})(\d{2})([A-Z0-9]+)$", event_part)
    if not m:
        return None
    yy, mon_str, dd, matchup_code = m.groups()
    month = _MONTH_MAP.get(mon_str)
    game_date: Optional[datetime.date] = None
    if month is not None:
        try:
            game_date = datetime.date(2000 + int(yy), month, int(dd))
        except ValueError:
            game_date = None

    opposing_team: Optional[str] = None
    if matchup_code.startswith(target_team) and len(matchup_code) > len(target_team):
        opposing_team = matchup_code[len(target_team):]
    elif matchup_code.endswith(target_team) and len(matchup_code) > len(target_team):
        opposing_team = matchup_code[:-len(target_team)]

    return KalshiSportsTicker(
        ticker=ticker.strip().upper(),
        league=league,
        game_date=game_date,
        matchup_code=matchup_code,
        target_team_code=target_team,
        opposing_team_code=opposing_team,
    )


def _outcome_matches_team(outcome: str, team_code: str) -> bool:
    """Checks whether a Polymarket outcome string matches a Kalshi team code."""
    norm = outcome.strip().lower()
    if not norm:
        return False
    aliases = TEAM_ALIASES.get(team_code.upper(), ())
    for alias in aliases:
        if re.search(rf"\b{re.escape(alias)}\b", norm):
            return True
    return bool(re.search(rf"\b{re.escape(team_code.lower())}\b", norm))


def match_kalshi_to_polymarket(
    kalshi_ticker: str,
    markets: List[Dict[str, Any]],
) -> Optional[PolymarketMatch]:
    """
    Matches a Kalshi sports ticker against candidate Polymarket Gamma market dicts.
    Enforces two-sided non-draw moneyline structure, date proximity (±1 day),
    and unambiguous matching of both teams to prevent YES/NO outcome inversion.
    """
    parsed = parse_kalshi_sports_ticker(kalshi_ticker)
    if parsed is None or not parsed.opposing_team_code:
        return None

    for market in markets:
        if not isinstance(market, dict):
            continue
        if market.get("active") is False or market.get("closed") is True:
            continue

        sports_type = market.get("sportsMarketType")
        if sports_type is not None and str(sports_type).lower() != "moneyline":
            continue

        slug = str(market.get("slug") or "")
        if slug.lower().endswith("-draw"):
            continue

        outcomes = _parse_json_list(market.get("outcomes"))
        token_ids = _parse_json_list(market.get("clobTokenIds"))
        if len(outcomes) != 2 or len(token_ids) != 2:
            continue
        if {o.strip().lower() for o in outcomes} == {"yes", "no"}:
            continue

        target_hits = [i for i, o in enumerate(outcomes) if _outcome_matches_team(o, parsed.target_team_code)]
        opp_hits = [i for i, o in enumerate(outcomes) if _outcome_matches_team(o, parsed.opposing_team_code)]
        if len(target_hits) != 1 or len(opp_hits) != 1 or target_hits[0] == opp_hits[0]:
            continue

        game_start = _parse_iso_datetime(market.get("gameStartTime"))
        end_date = _parse_iso_datetime(market.get("endDate"))
        ref_dt = game_start or end_date
        if parsed.game_date is not None and ref_dt is not None:
            if abs((ref_dt.date() - parsed.game_date).days) > 1:
                continue

        target_idx = target_hits[0]
        opp_idx = opp_hits[0]
        return PolymarketMatch(
            kalshi_ticker=parsed.ticker,
            condition_id=str(market.get("conditionId") or ""),
            question=str(market.get("question") or ""),
            slug=slug,
            target_outcome=outcomes[target_idx],
            opposing_outcome=outcomes[opp_idx],
            target_token_id=token_ids[target_idx],
            opposing_token_id=token_ids[opp_idx],
            game_start_time=game_start,
            end_date=end_date,
            sports_market_type=str(sports_type) if sports_type is not None else None,
        )

    return None


def _fetch_league_tag_id(league: str, timeout: float = 10.0) -> Optional[int]:
    """Resolves Polymarket Gamma primaryTagId for a given sport slug (e.g. 'nfl', 'nba')."""
    try:
        resp = requests.get(
            f"{POLYMARKET_GAMMA_URL}/sports",
            timeout=timeout,
            verify=certifi.where(),
        )
        if resp.status_code != 200:
            return None
        sports = resp.json()
        if not isinstance(sports, list):
            return None
        for entry in sports:
            if isinstance(entry, dict) and str(entry.get("sport") or "").lower() == league.lower():
                tag_id = entry.get("primaryTagId")
                return int(tag_id) if tag_id is not None else None
    except Exception as exc:
        logger.warning(f"Failed to fetch Polymarket sports metadata: {exc}")
    return None


def discover_polymarket_match(
    kalshi_ticker: str,
    limit: int = 100,
    timeout: float = 10.0,
) -> Optional[PolymarketMatch]:
    """
    Synchronously queries Polymarket Gamma API to find the matching moneyline market
    and clobTokenId for a given Kalshi sports ticker.
    """
    parsed = parse_kalshi_sports_ticker(kalshi_ticker)
    if parsed is None:
        return None

    params: Dict[str, Any] = {
        "active": "true",
        "closed": "false",
        "sports_market_types": "moneyline",
        "limit": limit,
    }
    tag_id = _fetch_league_tag_id(parsed.league, timeout=timeout)
    if tag_id is not None:
        params["tag_id"] = tag_id

    try:
        resp = requests.get(
            f"{POLYMARKET_GAMMA_URL}/markets",
            params=params,
            timeout=timeout,
            verify=certifi.where(),
        )
        if resp.status_code != 200:
            logger.warning(f"Polymarket Gamma /markets returned {resp.status_code}")
            return None
        markets = resp.json()
        if not isinstance(markets, list):
            return None
        return match_kalshi_to_polymarket(kalshi_ticker, markets)
    except Exception as exc:
        logger.warning(f"Polymarket discovery failed for {kalshi_ticker}: {exc}")
        return None


async def discover_polymarket_match_async(
    kalshi_ticker: str,
    limit: int = 100,
    timeout: float = 10.0,
) -> Optional[PolymarketMatch]:
    """Async wrapper around discover_polymarket_match."""
    return await asyncio.to_thread(
        discover_polymarket_match,
        kalshi_ticker,
        limit=limit,
        timeout=timeout,
    )
