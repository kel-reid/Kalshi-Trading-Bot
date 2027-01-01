"""
Sports Season Router & Seasonal Priority Matrix

Routes market discovery to the optimal in-season sports suites based on calendar dynamics.
Defines the full suites (game lines + player props) for NFL, NCAAF (College Football), NBA, and MLB.
Excludes low-liquidity leagues and penalizes distant multi-year futures.
See docs/SPORTS_SEASON_ROUTER.md for full architecture and seasonal priority calendar.
"""

import datetime
import logging
import re
from typing import List, Optional, Tuple

try:
    import zoneinfo
    ET_TZ = zoneinfo.ZoneInfo("America/New_York")
except (ImportError, Exception):  # pragma: no cover
    ET_TZ = datetime.timezone(datetime.timedelta(hours=-4))

logger = logging.getLogger("SportsRouter")


SPORTS_KEYWORDS = (
    "NFL", "MLB", "NBA", "FOOTBALL", "BASKETBALL", "BASEBALL",
    "CFB", "NCAAF", "COLLEGE FOOTBALL"
)

# Normalized school names for Power 4 (SEC, Big Ten, ACC, Big 12) + Notre Dame + Army + Navy.
NCAAF_ALLOWED_SCHOOLS = frozenset({
    # SEC
    "alabama", "alabama crimson tide", "crimson tide",
    "arkansas", "arkansas razorbacks", "razorbacks",
    "auburn", "auburn tigers",
    "florida", "florida gators", "gators",
    "georgia", "georgia bulldogs",
    "kentucky", "kentucky wildcats",
    "lsu", "louisiana state", "lsu tigers",
    "mississippi state", "mississippi st", "mississippi state bulldogs",
    "missouri", "mizzou", "missouri tigers",
    "oklahoma", "oklahoma sooners", "sooners",
    "ole miss", "mississippi", "ole miss rebels",
    "south carolina", "south carolina gamecocks", "gamecocks",
    "tennessee", "tennessee volunteers", "volunteers",
    "texas", "texas longhorns", "longhorns",
    "texas a&m", "texas am", "texas a&m aggies",
    "vanderbilt", "vanderbilt commodores", "commodores",
    # Big Ten
    "illinois", "illinois fighting illini", "fighting illini",
    "indiana", "indiana hoosiers", "hoosiers",
    "iowa", "iowa hawkeyes", "hawkeyes",
    "maryland", "maryland terrapins", "terrapins",
    "michigan", "michigan wolverines", "wolverines",
    "michigan state", "michigan st", "michigan state spartans",
    "minnesota", "minnesota golden gophers", "golden gophers",
    "nebraska", "nebraska cornhuskers", "cornhuskers",
    "northwestern", "northwestern wildcats",
    "ohio state", "ohio st", "ohio state buckeyes", "buckeyes",
    "oregon", "oregon ducks",
    "penn state", "penn st", "penn state nittany lions", "nittany lions",
    "purdue", "purdue boilermakers", "boilermakers",
    "rutgers", "rutgers scarlet knights", "scarlet knights",
    "ucla", "ucla bruins",
    "usc", "southern california", "usc trojans", "trojans",
    "washington", "washington huskies",
    "wisconsin", "wisconsin badgers", "badgers",
    # ACC
    "boston college", "boston college eagles",
    "california", "cal", "cal golden bears", "california golden bears",
    "clemson", "clemson tigers",
    "duke", "duke blue devils", "blue devils",
    "florida state", "florida st", "fsu", "florida state seminoles", "seminoles",
    "georgia tech", "georgia tech yellow jackets", "yellow jackets",
    "louisville", "louisville cardinals",
    "miami", "miami (fl)", "miami fl", "miami hurricanes", "hurricanes",
    "nc state", "north carolina state", "north carolina st", "nc state wolfpack", "wolfpack",
    "north carolina", "unc", "north carolina tar heels", "tar heels",
    "pittsburgh", "pitt", "pittsburgh panthers",
    "smu", "southern methodist", "smu mustangs",
    "stanford", "stanford cardinal",
    "syracuse", "syracuse orange",
    "virginia", "uva", "virginia cavaliers",
    "virginia tech", "vt", "virginia tech hokies", "hokies",
    "wake forest", "wake forest demon deacons", "demon deacons",
    # Big 12
    "arizona", "arizona wildcats",
    "arizona state", "arizona st", "arizona state sun devils", "sun devils",
    "baylor", "baylor bears",
    "byu", "brigham young", "byu cougars",
    "cincinnati", "cincinnati bearcats", "bearcats",
    "colorado", "colorado buffaloes", "buffaloes",
    "houston", "houston cougars",
    "iowa state", "iowa st", "iowa state cyclones", "cyclones",
    "kansas", "kansas jayhawks", "jayhawks",
    "kansas state", "kansas st", "kansas state wildcats",
    "oklahoma state", "oklahoma st", "oklahoma state cowboys",
    "tcu", "texas christian", "tcu horned frogs", "horned frogs",
    "texas tech", "texas tech red raiders", "red raiders",
    "ucf", "central florida", "ucf knights",
    "utah", "utah utes", "utes",
    "west virginia", "wvu", "west virginia mountaineers", "mountaineers",
    # Independents / Service Academies
    "notre dame", "notre dame fighting irish", "fighting irish",
    "army", "army west point", "army black knights", "black knights",
    "navy", "navy midshipmen", "midshipmen",
})

NCAAF_CFP_KEYWORDS = (
    "cfp",
    "college football playoff",
    "national championship",
    "rose bowl",
    "sugar bowl",
    "orange bowl",
    "cotton bowl",
    "fiesta bowl",
    "peach bowl",
)

# Short Kalshi ticker team codes (used for abbreviated subtitles and ticker fallback).
NCAAF_ALLOWED_TICKER_CODES = frozenset({
    "ALA", "BAMA", "ARK", "AUB", "FLA", "UGA", "UK", "LSU", "MSST", "MIZZ", "MIZ", "OU", "OKLA", "MISS", "SCAR", "TENN", "TEX", "TAMU", "VAN", "VAND",
    "ILL", "IND", "IOWA", "MD", "MICH", "MSU", "MINN", "NEB", "NW", "OSU", "OHST", "ORE", "OREG", "PSU", "PUR", "RUT", "UCLA", "USC", "WASH", "WIS", "WISC",
    "BC", "CAL", "CLEM", "DUKE", "FSU", "GT", "LOU", "MIA", "NCST", "UNC", "PITT", "SMU", "STAN", "SYR", "UVA", "VT", "WAKE",
    "ARIZ", "ASU", "BAY", "BYU", "CIN", "COLO", "HOU", "ISU", "IAST", "KU", "KANS", "KSU", "OKST", "TCU", "TTU", "UCF", "UTAH", "WVU",
    "ND", "ARMY", "NAVY",
})


def _normalize_ncaaf_team(raw: str) -> str:
    text = raw.strip().lower()
    # Strip parenthetical calendar dates from Kalshi event subtitles like "BYU vs UGA (Jan 1)"
    # while preserving disambiguators such as "Miami (FL)".
    text = re.sub(
        r"\(\s*(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?\s+\d{1,2}(?:,\s*\d{4})?\s*\)",
        "",
        text,
        flags=re.IGNORECASE,
    )
    text = re.sub(r"\b(winner|moneyline|football|game|spread|total|wins\s+by.*)\b", "", text)
    text = re.sub(r"[?!.,:;]+$", "", text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def _is_allowed_ncaaf_token(token: str) -> bool:
    return token in NCAAF_ALLOWED_SCHOOLS or token.upper() in NCAAF_ALLOWED_TICKER_CODES


def _split_ncaaf_matchup(text: str) -> Optional[Tuple[str, str]]:
    """Splits a Kalshi NCAAF title like 'Army vs. Navy Winner?' into two team strings."""
    cleaned = re.sub(r"\s+", " ", str(text or "")).strip()
    if not cleaned:
        return None
    parts = re.split(r"\s+(?:vs\.?|at|@)\s+", cleaned, maxsplit=1, flags=re.IGNORECASE)
    if len(parts) != 2:
        return None
    left = _normalize_ncaaf_team(parts[0])
    right = _normalize_ncaaf_team(parts[1])
    if not left or not right:
        return None
    return left, right


def is_allowed_ncaaf_market(market: dict) -> bool:
    """
    Returns True if a Kalshi NCAAF market belongs to Power 4, Army/Navy, Notre Dame, or CFP/NY6.
    Filters out FCS / Group of 6 games (e.g., Prairie View A&M vs. South Carolina State).
    """
    ticker = str(market.get("ticker") or "").upper()
    if not ticker.startswith("KXNCAAF"):
        return True

    combined = " ".join(
        str(market.get(k) or "")
        for k in ("title", "subtitle", "yes_sub_title", "event_title", "rules_primary")
    ).lower()
    if any(kw in combined for kw in NCAAF_CFP_KEYWORDS):
        return True

    for field in ("title", "event_title", "subtitle"):
        pair = _split_ncaaf_matchup(str(market.get(field) or ""))
        if pair is not None:
            left, right = pair
            return _is_allowed_ncaaf_token(left) and _is_allowed_ncaaf_token(right)

    # Fallback: parse exact ticker matchup suffix (e.g. KXNCAAFGAME-26DEC12NAVYARMY-ARMY)
    m = re.match(r"^KXNCAAF[A-Z]+-\d{2}[A-Z]{3}\d{2}([A-Z]+)-([A-Z]+)$", ticker)
    if m:
        matchup, target = m.group(1), m.group(2)
        if target in NCAAF_ALLOWED_TICKER_CODES:
            opp = None
            if matchup.startswith(target) and len(matchup) > len(target):
                opp = matchup[len(target):]
            elif matchup.endswith(target) and len(matchup) > len(target):
                opp = matchup[:-len(target)]
            if opp in NCAAF_ALLOWED_TICKER_CODES:
                return True

    return False


class SportsSeasonRouter:
    """
    Routes market discovery to the optimal in-season sports suites based on calendar dynamics.
    Defines the full suites (game lines + player props) for NFL, NCAAF, NBA, and MLB.
    Excludes low-liquidity leagues and penalizes distant multi-year futures.
    See docs/SPORTS_SEASON_ROUTER.md for full architecture and seasonal priority calendar.
    """
    # Game Lines & Player Props suites per league
    NFL_GAME_LINES = ("KXNFLGAME", "KXNFLSPREAD", "KXNFLTOTAL")
    NFL_PROPS = (
        "KXNFLTD", "KXNFLPASSYDS", "KXNFLRSHYDS", "KXNFLRECYDS", "KXNFLPASSTDS"
    )
    NFL_SERIES = NFL_GAME_LINES + NFL_PROPS

    NCAAF_GAME_LINES = ("KXNCAAFGAME", "KXNCAAFSPREAD", "KXNCAAFTOTAL")
    NCAAF_PROPS: tuple[str, ...] = ()
    NCAAF_SERIES = NCAAF_GAME_LINES + NCAAF_PROPS

    NBA_GAME_LINES = ("KXNBAGAME", "KXNBASPREAD", "KXNBATOTAL")
    NBA_PROPS = (
        "KXNBAPTS", "KXNBAREB", "KXNBAAST", "KXNBA3PT", "KXNBAPRA"
    )
    NBA_SERIES = NBA_GAME_LINES + NBA_PROPS

    MLB_GAME_LINES = ("KXMLBGAME", "KXMLBSPREAD", "KXMLBTOTAL")
    MLB_PROPS = (
        "KXMLBKS", "KXMLBHR", "KXMLBHIT", "KXMLBTB"
    )
    MLB_SERIES = MLB_GAME_LINES + MLB_PROPS

    ALL_IN_SEASON_PREFIXES = ("KXNFL", "KXNBA", "KXMLB", "KXNCAAF")

    @classmethod
    def get_in_season_leagues(
        cls,
        dt: Optional[datetime.datetime] = None,
        use_live_schedule: bool = True,
    ) -> List[str]:
        """
        Return ordered list of active leagues ('NFL', 'NCAAF', 'NBA', 'MLB') based on calendar month,
        day-of-week scheduling dynamics in US Eastern Time (ET), and optional live ESPN daily schedule counts.

        Day-of-Week Football Scheduling Dynamics (Sep - Jan):
        - Friday & Saturday: College Football (NCAAF) is the primary attraction across the country.
          NCAAF is elevated to Priority #1, followed by NFL, NBA, MLB.
        - Sunday, Monday, Thursday: NFL is live (Sunday main slate, Monday Night Football, Thursday Night Football).
          NFL retains Priority #1, followed by NBA, NCAAF, MLB.
        - Tuesday & Wednesday: Midweek football lull; NBA marquee regular season slates take priority over minor CFB games.

        Monthly Calendar Overview:
        - Sep: NFL/NCAAF kickoff, MLB pennant chase (NBA excluded)
        - Oct: Quadruple overlap: NFL/NCAAF, NBA tip-off, MLB World Series
        - Nov - Dec: NFL playoff push, NCAAF rivalry month & bowl season/CFP, NBA reg season
        - Jan: NFL playoffs, NCAAF CFP semifinals / championship, NBA reg season
        - Feb: NFL Super Bowl, NBA reg season (NCAAF and MLB concluded)
        - Mar - Jun: NBA playoffs, MLB opening/regular season
        - Jul - Aug: Summer lull: MLB only; NFL/NCAAF preseason excluded
        """
        if dt is None:
            import sys
            md = sys.modules.get("utils.market_discovery")
            dt_module = getattr(md, "datetime", datetime) if md else datetime
            dt = dt_module.datetime.now(datetime.timezone.utc)

        # Standardize to US Eastern Time (America/New_York) to match US sports scheduling calendars
        if dt.tzinfo is None:
            dt_et = dt.replace(tzinfo=datetime.timezone.utc).astimezone(ET_TZ)
        else:
            dt_et = dt.astimezone(ET_TZ)

        month = dt_et.month
        # dt_et.weekday(): Monday=0, Tuesday=1, Wednesday=2, Thursday=3, Friday=4, Saturday=5, Sunday=6
        weekday = dt_et.weekday()
        is_cfb_primetime = weekday in (4, 5)  # Friday & Saturday

        if month == 9:
            base = ["NCAAF", "NFL", "MLB"] if is_cfb_primetime else ["NFL", "NCAAF", "MLB"]
        elif month == 10:
            base = ["NCAAF", "NFL", "NBA", "MLB"] if is_cfb_primetime else ["NFL", "NBA", "NCAAF", "MLB"]
        elif month in (11, 12, 1):
            base = ["NCAAF", "NFL", "NBA"] if is_cfb_primetime else ["NFL", "NBA", "NCAAF"]
        elif month == 2:
            base = ["NFL", "NBA"]
        elif month in (3, 4, 5, 6):
            base = ["NBA", "MLB"]
        else:  # July, August (Summer lull: MLB only; NFL/NCAAF preseason excluded)
            base = ["MLB"]

        if not use_live_schedule:
            return base

        # Dynamically elevate leagues that have live or scheduled games today via ESPN
        try:
            from utils.espn_client import get_daily_slate_counts
            counts = get_daily_slate_counts(dt=dt_et, leagues=base)
            if (
                counts
                and all(counts.get(l) is not None for l in base)
                and any((counts.get(l) or 0) > 0 for l in base)
            ):
                with_games = [l for l in base if (counts.get(l) or 0) > 0]
                without_games = [l for l in base if (counts.get(l) or 0) == 0]
                return with_games + without_games
        except Exception as e_espn:
            logger.debug(f"Failed to query live ESPN slate schedule: {e_espn}")

        return base

    @classmethod
    async def get_in_season_leagues_async(
        cls,
        dt: Optional[datetime.datetime] = None,
        use_live_schedule: bool = True,
    ) -> List[str]:
        """Non-blocking async wrapper for get_in_season_leagues."""
        import asyncio
        return await asyncio.to_thread(cls.get_in_season_leagues, dt=dt, use_live_schedule=use_live_schedule)

    @classmethod
    def get_primary_series_for_league(cls, league: str) -> str:
        """Return the primary game lines series ticker for a given league, or empty string if unsupported."""
        mapping = {
            "NFL": "KXNFLGAME",
            "NCAAF": "KXNCAAFGAME",
            "CFB": "KXNCAAFGAME",
            "NBA": "KXNBAGAME",
            "MLB": "KXMLBGAME",
        }
        return mapping.get(league.upper(), "")

    @classmethod
    def get_game_lines_for_league(cls, league: str) -> List[str]:
        """Return game lines series tickers for a given league."""
        mapping = {
            "NFL": list(cls.NFL_GAME_LINES),
            "NCAAF": list(cls.NCAAF_GAME_LINES),
            "CFB": list(cls.NCAAF_GAME_LINES),
            "NBA": list(cls.NBA_GAME_LINES),
            "MLB": list(cls.MLB_GAME_LINES),
        }
        return mapping.get(league.upper(), [])

    @classmethod
    def get_props_for_league(cls, league: str) -> List[str]:
        """Return player props series tickers for a given league."""
        mapping = {
            "NFL": list(cls.NFL_PROPS),
            "NCAAF": list(cls.NCAAF_PROPS),
            "CFB": list(cls.NCAAF_PROPS),
            "NBA": list(cls.NBA_PROPS),
            "MLB": list(cls.MLB_PROPS),
        }
        return mapping.get(league.upper(), [])

    @classmethod
    def get_series_for_league(cls, league: str) -> List[str]:
        """Return prioritized list of series tickers for a specific league, or empty list if unsupported."""
        mapping = {
            "NFL": list(cls.NFL_SERIES),
            "NCAAF": list(cls.NCAAF_SERIES),
            "CFB": list(cls.NCAAF_SERIES),
            "NBA": list(cls.NBA_SERIES),
            "MLB": list(cls.MLB_SERIES),
        }
        return mapping.get(league.upper(), [])

    @classmethod
    def get_in_season_series(
        cls,
        dt: Optional[datetime.datetime] = None,
        use_live_schedule: bool = False,
    ) -> List[str]:
        """
        Return prioritized list of series tickers to query across all active in-season leagues.
        Defaults to static calendar order (use_live_schedule=False) to ensure deterministic series queries.
        """
        leagues = cls.get_in_season_leagues(dt, use_live_schedule=use_live_schedule)
        series_list: List[str] = []
        for league in leagues:
            series_list.extend(cls.get_series_for_league(league))
        return series_list
