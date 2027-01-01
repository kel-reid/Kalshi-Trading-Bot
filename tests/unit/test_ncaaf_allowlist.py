"""
Unit tests for NCAAF Power 4 + Army/Navy/Notre Dame/CFP allowlist filtering.
"""

from utils.sports_router import is_allowed_ncaaf_market


def test_allows_power4_army_navy_notre_dame_and_cfp():
    # Army vs Navy (title)
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26DEC12NAVYARMY-ARMY",
        "title": "Army vs. Navy Winner?",
    }) is True

    # Army vs Navy (ticker fallback when title missing)
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26DEC12NAVYARMY-ARMY",
    }) is True

    # Power 4 matchups
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26DEC06UGATEX-UGA",
        "title": "Georgia vs. Texas Winner?",
    }) is True
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26NOV29OREOSU-OSU",
        "title": "Oregon at Ohio State",
    }) is True
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26NOV29NDUSC-ND",
        "title": "Notre Dame vs. USC",
    }) is True
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26OCT10FSUMIA-MIA",
        "title": "Florida State vs. Miami (FL)",
    }) is True

    # CFP / NY6 bowl allows any opponent
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26DEC20TULUGA-UGA",
        "title": "Tulane vs. Georgia — College Football Playoff",
    }) is True
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-27JAN01BSUPSU-PSU",
        "title": "Boise State vs. Penn State",
        "subtitle": "Rose Bowl",
    }) is True


def test_rejects_fcs_and_group_of_6_games():
    # Celebration Bowl / FCS matchup that bot mistakenly picked
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26DEC12PVSCST-SCST",
        "title": "Prairie View A&M vs. South Carolina State",
    }) is False

    # Group of 6 vs Group of 6
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26DEC10BSUUNLV-BSU",
        "title": "Boise State vs. UNLV Winner?",
    }) is False
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26NOV29TOLOHIO-OHIO",
        "title": "Toledo vs. Ohio",
    }) is False

    # Power 4 vs FCS cupcake (non-CFP)
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26NOV15ALACHAT-ALA",
        "title": "Alabama vs. Chattanooga",
    }) is False

    # Ticker fallback rejects unknown codes
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-26DEC12PVSCST-SCST",
    }) is False


def test_non_ncaaf_markets_unaffected():
    assert is_allowed_ncaaf_market({
        "ticker": "KXNBAGAME-26DEC11SASBOS-BOS",
        "title": "Spurs vs. Celtics",
    }) is True
    assert is_allowed_ncaaf_market({
        "ticker": "KXNFLGAME-26DEC10MINNE-NE",
        "title": "Vikings vs. Patriots",
    }) is True


def test_kalshi_events_abbreviated_dated_subtitles():
    # Live Kalshi /events API populates subtitle with short ticker codes + date suffix
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-27JAN01TEXWAKE-TEX",
        "title": "Texas wins",
        "subtitle": "TEX vs WAKE (Jan 1)",
    }) is True
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-27JAN01BYUUGA-UGA",
        "title": "Georgia wins",
        "subtitle": "BYU vs UGA (Jan 1)",
    }) is True
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-27JAN02OKLAWIS-OKLA",
        "title": "Oklahoma wins",
        "subtitle": "OKLA vs WIS (Jan 2)",
    }) is True
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-27JAN02ISULSU-ISU",
        "title": "Iowa St. wins",
        "subtitle": "ISU vs LSU (Jan 2)",
    }) is True

    # Non-Power-4 abbreviated dated subtitles MUST remain rejected
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-27JAN02MEMLT-MEM",
        "title": "Memphis wins",
        "subtitle": "MEM vs LT (Jan 2)",
    }) is False
    assert is_allowed_ncaaf_market({
        "ticker": "KXNCAAFGAME-27JAN02OHIONDSU-OHIO",
        "title": "Ohio wins",
        "subtitle": "OHIO vs NDSU (Jan 2)",
    }) is False


def test_kalshi_anchor_matcher_filters_ncaaf_to_power4_and_cfp():
    import datetime
    from data.kalshi_anchor_feed import discover_kalshi_matches_for_polymarket_candidates
    from utils.polymarket_us_discovery import PolymarketUSMarketCandidate

    c_p4 = PolymarketUSMarketCandidate(
        slug="aec-cfb-tx-wake-2027-01-01",
        title="Texas vs Wake Forest",
        league="ncaaf",
        game_start_time=datetime.datetime(2027, 1, 2, 1, 0, tzinfo=datetime.timezone.utc),
        raw={
            "marketSides": [
                {"long": True, "description": "Texas", "team": {"name": "Texas Longhorns", "abbreviation": "TEX"}},
                {"long": False, "description": "Wake Forest", "team": {"name": "Wake Forest Demon Deacons", "abbreviation": "WAKE"}},
            ]
        },
    )
    c_g6 = PolymarketUSMarketCandidate(
        slug="aec-cfb-mphs-loutch-2027-01-02",
        title="Memphis vs Louisiana Tech",
        league="ncaaf",
        game_start_time=datetime.datetime(2027, 1, 2, 20, 30, tzinfo=datetime.timezone.utc),
        raw={
            "marketSides": [
                {"long": True, "description": "Memphis", "team": {"name": "Memphis Tigers", "abbreviation": "MEM"}},
                {"long": False, "description": "Louisiana Tech", "team": {"name": "Louisiana Tech Bulldogs", "abbreviation": "LT"}},
            ]
        },
    )

    def _fake_fetcher(*, limit=200, series_ticker=None):
        assert series_ticker == "KXNCAAFGAME"
        return [
            {
                "ticker": "KXNCAAFGAME-27JAN01TEXWAKE-TEX",
                "title": "Texas wins",
                "subtitle": "TEX vs WAKE (Jan 1)",
            },
            {
                "ticker": "KXNCAAFGAME-27JAN02MEMLT-MEM",
                "title": "Memphis wins",
                "subtitle": "MEM vs LT (Jan 2)",
            },
        ]

    matches = discover_kalshi_matches_for_polymarket_candidates([c_p4, c_g6], markets_fetcher=_fake_fetcher)
    assert list(matches.keys()) == ["aec-cfb-tx-wake-2027-01-01"]
    assert matches["aec-cfb-tx-wake-2027-01-01"].kalshi_ticker == "KXNCAAFGAME-27JAN01TEXWAKE-TEX"


def test_fetch_eligible_markets_preserves_event_title_for_cfp_allowlist(monkeypatch):
    import datetime
    from unittest.mock import MagicMock
    from data.kalshi_anchor_feed import discover_kalshi_matches_for_polymarket_candidates
    from utils.market_api import fetch_eligible_markets
    from utils.polymarket_us_discovery import PolymarketUSMarketCandidate

    future_exp = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=12)).strftime("%Y-%m-%dT%H:%M:%SZ")
    fake_resp = MagicMock()
    fake_resp.status_code = 200
    fake_resp.json.return_value = {
        "events": [
            {
                "event_ticker": "KXNCAAFGAME-27JAN01BSUPSU",
                "title": "Rose Bowl: Boise State vs Penn State",
                "sub_title": "BSU vs PSU (Jan 1)",
                "markets": [
                    {
                        "ticker": "KXNCAAFGAME-27JAN01BSUPSU-PSU",
                        "title": "Penn State wins",
                        "status": "open",
                        "expected_expiration_time": future_exp,
                    },
                ],
            },
            {
                "event_ticker": "KXNCAAFGAME-27JAN02MEMLT",
                "title": "Memphis vs Louisiana Tech",
                "sub_title": "MEM vs LT (Jan 2)",
                "markets": [
                    {
                        "ticker": "KXNCAAFGAME-27JAN02MEMLT-MEM",
                        "title": "Memphis wins",
                        "status": "open",
                        "expected_expiration_time": future_exp,
                    },
                ],
            },
        ],
        "cursor": None,
    }
    monkeypatch.setattr("utils.market_api.requests.get", MagicMock(return_value=fake_resp))

    eligible = fetch_eligible_markets(limit=20, series_ticker="KXNCAAFGAME")
    by_ticker = {m["ticker"]: m for m in eligible}
    assert by_ticker["KXNCAAFGAME-27JAN01BSUPSU-PSU"]["event_title"] == "Rose Bowl: Boise State vs Penn State"
    assert is_allowed_ncaaf_market(by_ticker["KXNCAAFGAME-27JAN01BSUPSU-PSU"]) is True
    assert is_allowed_ncaaf_market(by_ticker["KXNCAAFGAME-27JAN02MEMLT-MEM"]) is False

    c_cfp = PolymarketUSMarketCandidate(
        slug="aec-cfb-bsu-psu-2027-01-01",
        title="Boise State vs Penn State",
        league="ncaaf",
        game_start_time=datetime.datetime(2027, 1, 1, 22, 0, tzinfo=datetime.timezone.utc),
        raw={
            "marketSides": [
                {"long": True, "description": "Penn State", "team": {"name": "Penn State Nittany Lions", "abbreviation": "PSU"}},
                {"long": False, "description": "Boise State", "team": {"name": "Boise State Broncos", "abbreviation": "BSU"}},
            ]
        },
    )
    matches = discover_kalshi_matches_for_polymarket_candidates(
        [c_cfp],
        markets_fetcher=lambda **kwargs: fetch_eligible_markets(**kwargs),
    )
    assert list(matches.keys()) == ["aec-cfb-bsu-psu-2027-01-01"]
    assert matches["aec-cfb-bsu-psu-2027-01-01"].kalshi_ticker == "KXNCAAFGAME-27JAN01BSUPSU-PSU"
