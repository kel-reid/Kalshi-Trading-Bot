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
