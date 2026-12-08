"""
Unit tests for Stage 1 Polymarket read-only integration:
1. Gamma discovery & Kalshi-to-Polymarket team/outcome token matching
2. Read-only CLOB WebSocket / REST top-of-book feed & freshness tracking
"""

import datetime
import json
from unittest.mock import MagicMock, patch

import pytest

from data.polymarket_feed import PolymarketFeed
from utils.polymarket_discovery import (
    discover_polymarket_match,
    match_kalshi_to_polymarket,
    parse_kalshi_sports_ticker,
)


def test_parse_kalshi_sports_ticker_nfl_and_nba():
    nfl = parse_kalshi_sports_ticker("KXNFLGAME-26DEC10MINNE-MIN")
    assert nfl is not None
    assert nfl.league == "nfl"
    assert nfl.game_date == datetime.date(2026, 12, 10)
    assert nfl.target_team_code == "MIN"
    assert nfl.opposing_team_code == "NE"

    nba = parse_kalshi_sports_ticker("KXNBAGAME-26NOV29PHXUTA-UTA")
    assert nba is not None
    assert nba.league == "nba"
    assert nba.game_date == datetime.date(2026, 11, 29)
    assert nba.target_team_code == "UTA"
    assert nba.opposing_team_code == "PHX"

    assert parse_kalshi_sports_ticker("INVALID-TICKER") is None


def test_match_kalshi_to_polymarket_prevents_inversion_and_rejects_bad_markets():
    candidates = [
        # Closed market should be skipped
        {
            "conditionId": "0xclosed",
            "question": "Vikings vs. Patriots",
            "slug": "nfl-min-ne-2026-12-10",
            "outcomes": '["Minnesota Vikings", "New England Patriots"]',
            "clobTokenIds": '["tok-closed-min", "tok-closed-ne"]',
            "sportsMarketType": "moneyline",
            "gameStartTime": "2026-12-11 01:15:00+00",
            "active": True,
            "closed": True,
        },
        # Draw / soccer market should be skipped
        {
            "conditionId": "0xdraw",
            "question": "Minnesota vs. New England draw?",
            "slug": "nfl-min-ne-2026-12-10-draw",
            "outcomes": '["Yes", "No"]',
            "clobTokenIds": '["tok-y", "tok-n"]',
            "sportsMarketType": "moneyline",
            "gameStartTime": "2026-12-11 01:15:00+00",
            "active": True,
            "closed": False,
        },
        # Wrong date (> 1 day off) should be skipped
        {
            "conditionId": "0xwrongdate",
            "question": "Patriots vs. Vikings",
            "slug": "nfl-ne-min-2026-12-25",
            "outcomes": '["New England Patriots", "Minnesota Vikings"]',
            "clobTokenIds": '["tok-wd-ne", "tok-wd-min"]',
            "sportsMarketType": "moneyline",
            "gameStartTime": "2026-12-25 01:15:00+00",
            "active": True,
            "closed": False,
        },
        # Valid match with target MIN at index 1 (must select tok-min, not tok-ne!)
        {
            "conditionId": "0xvalid",
            "question": "Patriots vs. Vikings",
            "slug": "nfl-ne-min-2026-12-10",
            "outcomes": '["New England Patriots", "Minnesota Vikings"]',
            "clobTokenIds": '["tok-ne", "tok-min"]',
            "sportsMarketType": "moneyline",
            "gameStartTime": "2026-12-11 01:15:00+00",
            "active": True,
            "closed": False,
        },
    ]

    match = match_kalshi_to_polymarket("KXNFLGAME-26DEC10MINNE-MIN", candidates)
    assert match is not None
    assert match.condition_id == "0xvalid"
    assert match.target_outcome == "Minnesota Vikings"
    assert match.target_token_id == "tok-min"
    assert match.opposing_outcome == "New England Patriots"
    assert match.opposing_token_id == "tok-ne"


def test_discover_polymarket_match_queries_gamma_sports_and_markets():
    sports_resp = MagicMock(status_code=200)
    sports_resp.json.return_value = [{"sport": "nba", "primaryTagId": 745}]

    markets_resp = MagicMock(status_code=200)
    markets_resp.json.return_value = [
        {
            "conditionId": "0xnba1",
            "question": "Suns vs. Jazz",
            "slug": "nba-phx-uta-2026-11-29",
            "outcomes": '["Phoenix Suns", "Utah Jazz"]',
            "clobTokenIds": '["tok-phx", "tok-uta"]',
            "sportsMarketType": "moneyline",
            "gameStartTime": "2026-11-30 02:00:00+00",
            "active": True,
            "closed": False,
        }
    ]

    with patch("utils.polymarket_discovery.requests.get", side_effect=[sports_resp, markets_resp]) as mock_get:
        match = discover_polymarket_match("KXNBAGAME-26NOV29PHXUTA-PHX")

    assert match is not None
    assert match.target_token_id == "tok-phx"
    assert mock_get.call_count == 2
    assert mock_get.call_args_list[1].kwargs["params"]["tag_id"] == 745


def test_polymarket_feed_book_updates_microprice_and_staleness():
    feed = PolymarketFeed()
    feed.subscribe_token("tok-1")

    # 1. Book snapshot (bids unsorted + invalid levels ignored)
    book_msg = json.dumps([
        {
            "event_type": "book",
            "asset_id": "tok-1",
            "bids": [
                {"price": "0.40", "size": "10"},
                {"price": "0.46", "size": "30"},
                {"price": "1.50", "size": "99"},  # out-of-range ignored
            ],
            "asks": [
                {"price": "0.52", "size": "15"},
                {"price": "0.50", "size": "10"},
            ],
        }
    ])
    feed.process_message(book_msg, now=100.0)

    tob = feed.get_top_of_book("tok-1")
    assert tob is not None
    assert tob.best_bid_cents == 46.0
    assert tob.best_ask_cents == 50.0
    assert tob.mid_cents == 48.0
    assert tob.spread_cents == 4.0
    # Microprice: (46*10 + 50*30) / (30+10) = 1960 / 40 = 49.0c
    assert tob.microprice_cents == 49.0
    assert feed.is_fresh("tok-1", max_age_seconds=3.0, now=102.0) is True
    assert feed.is_fresh("tok-1", max_age_seconds=3.0, now=105.0) is False

    # 2. price_change + last_trade_price
    feed.process_message(
        {
            "event_type": "price_change",
            "price_changes": [{"asset_id": "tok-1", "best_bid": "0.47", "best_ask": "0.49"}],
        },
        now=106.0,
    )
    feed.process_message({"event_type": "last_trade_price", "asset_id": "tok-1", "price": "0.48"}, now=106.5)

    tob = feed.get_top_of_book("tok-1")
    assert tob.best_bid_cents == 47.0
    assert tob.best_ask_cents == 49.0
    assert tob.last_trade_cents == 48.0
    assert feed.is_fresh("tok-1", max_age_seconds=3.0, now=108.0) is True

    # 3. Malformed messages do not crash or corrupt book
    feed.process_message("{bad-json", now=109.0)
    feed.process_message({"event_type": "best_bid_ask", "asset_id": "tok-1", "best_bid": "nan"}, now=109.0)
    assert feed.get_top_of_book("tok-1").best_bid_cents == 47.0


def test_polymarket_feed_rest_book_hydration():
    feed = PolymarketFeed()
    resp = MagicMock(status_code=200)
    resp.json.return_value = {
        "bids": [{"price": "0.61", "size": "25"}],
        "asks": [{"price": "0.65", "size": "40"}],
        "last_trade_price": "0.63",
    }

    with patch("data.polymarket_feed.requests.get", return_value=resp):
        tob = feed.fetch_rest_book("tok-rest")

    assert tob is not None
    assert tob.best_bid_cents == 61.0
    assert tob.best_ask_cents == 65.0
    assert tob.mid_cents == 63.0
    assert tob.last_trade_cents == 63.0
