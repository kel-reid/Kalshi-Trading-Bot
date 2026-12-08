"""
Unit tests for Stage 1 Polymarket read-only integration:
1. Gamma discovery & Kalshi-to-Polymarket team/outcome token matching
2. Read-only CLOB WebSocket / REST top-of-book feed & freshness tracking
"""

import asyncio
import datetime
import json
from unittest.mock import AsyncMock, MagicMock, patch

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


def test_unsubscribe_blocks_queued_ws_events_until_resubscribed():
    feed = PolymarketFeed()
    feed.subscribe_token("tok-1")
    feed.process_message(
        {
            "event_type": "best_bid_ask",
            "asset_id": "tok-1",
            "best_bid": "0.45",
            "best_ask": "0.55",
        },
        now=100.0,
    )
    assert feed.get_top_of_book("tok-1") is not None

    feed.unsubscribe_token("tok-1")
    assert feed.get_top_of_book("tok-1") is None

    # Queued WS events for unsubscribed token must not recreate book entry
    feed.process_message(
        {
            "event_type": "best_bid_ask",
            "asset_id": "tok-1",
            "best_bid": "0.46",
            "best_ask": "0.54",
        },
        now=101.0,
    )
    assert feed.get_top_of_book("tok-1") is None

    # Resubscribing re-enables updates
    feed.subscribe_token("tok-1")
    feed.process_message(
        {
            "event_type": "best_bid_ask",
            "asset_id": "tok-1",
            "best_bid": "0.47",
            "best_ask": "0.53",
        },
        now=102.0,
    )
    assert feed.get_top_of_book("tok-1") is not None
    assert feed.get_top_of_book("tok-1").best_bid_cents == 47.0


def test_invalid_best_bid_ask_and_last_trade_do_not_refresh_quote_age():
    feed = PolymarketFeed()
    feed.subscribe_token("tok-1")
    feed.process_message(
        {
            "event_type": "best_bid_ask",
            "asset_id": "tok-1",
            "best_bid": "0.45",
            "best_ask": "0.55",
        },
        now=100.0,
    )

    # Invalid best_bid_ask and last_trade_price at t=105 must not refresh quote freshness
    feed.process_message({"event_type": "best_bid_ask", "asset_id": "tok-1", "best_bid": "nan"}, now=105.0)
    feed.process_message({"event_type": "last_trade_price", "asset_id": "tok-1", "price": "0.50"}, now=105.5)

    assert feed.is_fresh("tok-1", max_age_seconds=3.0, now=106.0) is False
    assert feed.get_top_of_book("tok-1").last_trade_cents == 50.0


def test_price_change_updates_or_invalidates_depth_for_microprice():
    feed = PolymarketFeed()
    feed.subscribe_token("tok-1")
    feed.process_message(
        {
            "event_type": "book",
            "asset_id": "tok-1",
            "bids": [{"price": "0.40", "size": "100"}],
            "asks": [{"price": "0.50", "size": "10"}],
        },
        now=100.0,
    )
    # Price changes to 0.44 with explicit BUY size=20
    feed.process_message(
        {
            "event_type": "price_change",
            "price_changes": [
                {
                    "asset_id": "tok-1",
                    "side": "BUY",
                    "price": "0.44",
                    "size": "20",
                    "best_bid": "0.44",
                    "best_ask": "0.50",
                }
            ],
        },
        now=101.0,
    )
    tob = feed.get_top_of_book("tok-1")
    assert tob.best_bid_cents == 44.0
    assert tob.best_bid_size == 20.0

    # Price changes to 0.46 without matching depth -> resets stale size to 0.0
    feed.process_message(
        {
            "event_type": "price_change",
            "price_changes": [{"asset_id": "tok-1", "best_bid": "0.46", "best_ask": "0.52"}],
        },
        now=102.0,
    )
    tob = feed.get_top_of_book("tok-1")
    assert tob.best_bid_size == 0.0
    assert tob.best_ask_size == 0.0
    assert tob.microprice_cents == tob.mid_cents == 49.0


def test_rest_hydration_does_not_overwrite_newer_ws_book():
    feed = PolymarketFeed()
    feed.subscribe_token("tok-race")

    def fake_get(*args, **kwargs):
        # Simulate newer WS book arriving while REST request is in flight
        feed.process_message(
            {
                "event_type": "book",
                "asset_id": "tok-race",
                "bids": [{"price": "0.45", "size": "10"}],
                "asks": [{"price": "0.55", "size": "10"}],
            },
            now=200.0,
        )
        resp = MagicMock(status_code=200)
        resp.json.return_value = {
            "bids": [{"price": "0.40", "size": "5"}],
            "asks": [{"price": "0.60", "size": "5"}],
        }
        return resp

    with patch("data.polymarket_feed.requests.get", side_effect=fake_get):
        tob = feed.fetch_rest_book("tok-race")

    assert tob is not None
    assert tob.best_bid_cents == 45.0
    assert feed.get_top_of_book("tok-race").best_bid_cents == 45.0


def test_send_subscription_initial_vs_incremental():
    async def _run():
        feed = PolymarketFeed()
        ws = MagicMock()
        ws.send = AsyncMock()
        feed.ws_connection = ws
        feed.is_connected = True

        await feed.send_subscription(["tok-init"], initial=True)
        await feed.send_subscription(["tok-add"])

        assert json.loads(ws.send.call_args_list[0].args[0]) == {"assets_ids": ["tok-init"], "type": "market"}
        assert json.loads(ws.send.call_args_list[1].args[0]) == {"assets_ids": ["tok-add"], "operation": "subscribe"}

    asyncio.run(_run())


def test_connect_sends_heartbeat_and_stops_cleanly():
    async def _run():
        feed = PolymarketFeed()
        feed.HEARTBEAT_INTERVAL_SECONDS = 0.01
        feed.subscribe_token("tok-hb")

        sent = []
        closed = False

        class FakeWS:
            async def send(self, msg):
                sent.append(msg)

            async def close(self):
                nonlocal closed
                closed = True

            def __aiter__(self):
                return self

            async def __anext__(self):
                while not closed:
                    await asyncio.sleep(0.005)
                raise StopAsyncIteration

        class FakeConnect:
            def __init__(self, *args, **kwargs):
                self.ws = FakeWS()

            async def __aenter__(self):
                return self.ws

            async def __aexit__(self, exc_type, exc, tb):
                return False

        with patch("data.polymarket_feed.websockets.connect", return_value=FakeConnect()):
            task = asyncio.create_task(feed.connect())
            await asyncio.sleep(0.04)
            feed.stop()
            await asyncio.wait_for(task, timeout=1.0)

        assert json.loads(sent[0]) == {"assets_ids": ["tok-hb"], "type": "market"}
        assert "PING" in sent

    asyncio.run(_run())


def test_league_specific_aliases_and_date_and_ambiguity_guards():
    # NBA WAS -> Wizards (not NFL Commanders)
    nba_match = match_kalshi_to_polymarket(
        "KXNBAGAME-26DEC12CHAWAS-WAS",
        [
            {
                "conditionId": "0xnba-was",
                "question": "Hornets vs. Wizards",
                "slug": "nba-cha-was-2026-12-12",
                "outcomes": '["Charlotte Hornets", "Washington Wizards"]',
                "clobTokenIds": '["tok-cha", "tok-was"]',
                "sportsMarketType": "moneyline",
                "gameStartTime": "2026-12-13 00:00:00+00",
                "active": True,
                "closed": False,
            }
        ],
    )
    assert nba_match is not None
    assert nba_match.target_token_id == "tok-was"

    # MLB NYY vs BOS
    mlb_match = match_kalshi_to_polymarket(
        "KXMLBGAME-26JUL04NYYBOS-NYY",
        [
            {
                "conditionId": "0xmlb-nyy",
                "question": "Yankees vs. Red Sox",
                "slug": "mlb-nyy-bos-2026-07-04",
                "outcomes": '["New York Yankees", "Boston Red Sox"]',
                "clobTokenIds": '["tok-nyy", "tok-bos"]',
                "sportsMarketType": "moneyline",
                "gameStartTime": "2026-07-04 18:05:00+00",
                "active": True,
                "closed": False,
            }
        ],
    )
    assert mlb_match is not None
    assert mlb_match.target_token_id == "tok-nyy"

    # Missing gameStartTime & endDate -> rejected
    assert (
        match_kalshi_to_polymarket(
            "KXNBAGAME-26DEC12CHAWAS-WAS",
            [
                {
                    "conditionId": "0xnodate",
                    "question": "Hornets vs. Wizards",
                    "slug": "nba-cha-was",
                    "outcomes": '["Charlotte Hornets", "Washington Wizards"]',
                    "clobTokenIds": '["tok-cha", "tok-was"]',
                    "sportsMarketType": "moneyline",
                    "active": True,
                    "closed": False,
                }
            ],
        )
        is None
    )

    # Ambiguous back-to-back games within +-1 day -> rejected
    assert (
        match_kalshi_to_polymarket(
            "KXNBAGAME-26NOV29PHXUTA-PHX",
            [
                {
                    "conditionId": "0xgame1",
                    "question": "Suns vs. Jazz",
                    "slug": "nba-phx-uta-2026-11-28",
                    "outcomes": '["Phoenix Suns", "Utah Jazz"]',
                    "clobTokenIds": '["tok-1a", "tok-1b"]',
                    "sportsMarketType": "moneyline",
                    "gameStartTime": "2026-11-28 20:00:00+00",
                    "active": True,
                    "closed": False,
                },
                {
                    "conditionId": "0xgame2",
                    "question": "Suns vs. Jazz",
                    "slug": "nba-phx-uta-2026-11-29",
                    "outcomes": '["Phoenix Suns", "Utah Jazz"]',
                    "clobTokenIds": '["tok-2a", "tok-2b"]',
                    "sportsMarketType": "moneyline",
                    "gameStartTime": "2026-11-29 20:00:00+00",
                    "active": True,
                    "closed": False,
                },
            ],
        )
        is None
    )
