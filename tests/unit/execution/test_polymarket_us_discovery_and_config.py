"""
Unit tests for PR #111:
- EXCHANGE=polymarket_us vs EXCHANGE=kalshi credential gating in config.py
- Polymarket US sports market discovery, filtering, BBO enrichment, and ranking
- Read-only smoke_test_polymarket_us.py CLI (public-only and authenticated modes)
"""

from __future__ import annotations

import datetime
from decimal import Decimal
import importlib
import json
from unittest.mock import MagicMock, patch

import pytest

from execution.exchange_gateway import (
    NormalizedBalance,
    NormalizedBookLevel,
    NormalizedOrderbook,
)
from scripts.smoke_test_polymarket_us import main as smoke_main, run_smoke_test
from utils.polymarket_us_discovery import (
    PolymarketUSMarketCandidate,
    classify_sports_league,
    discover_polymarket_us_markets,
    extract_markets_from_events,
    rank_polymarket_us_markets,
)


class TestExchangeConfigGating:
    def test_polymarket_us_exchange_does_not_require_kalshi_api_key(self, monkeypatch):
        import config

        monkeypatch.setenv("EXCHANGE", "polymarket_us")
        monkeypatch.delenv("KALSHI_API_KEY", raising=False)
        monkeypatch.setenv("POLYMARKET_KEY_ID", "pm-key")
        monkeypatch.setenv("POLYMARKET_SECRET_KEY", "pm-secret")
        try:
            reloaded = importlib.reload(config)
            assert reloaded.EXCHANGE == "polymarket_us"
            assert reloaded.API_KEY is None
            assert reloaded.POLYMARKET_KEY_ID == "pm-key"
        finally:
            monkeypatch.setenv("EXCHANGE", "kalshi")
            monkeypatch.setenv("KALSHI_API_KEY", "test-key")
            importlib.reload(config)

    def test_unsupported_exchange_raises_value_error(self, monkeypatch):
        import config

        monkeypatch.setenv("EXCHANGE", "unknown_venue")
        try:
            with pytest.raises(ValueError, match="Unsupported EXCHANGE"):
                importlib.reload(config)
        finally:
            monkeypatch.setenv("EXCHANGE", "kalshi")
            monkeypatch.setenv("KALSHI_API_KEY", "test-key")
            importlib.reload(config)


class TestPolymarketUSDiscovery:
    def test_classify_sports_league(self):
        assert classify_sports_league("nba-lal-bos-2026-12-26") == "nba"
        assert classify_sports_league("nfl-kc-buf-winner") == "nfl"
        assert classify_sports_league("game-123", title="NHL: Rangers vs Bruins") == "nhl"
        assert classify_sports_league("game-456", tags=[{"slug": "ncaab"}]) == "ncaab"
        assert classify_sports_league("btc-100k-2026", title="Will Bitcoin hit 100k?") is None
        assert classify_sports_league("fed-rate-decision", category="economics") is None

    def test_extract_and_rank_markets_filters_closed_expired_and_danger_bbo(self):
        now = datetime.datetime(2026, 12, 26, 18, 0, 0, tzinfo=datetime.timezone.utc)
        events = [
            {
                "slug": "nba-slate-dec26",
                "title": "NBA Games Dec 26",
                "tags": [{"slug": "nba"}],
                "markets": [
                    {
                        "slug": "nba-lal-bos-2026-12-26",
                        "question": "Lakers vs Celtics",
                        "status": "open",
                        "endDate": "2026-12-27T01:00:00Z",  # 7h away (imminent)
                        "volume": "50000",
                        "liquidity": "12000",
                    },
                    {
                        "slug": "nba-closed-game",
                        "question": "Closed NBA Game",
                        "closed": True,
                        "endDate": "2026-12-27T01:00:00Z",
                        "volume": "99999",
                        "liquidity": "99999",
                    },
                    {
                        "slug": "nba-too-soon",
                        "question": "Expiring in 10 min",
                        "status": "active",
                        "endDate": "2026-12-26T18:10:00Z",  # < 25 min buffer
                        "volume": "50000",
                        "liquidity": "50000",
                    },
                ],
            },
            {
                "slug": "nfl-kc-buf-2026-12-28",
                "title": "NFL: Chiefs vs Bills",
                "status": "MARKET_STATUS_OPEN",
                "endDate": "2026-12-28T20:00:00Z",  # 50h away (distant)
                "volume": "150000",
                "liquidity": "80000",
            },
            {
                "slug": "nfl-closed-prefixed",
                "title": "NFL: Closed Prefixed",
                "status": "MARKET_STATUS_CLOSED",
                "endDate": "2026-12-28T20:00:00Z",
                "volume": "200000",
                "liquidity": "100000",
            },
            {
                "slug": "nba-missing-expiry",
                "title": "NBA: Missing End Date",
                "status": "MARKET_STATUS_OPEN",
                "volume": "250000",
                "liquidity": "100000",
            },
            {
                "slug": "btc-100k",
                "title": "Bitcoin 100k",
                "status": "open",
                "endDate": "2026-12-27T01:00:00Z",
                "volume": "500000",
                "liquidity": "200000",
            },
        ]

        extracted = extract_markets_from_events(events, leagues=("nba", "nfl"), now=now)
        slugs = [c.slug for c in extracted]
        assert slugs == ["nba-lal-bos-2026-12-26", "nfl-kc-buf-2026-12-28"]

        # Imminent NBA ranks ahead of higher-liquidity distant NFL
        ranked = rank_polymarket_us_markets(extracted, max_results=5, now=now)
        assert [c.slug for c in ranked] == ["nba-lal-bos-2026-12-26", "nfl-kc-buf-2026-12-28"]

        # Danger midpoint (<0.25) and wide spread (>0.15) are filtered out when BBO is populated
        danger = PolymarketUSMarketCandidate(
            slug="nba-blowout", title="Blowout", league="nba",
            end_time=now + datetime.timedelta(hours=3),
            liquidity_dollars=Decimal("99999"),
            best_bid=Decimal("0.10"), best_ask=Decimal("0.12"),
        )
        wide = PolymarketUSMarketCandidate(
            slug="nba-wide", title="Wide", league="nba",
            end_time=now + datetime.timedelta(hours=3),
            liquidity_dollars=Decimal("99999"),
            best_bid=Decimal("0.40"), best_ask=Decimal("0.60"),
        )
        healthy = PolymarketUSMarketCandidate(
            slug="nba-healthy", title="Healthy", league="nba",
            end_time=now + datetime.timedelta(hours=3),
            liquidity_dollars=Decimal("5000"),
            best_bid=Decimal("0.48"), best_ask=Decimal("0.52"),
        )
        filtered = rank_polymarket_us_markets([danger, wide, healthy], max_results=5, now=now)
        assert [c.slug for c in filtered] == ["nba-healthy"]

    def test_discover_polymarket_us_markets_enriches_bbo_and_tolerates_bbo_errors(self):
        now = datetime.datetime(2026, 12, 26, 18, 0, 0, tzinfo=datetime.timezone.utc)
        mock_client = MagicMock()
        mock_client.list_events.return_value = [
            {
                "slug": "nba-game-1",
                "title": "NBA: Heat vs Knicks",
                "status": "open",
                "endDate": "2026-12-27T01:00:00Z",
                "liquidity": "20000",
                "volume": "40000",
            },
            {
                "slug": "nba-game-2",
                "title": "NBA: Suns vs Nuggets",
                "status": "open",
                "endDate": "2026-12-27T02:00:00Z",
                "liquidity": "10000",
                "volume": "20000",
            },
        ]

        def _fake_bbo(slug):
            if slug == "nba-game-1":
                return (Decimal("0.47"), Decimal("0.51"))
            if slug == "nba-game-onesided":
                return (Decimal("0.48"), None)
            raise RuntimeError("transient BBO timeout")

        mock_client.list_events.return_value = [
            {
                "slug": "nba-game-1",
                "title": "NBA: Heat vs Knicks",
                "status": "MARKET_STATUS_OPEN",
                "endDate": "2026-12-27T01:00:00Z",
                "liquidity": "10000",
                "volume": "20000",
            },
            {
                "slug": "nba-game-onesided",
                "title": "NBA: Bulls vs Bucks",
                "status": "MARKET_STATUS_OPEN",
                "endDate": "2026-12-27T01:30:00Z",
                "liquidity": "50000",
                "volume": "80000",
            },
            {
                "slug": "nba-game-2",
                "title": "NBA: Suns vs Nuggets",
                "status": "MARKET_STATUS_OPEN",
                "endDate": "2026-12-27T02:00:00Z",
                "liquidity": "90000",
                "volume": "90000",
            },
        ]
        mock_client.get_bbo.side_effect = _fake_bbo

        # When enrich_bbo=True, failed and one-sided BBO markets are excluded from final ranking
        res = discover_polymarket_us_markets(mock_client, leagues=("nba",), limit=5, enrich_bbo=True, now=now)
        assert [c.slug for c in res] == ["nba-game-1"]
        assert res[0].best_bid == Decimal("0.47")
        assert res[0].best_ask == Decimal("0.51")

        # When enrich_bbo=False, unquoted candidates remain usable and rank by liquidity
        res_unquoted = discover_polymarket_us_markets(mock_client, leagues=("nba",), limit=5, enrich_bbo=False, now=now)
        assert [c.slug for c in res_unquoted] == ["nba-game-2", "nba-game-onesided", "nba-game-1"]

    def test_discover_polymarket_us_markets_paginates_events(self):
        now = datetime.datetime(2026, 12, 26, 18, 0, 0, tzinfo=datetime.timezone.utc)
        mock_client = MagicMock()

        page_1 = [
            {
                "slug": f"politics-item-{i}",
                "title": f"Non-sports event {i}",
                "status": "MARKET_STATUS_OPEN",
                "endDate": "2026-12-27T01:00:00Z",
                "liquidity": "50000",
            }
            for i in range(2)
        ]
        page_2 = [
            {
                "slug": "nba-late-page-game",
                "title": "NBA: Mavs vs Spurs",
                "status": "MARKET_STATUS_OPEN",
                "endDate": "2026-12-27T02:00:00Z",
                "liquidity": "25000",
                "volume": "40000",
            }
        ]
        mock_client.list_events.side_effect = [page_1, page_2]
        mock_client.get_bbo.return_value = (Decimal("0.48"), Decimal("0.52"))

        res = discover_polymarket_us_markets(
            mock_client,
            leagues=("nba",),
            limit=5,
            page_size=2,
            max_event_pages=5,
            now=now,
        )
        assert [c.slug for c in res] == ["nba-late-page-game"]
        assert mock_client.list_events.call_count == 2
        assert mock_client.list_events.call_args_list[0].kwargs["params"] == {
            "active": "true",
            "closed": "false",
            "limit": 2,
            "offset": 0,
        }
        assert mock_client.list_events.call_args_list[1].kwargs["params"] == {
            "active": "true",
            "closed": "false",
            "limit": 2,
            "offset": 2,
        }


class TestSmokeTestCLI:
    def test_smoke_test_public_only_and_authenticated_are_strictly_read_only(self, capsys):
        mock_client = MagicMock()
        mock_client.venue = "polymarket_us"
        mock_client.list_events.return_value = [
            {
                "slug": "nba-lal-bos",
                "title": "NBA: Lakers vs Celtics",
                "status": "open",
                "endDate": (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(hours=5)).isoformat(),
                "liquidity": "15000",
                "volume": "30000",
            }
        ]
        mock_client.get_bbo.return_value = (Decimal("0.48"), Decimal("0.52"))
        mock_client.get_orderbook.return_value = NormalizedOrderbook(
            venue="polymarket_us",
            market_id="nba-lal-bos",
            bids=[NormalizedBookLevel(Decimal("0.48"), Decimal("20"))],
            asks=[NormalizedBookLevel(Decimal("0.52"), Decimal("25"))],
            timestamp_ms=1700000000000,
        )
        mock_client.get_balance.return_value = NormalizedBalance(
            venue="polymarket_us",
            available_dollars=Decimal("100.00"),
            total_equity_dollars=Decimal("100.00"),
            raw={"balances": [{"buyingPower": "100.00", "currentBalance": "100.00"}]},
        )
        mock_client.get_open_orders.return_value = []
        mock_client.get_positions.return_value = []

        # 1. Public-only mode never touches authenticated endpoints or mutating methods
        pub_report = run_smoke_test(leagues=["nba"], limit=5, public_only=True, client=mock_client)
        assert len(pub_report["discovered_markets"]) == 1
        assert pub_report["orderbook_sample"]["best_bid"] == "0.48"
        assert pub_report["authenticated"] is None
        mock_client.get_balance.assert_not_called()
        mock_client.place_order.assert_not_called()
        mock_client.cancel_order.assert_not_called()

        # 2. Full read-only mode calls balance/orders/positions and never mutates
        full_report = run_smoke_test(leagues=["nba"], limit=5, public_only=False, client=mock_client)
        assert full_report["authenticated"]["available_dollars"] == "100.00"
        assert full_report["authenticated"]["open_orders_count"] == 0
        mock_client.place_order.assert_not_called()
        mock_client.cancel_order.assert_not_called()

        # 3. CLI main() JSON output returns 0
        with patch("scripts.smoke_test_polymarket_us.run_smoke_test", return_value=pub_report):
            rc = smoke_main(["--public-only", "--json"])
        assert rc == 0
        parsed_out = json.loads(capsys.readouterr().out)
        assert parsed_out["venue"] == "polymarket_us"

    def test_smoke_test_fails_closed_when_no_market_found_or_orderbook_malformed(self):
        from execution.polymarket_us_client import PolymarketUSClient

        # 1. No markets discovered and no --slug -> must fail closed, not return success
        empty_client = MagicMock()
        empty_client.venue = "polymarket_us"
        empty_client.list_events.return_value = []
        with pytest.raises(RuntimeError, match="Incomplete verification"):
            run_smoke_test(leagues=["nba"], limit=5, public_only=True, client=empty_client)

        # 2. Malformed orderbook payloads ({}, non-object levels, invalid price/qty, all-invalid levels)
        # must raise ValueError, while a genuinely empty book {"bids": [], "offers": []} succeeds
        mock_session = MagicMock()
        real_client = PolymarketUSClient(session=mock_session)

        for bad_book in (
            {},
            {"marketData": {"bids": ["bad"], "offers": []}},
            {"marketData": {"bids": [{"foo": "bar"}], "offers": []}},
            {"marketData": {"bids": [{"px": "not-a-number", "qty": "5"}], "offers": []}},
            {"marketData": {"bids": [{"px": "0.00", "qty": "5"}], "offers": []}},
        ):
            bad_resp = MagicMock(status_code=200, content=json.dumps(bad_book).encode("utf-8"))
            bad_resp.json.return_value = bad_book
            mock_session.request.return_value = bad_resp
            with pytest.raises(ValueError):
                real_client.get_orderbook("nba-lal-bos")

        valid_empty_resp = MagicMock(status_code=200, content=b'{"marketData": {"bids": [], "offers": []}}')
        valid_empty_resp.json.return_value = {"marketData": {"bids": [], "offers": []}}
        mock_session.request.return_value = valid_empty_resp
        empty_ob = real_client.get_orderbook("nba-lal-bos")
        assert empty_ob.bids == []
        assert empty_ob.asks == []
