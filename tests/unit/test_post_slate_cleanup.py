"""
Unit tests for post-slate empirical cleanup fixes (Issue #119):
1. Polymarket US zombie finished-game auto-rotation (settled mode) & 1c replace tolerance.
2. Polymarket US discovery tiered urgency ranking (live/<=4h games beat distant high-liq games).
3. Kalshi MarketMaker clearing of locally filled quotes & OrderManager 404 short-circuit.
4. MarketDataRecorder cross_venue BBO deduplication with 1s heartbeat.
"""

from __future__ import annotations

import datetime
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock

import pytest

from backtest.recorder import MarketDataRecorder
from data.cross_venue_shadow import PolymarketUSMatch
from execution.exchange_gateway import NormalizedBookLevel, NormalizedOrderbook
from execution.order_manager import OrderManager
from strategy.market_maker import AvellanedaStoikovBot
from strategy.polymarket_us_market_maker import (
    PolymarketUSBotConfig,
    PolymarketUSMarketMaker,
)
from utils.polymarket_us_discovery import (
    PolymarketUSMarketCandidate,
    rank_polymarket_us_markets,
)


class TestPolymarketUSZombieRotationAndTolerance:
    def _make_hydrated_bot(self, **cfg_overrides) -> PolymarketUSMarketMaker:
        cfg = PolymarketUSBotConfig(
            market_slug="aec-nba-atl-sa-2026-12-27-v2",
            dry_run=True,
            settled_hold_seconds=300.0,
            settled_price_low_cents=3.0,
            settled_price_high_cents=97.0,
            **cfg_overrides,
        )
        bot = PolymarketUSMarketMaker(MagicMock(), cfg)
        bot.hydrated_balance = True
        bot.hydrated_positions = True
        bot.available_dollars = Decimal("25.0")
        bot.total_equity_dollars = Decimal("25.0")
        return bot

    def _set_book(self, bot: PolymarketUSMarketMaker, bid: str, ask: str, mono: float) -> None:
        bot.orderbook = NormalizedOrderbook(
            venue="polymarket_us",
            market_id=bot.market_slug,
            bids=[NormalizedBookLevel(Decimal(bid), Decimal("100"))],
            asks=[NormalizedBookLevel(Decimal(ask), Decimal("100"))],
        )
        bot._last_bid_update_mono = mono
        bot._last_ask_update_mono = mono

    def test_default_replace_tolerance_is_one_cent(self):
        cfg = PolymarketUSBotConfig(market_slug="aec-nba-atl-sa-2026-12-27-v2")
        assert cfg.replace_tolerance_dollars == Decimal("0.01")

    def test_settled_rotation_triggers_after_hold_even_if_book_goes_quiet(self):
        bot = self._make_hydrated_bot()
        self._set_book(bot, "0.001", "0.002", mono=1000.0)  # mid = 0.15c

        # First observation starts the 300s settled timer (stays in danger_band initially)
        _, _, _, _, mode0 = bot.compute_target_quotes(now_mono=1000.0)
        assert mode0 == "danger_band"

        # Mid-hold (299s elapsed, book now quiet/stale >15s) -> still stale_book, timer preserved
        _, _, _, _, mode1 = bot.compute_target_quotes(now_mono=1299.0)
        assert mode1 == "stale_book"

        # At >= 300s flat at 0.15c -> triggers 'settled' rotation even though book stopped ticking!
        _, _, _, _, mode2 = bot.compute_target_quotes(now_mono=1300.0)
        assert mode2 == "settled"

    def test_settled_timer_resets_when_price_recovers_or_inventory_nonzero(self):
        bot = self._make_hydrated_bot()
        self._set_book(bot, "0.980", "0.990", mono=1000.0)  # mid = 98.5c
        bot.compute_target_quotes(now_mono=1000.0)
        assert bot._settled_since_mono == 1000.0

        # Non-zero inventory must NEVER abandon the slot via settled rotation
        bot.net_position = Decimal("5")
        _, _, _, _, mode_pos = bot.compute_target_quotes(now_mono=1400.0)
        assert mode_pos != "settled"
        assert bot._settled_since_mono is None

        # Price bounce back inside (3c, 97c) resets timer
        bot.net_position = Decimal("0")
        self._set_book(bot, "0.980", "0.990", mono=2000.0)
        bot.compute_target_quotes(now_mono=2000.0)
        assert bot._settled_since_mono == 2000.0

        self._set_book(bot, "0.500", "0.510", mono=2100.0)
        _, _, _, _, mode_live = bot.compute_target_quotes(now_mono=2100.0)
        assert mode_live == "normal"
        assert bot._settled_since_mono is None


class TestPolymarketUSDiscoveryUrgencyRanking:
    def test_live_and_imminent_games_beat_distant_higher_liquidity_same_day_games(self):
        now = datetime.datetime(2026, 12, 27, 19, 30, 0, tzinfo=datetime.timezone.utc)  # 2:30 PM ET

        # Live afternoon NFL game (already started at 1:00 PM ET) with moderate liquidity
        live_nfl = PolymarketUSMarketCandidate(
            slug="aec-nfl-sf-kc-2026-12-27-v2",
            title="SF vs KC",
            league="nfl",
            game_start_time=now - datetime.timedelta(hours=1.5),
            end_time=now + datetime.timedelta(hours=12),
            liquidity_dollars=Decimal("20000"),
            volume_dollars=Decimal("50000"),
            best_bid=Decimal("0.49"),
            best_ask=Decimal("0.50"),
        )
        # 3:30 PM ET NBA game (starts in 1h)
        imminent_nba = PolymarketUSMarketCandidate(
            slug="aec-nba-atl-sa-2026-12-27-v2",
            title="ATL vs SA",
            league="nba",
            game_start_time=now + datetime.timedelta(hours=1.0),
            end_time=now + datetime.timedelta(hours=10),
            liquidity_dollars=Decimal("30000"),
            volume_dollars=Decimal("60000"),
            best_bid=Decimal("0.35"),
            best_ask=Decimal("0.36"),
        )
        # 9:00 PM ET Lakers game (starts in 6.5h) with HUGE liquidity — must rank BELOW live/imminent!
        late_lakers = PolymarketUSMarketCandidate(
            slug="aec-nba-mem-lal-2026-12-27-v2",
            title="MEM vs LAL",
            league="nba",
            game_start_time=now + datetime.timedelta(hours=6.5),
            end_time=now + datetime.timedelta(hours=14),
            liquidity_dollars=Decimal("500000"),
            volume_dollars=Decimal("900000"),
            best_bid=Decimal("0.45"),
            best_ask=Decimal("0.46"),
        )
        # Tomorrow's NFL game (28h away) with huge liquidity — must rank last!
        tomorrow_nfl = PolymarketUSMarketCandidate(
            slug="aec-nfl-nyg-det-2026-12-28-v2",
            title="NYG vs DET",
            league="nfl",
            game_start_time=now + datetime.timedelta(hours=28),
            end_time=now + datetime.timedelta(hours=36),
            liquidity_dollars=Decimal("800000"),
            volume_dollars=Decimal("1000000"),
            best_bid=Decimal("0.48"),
            best_ask=Decimal("0.49"),
        )

        ranked = rank_polymarket_us_markets(
            [tomorrow_nfl, late_lakers, live_nfl, imminent_nba],
            max_results=4,
            now=now,
        )
        # Bucket 0 (<=4h): imminent_nba & live_nfl (ordered by liquidity inside bucket 0)
        # Bucket 1 (<=18h): late_lakers
        # Bucket 2 (>18h): tomorrow_nfl
        assert [c.slug for c in ranked] == [
            "aec-nba-atl-sa-2026-12-27-v2",
            "aec-nfl-sf-kc-2026-12-27-v2",
            "aec-nba-mem-lal-2026-12-27-v2",
            "aec-nfl-nyg-det-2026-12-28-v2",
        ]


class TestKalshiLocallyFilledQuoteClearing:
    @pytest.mark.asyncio
    async def test_fully_filled_resting_quote_is_cleared_without_calling_delete(self):
        bot = AvellanedaStoikovBot(ticker="KXNFLGAME-26DEC27SFKC-SF")
        bot.current_bid_id = "cid-bid-1"
        bot.current_bid_price = 45
        bot.current_bid_size = 5
        bot.current_ask_id = "cid-ask-1"
        bot.current_ask_price = 50
        bot.current_ask_size = 5

        bot.om.active_orders["cid-bid-1"] = {
            "kalshi_order_id": "k-bid-1",
            "ticker": "KXNFLGAME-26DEC27SFKC-SF",
            "count": 5,
            "action": "buy",
            "side": "yes",
        }
        bot.om.active_orders["cid-ask-1"] = {
            "kalshi_order_id": "k-ask-1",
            "ticker": "KXNFLGAME-26DEC27SFKC-SF",
            "count": 5,
            "action": "sell",
            "side": "yes",
        }
        bot.om.cancel_order = AsyncMock(return_value=True)
        bot.om.reconcile_resting_orders = AsyncMock(return_value=0)

        # Simulate WS full fill of bid (5/5) and partial fill of ask (2/5)
        bot.inv_manager._delivered_qty_by_order_id["k-bid-1"] = Decimal("5")
        bot.inv_manager._delivered_qty_by_order_id["k-ask-1"] = Decimal("2")

        ok = await bot._cancel_all_quotes()
        assert ok is True
        # Bid was already 100% filled -> cleared locally & marked cleared, NOT sent to DELETE!
        assert bot.current_bid_id is None
        assert "cid-bid-1" not in bot.om.active_orders
        assert bot.om._is_recently_cleared("cid-bid-1", "k-bid-1") is True
        # Ask was only partially filled (2/5) -> MUST still call cancel_order!
        bot.om.cancel_order.assert_awaited_once_with("cid-ask-1")

    @pytest.mark.asyncio
    async def test_order_manager_cancel_404_short_circuits_when_already_marked_cleared(self):
        om = OrderManager.__new__(OrderManager)
        om.active_orders = {
            "cid-1": {
                "kalshi_order_id": "k-1",
                "ticker": "KXNFLGAME-26DEC27SFKC-SF",
                "exchange_index": 0,
            }
        }
        om._recently_cleared_orders = {}
        om._recent_clear_ttl_seconds = 30.0
        om._mark_order_cleared("cid-1", "k-1")
        om.rate_limiter = MagicMock()
        om.rate_limiter.acquire = AsyncMock()
        om._delete_request = MagicMock(return_value=MagicMock(status_code=404, text="not found"))
        om.get_order_status = AsyncMock()
        om._update_db_order_status = MagicMock()

        res = await om.cancel_order("cid-1")
        assert res is True
        assert "cid-1" not in om.active_orders
        # Must NOT hit stale GET /orders/{id} when already verified cleared!
        om.get_order_status.assert_not_awaited()


class TestCrossVenueRecorderBBODeduplication:
    @pytest.mark.asyncio
    async def test_cross_venue_deduplicates_size_only_ticks_within_heartbeat(self, tmp_path):
        clock = {"ts_ms": 1798390000000, "mono": 100.0}
        recorder = MarketDataRecorder(
            tickers=["KXNFLGAME-26DEC27SFKC-SF"],
            output_dir=tmp_path,
            include_polymarket_us=True,
            cross_venue_heartbeat_seconds=1.0,
            clock_ms=lambda: clock["ts_ms"],
            mono_clock=lambda: clock["mono"],
        )
        recorder.attach_polymarket_us_match(
            PolymarketUSMatch(
                kalshi_ticker="KXNFLGAME-26DEC27SFKC-SF",
                pm_slug="aec-nfl-sf-kc-2026-12-27-v2",
                league="nfl",
                target_is_long=True,
                long_team="San Francisco 49ers",
                short_team="Kansas City Chiefs",
                tick_size=Decimal("0.001"),
                fee_coefficient=0.0695,
                game_start_time=None,
                end_time=None,
            )
        )

        # Initial Kalshi + PM-US snapshot -> row #1 recorded
        await recorder.handle_kalshi_message(
            {
                "type": "orderbook_snapshot",
                "msg": {
                    "market_ticker": "KXNFLGAME-26DEC27SFKC-SF",
                    "yes": [[49, 100]],
                    "no": [[50, 100]],
                },
            }
        )
        recorder.handle_polymarket_us_ws_message(
            {
                "marketData": {
                    "marketSlug": "aec-nfl-sf-kc-2026-12-27-v2",
                    "bids": [{"px": {"value": "0.495"}, "qty": "50"}],
                    "offers": [{"px": {"value": "0.496"}, "qty": "50"}],
                }
            }
        )
        assert recorder.stats.rows_recorded["cross_venue"] == 1

        # 5 size-only ticks 50ms apart with IDENTICAL BBO prices -> ALL deduplicated!
        for _ in range(5):
            clock["ts_ms"] += 50
            clock["mono"] += 0.05
            recorder.handle_polymarket_us_ws_message(
                {
                    "marketData": {
                        "marketSlug": "aec-nfl-sf-kc-2026-12-27-v2",
                        "bids": [{"px": {"value": "0.495"}, "qty": "55"}],
                        "offers": [{"px": {"value": "0.496"}, "qty": "45"}],
                    }
                }
            )
        assert recorder.stats.rows_recorded["cross_venue"] == 1

        # Price changes by 0.1c only 10ms later -> IMMEDIATELY recorded (row #2)!
        clock["ts_ms"] += 10
        clock["mono"] += 0.01
        recorder.handle_polymarket_us_ws_message(
            {
                "marketData": {
                    "marketSlug": "aec-nfl-sf-kc-2026-12-27-v2",
                    "bids": [{"px": {"value": "0.496"}, "qty": "55"}],
                    "offers": [{"px": {"value": "0.497"}, "qty": "45"}],
                }
            }
        )
        assert recorder.stats.rows_recorded["cross_venue"] == 2

        # Unchanged BBO after 1.0s heartbeat -> recorded (row #3)!
        clock["ts_ms"] += 1000
        clock["mono"] += 1.0
        recorder.handle_polymarket_us_ws_message(
            {
                "marketData": {
                    "marketSlug": "aec-nfl-sf-kc-2026-12-27-v2",
                    "bids": [{"px": {"value": "0.496"}, "qty": "60"}],
                    "offers": [{"px": {"value": "0.497"}, "qty": "40"}],
                }
            }
        )
        assert recorder.stats.rows_recorded["cross_venue"] == 3
