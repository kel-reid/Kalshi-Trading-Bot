"""
Unit tests for post-slate empirical cleanup fixes (Issue #119 / PR #122):
1. Polymarket US zombie finished-game auto-rotation (settled mode), mid-cycle hold
   invalidation, post-sweep inventory recheck, and 1c replace tolerance.
2. Polymarket US independent per-slot retirement/replacement preserving inventory-holding
   siblings in `run_polymarket_us_orchestrator`.
3. Polymarket US discovery tiered urgency ranking and shortlist exhaustion protection.
4. Kalshi MarketMaker clearing of locally filled quotes with DB terminal-status
   persistence & OrderManager 404 short-circuit.
5. MarketDataRecorder cross_venue BBO deduplication with 1s heartbeat.
"""

from __future__ import annotations

import asyncio
import datetime
from decimal import Decimal
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from backtest.recorder import MarketDataRecorder
import config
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
    discover_polymarket_us_markets,
    rank_polymarket_us_markets,
)


class TestPolymarketUSZombieRotationAndTolerance:
    def _make_hydrated_bot(self, **cfg_overrides) -> PolymarketUSMarketMaker:
        defaults = dict(
            market_slug="aec-nba-atl-sa-2026-12-27-v2",
            dry_run=True,
            settled_hold_seconds=300.0,
            settled_price_low_cents=3.0,
            settled_price_high_cents=97.0,
        )
        defaults.update(cfg_overrides)
        cfg = PolymarketUSBotConfig(**defaults)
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

    def test_settled_hold_invalidated_by_mid_cycle_book_recovery_and_position_updates(self):
        # 1) Mid-cycle book recovery (0.01/0.02 -> 0.49/0.50 -> 0.01/0.02 between quote ticks)
        bot = self._make_hydrated_bot()
        self._set_book(bot, "0.010", "0.020", mono=1000.0)
        bot.compute_target_quotes(now_mono=1000.0)
        assert bot._settled_since_mono == 1000.0

        self._set_book(bot, "0.490", "0.500", mono=1100.0)
        bot._record_mid_from_book(bot.orderbook, now_mono=1100.0, now_wall=1700000100.0)
        assert bot._settled_since_mono is None

        self._set_book(bot, "0.010", "0.020", mono=1200.0)
        bot._record_mid_from_book(bot.orderbook, now_mono=1200.0, now_wall=1700000200.0)
        _, _, _, _, mode_at_1300 = bot.compute_target_quotes(now_mono=1300.0)
        assert mode_at_1300 != "settled"  # restarted at 1300, must NOT fire yet!
        assert bot._settled_since_mono == 1300.0

        # 2) Mid-cycle private position sequence 0 -> 5 -> 0 invalidates hold
        bot._apply_ws_position_envelope({"marketSlug": bot.market_slug, "netPosition": "5"})
        assert bot._settled_since_mono is None
        bot._apply_ws_position_envelope({"marketSlug": bot.market_slug, "netPosition": "0"})
        assert bot._settled_since_mono is None
        _, _, _, _, mode_after_pos = bot.compute_target_quotes(now_mono=1650.0)
        assert mode_after_pos != "settled"
        assert bot._settled_since_mono == 1650.0

    @pytest.mark.asyncio
    @pytest.mark.parametrize("sweep_cleared", [True, False])
    async def test_settled_sweep_aborts_rotation_if_inventory_arrives_during_sweep(self, sweep_cleared):
        bot = self._make_hydrated_bot(dry_run=False)
        bot.private_ws = MagicMock(is_connected=True, connection_epoch=1)
        bot._last_synced_private_epoch = 1
        bot._reconcile_portfolio_state = AsyncMock(return_value=True)
        now_mono = time.monotonic()
        bot._last_reconcile_mono = now_mono
        self._set_book(bot, "0.001", "0.002", mono=now_mono)
        bot._settled_since_mono = now_mono - 400.0  # guaranteed >= 300s even on freshly booted CI VMs

        async def _fill_during_sweep(reason: str) -> bool:
            bot.net_position = Decimal("5")
            return sweep_cleared

        bot._drain_and_sweep = AsyncMock(side_effect=_fill_during_sweep)
        mode = await bot.execute_quote_cycle()
        assert mode == "settled_aborted_inventory"
        assert bot._settled_since_mono is None
        assert bot._ambiguous_order_latch is (not sweep_cleared)

    @pytest.mark.asyncio
    async def test_orchestrator_retires_settled_slot_without_stopping_inventory_holding_sibling(self, monkeypatch):
        import base64
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives import serialization
        import main as main_mod

        priv = Ed25519PrivateKey.generate()
        raw_32 = priv.private_bytes(
            serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption()
        )
        secret_b64 = base64.b64encode(raw_32).decode("ascii")

        monkeypatch.setattr(config, "POLYMARKET_BOT_ENABLED", True)
        monkeypatch.setattr(config, "POLYMARKET_DRY_RUN", True)
        monkeypatch.setattr(config, "POLYMARKET_KEY_ID", "pm-test-key")
        monkeypatch.setattr(config, "POLYMARKET_SECRET_KEY", secret_b64)
        monkeypatch.setattr(config, "POLYMARKET_TARGET_SLUG", "")
        monkeypatch.setattr(config, "POLYMARKET_MAX_CONCURRENT_MARKETS", 2)
        monkeypatch.setattr(config, "POLYMARKET_MAX_SESSION_LOSS_CENTS", 500.0)
        monkeypatch.setattr(config, "POLYMARKET_KALSHI_ANCHOR_ENABLED", False)

        created_slots: dict[str, object] = {}
        replacement_started = asyncio.Event()
        release_sibling = asyncio.Event()

        class _FakeSlot:
            def __init__(self, client, cfg, pnl_tracker=None, heartbeat_path=None, **_kwargs):
                self.market_slug = cfg.market_slug
                self.cfg = cfg
                self.pnl_tracker = pnl_tracker
                self._session_stop_triggered = False
                self.stop_requested_before_replacement = False
                self.stop_calls = 0
                created_slots[self.market_slug] = self

            def request_stop(self):
                if not replacement_started.is_set() and self.market_slug == "aec-nba-mem-lal-2026-12-27-v2":
                    self.stop_requested_before_replacement = True

            async def drain_inflight_submissions(self, timeout_seconds=None):
                return True

            async def start(self):
                if self.market_slug == "aec-nba-atl-sa-2026-12-27-v2":
                    # Slot 1 finishes cleanly via settled mode immediately
                    return None
                if self.market_slug == "aec-nba-bos-mia-2026-12-27-v2":
                    # Replacement slot started! Release the sibling so test can finish cleanly
                    replacement_started.set()
                    release_sibling.set()
                    self._session_stop_triggered = True
                    return None
                # Slot 2 (mem-lal, holding open inventory) stays running until replacement launches
                await release_sibling.wait()
                return None

            async def stop(self):
                self.stop_calls += 1
                return True

        initial_cands = [
            PolymarketUSMarketCandidate(slug="aec-nba-atl-sa-2026-12-27-v2", title="ATL vs SA", league="nba"),
            PolymarketUSMarketCandidate(slug="aec-nba-mem-lal-2026-12-27-v2", title="MEM vs LAL", league="nba"),
        ]
        replacement_cands = [
            PolymarketUSMarketCandidate(slug="aec-nba-atl-sa-2026-12-27-v2", title="ATL vs SA", league="nba"),
            PolymarketUSMarketCandidate(slug="aec-nba-mem-lal-2026-12-27-v2", title="MEM vs LAL", league="nba"),
            PolymarketUSMarketCandidate(slug="aec-nba-bos-mia-2026-12-27-v2", title="BOS vs MIA", league="nba"),
        ]

        with patch("utils.metrics.start_metrics_server"), \
             patch("main.signal.signal"), \
             patch("utils.alerting.send_alert", new_callable=AsyncMock), \
             patch("utils.polymarket_us_discovery.discover_polymarket_us_markets", side_effect=[initial_cands, replacement_cands]), \
             patch("strategy.polymarket_us_market_maker.PolymarketUSMarketMaker", _FakeSlot):
            await asyncio.wait_for(main_mod.run_polymarket_us_orchestrator(), timeout=3.0)

        assert replacement_started.is_set()
        assert "aec-nba-bos-mia-2026-12-27-v2" in created_slots
        # Sibling mem-lal MUST NOT have been stopped when atl-sa settled!
        assert created_slots["aec-nba-mem-lal-2026-12-27-v2"].stop_requested_before_replacement is False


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
        assert [c.slug for c in ranked] == [
            "aec-nba-atl-sa-2026-12-27-v2",
            "aec-nfl-sf-kc-2026-12-27-v2",
            "aec-nba-mem-lal-2026-12-27-v2",
            "aec-nfl-nyg-det-2026-12-28-v2",
        ]

    def test_eight_finished_high_liquidity_games_do_not_exhaust_discovery_shortlist(self):
        now = datetime.datetime(2026, 12, 27, 23, 0, 0, tzinfo=datetime.timezone.utc)
        events = []
        # 8 high-liquidity finished games (started 3h ago, still open with buffered endDate, extreme BBO)
        for i in range(8):
            events.append(
                {
                    "slug": f"aec-nfl-finished-{i}",
                    "title": f"NFL Finished {i}",
                    "status": "MARKET_STATUS_OPEN",
                    "gameStartTime": (now - datetime.timedelta(hours=3)).isoformat(),
                    "endDate": (now + datetime.timedelta(hours=10)).isoformat(),
                    "liquidity": str(500000 - i * 1000),
                    "volume": "900000",
                }
            )
        # 1 long live overtime game (started 5h ago, lower liquidity, healthy 48c/50c BBO)
        events.append(
            {
                "slug": "aec-nfl-live-overtime",
                "title": "NFL Live OT",
                "status": "MARKET_STATUS_OPEN",
                "gameStartTime": (now - datetime.timedelta(hours=5)).isoformat(),
                "endDate": (now + datetime.timedelta(hours=10)).isoformat(),
                "liquidity": "5000",
                "volume": "10000",
            }
        )

        mock_client = MagicMock()
        mock_client.list_events.return_value = events

        def _bbo(slug: str):
            if slug == "aec-nfl-live-overtime":
                return (Decimal("0.48"), Decimal("0.50"))
            return (Decimal("0.01"), Decimal("0.02"))  # finished blowout outside 25c-75c

        mock_client.get_bbo.side_effect = _bbo

        discovered = discover_polymarket_us_markets(
            mock_client, leagues=("nfl",), limit=1, enrich_bbo=True, max_bbo_probes=20, now=now
        )
        assert [c.slug for c in discovered] == ["aec-nfl-live-overtime"]

    def test_stale_historical_start_demoted_while_long_overtime_stays_imminent(self):
        now = datetime.datetime(2026, 12, 27, 23, 0, 0, tzinfo=datetime.timezone.utc)
        stale_finished = PolymarketUSMarketCandidate(
            slug="aec-nfl-old-finished",
            title="Old Finished",
            league="nfl",
            game_start_time=now - datetime.timedelta(hours=10),
            end_time=now + datetime.timedelta(hours=10),
            liquidity_dollars=Decimal("900000"),
            best_bid=Decimal("0.48"),
            best_ask=Decimal("0.50"),
        )
        long_overtime = PolymarketUSMarketCandidate(
            slug="aec-nfl-5h-overtime",
            title="Long OT",
            league="nfl",
            game_start_time=now - datetime.timedelta(hours=5),
            end_time=now + datetime.timedelta(hours=10),
            liquidity_dollars=Decimal("10000"),
            best_bid=Decimal("0.48"),
            best_ask=Decimal("0.50"),
        )
        ranked = rank_polymarket_us_markets([stale_finished, long_overtime], max_results=2, now=now)
        assert [c.slug for c in ranked] == ["aec-nfl-5h-overtime", "aec-nfl-old-finished"]

    def test_wcbb_and_team_abbreviation_nfl_never_classify_as_nfl_or_nba(self):
        from utils.polymarket_us_discovery import classify_sports_league, extract_markets_from_events

        # Exact production regression: North Florida ('nfl') in Women's College Basketball ('wcbb')
        assert classify_sports_league(
            "aec-wcbb-tarl-nfl-2026-12-29",
            title="Tarleton State (W) vs. North Florida (W)",
        ) is None
        # Men's CBB with North Florida ('nfl') must classify as ncaab, NOT nfl
        assert classify_sports_league(
            "aec-cbb-tarl-nfl-2026-12-29",
            title="Tarleton State vs. North Florida",
        ) == "ncaab"
        # WNBA and explicit women's basketball titles are strictly excluded
        assert classify_sports_league("aec-wnba-ny-la-2026-07-01", title="Liberty vs Sparks") is None
        assert classify_sports_league("women-basketball-game", title="Women's Basketball NBA Special") is None
        # Valid NBA and NFL structured slugs continue classifying accurately
        assert classify_sports_league("aec-nba-no-tor-2026-12-28-v2") == "nba"
        assert classify_sports_league("aec-nfl-nyg-det-2026-12-28-v2") == "nfl"

        # config._resolve_sport_league must enforce the same structured AEC-<LEAGUE> boundary
        assert config._resolve_sport_league("aec-wcbb-tarl-nfl-2026-12-29") is None
        assert config._resolve_sport_league("aec-cbb-tarl-nfl-2026-12-29") is None
        assert config._resolve_sport_league("aec-wnba-ny-la-2026-07-01") is None
        assert config._resolve_sport_league("aec-nfl-nyg-det-2026-12-28-v2") == "NFL"
        assert config._resolve_sport_league("aec-nba-no-tor-2026-12-28-v2") == "NBA"

        now = datetime.datetime(2026, 12, 29, 12, 0, 0, tzinfo=datetime.timezone.utc)
        end_iso = (now + datetime.timedelta(hours=4)).isoformat()
        events = [
            {
                "slug": "wcbb-tarl-nfl-2026-12-29",
                "title": "Tarleton State (W) vs. North Florida (W)",
                "endDate": end_iso,
                "markets": [
                    {
                        "slug": "aec-wcbb-tarl-nfl-2026-12-29",
                        "question": "Tarleton State (W) vs. North Florida (W)",
                        "active": True,
                        "status": "open",
                        "sportsMarketTypeV2": "moneyline",
                        "endDate": end_iso,
                        "marketSides": [
                            {"description": "Tarleton State (W)", "long": True, "team": {"abbreviation": "tarl", "league": "wcbb"}},
                            {"description": "North Florida (W)", "long": False, "team": {"abbreviation": "nfl", "league": "wcbb"}},
                        ],
                    }
                ],
            },
            {
                "slug": "cbb-tarl-nfl-2026-12-29",
                "title": "Tarleton State vs. North Florida",
                "endDate": end_iso,
                "markets": [
                    {
                        "slug": "aec-cbb-tarl-nfl-2026-12-29",
                        "question": "Tarleton State vs. North Florida",
                        "active": True,
                        "status": "open",
                        "sportsMarketTypeV2": "moneyline",
                        "endDate": end_iso,
                    }
                ],
            },
            {
                "slug": "nba-chi-atl-2026-12-29",
                "title": "Bulls vs Hawks",
                "endDate": end_iso,
                "markets": [
                    {
                        "slug": "aec-nba-chi-atl-2026-12-29-v2",
                        "question": "Bulls vs Hawks",
                        "active": True,
                        "status": "open",
                        "sportsMarketTypeV2": "moneyline",
                        "endDate": end_iso,
                    }
                ],
            },
        ]
        extracted = extract_markets_from_events(
            events, leagues=("nba", "nfl"), moneyline_only=True, now=now
        )
        assert [c.slug for c in extracted] == ["aec-nba-chi-atl-2026-12-29-v2"]

        # Isolated side-league guard: slug/title look like NBA, only marketSides[].team.league reveals wnba
        side_only_excluded = [
            {
                "slug": "nba-ny-la-2026-07-01",
                "title": "New York vs Los Angeles",
                "endDate": end_iso,
                "markets": [
                    {
                        "slug": "aec-nba-ny-la-2026-07-01",
                        "question": "New York vs Los Angeles",
                        "active": True,
                        "status": "open",
                        "sportsMarketTypeV2": "moneyline",
                        "endDate": end_iso,
                        "marketSides": [
                            {"description": "New York", "long": True, "team": {"abbreviation": "ny", "league": "wnba"}},
                            {"description": "Los Angeles", "long": False, "team": {"abbreviation": "la", "league": "wnba"}},
                        ],
                    }
                ],
            }
        ]
        assert extract_markets_from_events(
            side_only_excluded, leagues=("nba", "nfl"), moneyline_only=True, now=now
        ) == []


class TestKalshiLocallyFilledQuoteClearing:
    @pytest.mark.asyncio
    async def test_fully_filled_resting_quote_is_cleared_and_persists_executed_without_delete(self):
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
        bot.om.active_orders["cid-extra-1"] = {
            "kalshi_order_id": "k-extra-1",
            "ticker": "KXNFLGAME-26DEC27SFKC-SF",
            "count": 3,
            "action": "buy",
            "side": "yes",
        }
        bot.om.cancel_order = AsyncMock(return_value=True)
        bot.om.reconcile_resting_orders = AsyncMock(return_value=0)
        bot.om._update_db_order_status = MagicMock()

        # Simulate WS full fill of bid (5/5) + extra tracked order (3/3), and partial fill of ask (2/5)
        bot.inv_manager._delivered_qty_by_order_id["k-bid-1"] = Decimal("5")
        bot.inv_manager._delivered_qty_by_order_id["k-extra-1"] = Decimal("3")
        bot.inv_manager._delivered_qty_by_order_id["k-ask-1"] = Decimal("2")

        ok = await bot._cancel_all_quotes()
        assert ok is True
        # Bid and extra order were 100% filled -> cleared locally, DB updated to 'executed', NOT sent to DELETE!
        assert bot.current_bid_id is None
        assert "cid-bid-1" not in bot.om.active_orders
        assert "cid-extra-1" not in bot.om.active_orders
        assert bot.om._is_recently_cleared("cid-bid-1", "k-bid-1") is True
        assert bot.om._is_recently_cleared("cid-extra-1", "k-extra-1") is True
        bot.om._update_db_order_status.assert_any_call("cid-bid-1", "executed", kalshi_order_id="k-bid-1")
        bot.om._update_db_order_status.assert_any_call("cid-extra-1", "executed", kalshi_order_id="k-extra-1")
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
