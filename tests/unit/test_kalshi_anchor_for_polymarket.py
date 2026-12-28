"""
Unit tests for Issue #119 Step 4A: Kalshi WebSocket Fair-Value Anchor & Asymmetric
Stale-Side Shield for Polymarket US (`polymarket-bot`).
"""

from __future__ import annotations

import datetime
from decimal import Decimal
import pathlib
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import config
from data.cross_venue_shadow import PolymarketUSMatch
from data.kalshi_anchor_feed import (
    KalshiAnchorFeed,
    KalshiAnchorQuote,
    align_kalshi_top_of_book_to_pm_us,
    discover_kalshi_matches_for_polymarket_candidates,
)
from execution.exchange_gateway import NormalizedBookLevel, NormalizedOrderbook, NormalizedOrderResult
from strategy.fair_value import (
    FairValueEstimate,
    apply_decimal_stale_side_shield,
)
from strategy.polymarket_us_market_maker import (
    PolymarketUSBotConfig,
    PolymarketUSMarketMaker,
)
from utils.polymarket_us_discovery import PolymarketUSMarketCandidate


def _make_pm_cand(
    slug: str,
    league: str,
    long_team: str,
    short_team: str,
    game_start: datetime.datetime,
) -> PolymarketUSMarketCandidate:
    return PolymarketUSMarketCandidate(
        slug=slug,
        title=f"{long_team} vs {short_team}",
        league=league,
        game_start_time=game_start,
        end_time=game_start + datetime.timedelta(hours=10),
        tick_size=Decimal("0.001"),
        raw={
            "marketSides": [
                {"long": True, "description": long_team, "team": {"name": long_team}},
                {"long": False, "description": short_team, "team": {"name": short_team}},
            ],
            "feeCoefficient": "0.0695",
        },
    )


class TestKalshiReverseMatchingAndAlignment:
    def test_discover_prefers_direct_long_match_falls_back_to_inverted_and_caches_per_league(self):
        start = datetime.datetime(2026, 12, 28, 20, 0, 0, tzinfo=datetime.timezone.utc)
        nyg_det = _make_pm_cand(
            "aec-nfl-nyg-det-2026-12-28-v2", "nfl", "New York Giants", "Detroit Lions", start
        )
        sf_kc = _make_pm_cand(
            "aec-nfl-sf-kc-2026-12-28-v2", "nfl", "San Francisco 49ers", "Kansas City Chiefs", start
        )
        no_tor = _make_pm_cand(
            "aec-nba-no-tor-2026-12-28-v2", "nba", "New Orleans Pelicans", "Toronto Raptors", start
        )

        fetch_calls: list[str] = []

        def _fake_fetch(limit=200, series_ticker=None):
            fetch_calls.append(series_ticker)
            if series_ticker == "KXNFLGAME":
                return [
                    {"ticker": "KXNFLGAME-26DEC28NYGDET-DET"},  # inverted
                    {"ticker": "KXNFLGAME-26DEC28NYGDET-NYG"},  # direct (must be preferred!)
                    {"ticker": "KXNFLGAME-26DEC28SFKC-KC"},     # only inverted available
                ]
            if series_ticker == "KXNBAGAME":
                return [
                    {"ticker": "KXNBAGAME-26DEC28NOPTOR-NOP"},
                ]
            return []

        matches = discover_kalshi_matches_for_polymarket_candidates(
            [nyg_det, sf_kc, no_tor],
            markets_fetcher=_fake_fetch,
        )
        # Only 1 REST fetch per league (nfl fetched once for 2 candidates, nba fetched once)
        assert fetch_calls == ["KXNFLGAME", "KXNBAGAME"]
        assert matches["aec-nfl-nyg-det-2026-12-28-v2"].kalshi_ticker == "KXNFLGAME-26DEC28NYGDET-NYG"
        assert matches["aec-nfl-nyg-det-2026-12-28-v2"].target_is_long is True
        assert matches["aec-nfl-sf-kc-2026-12-28-v2"].kalshi_ticker == "KXNFLGAME-26DEC28SFKC-KC"
        assert matches["aec-nfl-sf-kc-2026-12-28-v2"].target_is_long is False
        assert matches["aec-nba-no-tor-2026-12-28-v2"].kalshi_ticker == "KXNBAGAME-26DEC28NOPTOR-NOP"
        assert matches["aec-nba-no-tor-2026-12-28-v2"].target_is_long is True

    def test_align_kalshi_top_of_book_direct_and_inverted_microprice(self):
        # Direct: Kalshi bid=44c (qty=100), ask=45c (qty=300) -> microprice leans toward bid (44.25c)
        direct = align_kalshi_top_of_book_to_pm_us(
            (44.0, 100.0),
            (45.0, 300.0),
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-NYG",
            pm_slug="aec-nfl-nyg-det-2026-12-28-v2",
            target_is_long=True,
            updated_mono=100.0,
        )
        assert direct is not None
        assert direct.best_bid_cents == 44.0
        assert direct.best_ask_cents == 45.0
        assert direct.mid_cents == 44.5
        assert direct.microprice_cents == 44.25
        assert direct.spread_cents == 1.0

        # Inverted: Kalshi YES represents SHORT team at 44/45 (100/300) -> PM-US LONG team is 55/56 (300/100)
        # Heavy bid size (300) vs light ask size (100) -> microprice leans toward ask (55.75c = 100 - 44.25c)!
        inverted = align_kalshi_top_of_book_to_pm_us(
            (44.0, 100.0),
            (45.0, 300.0),
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-DET",
            pm_slug="aec-nfl-nyg-det-2026-12-28-v2",
            target_is_long=False,
            updated_mono=100.0,
        )
        assert inverted is not None
        assert inverted.best_bid_cents == 55.0
        assert inverted.best_ask_cents == 56.0
        assert inverted.best_bid_size == 300.0
        assert inverted.best_ask_size == 100.0
        assert inverted.mid_cents == 55.5
        assert inverted.microprice_cents == 55.75

        # Crossed or zero-size books fail closed (None)
        assert align_kalshi_top_of_book_to_pm_us(
            (50.0, 10.0), (50.0, 10.0), kalshi_ticker="T", pm_slug="S", target_is_long=True, updated_mono=100.0
        ) is None
        assert align_kalshi_top_of_book_to_pm_us(
            (49.0, 0.0), (50.0, 10.0), kalshi_ticker="T", pm_slug="S", target_is_long=True, updated_mono=100.0
        ) is None


class TestKalshiAnchorFeedLifecycle:
    @pytest.mark.asyncio
    async def test_feed_ingests_ws_snapshot_and_delta_and_unsubscribes_on_detach(self):
        mock_ws = MagicMock()
        mock_ws.add_message_handler = MagicMock()
        mock_ws.subscribe = AsyncMock()
        mock_ws.unsubscribe = AsyncMock()

        now = {"mono": 500.0}
        feed = KalshiAnchorFeed(ws_client=mock_ws, mono_clock=lambda: now["mono"])

        match = PolymarketUSMatch(
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-DET",
            pm_slug="aec-nfl-nyg-det-2026-12-28-v2",
            league="nfl",
            target_is_long=False,
            long_team="New York Giants",
            short_team="Detroit Lions",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )
        await feed.attach_match(match)
        mock_ws.subscribe.assert_awaited_once_with(["orderbook_delta"], ["KXNFLGAME-26DEC28NYGDET-DET"])

        # Kalshi snapshot: DET YES bid=73 (qty=100), NO bid=26 (so YES ask=74, qty=100)
        # Inverted for NYG (PM-US LONG): bid=26, ask=27, mid=26.5
        await feed._handle_ws_message(
            {
                "type": "orderbook_snapshot",
                "msg": {
                    "market_ticker": "KXNFLGAME-26DEC28NYGDET-DET",
                    "yes": [[73, 100]],
                    "no": [[26, 100]],
                },
            }
        )
        q = feed.get_quote("aec-nfl-nyg-det-2026-12-28-v2")
        assert q is not None
        assert q.best_bid_cents == 26.0
        assert q.best_ask_cents == 27.0
        assert q.mid_cents == 26.5
        assert q.age_seconds(now=501.5) == pytest.approx(1.5)

        # If Kalshi book becomes one-sided (YES cleared), quote is cleared immediately (fail-closed)
        now["mono"] = 502.0
        await feed._handle_ws_message(
            {
                "type": "orderbook_delta",
                "msg": {
                    "market_ticker": "KXNFLGAME-26DEC28NYGDET-DET",
                    "side": "yes",
                    "price": 73,
                    "delta": -100,
                },
            }
        )
        assert feed.get_quote("aec-nfl-nyg-det-2026-12-28-v2") is None

        await feed.detach_slug("aec-nfl-nyg-det-2026-12-28-v2")
        mock_ws.unsubscribe.assert_awaited_once_with(["orderbook_delta"], ["KXNFLGAME-26DEC28NYGDET-DET"])


class TestDecimalStaleSideShield:
    def _blended_fv(self, local_c: float, anchor_c: float) -> FairValueEstimate:
        return FairValueEstimate(
            kalshi_mid_cents=local_c,
            fair_value_cents=local_c + 0.7 * (anchor_c - local_c),
            anchor_price_cents=anchor_c,
            effective_weight=0.7,
            reason="blended",
        )

    def test_positive_divergence_widens_pulls_flat_and_ratchets_long_exit(self):
        # +1.2c divergence (>= 1.0c widen, < 1.5c pull): widens ASK up to ceil_tick(51.2 + 1.0 = 52.2c = $0.522)
        res_widen = apply_decimal_stale_side_shield(
            Decimal("0.485"),
            Decimal("0.515"),
            local_ref_cents=50.0,
            fair_value_estimate=self._blended_fv(50.0, 51.2),
            tick_size=Decimal("0.001"),
            net_position=Decimal("0"),
            widen_threshold_cents=1.0,
            pull_threshold_cents=1.5,
            buffer_cents=1.0,
        )
        assert res_widen.action == "widen_ask"
        assert res_widen.bid == Decimal("0.485")
        assert res_widen.ask == Decimal("0.522")
        assert res_widen.min_safe_ask == Decimal("0.522")

        # +2.0c divergence (>= 1.5c pull) while flat: pulls ASK to None
        res_pull = apply_decimal_stale_side_shield(
            Decimal("0.485"),
            Decimal("0.515"),
            local_ref_cents=50.0,
            fair_value_estimate=self._blended_fv(50.0, 52.0),
            tick_size=Decimal("0.001"),
            net_position=Decimal("0"),
            widen_threshold_cents=1.0,
            pull_threshold_cents=1.5,
            buffer_cents=1.0,
        )
        assert res_pull.action == "pull_ask"
        assert res_pull.bid == Decimal("0.485")
        assert res_pull.ask is None

        # +2.0c divergence while LONG 5: ratchets exit ASK up instead of pulling exit
        res_ratchet = apply_decimal_stale_side_shield(
            Decimal("0.485"),
            Decimal("0.515"),
            local_ref_cents=50.0,
            fair_value_estimate=self._blended_fv(50.0, 52.0),
            tick_size=Decimal("0.001"),
            net_position=Decimal("5"),
            widen_threshold_cents=1.0,
            pull_threshold_cents=1.5,
            buffer_cents=1.0,
        )
        assert res_ratchet.action == "ratchet_exit_ask"
        assert res_ratchet.ask == Decimal("0.530")

    def test_negative_divergence_pulls_flat_bid_ratchets_short_and_inactive_in_shadow(self):
        # -2.0c divergence while flat -> pulls BID to None
        res_pull = apply_decimal_stale_side_shield(
            Decimal("0.485"),
            Decimal("0.515"),
            local_ref_cents=50.0,
            fair_value_estimate=self._blended_fv(50.0, 48.0),
            tick_size=Decimal("0.001"),
            net_position=Decimal("0"),
            widen_threshold_cents=1.0,
            pull_threshold_cents=1.5,
            buffer_cents=1.0,
        )
        assert res_pull.action == "pull_bid"
        assert res_pull.bid is None
        assert res_pull.ask == Decimal("0.515")

        # -2.0c divergence while SHORT 5 -> ratchets covering BID down to $0.470
        res_ratchet = apply_decimal_stale_side_shield(
            Decimal("0.485"),
            Decimal("0.515"),
            local_ref_cents=50.0,
            fair_value_estimate=self._blended_fv(50.0, 48.0),
            tick_size=Decimal("0.001"),
            net_position=Decimal("-5"),
            widen_threshold_cents=1.0,
            pull_threshold_cents=1.5,
            buffer_cents=1.0,
        )
        assert res_ratchet.action == "ratchet_exit_bid"
        assert res_ratchet.bid == Decimal("0.470")

        # Shadow mode must be strictly inactive
        res_shadow = apply_decimal_stale_side_shield(
            Decimal("0.485"),
            Decimal("0.515"),
            local_ref_cents=50.0,
            fair_value_estimate=self._blended_fv(50.0, 48.0),
            tick_size=Decimal("0.001"),
            net_position=Decimal("0"),
            shadow_mode=True,
        )
        assert res_shadow.action == "none"
        assert res_shadow.bid == Decimal("0.485")
        assert res_shadow.ask == Decimal("0.515")


class TestPolymarketUSBotKalshiAnchorIntegration:
    def _make_bot(self, feed, **cfg_overrides) -> PolymarketUSMarketMaker:
        defaults = dict(
            market_slug="aec-nfl-nyg-det-2026-12-28-v2",
            tick_size=Decimal("0.001"),
            min_spread_cents=3.0,
            order_size=Decimal("5"),
            order_dollars=Decimal("10.0"),
            max_position_contracts=Decimal("5"),
            microprice_enabled=False,
            l2_imbalance_levels=0,
            kalshi_anchor_enabled=True,
            kalshi_anchor_shadow_mode=False,
            kalshi_anchor_weight=0.70,
            kalshi_anchor_max_age_seconds=5.0,
            kalshi_anchor_max_spread_cents=6.0,
            kalshi_shield_enabled=True,
            kalshi_shield_widen_cents=1.0,
            kalshi_shield_pull_cents=1.5,
            kalshi_shield_buffer_cents=1.0,
            dry_run=True,
        )
        defaults.update(cfg_overrides)
        bot = PolymarketUSMarketMaker(MagicMock(), PolymarketUSBotConfig(**defaults), kalshi_anchor_feed=feed)
        bot.hydrated_balance = True
        bot.hydrated_positions = True
        bot.available_dollars = Decimal("25.0")
        bot.total_equity_dollars = Decimal("25.0")
        bot.orderbook = NormalizedOrderbook(
            venue="polymarket_us",
            market_id=bot.market_slug,
            bids=[NormalizedBookLevel(Decimal("0.499"), Decimal("100"))],
            asks=[NormalizedBookLevel(Decimal("0.501"), Decimal("100"))],
        )
        bot._last_bid_update_mono = 1000.0
        bot._last_ask_update_mono = 1000.0
        return bot

    def test_kalshi_anchor_blends_fair_value_and_pulls_stale_ask_on_2c_jump(self):
        feed = MagicMock()
        # Kalshi jumped +2.0c above PM-US (52.0c vs 50.0c), fresh (age=0s, spread=1.0c)
        feed.get_quote.return_value = KalshiAnchorQuote(
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-NYG",
            pm_slug="aec-nfl-nyg-det-2026-12-28-v2",
            target_is_long=True,
            best_bid_cents=51.5,
            best_ask_cents=52.5,
            best_bid_size=100.0,
            best_ask_size=100.0,
            mid_cents=52.0,
            microprice_cents=52.0,
            spread_cents=1.0,
            updated_mono=1000.0,
        )

        # Live mode: ASK pulled to None while flat; BID shifts upward toward Kalshi (clamped passively < best_ask 0.501)
        bot_live = self._make_bot(feed, kalshi_anchor_shadow_mode=False)
        bid_px, ask_px, bid_qty, ask_qty, mode = bot_live.compute_target_quotes(now_mono=1000.0)
        assert mode == "normal"
        assert ask_px is None and ask_qty == Decimal("0")
        assert bid_px is not None and bid_px > Decimal("0.485") and bid_px < Decimal("0.501")

        # Shadow mode: quotes strictly ignore Kalshi jump (symmetric around 50.0c with 3.0c spread -> 0.485 / 0.515)
        bot_shadow = self._make_bot(feed, kalshi_anchor_shadow_mode=True)
        s_bid, s_ask, _, _, s_mode = bot_shadow.compute_target_quotes(now_mono=1000.0)
        assert s_mode == "normal"
        assert s_bid == Decimal("0.485")
        assert s_ask == Decimal("0.515")

        # Stale Kalshi anchor (> 5s old): gracefully falls back to pure local PM-US pricing
        stale_bid, stale_ask, _, _, _ = bot_live.compute_target_quotes(now_mono=1006.0)
        assert stale_bid == Decimal("0.485")
        assert stale_ask == Decimal("0.515")

    @pytest.mark.asyncio
    async def test_sync_side_bypasses_replace_tolerance_when_resting_quote_violates_kalshi_shield(self):
        gw = MagicMock()
        gw.cancel_order.return_value = True
        gw.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id="aec-nfl-nyg-det-2026-12-28-v2",
            client_order_id="cid-ask-2",
            order_id="new-ask-2",
            status="resting",
            filled_quantity=Decimal("0"),
            remaining_quantity=Decimal("5"),
        )
        bot = self._make_bot(None, dry_run=False, replace_tolerance_dollars=Decimal("0.01"))
        bot.gateway = gw
        bot.private_ws = MagicMock(is_connected=True, connection_epoch=1)
        bot._last_synced_private_epoch = 1
        bot.active_ask_id = "old-ask-1"
        bot.active_ask_price = Decimal("0.515")
        bot.active_ask_qty = Decimal("5")

        # Shift is only $0.005 (< $0.01 replace_tolerance), but resting $0.515 violates shield_min_ask=$0.520!
        await bot._sync_side(
            "sell",
            Decimal("0.520"),
            Decimal("5"),
            shield_min_ask=Decimal("0.520"),
        )
        gw.cancel_order.assert_called_once_with("old-ask-1", bot.market_slug)
        gw.place_order.assert_called_once()
        assert bot.active_ask_price == Decimal("0.520")

    def test_config_and_docker_compose_wire_kalshi_anchor_env_vars_for_polymarket_bot(self):
        compose = (pathlib.Path(__file__).resolve().parents[2] / "docker-compose.yml").read_text(encoding="utf-8")
        pm_section = compose.split("polymarket-bot:", 1)[1].split("recorder:", 1)[0]
        expected_cfg = (
            "POLYMARKET_KALSHI_ANCHOR_ENABLED",
            "POLYMARKET_KALSHI_ANCHOR_SHADOW_MODE",
            "POLYMARKET_KALSHI_ANCHOR_WEIGHT",
            "POLYMARKET_KALSHI_ANCHOR_MAX_AGE_SECONDS",
            "POLYMARKET_KALSHI_ANCHOR_MAX_SPREAD_CENTS",
            "POLYMARKET_KALSHI_ANCHOR_MAX_DIVERGENCE_CENTS",
            "POLYMARKET_KALSHI_SHIELD_ENABLED",
            "POLYMARKET_KALSHI_SHIELD_WIDEN_CENTS",
            "POLYMARKET_KALSHI_SHIELD_PULL_CENTS",
            "POLYMARKET_KALSHI_SHIELD_BUFFER_CENTS",
        )
        for var in expected_cfg:
            assert hasattr(config, var), f"Missing {var} in config.py"
            assert var in pm_section, f"Missing {var} in docker-compose.yml polymarket-bot section"
        for auth_var in ("KALSHI_ENV", "KALSHI_API_KEY", "KALSHI_PRIVATE_KEY"):
            assert auth_var in pm_section, f"Missing {auth_var} in docker-compose.yml polymarket-bot section"

    @pytest.mark.asyncio
    async def test_orchestrator_starts_attaches_detaches_and_stops_kalshi_anchor_feed(self, monkeypatch):
        import asyncio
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
        monkeypatch.setattr(config, "POLYMARKET_MAX_CONCURRENT_MARKETS", 1)
        monkeypatch.setattr(config, "POLYMARKET_MAX_SESSION_LOSS_CENTS", 100.0)
        monkeypatch.setattr(config, "POLYMARKET_KALSHI_ANCHOR_ENABLED", True)

        fake_feed = MagicMock()
        fake_feed.start = AsyncMock()
        fake_feed.stop = AsyncMock()
        fake_feed.attach_match = AsyncMock()
        fake_feed.detach_slug = AsyncMock()

        received_feeds = []

        class _FakeSlot:
            def __init__(self, client, cfg, pnl_tracker=None, heartbeat_path=None, kalshi_anchor_feed=None):
                self.market_slug = cfg.market_slug
                self.cfg = cfg
                self._session_stop_triggered = True
                received_feeds.append(kalshi_anchor_feed)

            def request_stop(self):
                pass

            async def drain_inflight_submissions(self, timeout_seconds=None):
                return True

            async def start(self):
                return None

            async def stop(self):
                return True

        cand = PolymarketUSMarketCandidate(
            slug="aec-nfl-nyg-det-2026-12-28-v2", title="NYG vs DET", league="nfl"
        )
        fake_match = PolymarketUSMatch(
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-NYG",
            pm_slug=cand.slug,
            league="nfl",
            target_is_long=True,
            long_team="New York Giants",
            short_team="Detroit Lions",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )

        with patch("utils.metrics.start_metrics_server"), \
             patch("main.signal.signal"), \
             patch("utils.alerting.send_alert", new_callable=AsyncMock), \
             patch("data.kalshi_anchor_feed.has_kalshi_ws_credentials", return_value=True), \
             patch("data.kalshi_anchor_feed.KalshiAnchorFeed", return_value=fake_feed), \
             patch(
                 "data.kalshi_anchor_feed.discover_kalshi_matches_for_polymarket_candidates_async",
                 new_callable=AsyncMock,
                 return_value={cand.slug: fake_match},
             ), \
             patch("utils.polymarket_us_discovery.discover_polymarket_us_markets", return_value=[cand]), \
             patch("strategy.polymarket_us_market_maker.PolymarketUSMarketMaker", _FakeSlot):
            await asyncio.wait_for(main_mod.run_polymarket_us_orchestrator(), timeout=3.0)

        fake_feed.start.assert_awaited_once()
        fake_feed.attach_match.assert_awaited_once_with(fake_match)
        fake_feed.detach_slug.assert_awaited_once_with(cand.slug)
        fake_feed.stop.assert_awaited_once()
        assert received_feeds == [fake_feed]


class _FakeKalshiWS:
    def __init__(self):
        self.handlers = []
        self.subscribed = []
        self.unsubscribed = []
        self.ws_connection = None

    def add_message_handler(self, handler):
        self.handlers.append(handler)

    async def subscribe(self, channels, tickers):
        self.subscribed.append((list(channels), list(tickers)))

    async def unsubscribe(self, channels, tickers):
        self.unsubscribed.append((list(channels), list(tickers)))

    async def emit(self, message):
        for h in list(self.handlers):
            await h(message)


class TestPR124ReviewFixes:
    """Regression coverage for all 8 CodeRabbit review findings on PR #124."""

    def test_ncaaf_ticker_parser_and_discovery_matching(self):
        from utils.polymarket_discovery import parse_kalshi_sports_ticker
        from data.kalshi_anchor_feed import LEAGUE_TO_KALSHI_SERIES

        assert LEAGUE_TO_KALSHI_SERIES["ncaaf"] == "KXNCAAFGAME"
        parsed = parse_kalshi_sports_ticker("KXNCAAFGAME-26OCT17NDBYU-BYU")
        assert parsed is not None
        assert parsed.league == "ncaaf"
        assert parsed.target_team_code == "BYU"
        assert parsed.opposing_team_code == "ND"

        cand = PolymarketUSMarketCandidate(
            slug="aec-ncaaf-nd-byu-2026-10-17",
            title="Notre Dame vs BYU",
            league="ncaaf",
            game_start_time=datetime.datetime(2026, 10, 17, 19, 30, tzinfo=datetime.timezone.utc),
            end_time=datetime.datetime(2026, 10, 17, 23, 30, tzinfo=datetime.timezone.utc),
            tick_size=Decimal("0.001"),
            raw={
                "marketSides": [
                    {
                        "description": "BYU Cougars",
                        "long": True,
                        "team": {"name": "Cougars", "abbreviation": "BYU", "displayAbbreviation": "BYU"},
                    },
                    {
                        "description": "Notre Dame Fighting Irish",
                        "long": False,
                        "team": {"name": "Fighting Irish", "abbreviation": "ND", "displayAbbreviation": "ND"},
                    },
                ]
            },
        )
        queried = []

        def _fetcher(limit=200, series_ticker=None):
            queried.append(series_ticker)
            return [
                {"ticker": "KXNCAAFGAME-26OCT17NDBYU-BYU"},
                {"ticker": "KXNCAAFGAME-26OCT17NDBYU-ND"},
            ]

        matches = discover_kalshi_matches_for_polymarket_candidates([cand], markets_fetcher=_fetcher)
        assert queried == ["KXNCAAFGAME"]
        assert cand.slug in matches
        assert matches[cand.slug].kalshi_ticker == "KXNCAAFGAME-26OCT17NDBYU-BYU"
        assert matches[cand.slug].target_is_long is True

    @pytest.mark.asyncio
    async def test_attach_match_rolls_back_on_subscribe_error_and_allows_retry(self):
        ws = _FakeKalshiWS()
        attempts = {"count": 0}
        orig_subscribe = ws.subscribe

        async def _flaky_subscribe(channels, tickers):
            attempts["count"] += 1
            if attempts["count"] == 1:
                raise RuntimeError("transient subscribe failure")
            await orig_subscribe(channels, tickers)

        ws.subscribe = _flaky_subscribe
        feed = KalshiAnchorFeed(ws_client=ws, mono_clock=lambda: 100.0)
        match = PolymarketUSMatch(
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-NYG",
            pm_slug="aec-nfl-nyg-det-2026-12-28",
            league="nfl",
            target_is_long=True,
            long_team="NYG",
            short_team="DET",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )

        with pytest.raises(RuntimeError, match="transient subscribe failure"):
            await feed.attach_match(match)

        assert feed.get_match(match.pm_slug) is None
        assert match.kalshi_ticker not in feed._subscribed_tickers
        assert match.kalshi_ticker not in feed._slugs_by_ticker
        assert match.kalshi_ticker not in feed.ob_manager.books

        # Retry succeeds cleanly after rollback
        await feed.attach_match(match)
        assert feed.get_match(match.pm_slug) == match
        assert match.kalshi_ticker in feed._subscribed_tickers
        assert ws.subscribed == [(["orderbook_delta"], [match.kalshi_ticker])]

    @pytest.mark.asyncio
    async def test_attaching_second_slug_preserves_original_book_message_timestamp(self):
        from strategy.fair_value import compute_blended_fair_value

        ws = _FakeKalshiWS()
        clock = {"now": 100.0}
        feed = KalshiAnchorFeed(ws_client=ws, mono_clock=lambda: clock["now"])

        m1 = PolymarketUSMatch(
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-NYG",
            pm_slug="slug-1",
            league="nfl",
            target_is_long=True,
            long_team="NYG",
            short_team="DET",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )
        m2 = PolymarketUSMatch(
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-NYG",
            pm_slug="slug-2",
            league="nfl",
            target_is_long=False,
            long_team="DET",
            short_team="NYG",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )
        await feed.attach_match(m1)
        await ws.emit({
            "type": "orderbook_snapshot",
            "msg": {
                "market_ticker": "KXNFLGAME-26DEC28NYGDET-NYG",
                "yes_dollars_fp": [["0.5100", "100"]],
                "no_dollars_fp": [["0.4800", "100"]],
            },
        })

        # Advance 10s without any new Kalshi message and attach second slug
        clock["now"] = 110.0
        await feed.attach_match(m2)

        q1 = feed.get_quote("slug-1")
        q2 = feed.get_quote("slug-2")
        assert q1 is not None and q2 is not None
        assert q1.updated_mono == 100.0
        assert q2.updated_mono == 100.0
        assert q1.age_seconds(now=110.0) == pytest.approx(10.0)
        assert q2.age_seconds(now=110.0) == pytest.approx(10.0)

        fv1 = compute_blended_fair_value(50.0, q1, max_age_seconds=5.0, now=110.0)
        fv2 = compute_blended_fair_value(50.0, q2, max_age_seconds=5.0, now=110.0)
        assert fv1.reason == "stale"
        assert fv2.reason == "stale"

    @pytest.mark.asyncio
    async def test_ws_client_reconnect_does_not_replay_stale_unsubscribe_and_preserves_modes(self):
        import json
        from data.websocket_client import KalshiWebsocketClient

        # 1. Ordinary connected unsubscribe sends immediately
        client_conn = KalshiWebsocketClient()
        sent_connected = []

        class _LiveSocket:
            async def send(self, payload):
                sent_connected.append(json.loads(payload))

        client_conn.is_connected = True
        client_conn.ws_connection = _LiveSocket()
        await client_conn.subscribe(["orderbook_delta"], ["T1"])
        await client_conn.unsubscribe(["orderbook_delta"], ["T1"])
        assert [m["cmd"] for m in sent_connected] == ["subscribe", "unsubscribe"]
        assert client_conn.active_subscriptions == []

        # 2. Disconnected detach -> reattach -> reconnect sends ONLY subscribe (no stale unsubscribe)
        client_reattach = KalshiWebsocketClient()
        client_reattach.is_connected = False
        await client_reattach.subscribe(["orderbook_delta"], ["T1"])
        await client_reattach.unsubscribe(["orderbook_delta"], ["T1"])
        await client_reattach.subscribe(["orderbook_delta"], ["T1"])

        replayed_reattach = []

        class _ReconnectSocket:
            def __init__(self, sink):
                self._sink = sink

            async def send(self, payload):
                self._sink.append(json.loads(payload))

            def __aiter__(self):
                return self

            async def __anext__(self):
                raise StopAsyncIteration

        class _Ctx:
            def __init__(self, sink):
                self._sock = _ReconnectSocket(sink)

            async def __aenter__(self):
                return self._sock

            async def __aexit__(self, *args):
                return False

        async def _run_single_connect(ws_cli, sink):
            calls = {"n": 0}

            def _fake_connect(*args, **kwargs):
                calls["n"] += 1
                if calls["n"] == 1:
                    return _Ctx(sink)
                raise asyncio.CancelledError()

            with patch("data.websocket_client.get_auth_headers", return_value={}), \
                 patch("data.websocket_client.websockets.connect", side_effect=_fake_connect):
                with pytest.raises(asyncio.CancelledError):
                    await ws_cli.connect()

        import asyncio
        await _run_single_connect(client_reattach, replayed_reattach)
        assert [m["cmd"] for m in replayed_reattach] == ["subscribe"]
        assert replayed_reattach[0]["params"]["market_tickers"] == ["T1"]

        # Also verify explicit stale queued unsubscribe is skipped when active_subscriptions covers T1
        client_stale = KalshiWebsocketClient()
        client_stale.active_subscriptions = [
            {"id": 1, "cmd": "subscribe", "params": {"channels": ["orderbook_delta"], "market_tickers": ["T1"]}}
        ]
        client_stale.subscription_requests = [
            {"id": 2, "cmd": "unsubscribe", "params": {"channels": ["orderbook_delta"], "market_tickers": ["T1"]}}
        ]
        replayed_stale = []
        await _run_single_connect(client_stale, replayed_stale)
        assert [m["cmd"] for m in replayed_stale] == ["subscribe"]

        # 3. Disconnected detach WITHOUT reattach -> reconnect does NOT subscribe T1
        client_detach = KalshiWebsocketClient()
        client_detach.is_connected = False
        await client_detach.subscribe(["orderbook_delta"], ["T1"])
        await client_detach.unsubscribe(["orderbook_delta"], ["T1"])
        replayed_detach = []
        await _run_single_connect(client_detach, replayed_detach)
        assert all(m["cmd"] != "subscribe" for m in replayed_detach)

    @pytest.mark.asyncio
    async def test_sequence_gap_invalidates_affected_tickers_resyncs_and_recovers_on_snapshot(self):
        import asyncio

        ws = _FakeKalshiWS()
        clock = {"now": 100.0}
        feed = KalshiAnchorFeed(ws_client=ws, mono_clock=lambda: clock["now"])

        m1 = PolymarketUSMatch(
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-NYG",
            pm_slug="slug-nyg",
            league="nfl",
            target_is_long=True,
            long_team="NYG",
            short_team="DET",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )
        m2 = PolymarketUSMatch(
            kalshi_ticker="KXNBAGAME-26DEC28ATLSAS-ATL",
            pm_slug="slug-atl",
            league="nba",
            target_is_long=True,
            long_team="ATL",
            short_team="SAS",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )
        await feed.attach_match(m1)
        await feed.attach_match(m2)

        # Initial snapshots share sid=7 with seq=1,2
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 7,
            "seq": 1,
            "msg": {
                "market_ticker": m1.kalshi_ticker,
                "yes_dollars_fp": [["0.5000", "100"]],
                "no_dollars_fp": [["0.4800", "100"]],
            },
        })
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 7,
            "seq": 2,
            "msg": {
                "market_ticker": m2.kalshi_ticker,
                "yes_dollars_fp": [["0.4000", "100"]],
                "no_dollars_fp": [["0.5800", "100"]],
            },
        })
        assert feed.get_quote("slug-nyg") is not None
        assert feed.get_quote("slug-atl") is not None

        # Contiguous delta seq=3 applies cleanly
        clock["now"] = 101.0
        await ws.emit({
            "type": "orderbook_delta",
            "sid": 7,
            "seq": 3,
            "msg": {
                "market_ticker": m1.kalshi_ticker,
                "side": "yes",
                "price_dollars": "0.5100",
                "delta_fp": "50",
            },
        })
        assert feed.get_quote("slug-nyg").best_bid_cents == pytest.approx(51.0)

        # Sequence gap: seq=5 (missed seq=4) invalidates BOTH tickers on sid=7 and triggers resync
        clock["now"] = 102.0
        await ws.emit({
            "type": "orderbook_delta",
            "sid": 7,
            "seq": 5,
            "msg": {
                "market_ticker": m1.kalshi_ticker,
                "side": "yes",
                "price_dollars": "0.5500",
                "delta_fp": "50",
            },
        })
        await asyncio.sleep(0)
        assert feed.get_quote("slug-nyg") is None
        assert feed.get_quote("slug-atl") is None
        assert len(ws.unsubscribed) == 2
        assert len(ws.subscribed) == 4  # initial 2 + resync 2

        # Further deltas while desynced stay suppressed
        clock["now"] = 103.0
        await ws.emit({
            "type": "orderbook_delta",
            "sid": 7,
            "seq": 6,
            "msg": {
                "market_ticker": m1.kalshi_ticker,
                "side": "yes",
                "price_dollars": "0.5500",
                "delta_fp": "50",
            },
        })
        assert feed.get_quote("slug-nyg") is None

        # Fresh snapshot restores m1 while m2 stays suppressed until m2's own snapshot arrives
        clock["now"] = 104.0
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 8,
            "seq": 1,
            "msg": {
                "market_ticker": m1.kalshi_ticker,
                "yes_dollars_fp": [["0.5300", "100"]],
                "no_dollars_fp": [["0.4600", "100"]],
            },
        })
        assert feed.get_quote("slug-nyg") is not None
        assert feed.get_quote("slug-nyg").best_bid_cents == pytest.approx(53.0)
        assert feed.get_quote("slug-atl") is None

        # Stray delta on m2 before m2 snapshot is still suppressed
        await ws.emit({
            "type": "orderbook_delta",
            "sid": 8,
            "seq": 2,
            "msg": {
                "market_ticker": m2.kalshi_ticker,
                "side": "yes",
                "price_dollars": "0.4100",
                "delta_fp": "25",
            },
        })
        assert feed.get_quote("slug-atl") is None

        # Fresh snapshot on m2 recovers m2 cleanly
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 8,
            "seq": 3,
            "msg": {
                "market_ticker": m2.kalshi_ticker,
                "yes_dollars_fp": [["0.4100", "100"]],
                "no_dollars_fp": [["0.5700", "100"]],
            },
        })
        assert feed.get_quote("slug-atl") is not None
        assert feed.get_quote("slug-atl").best_bid_cents == pytest.approx(41.0)
        await feed.stop()

    @pytest.mark.asyncio
    async def test_sequence_gap_before_snapshot_invalidates_sibling_and_suppresses_stale_deltas(self):
        import asyncio

        ws = _FakeKalshiWS()
        clock = {"now": 200.0}
        feed = KalshiAnchorFeed(ws_client=ws, mono_clock=lambda: clock["now"])

        m_a = PolymarketUSMatch(
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-NYG",
            pm_slug="slug-a",
            league="nfl",
            target_is_long=True,
            long_team="NYG",
            short_team="DET",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )
        m_b = PolymarketUSMatch(
            kalshi_ticker="KXNBAGAME-26DEC28ATLSAS-ATL",
            pm_slug="slug-b",
            league="nba",
            target_is_long=True,
            long_team="ATL",
            short_team="SAS",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )
        await feed.attach_match(m_a)
        await feed.attach_match(m_b)

        # Snapshot for ticker A arrives at sid=11, seq=1
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 11,
            "seq": 1,
            "msg": {
                "market_ticker": m_a.kalshi_ticker,
                "yes_dollars_fp": [["0.5000", "100"]],
                "no_dollars_fp": [["0.4800", "100"]],
            },
        })
        assert feed.get_quote("slug-a") is not None

        # Delta seq=2 for ticker A is missed; snapshot seq=3 for ticker B arrives on same sid=11
        clock["now"] = 201.0
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 11,
            "seq": 3,
            "msg": {
                "market_ticker": m_b.kalshi_ticker,
                "yes_dollars_fp": [["0.4000", "100"]],
                "no_dollars_fp": [["0.5800", "100"]],
            },
        })
        await asyncio.sleep(0)

        # Ticker A must be invalidated and scheduled for resync; ticker B's full snapshot is valid
        assert feed.get_quote("slug-a") is None
        assert feed.get_quote("slug-b") is not None
        assert feed.get_quote("slug-b").best_bid_cents == pytest.approx(40.0)
        assert (["orderbook_delta"], [m_a.kalshi_ticker]) in ws.unsubscribed
        assert ws.subscribed.count((["orderbook_delta"], [m_a.kalshi_ticker])) == 2

        # A later delta for ticker A (seq=4) must NOT refresh ticker A's stale/incomplete quote
        clock["now"] = 202.0
        await ws.emit({
            "type": "orderbook_delta",
            "sid": 11,
            "seq": 4,
            "msg": {
                "market_ticker": m_a.kalshi_ticker,
                "side": "yes",
                "price_dollars": "0.5200",
                "delta_fp": "50",
            },
        })
        assert feed.get_quote("slug-a") is None

        # Contiguous delta for ticker B (seq=5) continues working normally
        clock["now"] = 203.0
        await ws.emit({
            "type": "orderbook_delta",
            "sid": 11,
            "seq": 5,
            "msg": {
                "market_ticker": m_b.kalshi_ticker,
                "side": "yes",
                "price_dollars": "0.4100",
                "delta_fp": "25",
            },
        })
        assert feed.get_quote("slug-b") is not None
        assert feed.get_quote("slug-b").best_bid_cents == pytest.approx(41.0)

        # Fresh snapshot for ticker A restores ticker A cleanly
        clock["now"] = 204.0
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 12,
            "seq": 1,
            "msg": {
                "market_ticker": m_a.kalshi_ticker,
                "yes_dollars_fp": [["0.5400", "100"]],
                "no_dollars_fp": [["0.4400", "100"]],
            },
        })
        assert feed.get_quote("slug-a") is not None
        assert feed.get_quote("slug-a").best_bid_cents == pytest.approx(54.0)
        await feed.stop()

    @pytest.mark.asyncio
    async def test_kalshi_v2_ok_control_frame_seq_and_ws_generation_reset_do_not_false_resync(self):
        """
        Regression test for empirically observed Kalshi V2 WS frames where subscribing a second
        ticker onto sid=1 emits `type="ok", sid=1, seq=N` consuming a sequence number between
        (or before) orderbook_snapshots, and where reconnecting increments connection_generation.
        """
        import asyncio

        ws = _FakeKalshiWS()
        ws.connection_generation = 1
        clock = {"now": 300.0}
        feed = KalshiAnchorFeed(ws_client=ws, mono_clock=lambda: clock["now"])

        m_a = PolymarketUSMatch(
            kalshi_ticker="KXNBAGAME-26DEC28NOPTOR-NOP",
            pm_slug="slug-nop",
            league="nba",
            target_is_long=True,
            long_team="NOP",
            short_team="TOR",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )
        m_b = PolymarketUSMatch(
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-NYG",
            pm_slug="slug-nyg",
            league="nfl",
            target_is_long=True,
            long_team="NYG",
            short_team="DET",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )
        await feed.attach_match(m_a)
        await feed.attach_match(m_b)

        # Ordering 1 (live droplet): snapshot NOP (seq=1) -> ok (seq=2) -> snapshot NYG (seq=3) -> delta (seq=4)
        await ws.emit({"type": "subscribed", "id": 1, "msg": {"channel": "orderbook_delta", "sid": 1}})
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 1,
            "seq": 1,
            "msg": {
                "market_ticker": m_a.kalshi_ticker,
                "yes_dollars_fp": [["0.3700", "100"]],
                "no_dollars_fp": [["0.6200", "100"]],
            },
        })
        await ws.emit({"type": "ok", "id": 2, "sid": 1, "seq": 2, "msg": {}})
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 1,
            "seq": 3,
            "msg": {
                "market_ticker": m_b.kalshi_ticker,
                "yes_dollars_fp": [["0.2600", "100"]],
                "no_dollars_fp": [["0.7300", "100"]],
            },
        })
        await ws.emit({
            "type": "orderbook_delta",
            "sid": 1,
            "seq": 4,
            "msg": {
                "market_ticker": m_a.kalshi_ticker,
                "side": "yes",
                "price_dollars": "0.3750",
                "delta_fp": "25",
            },
        })
        await asyncio.sleep(0)

        assert ws.unsubscribed == []
        assert len(ws.subscribed) == 2
        assert feed.get_quote("slug-nop") is not None
        assert feed.get_quote("slug-nop").best_bid_cents == pytest.approx(37.5)
        assert feed.get_quote("slug-nyg") is not None
        assert feed.get_quote("slug-nyg").best_bid_cents == pytest.approx(26.0)

        # Ordering 2 after WS reconnect (connection_generation=2): ok (seq=1) -> snap NOP (seq=2) -> snap NYG (seq=3)
        ws.connection_generation = 2
        clock["now"] = 310.0
        await ws.emit({"type": "subscribed", "id": 3, "msg": {"channel": "orderbook_delta", "sid": 1}})
        await ws.emit({"type": "ok", "id": 4, "sid": 1, "seq": 1, "msg": {}})
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 1,
            "seq": 2,
            "msg": {
                "market_ticker": m_a.kalshi_ticker,
                "yes_dollars_fp": [["0.3800", "100"]],
                "no_dollars_fp": [["0.6100", "100"]],
            },
        })
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 1,
            "seq": 3,
            "msg": {
                "market_ticker": m_b.kalshi_ticker,
                "yes_dollars_fp": [["0.2700", "100"]],
                "no_dollars_fp": [["0.7200", "100"]],
            },
        })
        await asyncio.sleep(0)

        assert ws.unsubscribed == []
        assert feed.get_quote("slug-nop") is not None
        assert feed.get_quote("slug-nop").best_bid_cents == pytest.approx(38.0)
        assert feed.get_quote("slug-nyg") is not None
        assert feed.get_quote("slug-nyg").best_bid_cents == pytest.approx(27.0)
        await feed.stop()

    @pytest.mark.asyncio
    async def test_resync_cooldown_defers_recovery_and_reconnect_cancels_obsolete_deferred_work(self):
        import asyncio

        ws = _FakeKalshiWS()
        ws.connection_generation = 1
        clock = {"now": 500.0}
        feed = KalshiAnchorFeed(
            ws_client=ws,
            mono_clock=lambda: clock["now"],
            resync_cooldown_seconds=0.05,
        )

        m = PolymarketUSMatch(
            kalshi_ticker="KXNFLGAME-26DEC28NYGDET-NYG",
            pm_slug="slug-nyg",
            league="nfl",
            target_is_long=True,
            long_team="NYG",
            short_team="DET",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0695,
            game_start_time=None,
            end_time=None,
        )
        await feed.attach_match(m)

        # Initial snapshot at seq=1, then gap #1 at seq=3 -> immediate resync
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 1,
            "seq": 1,
            "msg": {"market_ticker": m.kalshi_ticker, "yes_dollars_fp": [["0.5000", "100"]], "no_dollars_fp": [["0.4800", "100"]]},
        })
        await ws.emit({
            "type": "orderbook_delta",
            "sid": 1,
            "seq": 3,
            "msg": {"market_ticker": m.kalshi_ticker, "side": "yes", "price_dollars": "0.5100", "delta_fp": "10"},
        })
        await asyncio.sleep(0)
        assert len(ws.unsubscribed) == 1
        assert len(ws.subscribed) == 2

        # Recover via snapshot, then hit gap #2 within cooldown (only 0.01s elapsed < 0.05s)
        clock["now"] = 500.01
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 1,
            "seq": 1,
            "msg": {"market_ticker": m.kalshi_ticker, "yes_dollars_fp": [["0.5000", "100"]], "no_dollars_fp": [["0.4800", "100"]]},
        })
        await ws.emit({
            "type": "orderbook_delta",
            "sid": 1,
            "seq": 4,
            "msg": {"market_ticker": m.kalshi_ticker, "side": "yes", "price_dollars": "0.5200", "delta_fp": "10"},
        })
        await asyncio.sleep(0)
        # Cooldown defers (does not immediately fire a second resync)
        assert feed.get_quote("slug-nyg") is None
        assert len(ws.unsubscribed) == 1

        # Once cooldown expires, deferred recovery executes automatically instead of dropping
        clock["now"] = 500.07
        await asyncio.sleep(0.07)
        assert len(ws.unsubscribed) == 2
        assert len(ws.subscribed) == 3

        # Now hit gap #3 inside cooldown, then reconnect (connection_generation=2) before cooldown expires:
        # obsolete deferred resync must be cancelled and fresh generation must have clean cooldown.
        clock["now"] = 500.08
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 1,
            "seq": 1,
            "msg": {"market_ticker": m.kalshi_ticker, "yes_dollars_fp": [["0.5000", "100"]], "no_dollars_fp": [["0.4800", "100"]]},
        })
        await ws.emit({
            "type": "orderbook_delta",
            "sid": 1,
            "seq": 5,
            "msg": {"market_ticker": m.kalshi_ticker, "side": "yes", "price_dollars": "0.5300", "delta_fp": "10"},
        })
        await asyncio.sleep(0)
        assert len(ws.unsubscribed) == 2  # deferred

        ws.connection_generation = 2
        clock["now"] = 500.09
        await ws.emit({
            "type": "orderbook_snapshot",
            "sid": 1,
            "seq": 1,
            "msg": {"market_ticker": m.kalshi_ticker, "yes_dollars_fp": [["0.5400", "100"]], "no_dollars_fp": [["0.4400", "100"]]},
        })
        await asyncio.sleep(0.07)
        # Obsolete deferred resync from gen 1 did NOT fire on gen 2
        assert len(ws.unsubscribed) == 2
        assert feed.get_quote("slug-nyg") is not None
        assert feed.get_quote("slug-nyg").best_bid_cents == pytest.approx(54.0)

        # Fresh gap on gen 2 triggers immediate resync (gen-1 cooldown was cleared on reconnect)
        await ws.emit({
            "type": "orderbook_delta",
            "sid": 1,
            "seq": 4,
            "msg": {"market_ticker": m.kalshi_ticker, "side": "yes", "price_dollars": "0.5500", "delta_fp": "10"},
        })
        await asyncio.sleep(0)
        assert len(ws.unsubscribed) == 3
        await feed.stop()

    def test_decimal_shield_does_not_truncate_fractional_buffer_before_tick_rounding(self):
        # Anchor 52c, local 50c, long inventory, tick 0.001:
        # buffer 1.00001 -> raw 0.5300001 -> ceil to 0.531 (control buffer 1.0 -> 0.530)
        fv_up = FairValueEstimate(
            fair_value_cents=51.4,
            kalshi_mid_cents=50.0,
            anchor_price_cents=52.0,
            effective_weight=0.70,
            reason="blended",
        )
        res_up_frac = apply_decimal_stale_side_shield(
            optimal_bid=Decimal("0.490"),
            optimal_ask=Decimal("0.515"),
            local_ref_cents=50.0,
            fair_value_estimate=fv_up,
            net_position=Decimal("5"),
            tick_size=Decimal("0.001"),
            widen_threshold_cents=1.0,
            pull_threshold_cents=1.5,
            buffer_cents=1.00001,
            shadow_mode=False,
        )
        assert res_up_frac.ask == Decimal("0.531")
        assert res_up_frac.min_safe_ask == Decimal("0.531")

        res_up_ctrl = apply_decimal_stale_side_shield(
            optimal_bid=Decimal("0.490"),
            optimal_ask=Decimal("0.515"),
            local_ref_cents=50.0,
            fair_value_estimate=fv_up,
            net_position=Decimal("5"),
            tick_size=Decimal("0.001"),
            widen_threshold_cents=1.0,
            pull_threshold_cents=1.5,
            buffer_cents=1.0,
            shadow_mode=False,
        )
        assert res_up_ctrl.ask == Decimal("0.530")

        # Anchor 48c, local 50c, short inventory, tick 0.001:
        # buffer 1.00001 -> raw 0.4699999 -> floor to 0.469 (control buffer 1.0 -> 0.470)
        fv_dn = FairValueEstimate(
            fair_value_cents=48.6,
            kalshi_mid_cents=50.0,
            anchor_price_cents=48.0,
            effective_weight=0.70,
            reason="blended",
        )
        res_dn_frac = apply_decimal_stale_side_shield(
            optimal_bid=Decimal("0.485"),
            optimal_ask=Decimal("0.510"),
            local_ref_cents=50.0,
            fair_value_estimate=fv_dn,
            net_position=Decimal("-5"),
            tick_size=Decimal("0.001"),
            widen_threshold_cents=1.0,
            pull_threshold_cents=1.5,
            buffer_cents=1.00001,
            shadow_mode=False,
        )
        assert res_dn_frac.bid == Decimal("0.469")
        assert res_dn_frac.max_safe_bid == Decimal("0.469")

        res_dn_ctrl = apply_decimal_stale_side_shield(
            optimal_bid=Decimal("0.485"),
            optimal_ask=Decimal("0.510"),
            local_ref_cents=50.0,
            fair_value_estimate=fv_dn,
            net_position=Decimal("-5"),
            tick_size=Decimal("0.001"),
            widen_threshold_cents=1.0,
            pull_threshold_cents=1.5,
            buffer_cents=1.0,
            shadow_mode=False,
        )
        assert res_dn_ctrl.bid == Decimal("0.470")

    @pytest.mark.asyncio
    async def test_orchestrator_populates_pinned_sports_metadata_and_isolates_attach_errors(self, monkeypatch):
        import asyncio
        import base64
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives import serialization
        import main as main_mod

        priv = Ed25519PrivateKey.generate()
        secret_b64 = base64.b64encode(
            priv.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption())
        ).decode("ascii")

        monkeypatch.setattr(config, "POLYMARKET_BOT_ENABLED", True)
        monkeypatch.setattr(config, "POLYMARKET_DRY_RUN", True)
        monkeypatch.setattr(config, "POLYMARKET_KEY_ID", "pm-test-key")
        monkeypatch.setattr(config, "POLYMARKET_SECRET_KEY", secret_b64)
        monkeypatch.setattr(config, "POLYMARKET_TARGET_SLUG", "aec-nfl-nyg-det-2026-12-28")
        monkeypatch.setattr(config, "POLYMARKET_MAX_CONCURRENT_MARKETS", 1)
        monkeypatch.setattr(config, "POLYMARKET_MAX_SESSION_LOSS_CENTS", 100.0)
        monkeypatch.setattr(config, "POLYMARKET_KALSHI_ANCHOR_ENABLED", True)

        captured_cands = []

        async def _capture_discover(cands):
            captured_cands.extend(cands)
            return {}

        class _FakeClient:
            def __init__(self, *args, **kwargs):
                pass

            def get_market_by_slug(self, slug):
                return {
                    "market": {
                        "slug": slug,
                        "question": "Giants vs Lions",
                        "orderPriceMinTickSize": "0.001",
                        "gameStartTime": "2026-12-28T18:00:00Z",
                        "endDate": "2026-12-28T22:00:00Z",
                        "marketSides": [
                            {"description": "New York Giants", "long": True, "team": {"abbreviation": "NYG"}},
                            {"description": "Detroit Lions", "long": False, "team": {"abbreviation": "DET"}},
                        ],
                    }
                }

        class _FakeSlot:
            def __init__(self, client, cfg, **_kwargs):
                self.market_slug = cfg.market_slug
                self._session_stop_triggered = True

            def request_stop(self):
                pass

            async def drain_inflight_submissions(self, timeout_seconds=None):
                return True

            async def start(self):
                return None

            async def stop(self):
                return True

        fake_feed = MagicMock(
            start=AsyncMock(),
            stop=AsyncMock(),
            attach_match=AsyncMock(),
            detach_slug=AsyncMock(),
        )

        with patch("utils.metrics.start_metrics_server"), \
             patch("main.signal.signal"), \
             patch("utils.alerting.send_alert", new_callable=AsyncMock), \
             patch("execution.polymarket_us_client.PolymarketUSClient", _FakeClient), \
             patch("data.kalshi_anchor_feed.has_kalshi_ws_credentials", return_value=True), \
             patch("data.kalshi_anchor_feed.KalshiAnchorFeed", return_value=fake_feed), \
             patch(
                 "data.kalshi_anchor_feed.discover_kalshi_matches_for_polymarket_candidates_async",
                 side_effect=_capture_discover,
             ), \
             patch("strategy.polymarket_us_market_maker.PolymarketUSMarketMaker", _FakeSlot):
            await asyncio.wait_for(main_mod.run_polymarket_us_orchestrator(), timeout=3.0)

        assert len(captured_cands) == 1
        pinned = captured_cands[0]
        assert pinned.league == "nfl"
        assert pinned.game_start_time == datetime.datetime(2026, 12, 28, 18, 0, tzinfo=datetime.timezone.utc)
        assert len(pinned.raw.get("marketSides", [])) == 2

        # Also verify per-match attach error isolation: failing attach #1 still attaches #2
        monkeypatch.setattr(config, "POLYMARKET_TARGET_SLUG", "")
        monkeypatch.setattr(config, "POLYMARKET_MAX_CONCURRENT_MARKETS", 2)
        c1 = PolymarketUSMarketCandidate(slug="slug-1", title="G1", league="nfl")
        c2 = PolymarketUSMarketCandidate(slug="slug-2", title="G2", league="nfl")
        m1 = PolymarketUSMatch("K1", "slug-1", "nfl", True, "A", "B", Decimal("0.001"), 0.0695, None, None)
        m2 = PolymarketUSMatch("K2", "slug-2", "nfl", True, "C", "D", Decimal("0.001"), 0.0695, None, None)
        attached = []

        async def _flaky_attach(match):
            if match.pm_slug == "slug-1":
                raise RuntimeError("boom on slug-1")
            attached.append(match.pm_slug)

        fake_feed_2 = MagicMock(
            start=AsyncMock(),
            stop=AsyncMock(),
            attach_match=AsyncMock(side_effect=_flaky_attach),
            detach_slug=AsyncMock(),
        )
        with patch("utils.metrics.start_metrics_server"), \
             patch("main.signal.signal"), \
             patch("utils.alerting.send_alert", new_callable=AsyncMock), \
             patch("data.kalshi_anchor_feed.has_kalshi_ws_credentials", return_value=True), \
             patch("data.kalshi_anchor_feed.KalshiAnchorFeed", return_value=fake_feed_2), \
             patch(
                 "data.kalshi_anchor_feed.discover_kalshi_matches_for_polymarket_candidates_async",
                 new_callable=AsyncMock,
                 return_value={"slug-1": m1, "slug-2": m2},
             ), \
             patch("utils.polymarket_us_discovery.discover_polymarket_us_markets", return_value=[c1, c2]), \
             patch("strategy.polymarket_us_market_maker.PolymarketUSMarketMaker", _FakeSlot):
            await asyncio.wait_for(main_mod.run_polymarket_us_orchestrator(), timeout=3.0)

        assert attached == ["slug-2"]

    @pytest.mark.asyncio
    async def test_orchestrator_skips_replacement_spawn_when_shutdown_fires_during_kalshi_await(self, monkeypatch):
        import asyncio
        import base64
        import signal as signal_mod
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives import serialization
        import main as main_mod

        priv = Ed25519PrivateKey.generate()
        secret_b64 = base64.b64encode(
            priv.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption())
        ).decode("ascii")

        monkeypatch.setattr(config, "POLYMARKET_BOT_ENABLED", True)
        monkeypatch.setattr(config, "POLYMARKET_DRY_RUN", True)
        monkeypatch.setattr(config, "POLYMARKET_KEY_ID", "pm-test-key")
        monkeypatch.setattr(config, "POLYMARKET_SECRET_KEY", secret_b64)
        monkeypatch.setattr(config, "POLYMARKET_TARGET_SLUG", "")
        monkeypatch.setattr(config, "POLYMARKET_MAX_CONCURRENT_MARKETS", 2)
        monkeypatch.setattr(config, "POLYMARKET_MAX_SESSION_LOSS_CENTS", 100.0)
        monkeypatch.setattr(config, "POLYMARKET_KALSHI_ANCHOR_ENABLED", True)

        sig_handlers = {}

        def _capture_signal(sig, handler):
            sig_handlers[sig] = handler

        spawned_slugs = []

        class _FakeSlot:
            def __init__(self, client, cfg, **_kwargs):
                self.market_slug = cfg.market_slug
                self._session_stop_triggered = False
                self._stopped = asyncio.Event()
                spawned_slugs.append(cfg.market_slug)

            def request_stop(self):
                self._stopped.set()

            async def drain_inflight_submissions(self, timeout_seconds=None):
                return True

            async def start(self):
                if self.market_slug == "slug-retiring":
                    return None  # exits normally to trigger replacement discovery
                await self._stopped.wait()

            async def stop(self):
                self._stopped.set()
                return True

        c_retire = PolymarketUSMarketCandidate(slug="slug-retiring", title="R", league="nfl")
        c_keep = PolymarketUSMarketCandidate(slug="slug-active", title="A", league="nfl")
        c_rep = PolymarketUSMarketCandidate(slug="slug-replacement", title="Rep", league="nfl")
        m_rep = PolymarketUSMatch("KREP", "slug-replacement", "nfl", True, "X", "Y", Decimal("0.001"), 0.0695, None, None)

        disc_calls = {"n": 0}

        def _fake_discover(*args, **kwargs):
            disc_calls["n"] += 1
            if disc_calls["n"] == 1:
                return [c_retire, c_keep]
            return [c_keep, c_rep]

        async def _kalshi_match_side_effect(cands):
            slugs = [c.slug for c in cands]
            if "slug-replacement" in slugs:
                # Simulate SIGTERM arriving while awaiting Kalshi anchor match/attach!
                sig_handlers[signal_mod.SIGTERM](signal_mod.SIGTERM, None)
                return {"slug-replacement": m_rep}
            return {}

        fake_feed = MagicMock(
            start=AsyncMock(),
            stop=AsyncMock(),
            attach_match=AsyncMock(),
            detach_slug=AsyncMock(),
        )

        with patch("utils.metrics.start_metrics_server"), \
             patch("main.signal.signal", side_effect=_capture_signal), \
             patch("utils.alerting.send_alert", new_callable=AsyncMock), \
             patch("data.kalshi_anchor_feed.has_kalshi_ws_credentials", return_value=True), \
             patch("data.kalshi_anchor_feed.KalshiAnchorFeed", return_value=fake_feed), \
             patch(
                 "data.kalshi_anchor_feed.discover_kalshi_matches_for_polymarket_candidates_async",
                 side_effect=_kalshi_match_side_effect,
             ), \
             patch("utils.polymarket_us_discovery.discover_polymarket_us_markets", side_effect=_fake_discover), \
             patch("strategy.polymarket_us_market_maker.PolymarketUSMarketMaker", _FakeSlot):
            await asyncio.wait_for(main_mod.run_polymarket_us_orchestrator(), timeout=3.0)

        assert "slug-replacement" not in spawned_slugs
        assert spawned_slugs == ["slug-retiring", "slug-active"]
        fake_feed.attach_match.assert_not_awaited()
        fake_feed.stop.assert_awaited_once()
