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
