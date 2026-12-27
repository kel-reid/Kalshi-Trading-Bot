"""
Unit tests for Issue #120: Per-league spread, tighten, and stop-loss overrides
(NFL vs. NBA) across both Kalshi (`AvellanedaStoikovBot`) and Polymarket US
(`run_polymarket_us_orchestrator`), including dynamic in-place market rotation.
"""

from __future__ import annotations

import pathlib
from unittest.mock import AsyncMock, MagicMock

import pytest

import config
from strategy.market_maker import AvellanedaStoikovBot


class TestConfigLeagueResolution:
    def test_resolve_sport_league_kalshi_tickers_polymarket_slugs_and_non_sports(self):
        assert config._resolve_sport_league("KXNBAGAME-26DEC27ATLSAS-ATL") == "NBA"
        assert config._resolve_sport_league("KXNFLGAME-26DEC27NENYJ-NE") == "NFL"
        assert config._resolve_sport_league("KXMLBGAME-26APR01NYYBOS-NYY") == "MLB"
        assert config._resolve_sport_league("KXNCAAF-26DEC27ALAUGA-ALA") == "NCAAF"
        assert config._resolve_sport_league("aec-nba-atl-sa-2026-12-27-v2") == "NBA"
        assert config._resolve_sport_league("aec-nfl-ne-nyj-2026-12-27-v2") == "NFL"
        assert config._resolve_sport_league("nba") == "NBA"
        assert config._resolve_sport_league("nfl") == "NFL"
        # Non-sports / substring traps must return None
        assert config._resolve_sport_league("TEST-TICKER") is None
        assert config._resolve_sport_league("KXFINANCE-BANBA") is None
        assert config._resolve_sport_league("") is None
        assert config._resolve_sport_league(None) is None

    def test_kalshi_and_polymarket_league_defaults_differ_between_nba_and_nfl(self):
        # Kalshi NBA vs NFL defaults
        assert config.get_min_spread_for_ticker("KXNBAGAME-26DEC27ATLSAS-ATL") == config.MIN_SPREAD_NBA
        assert config.get_min_spread_for_ticker("KXNFLGAME-26DEC27NENYJ-NE") == config.MIN_SPREAD_NFL
        assert config.get_min_spread_for_ticker("KXNBAGAME-26DEC27ATLSAS-ATL") >= 7
        assert config.get_position_tighten_cents_for_ticker("KXNBAGAME-26DEC27ATLSAS-ATL") >= 8.0
        assert config.get_position_stop_loss_cents_for_ticker("KXNBAGAME-26DEC27ATLSAS-ATL") >= 12.0
        assert config.get_position_tighten_cents_for_ticker("KXNFLGAME-26DEC27NENYJ-NE") == config.POSITION_TIGHTEN_CENTS_NFL
        assert config.get_position_stop_loss_cents_for_ticker("KXNFLGAME-26DEC27NENYJ-NE") == config.POSITION_STOP_LOSS_CENTS_NFL

        # Fallback for non-sports tickers respects default argument
        assert config.get_min_spread_for_ticker("KXBTC-26DEC27", default=9) == 9
        assert config.get_position_stop_loss_cents_for_ticker("KXBTC-26DEC27", default=6.5) == 6.5

        # Polymarket US NBA vs NFL defaults (via league string or slug)
        assert config.get_polymarket_min_spread_cents("aec-nba-atl-sa-2026-12-27-v2") == config.POLYMARKET_MIN_SPREAD_CENTS_NBA
        assert config.get_polymarket_min_spread_cents("nba") >= 4.0
        assert config.get_polymarket_position_tighten_cents("nba") >= 8.0
        assert config.get_polymarket_position_stop_loss_cents("nba") >= 12.0
        assert config.get_polymarket_min_spread_cents("nfl") == config.POLYMARKET_MIN_SPREAD_CENTS_NFL
        assert config.get_polymarket_position_stop_loss_cents("nfl") == config.POLYMARKET_POSITION_STOP_LOSS_CENTS_NFL
        assert config.get_polymarket_min_spread_cents("custom-event") == config.POLYMARKET_MIN_SPREAD_CENTS


class TestKalshiBotPerLeagueBehaviorAndRotation:
    def test_kalshi_bot_resolves_nba_vs_nfl_defaults_and_updates_on_rotation(self):
        nfl_bot = AvellanedaStoikovBot(ticker="KXNFLGAME-26DEC27NENYJ-NE")
        assert nfl_bot.min_spread == config.MIN_SPREAD_NFL
        assert nfl_bot.min_dynamic_spread_cents == config.MIN_DYNAMIC_SPREAD_CENTS_NFL
        assert nfl_bot.position_tighten_cents_per_contract == config.POSITION_TIGHTEN_CENTS_NFL
        assert nfl_bot.position_stop_loss_cents_per_contract == config.POSITION_STOP_LOSS_CENTS_NFL

        nba_bot = AvellanedaStoikovBot(ticker="KXNBAGAME-26DEC27ATLSAS-ATL")
        assert nba_bot.min_spread == config.MIN_SPREAD_NBA
        assert nba_bot.min_dynamic_spread_cents == config.MIN_DYNAMIC_SPREAD_CENTS_NBA
        assert nba_bot.position_tighten_cents_per_contract == config.POSITION_TIGHTEN_CENTS_NBA
        assert nba_bot.position_stop_loss_cents_per_contract == config.POSITION_STOP_LOSS_CENTS_NBA

        # Simulate in-place NFL -> NBA afternoon rotation: parameters MUST switch to NBA!
        nfl_bot.ticker = "KXNBAGAME-26DEC27MEMLAL-MEM"
        nfl_bot._apply_league_parameters(nfl_bot.ticker)
        assert nfl_bot.min_spread == config.MIN_SPREAD_NBA
        assert nfl_bot.min_dynamic_spread_cents == config.MIN_DYNAMIC_SPREAD_CENTS_NBA
        assert nfl_bot.position_tighten_cents_per_contract == config.POSITION_TIGHTEN_CENTS_NBA
        assert nfl_bot.position_stop_loss_cents_per_contract == config.POSITION_STOP_LOSS_CENTS_NBA

        # Rotate back NBA -> NFL: parameters MUST return to NFL!
        nfl_bot.ticker = "KXNFLGAME-26DEC27SFKC-SF"
        nfl_bot._apply_league_parameters(nfl_bot.ticker)
        assert nfl_bot.min_spread == config.MIN_SPREAD_NFL
        assert nfl_bot.position_tighten_cents_per_contract == config.POSITION_TIGHTEN_CENTS_NFL
        assert nfl_bot.position_stop_loss_cents_per_contract == config.POSITION_STOP_LOSS_CENTS_NFL

    def test_explicit_constructor_overrides_are_not_clobbered_by_league_rotation(self):
        pinned = AvellanedaStoikovBot(
            ticker="KXNFLGAME-26DEC27NENYJ-NE",
            min_spread=6,
            min_dynamic_spread_cents=6,
            position_tighten_cents_per_contract=4.0,
            position_stop_loss_cents_per_contract=9.0,
        )
        pinned.ticker = "KXNBAGAME-26DEC27MEMLAL-MEM"
        pinned._apply_league_parameters(pinned.ticker)
        assert pinned.min_spread == 6
        assert pinned.min_dynamic_spread_cents == 6
        assert pinned.position_tighten_cents_per_contract == 4.0
        assert pinned.position_stop_loss_cents_per_contract == 9.0

    @pytest.mark.asyncio
    async def test_nba_underwater_exits_survive_9c_run_and_stop_at_12c(self):
        """NBA default 8c tighten / 12c stop-loss avoids 8c IOC whipsaw while cutting 12c blowouts."""
        bot = AvellanedaStoikovBot(
            ticker="KXNBAGAME-26DEC27ATLSAS-ATL",
            gamma=0.10,
            order_dollars=5.0,
            max_hedge_inventory=20,
            max_position_contracts=10,
            polymarket_shield_enabled=False,
        )
        assert bot.position_tighten_cents_per_contract >= 8.0
        assert bot.position_stop_loss_cents_per_contract >= 12.0

        bot.inv_manager.positions["KXNBAGAME-26DEC27ATLSAS-ATL"] = 5
        bot.inv_manager.pnl_tracker.seed_initial_inventory("KXNBAGAME-26DEC27ATLSAS-ATL", 5, cost_basis_cents=55.0)
        bot.inv_manager.get_balance = MagicMock(return_value=10000)
        bot._update_quotes = AsyncMock()

        # -9c adverse (mid=46c): triggers passive tighten (ask=46c, strictly above best_bid=45c), NOT IOC!
        bot.ob_manager.get_best_bid = MagicMock(return_value=(45, 20))
        bot.ob_manager.get_best_ask = MagicMock(return_value=(47, 20))
        await bot._tick()
        bid_9, ask_9 = bot._update_quotes.call_args[0]
        assert bid_9 is None
        assert ask_9 == 46 and ask_9 > 45  # passive tighten above best_bid, NOT crossing via IOC!

        # -13c adverse (mid=42c): exceeds 12c NBA stop-loss -> crosses best_bid=41 via IOC!
        bot.ob_manager.get_best_bid = MagicMock(return_value=(41, 20))
        bot.ob_manager.get_best_ask = MagicMock(return_value=(43, 20))
        await bot._tick()
        bid_13, ask_13 = bot._update_quotes.call_args[0]
        assert bid_13 is None
        assert ask_13 == 41  # crosses best_bid to exit cleanly

    def test_docker_compose_forwards_all_per_league_override_env_vars(self):
        compose_text = (pathlib.Path(__file__).resolve().parents[2] / "docker-compose.yml").read_text()
        expected = (
            "MIN_SPREAD_NBA",
            "MIN_SPREAD_NFL",
            "MIN_DYNAMIC_SPREAD_CENTS_NBA",
            "MIN_DYNAMIC_SPREAD_CENTS_NFL",
            "POSITION_TIGHTEN_CENTS_NBA",
            "POSITION_TIGHTEN_CENTS_NFL",
            "POSITION_STOP_LOSS_CENTS_NBA",
            "POSITION_STOP_LOSS_CENTS_NFL",
            "POLYMARKET_MIN_SPREAD_CENTS_NBA",
            "POLYMARKET_MIN_SPREAD_CENTS_NFL",
            "POLYMARKET_POSITION_TIGHTEN_CENTS_NBA",
            "POLYMARKET_POSITION_TIGHTEN_CENTS_NFL",
            "POLYMARKET_POSITION_STOP_LOSS_CENTS_NBA",
            "POLYMARKET_POSITION_STOP_LOSS_CENTS_NFL",
        )
        for var in expected:
            assert hasattr(config, var), f"Missing {var} in config.py"
            assert var in compose_text, f"Missing {var} in docker-compose.yml"
