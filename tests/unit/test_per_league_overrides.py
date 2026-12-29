"""
Unit tests for Issue #120: Per-league spread, tighten, and stop-loss overrides
(NFL vs. NBA) across both Kalshi (`AvellanedaStoikovBot`) and Polymarket US
(`run_polymarket_us_orchestrator` & `PolymarketUSMarketMaker`), including dynamic
in-place market rotation, zero-disabled guard preservation, and invalid/negative
env-var validation.
"""

from __future__ import annotations

import ast
import asyncio
from decimal import Decimal
import importlib
import pathlib
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import config
from strategy.market_maker import AvellanedaStoikovBot
from strategy.polymarket_us_market_maker import (
    PolymarketUSBotConfig,
    PolymarketUSMarketMaker,
)
from utils.polymarket_us_discovery import PolymarketUSMarketCandidate


def _reload_config_safely(monkeypatch, env_updates: dict[str, str | None]):
    """Helper that applies env overrides and reloads config without leaking state."""
    for key, val in env_updates.items():
        if val is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, val)
    return importlib.reload(config)


class TestConfigLeagueResolution:
    def test_resolve_sport_league_kalshi_tickers_polymarket_slugs_and_non_sports(self):
        assert config._resolve_sport_league("KXNBAGAME-26DEC27ATLSAS-ATL") == "NBA"
        assert config._resolve_sport_league("KXNFLGAME-26DEC27NENYJ-NE") == "NFL"
        assert config._resolve_sport_league("KXMLBGAME-26APR01NYYBOS-NYY") == "MLB"
        assert config._resolve_sport_league("KXNCAAF-26DEC27ALAUGA-ALA") == "NCAAF"
        assert config._resolve_sport_league("KXCFB-26DEC27ALAUGA-ALA") == "NCAAF"
        assert config._resolve_sport_league("SPORTS_NFL_2026") == "NFL"
        assert config._resolve_sport_league("aec-nba-atl-sa-2026-12-27-v2") == "NBA"
        assert config._resolve_sport_league("aec-nfl-ne-nyj-2026-12-27-v2") == "NFL"
        assert config._resolve_sport_league("nba") == "NBA"
        assert config._resolve_sport_league("nfl") == "NFL"
        # Non-sports / substring traps must return None
        assert config._resolve_sport_league("TEST-TICKER") is None
        assert config._resolve_sport_league("KXFINANCE-BANBA") is None
        assert config._resolve_sport_league("KXSTOCK_NFLX-26DEC27") is None
        assert config._resolve_sport_league("KXSTOCK_NBAX-26DEC27") is None
        assert config._resolve_sport_league("FOOKXNFL-26DEC27") is None
        assert config._resolve_sport_league("FOOKXNBA-26DEC27") is None
        # Excluded women's/non-AEC slugs with colliding team tokens (e.g. North Florida 'nfl')
        assert config._resolve_sport_league("wcbb-tarl-nfl-2026-12-29") is None
        assert config._resolve_sport_league("aec-wcbb-tarl-nfl-2026-12-29") is None
        assert config._resolve_sport_league("wnba-ny-la-2026-07-01") is None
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

    def test_globally_disabled_exit_guards_stay_disabled_for_nba_unless_overridden(self, monkeypatch):
        try:
            # 1) Global 0 disables both tighten and stop-loss for NBA and NFL across both bots
            reloaded = _reload_config_safely(
                monkeypatch,
                {
                    "POSITION_TIGHTEN_CENTS_PER_CONTRACT": "0",
                    "POSITION_STOP_LOSS_CENTS_PER_CONTRACT": "0",
                    "POSITION_TIGHTEN_CENTS_NBA": None,
                    "POSITION_TIGHTEN_CENTS_NFL": None,
                    "POSITION_STOP_LOSS_CENTS_NBA": None,
                    "POSITION_STOP_LOSS_CENTS_NFL": None,
                    "POLYMARKET_POSITION_TIGHTEN_CENTS": "0",
                    "POLYMARKET_POSITION_STOP_LOSS_CENTS": "0",
                    "POLYMARKET_POSITION_TIGHTEN_CENTS_NBA": None,
                    "POLYMARKET_POSITION_TIGHTEN_CENTS_NFL": None,
                    "POLYMARKET_POSITION_STOP_LOSS_CENTS_NBA": None,
                    "POLYMARKET_POSITION_STOP_LOSS_CENTS_NFL": None,
                },
            )
            assert reloaded.POSITION_TIGHTEN_CENTS_NBA == 0.0
            assert reloaded.POSITION_STOP_LOSS_CENTS_NBA == 0.0
            assert reloaded.POSITION_TIGHTEN_CENTS_NFL == 0.0
            assert reloaded.POSITION_STOP_LOSS_CENTS_NFL == 0.0
            assert reloaded.POLYMARKET_POSITION_TIGHTEN_CENTS_NBA == 0.0
            assert reloaded.POLYMARKET_POSITION_STOP_LOSS_CENTS_NBA == 0.0
            assert reloaded.POLYMARKET_POSITION_TIGHTEN_CENTS_NFL == 0.0
            assert reloaded.POLYMARKET_POSITION_STOP_LOSS_CENTS_NFL == 0.0

            # 2) Global tighten=12c with stop-loss disabled keeps NBA stop-loss disabled (no ordering inversion)
            reloaded = _reload_config_safely(
                monkeypatch,
                {
                    "POSITION_TIGHTEN_CENTS_PER_CONTRACT": "12.0",
                    "POSITION_STOP_LOSS_CENTS_PER_CONTRACT": "0",
                    "POSITION_TIGHTEN_CENTS_NBA": None,
                    "POSITION_STOP_LOSS_CENTS_NBA": None,
                },
            )
            assert reloaded.POSITION_TIGHTEN_CENTS_NBA == 12.0
            assert reloaded.POSITION_STOP_LOSS_CENTS_NBA == 0.0

            # 3) Explicit NBA override still enables NBA stop-loss even when global is 0
            reloaded = _reload_config_safely(
                monkeypatch,
                {
                    "POSITION_STOP_LOSS_CENTS_PER_CONTRACT": "0",
                    "POSITION_STOP_LOSS_CENTS_NBA": "14.0",
                    "POLYMARKET_POSITION_STOP_LOSS_CENTS": "0",
                    "POLYMARKET_POSITION_STOP_LOSS_CENTS_NBA": "13.5",
                },
            )
            assert reloaded.POSITION_STOP_LOSS_CENTS_NBA == 14.0
            assert reloaded.POSITION_STOP_LOSS_CENTS_NFL == 0.0
            assert reloaded.POLYMARKET_POSITION_STOP_LOSS_CENTS_NBA == 13.5
            assert reloaded.POLYMARKET_POSITION_STOP_LOSS_CENTS_NFL == 0.0
        finally:
            monkeypatch.undo()
            importlib.reload(config)

    @pytest.mark.parametrize(
        "var_name",
        [
            "MIN_SPREAD_NBA",
            "MIN_SPREAD_NFL",
            "MIN_DYNAMIC_SPREAD_CENTS_NBA",
            "MIN_DYNAMIC_SPREAD_CENTS_NFL",
        ],
    )
    @pytest.mark.parametrize("bad_value", ["-1", "0", "abc"])
    def test_invalid_or_negative_int_league_overrides_raise_value_error(
        self, monkeypatch, var_name, bad_value
    ):
        try:
            with pytest.raises(ValueError, match=var_name):
                _reload_config_safely(monkeypatch, {var_name: bad_value})
        finally:
            monkeypatch.undo()
            importlib.reload(config)

    def test_invalid_or_negative_float_league_overrides_fallback_to_defaults(self, monkeypatch):
        try:
            reloaded = _reload_config_safely(
                monkeypatch,
                {
                    "POSITION_TIGHTEN_CENTS_PER_CONTRACT": "5.0",
                    "POSITION_STOP_LOSS_CENTS_PER_CONTRACT": "8.0",
                    "POSITION_TIGHTEN_CENTS_NBA": "-3.0",
                    "POSITION_TIGHTEN_CENTS_NFL": "bad",
                    "POSITION_STOP_LOSS_CENTS_NBA": "nan",
                    "POSITION_STOP_LOSS_CENTS_NFL": "-1.0",
                    "POLYMARKET_MIN_SPREAD_CENTS": "3.0",
                    "POLYMARKET_MIN_SPREAD_CENTS_NBA": "0",
                    "POLYMARKET_MIN_SPREAD_CENTS_NFL": "-2.0",
                    "POLYMARKET_POSITION_TIGHTEN_CENTS": "5.0",
                    "POLYMARKET_POSITION_STOP_LOSS_CENTS": "8.0",
                    "POLYMARKET_POSITION_TIGHTEN_CENTS_NBA": "-4.0",
                    "POLYMARKET_POSITION_TIGHTEN_CENTS_NFL": "not-a-float",
                    "POLYMARKET_POSITION_STOP_LOSS_CENTS_NBA": "inf",
                    "POLYMARKET_POSITION_STOP_LOSS_CENTS_NFL": "-9.0",
                },
            )
            assert reloaded.POSITION_TIGHTEN_CENTS_NBA == 8.0
            assert reloaded.POSITION_TIGHTEN_CENTS_NFL == 5.0
            assert reloaded.POSITION_STOP_LOSS_CENTS_NBA == 12.0
            assert reloaded.POSITION_STOP_LOSS_CENTS_NFL == 8.0
            assert reloaded.POLYMARKET_MIN_SPREAD_CENTS_NBA == 4.0
            assert reloaded.POLYMARKET_MIN_SPREAD_CENTS_NFL == 3.0
            assert reloaded.POLYMARKET_POSITION_TIGHTEN_CENTS_NBA == 8.0
            assert reloaded.POLYMARKET_POSITION_TIGHTEN_CENTS_NFL == 5.0
            assert reloaded.POLYMARKET_POSITION_STOP_LOSS_CENTS_NBA == 12.0
            assert reloaded.POLYMARKET_POSITION_STOP_LOSS_CENTS_NFL == 8.0
        finally:
            monkeypatch.undo()
            importlib.reload(config)


class TestKalshiBotPerLeagueBehaviorAndRotation:
    def test_kalshi_bot_resolves_nba_vs_nfl_defaults_and_updates_on_rotation(self):
        nfl_bot = AvellanedaStoikovBot(ticker="KXNFLGAME-26DEC27NENYJ-NE")
        assert nfl_bot.min_spread == config.MIN_SPREAD_NFL
        assert nfl_bot.min_dynamic_spread_cents == config.MIN_DYNAMIC_SPREAD_CENTS_NFL
        assert nfl_bot.position_tighten_cents_per_contract == config.POSITION_TIGHTEN_CENTS_NFL
        assert nfl_bot.position_stop_loss_cents_per_contract == config.POSITION_STOP_LOSS_CENTS_NFL

        nba_bot = AvellanedaStoikovBot(ticker="KXNBAGAME-26DEC27ATLSAS-ATL", dynamic_spread_enabled=False)
        assert nba_bot.dynamic_spread_enabled is False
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

    def test_main_production_constructors_do_not_pin_global_min_spread(self):
        """Ensure main.py lets AvellanedaStoikovBot resolve per-league min_spread instead of pinning MIN_SPREAD."""
        main_src = (pathlib.Path(__file__).resolve().parents[2] / "main.py").read_text(encoding="utf-8")
        tree = ast.parse(main_src)
        bot_calls = [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == "AvellanedaStoikovBot"
        ]
        assert len(bot_calls) == 3
        for call in bot_calls:
            kw_names = {kw.arg for kw in call.keywords}
            assert "min_spread" not in kw_names, "main.py must not pin min_spread=MIN_SPREAD"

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


class TestPolymarketUSPerLeagueAndUnderwaterGating:
    def _make_pm_bot(self, slug: str, tighten: float, stop_loss: float) -> PolymarketUSMarketMaker:
        cfg = PolymarketUSBotConfig(
            market_slug=slug,
            position_tighten_cents=tighten,
            position_stop_loss_cents=stop_loss,
            dry_run=True,
        )
        bot = PolymarketUSMarketMaker(MagicMock(), cfg)
        bot.net_position = Decimal("5")
        bot.pnl_tracker.seed_initial_inventory(slug, 5, cost_basis_cents=55.0)
        return bot

    def test_polymarket_underwater_state_respects_league_thresholds_and_zero_disables(self):
        # NBA (8c tighten / 12c stop-loss)
        nba_bot = self._make_pm_bot("aec-nba-atl-sa-2026-12-27-v2", tighten=8.0, stop_loss=12.0)
        assert nba_bot._check_underwater_state(48.0) == "normal"     # -7c adverse
        assert nba_bot._check_underwater_state(46.0) == "tighten"    # -9c adverse (survives without IOC)
        assert nba_bot._check_underwater_state(43.0) == "stop_loss"  # -12c adverse

        # NFL (5c tighten / 8c stop-loss)
        nfl_bot = self._make_pm_bot("aec-nfl-ne-nyj-2026-12-27-v2", tighten=5.0, stop_loss=8.0)
        assert nfl_bot._check_underwater_state(51.0) == "normal"     # -4c adverse
        assert nfl_bot._check_underwater_state(49.0) == "tighten"    # -6c adverse
        assert nfl_bot._check_underwater_state(47.0) == "stop_loss"  # -8c adverse

        # Zero disables both guards (must NOT trigger at break-even or deep adverse moves)
        disabled_bot = self._make_pm_bot("aec-nba-atl-sa-2026-12-27-v2", tighten=0.0, stop_loss=0.0)
        assert disabled_bot._check_underwater_state(55.0) == "normal"  # 0c break-even
        assert disabled_bot._check_underwater_state(40.0) == "normal"  # -15c adverse

        # Stop-loss disabled while tighten active -> never escalates to stop_loss
        tighten_only = self._make_pm_bot("aec-nba-atl-sa-2026-12-27-v2", tighten=8.0, stop_loss=0.0)
        assert tighten_only._check_underwater_state(40.0) == "tighten"

    @pytest.mark.asyncio
    async def test_polymarket_orchestrator_applies_per_league_slot_configs(self, monkeypatch):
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
        monkeypatch.setattr(config, "POLYMARKET_MAX_SESSION_LOSS_CENTS", 100.0)
        monkeypatch.setattr(config, "POLYMARKET_KALSHI_ANCHOR_ENABLED", False)

        captured_cfgs: list[PolymarketUSBotConfig] = []

        class _FakeSlot:
            def __init__(self, client, cfg, pnl_tracker=None, heartbeat_path=None, **_kwargs):
                self.market_slug = cfg.market_slug
                self.cfg = cfg
                self.pnl_tracker = pnl_tracker
                self._session_stop_triggered = True
                captured_cfgs.append(cfg)

            def request_stop(self):
                pass

            async def drain_inflight_submissions(self, timeout_seconds=None):
                return True

            async def start(self):
                return None

            async def stop(self):
                return True

        cands = [
            PolymarketUSMarketCandidate(
                slug="aec-nba-atl-sa-2026-12-27-v2", title="ATL vs SA", league="nba"
            ),
            PolymarketUSMarketCandidate(
                slug="aec-nfl-ne-nyj-2026-12-27-v2", title="NE vs NYJ", league="nfl"
            ),
        ]

        with patch("utils.metrics.start_metrics_server"), \
             patch("main.signal.signal"), \
             patch("utils.alerting.send_alert", new_callable=AsyncMock), \
             patch("utils.polymarket_us_discovery.discover_polymarket_us_markets", return_value=cands), \
             patch("strategy.polymarket_us_market_maker.PolymarketUSMarketMaker", _FakeSlot):
            await asyncio.wait_for(main_mod.run_polymarket_us_orchestrator(), timeout=3.0)

        assert len(captured_cfgs) == 2
        by_slug = {c.market_slug: c for c in captured_cfgs}
        nba_cfg = by_slug["aec-nba-atl-sa-2026-12-27-v2"]
        nfl_cfg = by_slug["aec-nfl-ne-nyj-2026-12-27-v2"]

        assert nba_cfg.min_spread_cents == config.POLYMARKET_MIN_SPREAD_CENTS_NBA
        assert nba_cfg.position_tighten_cents == config.POLYMARKET_POSITION_TIGHTEN_CENTS_NBA
        assert nba_cfg.position_stop_loss_cents == config.POLYMARKET_POSITION_STOP_LOSS_CENTS_NBA

        assert nfl_cfg.min_spread_cents == config.POLYMARKET_MIN_SPREAD_CENTS_NFL
        assert nfl_cfg.position_tighten_cents == config.POLYMARKET_POSITION_TIGHTEN_CENTS_NFL
        assert nfl_cfg.position_stop_loss_cents == config.POLYMARKET_POSITION_STOP_LOSS_CENTS_NFL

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
