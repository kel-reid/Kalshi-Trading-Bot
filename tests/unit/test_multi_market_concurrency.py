"""
Unit tests for multi-market concurrent quoting discovery and orchestration.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import config
import main as bot_main
from strategy.market_maker import AvellanedaStoikovBot
from utils.market_discovery import discover_active_markets


def test_discover_active_markets_returns_distinct_ordered_tickers():
    sequence = ["KXNBAGAME-A", "KXNBAGAME-B", "KXNCAAFGAME-C", None]
    seen_excludes = []

    def fake_discover(*args, **kwargs):
        seen_excludes.append(list(kwargs.get("exclude_tickers") or []))
        return sequence.pop(0)

    with patch("utils.market_discovery.discover_active_market", side_effect=fake_discover):
        result = discover_active_markets(max_markets=4, target_preference="SPORTS")

    assert result == ["KXNBAGAME-A", "KXNBAGAME-B", "KXNCAAFGAME-C"]
    assert seen_excludes == [
        [],
        ["KXNBAGAME-A"],
        ["KXNBAGAME-A", "KXNBAGAME-B"],
        ["KXNBAGAME-A", "KXNBAGAME-B", "KXNCAAFGAME-C"],
    ]


def test_bot_skip_startup_recovery_flag_avoids_global_orphan_cancel():
    async def _run():
        bot = AvellanedaStoikovBot(
            ticker="KXNBAGAME-26DEC12GSWCLE-GSW",
            gamma=1.0,
            min_spread=6,
            order_size=1,
            skip_startup_recovery=True,
        )
        assert bot.skip_startup_recovery is True
        bot.om.sync_and_recover_state = AsyncMock()
        bot.ws_client.is_connected = True
        bot.ensure_shard_collateral = AsyncMock(return_value=False)

        with patch("strategy.market_maker.start_metrics_server"), patch("strategy.market_maker.send_alert", AsyncMock()):
            try:
                await bot._run_strategy()
            except RuntimeError:
                pass

        bot.om.sync_and_recover_state.assert_not_awaited()

    asyncio.run(_run())


def test_main_multi_market_splits_budget_and_recovers_once(monkeypatch):
    async def _run():
        tickers = [
            "KXNBAGAME-A",
            "KXNBAGAME-B",
            "KXNBAGAME-C",
            "KXNBAGAME-D",
        ]
        monkeypatch.setattr(config, "MAX_CONCURRENT_MARKETS", 4)
        monkeypatch.setattr(config, "ORDER_DOLLARS", 25.0)
        monkeypatch.setattr(config, "ORDER_SIZE", 5)
        monkeypatch.setattr(config, "MAX_POSITION_CONTRACTS", 50)
        monkeypatch.setattr(config, "MAX_HEDGE_INVENTORY", 75)

        created_bots = []

        class FakeBot:
            def __init__(self, **kwargs):
                self.kwargs = kwargs
                self.ticker = kwargs["ticker"]
                self.shard0_reserve_dollars = kwargs.get("shard0_reserve_dollars", 1.0)
                self.om = MagicMock()
                self.om.sync_and_recover_state = AsyncMock()
                self.om.get_portfolio_balances = MagicMock(
                    return_value={"total_balance_dollars": 195.0, "shard_balances": {0: 195.0, 3: 0.0}}
                )
                self.request_stop = MagicMock()
                self.stop = AsyncMock(return_value=True)
                created_bots.append(self)

            async def start(self):
                return None

        fake_killer = MagicMock()
        fake_killer.trigger = AsyncMock()
        fake_killer.trigger_synchronous = MagicMock()

        shard_map = {"KXNBAGAME-A": 0, "KXNBAGAME-B": 3, "KXNBAGAME-C": 3, "KXNBAGAME-D": 3}
        with (
            patch("utils.market_discovery.discover_active_markets_async", AsyncMock(return_value=tickers)),
            patch("utils.market_discovery.get_market_exchange_index", side_effect=lambda t: shard_map[t]),
            patch.object(bot_main, "AvellanedaStoikovBot", FakeBot),
            patch.object(bot_main, "KillSwitch", return_value=fake_killer),
            patch.object(bot_main.signal, "signal"),
        ):
            await bot_main.main()

        assert len(created_bots) == 4
        # Budget split evenly across 4 markets, and Shard 0 automatically reserves 1/4 ($48.75)
        for b in created_bots:
            assert b.kwargs["order_dollars"] == 6.25
            assert b.kwargs["max_position_contracts"] == 12
            assert b.kwargs["max_hedge_inventory"] == 18
            assert b.kwargs["auto_rotate"] is False
            assert b.kwargs["auto_sweep_reverse_enabled"] is False
            assert b.kwargs["skip_startup_recovery"] is True
            assert b.shard0_reserve_dollars == 48.75
            b.stop.assert_awaited_once()

        # Global orphan recovery runs exactly once on bots[0]
        created_bots[0].om.sync_and_recover_state.assert_awaited_once()
        for b in created_bots[1:]:
            b.om.sync_and_recover_state.assert_not_awaited()

    asyncio.run(_run())
