"""
Unit tests for:
1. Per-position underwater exit guard (tighten at -5c/contract, IOC stop-loss at -8c/contract).
2. Multi-market imminent-slate rotation (yielding distant off-slate slots to live games).
"""

import asyncio
import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from strategy.market_maker import AvellanedaStoikovBot


@pytest.mark.asyncio
async def test_underwater_tighten_halts_accumulation_and_tightens_passive_exit():
    """At -5c/contract unrealized loss, halt accumulating side and tighten passive maker exit."""
    bot = AvellanedaStoikovBot(
        ticker="KXNFLGAME-CIN",
        gamma=0.10,
        min_spread=5,
        order_dollars=5.0,
        max_hedge_inventory=20,
        max_position_contracts=10,
        position_tighten_cents_per_contract=5.0,
        position_stop_loss_cents_per_contract=8.0,
        polymarket_shield_enabled=False,
    )
    bot.inv_manager.positions["KXNFLGAME-CIN"] = 5
    # Long 5 @ 52c; current mid = 47c -> unrealized = -25c (-5.0c/contract)
    bot.inv_manager.pnl_tracker.seed_initial_inventory("KXNFLGAME-CIN", 5, cost_basis_cents=52.0)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(45, 20))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(49, 20))
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot._update_quotes = AsyncMock()

    await bot._tick()

    bid, ask = bot._update_quotes.call_args[0]
    assert bid is None  # No averaging down
    assert ask == 48    # Tightened passive maker exit: max(45+1, 49-1) = 48 (does not cross 45)
    assert bot._is_reduce_only is False
    assert bot._current_ask_quote_size == 5


@pytest.mark.asyncio
async def test_position_stop_loss_crosses_spread_with_reduce_only_ioc():
    """At -8c/contract unrealized loss, escalate to reduce-only IOC exit instead of riding to 19c collar."""
    bot = AvellanedaStoikovBot(
        ticker="KXNFLGAME-CIN",
        gamma=0.10,
        min_spread=5,
        order_dollars=5.0,
        max_hedge_inventory=20,
        max_position_contracts=10,
        position_tighten_cents_per_contract=5.0,
        position_stop_loss_cents_per_contract=8.0,
        polymarket_shield_enabled=False,
    )
    bot.inv_manager.positions["KXNFLGAME-CIN"] = 5
    # Long 5 @ 52c; current mid = 44c -> unrealized = -40c (-8.0c/contract)
    bot.inv_manager.pnl_tracker.seed_initial_inventory("KXNFLGAME-CIN", 5, cost_basis_cents=52.0)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(43, 20))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(45, 20))
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot._update_quotes = AsyncMock()

    await bot._tick()

    bid, ask = bot._update_quotes.call_args[0]
    assert bid is None
    assert ask == 43  # Crosses best_bid to exit cleanly
    assert bot._is_reduce_only is True
    assert bot._current_ask_quote_size == 5


@pytest.mark.asyncio
async def test_position_stop_loss_short_side_and_normal_noise_unaffected():
    """Verify short-side stop-loss crosses best_ask and normal -2c noise quotes both sides."""
    bot = AvellanedaStoikovBot(
        ticker="KXNBAGAME-SAS",
        gamma=0.10,
        min_spread=5,
        order_dollars=5.0,
        max_hedge_inventory=20,
        max_position_contracts=10,
        position_tighten_cents_per_contract=5.0,
        position_stop_loss_cents_per_contract=8.0,
        polymarket_shield_enabled=False,
    )
    bot.inv_manager.positions["KXNBAGAME-SAS"] = -5
    # Short 5 @ 48c; normal mid = 50c -> -2c/contract (below tighten threshold)
    bot.inv_manager.pnl_tracker.seed_initial_inventory("KXNBAGAME-SAS", -5, cost_basis_cents=48.0)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 20))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 20))
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot._update_quotes = AsyncMock()

    await bot._tick()
    bid_norm, ask_norm = bot._update_quotes.call_args[0]
    assert bid_norm is not None and ask_norm is not None
    assert bot._is_reduce_only is False

    # Now mid jumps to 56c -> -8.0c/contract -> short stop-loss crosses best_ask
    bot.ob_manager.get_best_bid = MagicMock(return_value=(55, 20))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(57, 20))
    await bot._tick()
    bid_stop, ask_stop = bot._update_quotes.call_args[0]
    assert ask_stop is None
    assert bid_stop == 57
    assert bot._is_reduce_only is True


@pytest.mark.asyncio
async def test_multi_market_slot_yields_distant_game_for_imminent_slate():
    """A flat multi-market slot on a 72h-away NFL game yields cleanly when a 2h-away NBA game is available."""
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    distant_close = (now_utc + datetime.timedelta(hours=72)).isoformat()
    imminent_close = (now_utc + datetime.timedelta(hours=2)).isoformat()

    bot = AvellanedaStoikovBot(
        ticker="KXNFLGAME-26DEC26ATLWAS-ATL",
        auto_rotate=False,
        allow_off_slate_exit=True,
        slate_preference="SPORTS",
        active_tickers_provider=lambda: {"KXNFLGAME-26DEC26ATLWAS-ATL", "KXNBAGAME-26DEC22SIBLING-SIB"},
    )
    bot.running = True
    bot.inv_manager.positions["KXNFLGAME-26DEC26ATLWAS-ATL"] = 0
    bot._cancel_all_quotes = AsyncMock(return_value=True)

    async def fake_details(ticker):
        if ticker == "KXNFLGAME-26DEC26ATLWAS-ATL":
            return {"ticker": ticker, "close_time": distant_close}
        return {"ticker": ticker, "close_time": imminent_close}

    discover_mock = AsyncMock(return_value="KXNBAGAME-26DEC22LALDEN-LAL")

    with (
        patch("strategy.market_maker.get_market_details_async", side_effect=fake_details),
        patch("strategy.market_maker.discover_active_market_async", new=discover_mock),
        patch("strategy.market_maker.SportsSeasonRouter.get_in_season_leagues_async", new=AsyncMock(return_value=["NBA", "NFL"])),
    ):
        yielded = await bot._maybe_recheck_slate(now=10000.0)

    assert yielded is True
    assert bot._yielded_off_slate is True
    assert bot.running is False
    bot._cancel_all_quotes.assert_awaited_once()
    # Verify sibling active ticker was excluded from discovery probe
    excl = set(discover_mock.call_args.kwargs["exclude_tickers"])
    assert "KXNBAGAME-26DEC22SIBLING-SIB" in excl
    assert "KXNBAGAME-26DEC22SIBLING" in excl
