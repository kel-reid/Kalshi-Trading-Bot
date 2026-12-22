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
    bot._verified_ticker_positions = AsyncMock(return_value={})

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
    bot._verified_ticker_positions.assert_awaited_once_with("KXNFLGAME-26DEC26ATLWAS-ATL")
    # Verify sibling active ticker was excluded from discovery probe
    excl = set(discover_mock.call_args.kwargs["exclude_tickers"])
    assert "KXNBAGAME-26DEC22SIBLING-SIB" in excl
    assert "KXNBAGAME-26DEC22SIBLING" in excl


@pytest.mark.asyncio
async def test_multi_market_slot_aborts_yield_when_exchange_position_nonzero_or_unconfirmed():
    """Off-slate yield must abort if exchange verification shows non-zero or unconfirmed exposure."""
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    distant_close = (now_utc + datetime.timedelta(hours=72)).isoformat()
    imminent_close = (now_utc + datetime.timedelta(hours=2)).isoformat()

    async def fake_details(ticker):
        if ticker == "KXNFLGAME-26DEC26ATLWAS-ATL":
            return {"ticker": ticker, "close_time": distant_close}
        return {"ticker": ticker, "close_time": imminent_close}

    for exchange_result in ({"KXNFLGAME-26DEC26ATLWAS-ATL": 5}, None):
        bot = AvellanedaStoikovBot(
            ticker="KXNFLGAME-26DEC26ATLWAS-ATL",
            auto_rotate=False,
            allow_off_slate_exit=True,
            slate_preference="SPORTS",
        )
        bot.running = True
        bot.inv_manager.positions["KXNFLGAME-26DEC26ATLWAS-ATL"] = 0
        bot._cancel_all_quotes = AsyncMock(return_value=True)
        bot._verified_ticker_positions = AsyncMock(return_value=exchange_result)

        with (
            patch("strategy.market_maker.get_market_details_async", side_effect=fake_details),
            patch("strategy.market_maker.discover_active_market_async", new=AsyncMock(return_value="KXNBAGAME-26DEC22LALDEN-LAL")),
            patch("strategy.market_maker.SportsSeasonRouter.get_in_season_leagues_async", new=AsyncMock(return_value=["NBA", "NFL"])),
        ):
            yielded = await bot._maybe_recheck_slate(now=10000.0)

        assert yielded is False
        assert bot._yielded_off_slate is False
        assert bot.running is True


@pytest.mark.asyncio
async def test_underwater_stop_and_tighten_bypass_pause_retention_and_recap_after_cancel():
    """
    1. During a post-fill pause, underwater stop-loss IOC bypasses pause-only retention and replaces resting GTC ask.
    2. During an underwater tighten, if a partial fill shrinks inventory 5->1 during cancel, replacement ask caps at 1.
    """
    bot = AvellanedaStoikovBot(ticker="KXNFLGAME-CIN", auto_rotate=False)
    bot.om.cancel_order = AsyncMock(return_value=True)
    bot.om.place_order = AsyncMock(return_value="new-exit-order")
    bot.ob_manager.get_best_bid = MagicMock(return_value=(43, 20))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(45, 20))

    # Case 1: Active pause + underwater stop-loss -> must cancel resting GTC ask@49 and place IOC ask@43
    bot.inv_manager.positions["KXNFLGAME-CIN"] = 5
    bot.current_ask_id = "resting-gtc-ask"
    bot.current_ask_price = 49
    bot.current_ask_size = 5
    bot._current_ask_quote_size = 5
    bot._pause_accumulating_side = True
    bot._is_reduce_only = True
    bot._is_underwater_stop = True
    bot._is_underwater_tighten = False

    await bot._update_quotes(None, 43)

    bot.om.cancel_order.assert_awaited_once_with("resting-gtc-ask")
    bot.om.place_order.assert_awaited_once()
    assert bot.om.place_order.call_args.kwargs["reduce_only"] is True
    assert bot.om.place_order.call_args.kwargs["time_in_force"] == "immediate_or_cancel"
    assert bot.om.place_order.call_args.kwargs["count"] == 5

    # Case 2: Underwater tighten passive exit where 4 of 5 contracts fill during cancel -> replacement caps at 1
    bot.om.cancel_order.reset_mock()
    bot.om.place_order.reset_mock()
    bot.current_ask_id = "resting-ask-2"
    bot.current_ask_price = 49
    bot.current_ask_size = 5
    bot._current_ask_quote_size = 5
    bot._pause_accumulating_side = False
    bot._is_reduce_only = False
    bot._is_underwater_stop = False
    bot._is_underwater_tighten = True
    bot.inv_manager.positions["KXNFLGAME-CIN"] = 5

    async def cancel_with_partial_fill(oid):
        bot.inv_manager.positions["KXNFLGAME-CIN"] = 1
        return True

    bot.om.cancel_order = AsyncMock(side_effect=cancel_with_partial_fill)

    await bot._update_quotes(None, 46)

    bot.om.place_order.assert_awaited_once()
    assert bot.om.place_order.call_args.kwargs["count"] == 1


def test_main_pooled_pnl_counts_reentered_ticker_after_off_slate_yield():
    """Re-entering a previously yielded ticker must include the new visit's PnL in the pool."""
    import main as main_module

    created_bots = []

    class FakeTracker:
        def __init__(self, ticker, realized=0.0):
            self.markets = {ticker: True}
            self._ticker = ticker
            self._realized = realized

        def get_market_summary(self, ticker):
            if ticker == self._ticker:
                return {
                    "realized_pnl_cents": self._realized,
                    "unrealized_pnl_cents": 0.0,
                    "total_pnl_cents": self._realized,
                    "total_fees_cents": 0.0,
                }
            return {"realized_pnl_cents": 0.0, "unrealized_pnl_cents": 0.0, "total_pnl_cents": 0.0, "total_fees_cents": 0.0}

    class FakeBot:
        def __init__(self, ticker, **kwargs):
            self.ticker = ticker
            self.shard0_reserve_dollars = kwargs.get("shard0_reserve_dollars", 1.0)
            self._global_stop_loss_triggered = False
            self._global_stop_event = None
            self._yielded_off_slate = False
            self.om = MagicMock()
            self.om.rate_limiter = MagicMock()
            self.om.portfolio_rate_limiter = MagicMock()
            self.om._balance_cache = {}
            self.om._balance_cache_ttl = 5.0
            self.om.sync_and_recover_state = AsyncMock()
            self.inv_manager = MagicMock()
            # Visit 1 on KXNFL-SUN loses -100c then yields; Visit 2 on KXNFL-SUN loses -850c (total -950c <= -900c)
            visit_num = sum(1 for b in created_bots if b.ticker == ticker) + 1
            realized = -100.0 if (ticker == "KXNFL-SUN" and visit_num == 1) else (-850.0 if ticker == "KXNFL-SUN" else 0.0)
            self.inv_manager.pnl_tracker = FakeTracker(ticker, realized=realized)
            self.inv_manager.reconcile_dirty_spool = AsyncMock(return_value=True)
            self._hold = asyncio.Event()
            self._visit_num = visit_num
            created_bots.append(self)

        async def start(self):
            if self.ticker == "KXNFL-SUN" and self._visit_num == 1:
                self._yielded_off_slate = True
                return
            if self.ticker == "KXNBA-LIVE":
                return  # Finishes normally, allowing slot to re-enter KXNFL-SUN
            if self.ticker == "KXNFL-SUN" and self._visit_num == 2:
                pooled = self.inv_manager._global_pnl_provider()
                assert pooled["total_pnl_cents"] == pytest.approx(-950.0)
                self._global_stop_loss_triggered = True
                if self._global_stop_event is not None:
                    self._global_stop_event.set()
            await self._hold.wait()

        def request_stop(self):
            self._hold.set()

        async def stop(self):
            return True

    discover_seq = AsyncMock(side_effect=["KXNBA-LIVE", "KXNFL-SUN"])

    with (
        patch("config.MAX_CONCURRENT_MARKETS", 2),
        patch("config.MAX_SESSION_LOSS_CENTS", 900),
        patch("main.AvellanedaStoikovBot", side_effect=FakeBot),
        patch("main.KillSwitch", return_value=MagicMock(trigger=AsyncMock(), trigger_synchronous=MagicMock())),
        patch("main._rebalance_shards_on_startup", new=AsyncMock()),
        patch("main._reconcile_all_existing_spools", new=AsyncMock()),
        patch("utils.market_discovery.discover_active_markets_async", new=AsyncMock(return_value=["KXNFL-SUN", "KXNBA-B"])),
        patch("utils.market_discovery.discover_active_market_async", new=discover_seq),
        patch("utils.market_discovery.get_market_exchange_index", return_value=3),
    ):
        asyncio.run(main_module.main())

    assert [b.ticker for b in created_bots] == ["KXNFL-SUN", "KXNBA-B", "KXNBA-LIVE", "KXNFL-SUN"]
