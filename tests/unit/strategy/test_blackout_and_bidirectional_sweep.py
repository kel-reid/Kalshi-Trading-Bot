"""
Unit Tests for Weekend Recommendations:
1. Expiration Blackout Safeguard (Late-game freeze / auto-rotate / unwind-only)
2. Danger-Zone Blackout Safeguard (Suppress buy <= 20c, suppress sell >= 80c)
3. Bidirectional Shard Sweeping (Reverse sweep surplus from Shard 3 back to Shard 0)
4. Quote Replacement Tolerance (Suppress micro-cent churn on unchanged sizes)
"""

import asyncio
import datetime
import time
from decimal import Decimal
import pytest
from unittest.mock import AsyncMock, MagicMock, call, patch

from strategy.market_maker import AvellanedaStoikovBot


def setup_healthy_feed(bot):
    bot.ws_client.is_connected = True
    bot._fill_connection_generation = bot.ws_client.connection_generation
    bot._ws_task = asyncio.create_task(asyncio.Event().wait())


# ---------------------------------------------------------------------------
# 1. EXPIRATION BLACKOUT SAFEGUARD
# ---------------------------------------------------------------------------

def _mock_blackout_liquidation(bot, position, filled=True):
    position = Decimal(str(position))
    bot.inv_manager._fetch_ticker_positions = MagicMock(
        side_effect=[{0: position}, {}] if filled else None,
        return_value={0: position},
    )
    bot.om.reconcile_resting_orders = AsyncMock(return_value={"cancelled": [], "orphans": []})
    bot.om.place_order = AsyncMock(return_value="liquidation-order")
    bot.om.get_order_status = AsyncMock(return_value={
        "status": "executed" if filled else "canceled",
        "fill_count_fp": str(abs(position) if filled else 0),
    })
    bot._update_quotes = AsyncMock()


def _assert_blackout_liquidation_order(bot, action, count, price):
    expected = call(
        ticker=bot.ticker, side="yes", action=action, count=Decimal(str(count)),
        price=price, reduce_only=True, time_in_force="immediate_or_cancel", exchange_index=0,
    )
    assert bot.om.place_order.await_args_list
    assert all(args == expected for args in bot.om.place_order.await_args_list)
    bot._update_quotes.assert_not_awaited()


@pytest.mark.asyncio
async def test_expiration_blackout_flat_inventory_rotates():
    """
    When time to close <= expiration_blackout_seconds and inventory == 0,
    bot cancels quotes and triggers market rotation if auto_rotate=True.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-EXPIRING",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        auto_rotate=True,
        blackout_enabled=True,
        expiration_blackout_seconds=1800,
    )

    now = time.time()
    bot._last_market_status_check = now  # Suppress periodic metadata overwrite
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    # Market expires in 10 minutes (600s <= 1800s)
    bot._market_close_time = now_utc + datetime.timedelta(minutes=10)

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot.inv_manager._fetch_ticker_positions = MagicMock(return_value={})
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    bot._cancel_all_quotes = AsyncMock(return_value=True)
    bot.rotate_market = AsyncMock(return_value=True)
    bot._update_quotes = AsyncMock()

    with patch("strategy.market_maker.discover_active_market_async", new=AsyncMock(return_value="KXTEST-NEW")):
        await bot._tick()

    bot._cancel_all_quotes.assert_called_once()
    bot.rotate_market.assert_called_once_with("KXTEST-NEW")
    bot._update_quotes.assert_not_called()


@pytest.mark.asyncio
async def test_expiration_blackout_flat_inventory_no_autorotate_freezes():
    """
    When time to close <= expiration_blackout_seconds, inventory == 0, and auto_rotate=False,
    bot cancels quotes and halts further quoting without rotating.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-EXPIRING",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        auto_rotate=False,
        blackout_enabled=True,
        expiration_blackout_seconds=1800,
    )

    now = time.time()
    bot._last_market_status_check = now
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    bot._market_close_time = now_utc + datetime.timedelta(minutes=10)

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot.inv_manager._fetch_ticker_positions = MagicMock(return_value={})
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    bot._cancel_all_quotes = AsyncMock(return_value=True)
    bot.rotate_market = AsyncMock()
    bot._update_quotes = AsyncMock()

    await bot._tick()

    assert bot._in_expiration_blackout is True
    assert bot._market_inactive is True
    bot._cancel_all_quotes.assert_called_once()
    bot.rotate_market.assert_not_called()
    bot._update_quotes.assert_not_called()


@pytest.mark.asyncio
async def test_expiration_blackout_long_inventory_unwinds_only():
    """
    Long inventory is unwound with a reduce-only IOC sell, not resting quotes.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-EXPIRING",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        auto_rotate=True,
        blackout_enabled=True,
        expiration_blackout_seconds=1800,
    )

    now = time.time()
    bot._last_market_status_check = now
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    bot._market_close_time = now_utc + datetime.timedelta(minutes=15)

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=5)  # Long 5
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    _mock_blackout_liquidation(bot, 5)

    with patch("strategy.market_maker.asyncio.sleep", new=AsyncMock()):
        await bot._tick()

    assert bot._in_expiration_blackout is True
    bot.om.place_order.assert_awaited_once()
    _assert_blackout_liquidation_order(bot, "sell", 5, 49)
    assert bot.inv_manager._fetch_ticker_positions.call_count == 2


@pytest.mark.asyncio
async def test_expiration_blackout_short_inventory_unwinds_only():
    """
    Short inventory is covered with a reduce-only IOC buy, not resting quotes.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-EXPIRING",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        auto_rotate=True,
        blackout_enabled=True,
        expiration_blackout_seconds=1800,
    )

    now = time.time()
    bot._last_market_status_check = now
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    bot._market_close_time = now_utc + datetime.timedelta(minutes=15)

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=-5)  # Short 5
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    _mock_blackout_liquidation(bot, -5)

    with patch("strategy.market_maker.asyncio.sleep", new=AsyncMock()):
        await bot._tick()

    assert bot._in_expiration_blackout is True
    bot.om.place_order.assert_awaited_once()
    _assert_blackout_liquidation_order(bot, "buy", 5, 51)
    assert bot.inv_manager._fetch_ticker_positions.call_count == 2


@pytest.mark.asyncio
async def test_expiration_blackout_fractional_inventory_treated_as_flat_and_rotates():
    """
    An unfilled fractional position is not flat and must not trigger rotation.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-EXPIRING",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        auto_rotate=True,
        blackout_enabled=True,
        expiration_blackout_seconds=1800,
    )

    now = time.time()
    bot._last_market_status_check = now
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    bot._market_close_time = now_utc + datetime.timedelta(minutes=10)

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0.02)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    _mock_blackout_liquidation(bot, 0.02, filled=False)
    bot.rotate_market = AsyncMock(return_value=True)

    with patch("strategy.market_maker.discover_active_market_async", new=AsyncMock(return_value="KXTEST-NEW")) as discover, \
            patch("strategy.market_maker.asyncio.sleep", new=AsyncMock()):
        await bot._tick()

    assert bot.om.place_order.await_count == 3
    _assert_blackout_liquidation_order(bot, "sell", "0.02", 49)
    assert bot.inv_manager._fetch_ticker_positions.call_count == 6
    discover.assert_not_awaited()
    bot.rotate_market.assert_not_awaited()


@pytest.mark.asyncio
async def test_expiration_blackout_fractional_inventory_unwind_sizing_clamped():
    """
    A fractional position is closed exactly, rather than rounded to whole contracts.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-EXPIRING",
        gamma=0.5,
        min_spread=4,
        order_size=5,  # Default quote size would be 5
        auto_rotate=True,
        blackout_enabled=True,
        expiration_blackout_seconds=1800,
    )

    now = time.time()
    bot._last_market_status_check = now
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    bot._market_close_time = now_utc + datetime.timedelta(minutes=15)

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=1.02)  # Position 1.02
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    _mock_blackout_liquidation(bot, 1.02)

    with patch("strategy.market_maker.asyncio.sleep", new=AsyncMock()):
        await bot._tick()

    assert bot._in_expiration_blackout is True
    bot.om.place_order.assert_awaited_once()
    _assert_blackout_liquidation_order(bot, "sell", "1.02", 49)
    assert bot.inv_manager._fetch_ticker_positions.call_count == 2


@pytest.mark.asyncio
async def test_expiration_blackout_excludes_game_event_prefix_during_rotation():
    """
    When rotating away from a blackout market on a game (e.g. KXNBAGAME-26OCT28PHIIND-PHI),
    discovery is invoked with both the specific market ticker and its event prefix (KXNBAGAME-26OCT28PHIIND)
    so the bot does not rotate into the opposing team of the exact same expiring game.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXNBAGAME-26OCT28PHIIND-PHI",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        auto_rotate=True,
        blackout_enabled=True,
        expiration_blackout_seconds=1800,
    )

    now = time.time()
    bot._last_market_status_check = now
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    bot._market_close_time = now_utc + datetime.timedelta(minutes=10)

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0.0)
    bot.inv_manager._fetch_ticker_positions = MagicMock(return_value={})
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    bot._cancel_all_quotes = AsyncMock(return_value=True)
    bot.rotate_market = AsyncMock(return_value=True)

    with patch("strategy.market_maker.discover_active_market_async", new=AsyncMock(return_value="KXNBAGAME-26OCT28NYKCHI-NYK")) as mock_discover:
        await bot._tick()

        mock_discover.assert_called_once()
        exclude_tickers = mock_discover.call_args[1].get("exclude_tickers") or mock_discover.call_args[0][1]
        assert "KXNBAGAME-26OCT28PHIIND-PHI" in exclude_tickers
        assert "KXNBAGAME-26OCT28PHIIND" in exclude_tickers


@pytest.mark.asyncio
async def test_expiration_blackout_runs_before_one_sided_book_early_return():
    """
    In expiration blackout, long inventory must be unwound even if the orderbook
    is one-sided (bids exist but asks are empty), rather than early-returning from _tick.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-EXPIRING",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        auto_rotate=False,
        blackout_enabled=True,
        expiration_blackout_seconds=1800,
    )

    now = time.time()
    bot._last_market_status_check = now
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    bot._market_close_time = now_utc + datetime.timedelta(minutes=10)

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=3)  # Long 3
    # One-sided orderbook: bids exist, but asks are empty
    bot.ob_manager.get_best_bid = MagicMock(return_value=(48, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=None)

    _mock_blackout_liquidation(bot, 3)

    with patch("strategy.market_maker.asyncio.sleep", new=AsyncMock()):
        await bot._tick()

    assert bot._in_expiration_blackout is True
    bot.om.place_order.assert_awaited_once()
    _assert_blackout_liquidation_order(bot, "sell", 3, 48)


@pytest.mark.asyncio
async def test_expiration_blackout_runs_before_session_risk_hedge_resting_quotes():
    """
    When a session risk limit (fee churn or stop-loss) is breached inside the blackout window,
    the bot must unwind via liquidate_inventory (IOC reduce-only) rather than placing resting
    limit quotes via _update_quotes.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-EXPIRING",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        auto_rotate=False,
        blackout_enabled=True,
        expiration_blackout_seconds=1800,
        max_session_loss_cents=100.0,
    )

    now = time.time()
    bot._last_market_status_check = now
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    bot._market_close_time = now_utc + datetime.timedelta(minutes=10)

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=5)  # Long 5 >= hedge_threshold (5)
    # Simulate session stop-loss breach
    bot.inv_manager.get_pnl_summary = MagicMock(return_value={
        "session_fees_cents": 0.0,
        "session_realized_pnl_cents": -200.0,
        "unrealized_pnl_cents": 0.0,
    })
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    _mock_blackout_liquidation(bot, 5)

    with patch("strategy.market_maker.asyncio.sleep", new=AsyncMock()):
        await bot._tick()

    assert bot._in_expiration_blackout is True
    bot.om.place_order.assert_awaited_once()
    _assert_blackout_liquidation_order(bot, "sell", 5, 49)
    bot._update_quotes.assert_not_called()


# ---------------------------------------------------------------------------
# 2. DANGER-ZONE BLACKOUT SAFEGUARD
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_danger_zone_blackout_suppresses_bids_at_or_below_low_threshold():
    """
    When mid_price <= blackout_danger_price_low (e.g. 18c <= 20c),
    bot suppresses BUY YES quotes (optimal_bid=None) to prevent catching binary wipeout knives.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-LOWPRICE",
        gamma=0.5,
        min_spread=2,
        order_size=1,
        min_mid_price=10.0,
        max_mid_price=90.0,
        blackout_enabled=True,
        blackout_danger_price_low=20.0,
        blackout_danger_price_high=80.0,
    )

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=2)  # Long 2
    # Mid = (17 + 19) / 2 = 18.0c <= 20.0c
    bot.ob_manager.get_best_bid = MagicMock(return_value=(17, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(19, 10))

    bot._update_quotes = AsyncMock()

    await bot._tick()

    bot._update_quotes.assert_called_once()
    call_args = bot._update_quotes.call_args[0]
    optimal_bid, optimal_ask = call_args[0], call_args[1]

    assert optimal_bid is None
    assert optimal_ask is not None


@pytest.mark.asyncio
async def test_danger_zone_blackout_suppresses_asks_at_or_above_high_threshold():
    """
    When mid_price >= blackout_danger_price_high (e.g. 85c >= 80c),
    bot suppresses SELL YES quotes (optimal_ask=None) to prevent shorting into guaranteed winners.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-HIGHPRICE",
        gamma=0.5,
        min_spread=2,
        order_size=1,
        min_mid_price=10.0,
        max_mid_price=90.0,
        blackout_enabled=True,
        blackout_danger_price_low=20.0,
        blackout_danger_price_high=80.0,
    )

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=-2)  # Short 2
    # Mid = (84 + 86) / 2 = 85.0c >= 80.0c
    bot.ob_manager.get_best_bid = MagicMock(return_value=(84, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(86, 10))

    bot._update_quotes = AsyncMock()

    await bot._tick()

    bot._update_quotes.assert_called_once()
    call_args = bot._update_quotes.call_args[0]
    optimal_bid, optimal_ask = call_args[0], call_args[1]

    assert optimal_ask is None
    assert optimal_bid is not None


@pytest.mark.asyncio
async def test_danger_zone_normal_price_allows_two_sided_quotes():
    """
    When mid_price is within safe boundaries (20c < mid < 80c),
    both bid and ask quotes are active.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-SAFEPRICE",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        blackout_enabled=True,
        blackout_danger_price_low=20.0,
        blackout_danger_price_high=80.0,
    )

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    # Mid = (49 + 51) / 2 = 50.0c
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    bot._update_quotes = AsyncMock()

    await bot._tick()

    bot._update_quotes.assert_called_once()
    call_args = bot._update_quotes.call_args[0]
    optimal_bid, optimal_ask = call_args[0], call_args[1]

    assert optimal_bid is not None
    assert optimal_ask is not None


@pytest.mark.asyncio
async def test_danger_zone_blackout_fires_at_exact_default_collar_boundary():
    """
    With default [20c, 80c] price collars, exact 20.0c and 80.0c mids do not trip
    strict-inequality collars (<20 / >80) and trigger Danger-Zone Blackout instead.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-BOUNDARY",
        gamma=0.5,
        min_spread=2,
        order_size=1,
        blackout_enabled=True,
        blackout_danger_price_low=20.0,
        blackout_danger_price_high=80.0,
    )
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot._update_quotes = AsyncMock()

    # Exact 20.0c mid -> suppresses bid
    bot.ob_manager.get_best_bid = MagicMock(return_value=(19, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(21, 10))
    await bot._tick()
    bid_20, ask_20 = bot._update_quotes.call_args[0]
    assert bid_20 is None
    assert ask_20 is not None

    # Exact 80.0c mid -> suppresses ask
    bot._update_quotes.reset_mock()
    bot._mid_price_history.clear()
    bot._fast_market_until = 0.0
    bot.ob_manager.get_best_bid = MagicMock(return_value=(79, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(81, 10))
    await bot._tick()
    bid_80, ask_80 = bot._update_quotes.call_args[0]
    assert bid_80 is not None
    assert ask_80 is None


# ---------------------------------------------------------------------------
# 3. BIDIRECTIONAL SHARD SWEEPING
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_sweep_shard_to_shard0_transfers_surplus():
    """
    sweep_shard_to_shard0 sweeps cash in excess of retain_dollars back to Shard 0.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-SWEEP",
        auto_sweep_reverse_enabled=True,
        shard_retain_dollars=10.0,
    )

    bot.om.get_portfolio_balances = MagicMock(return_value={
        "shard_balances": {
            0: 5.0,
            3: 35.50,
        }
    })
    bot.om.transfer_intra_exchange = MagicMock(return_value=True)

    # Shard 3 has $35.50, retain $10.00 -> transfer $25.50 back to Shard 0
    success = await bot.sweep_shard_to_shard0(source_shard=3, retain_dollars=10.0)

    assert success is True
    bot.om.transfer_intra_exchange.assert_called_once_with(
        source_shard=3,
        destination_shard=0,
        amount_dollars=25.50,
    )


@pytest.mark.asyncio
async def test_sweep_shard_to_shard0_no_surplus_skips_transfer():
    """
    sweep_shard_to_shard0 skips transfer if balance is already <= retain_dollars.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-SWEEP",
        auto_sweep_reverse_enabled=True,
        shard_retain_dollars=10.0,
    )

    bot.om.get_portfolio_balances = MagicMock(return_value={
        "shard_balances": {
            0: 25.0,
            3: 8.50,
        }
    })
    bot.om.transfer_intra_exchange = MagicMock()

    success = await bot.sweep_shard_to_shard0(source_shard=3, retain_dollars=10.0)

    assert success is True
    bot.om.transfer_intra_exchange.assert_not_called()


@pytest.mark.asyncio
async def test_ensure_shard_collateral_triggers_reverse_sweep_on_excess():
    """
    ensure_shard_collateral triggers reverse sweep if active trading shard (Shard 3)
    has surplus capital exceeding min_required + shard_retain_dollars.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-SWEEP",
        auto_sweep_shard0_enabled=False,
        auto_sweep_reverse_enabled=True,
        shard_retain_dollars=10.0,
    )
    bot.exchange_index = 3

    # min_required = $15.00, retain = $10.00 -> threshold = $25.00
    # Current Shard 3 balance = $40.00 (surplus above threshold is $15.00)
    bot.om.get_portfolio_balances = MagicMock(return_value={
        "shard_balances": {
            0: 2.00,
            3: 40.00,
        }
    })
    bot.om.transfer_intra_exchange = MagicMock(return_value=True)

    result = await bot.ensure_shard_collateral(min_required_dollars=15.0)

    assert result is True
    # Should transfer surplus back: 40.00 - (15.00 + 10.00) = 15.00 to Shard 0
    bot.om.transfer_intra_exchange.assert_called_once_with(
        source_shard=3,
        destination_shard=0,
        amount_dollars=15.00,
    )


@pytest.mark.asyncio
async def test_stop_sweeps_all_funds_to_shard0():
    """
    bot.stop() triggers reverse sweep with retain_dollars=0.0 to return 100% of capital to Shard 0.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-SWEEP",
        auto_sweep_reverse_enabled=True,
    )
    setup_healthy_feed(bot)
    bot.exchange_index = 3

    bot._cancel_all_quotes = AsyncMock(return_value=True)
    bot.inv_manager._fetch_ticker_positions = MagicMock(return_value={})
    bot.sweep_shard_to_shard0 = AsyncMock(return_value=True)
    bot.om.record_pnl_snapshot_async = AsyncMock()

    await bot.stop()

    bot.sweep_shard_to_shard0.assert_called_once_with(
        retain_dollars=0.0,
    )


# ---------------------------------------------------------------------------
# 4. QUOTE REPLACEMENT TOLERANCE
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_quote_replacement_tolerance_suppresses_churn():
    """
    When new bid and ask prices change by less than quote_replacement_tolerance_cents
    and order sizes remain unchanged, _update_quotes skips cancellation and re-order.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-TOLERANCE",
        order_size=5,
        quote_replacement_tolerance_cents=1,
    )

    # Active quotes: Bid 45c (size 5), Ask 55c (size 5)
    bot.current_bid_id = "bid_1"
    bot.current_bid_price = 45
    bot.current_bid_size = 5

    bot.current_ask_id = "ask_1"
    bot.current_ask_price = 55
    bot.current_ask_size = 5

    bot.om.cancel_order = AsyncMock()
    bot.om.place_order = AsyncMock()

    # Requested new quotes: Bid 45c (diff=0), Ask 55c (diff=0) -> exactly unchanged
    await bot._update_quotes(45, 55)

    bot.om.cancel_order.assert_not_called()
    bot.om.place_order.assert_not_called()


@pytest.mark.asyncio
async def test_quote_replacement_tolerance_updates_when_diff_exceeds_tolerance():
    """
    When price shift >= quote_replacement_tolerance_cents,
    quotes are cancelled and replaced normally.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-TOLERANCE",
        order_size=5,
        quote_replacement_tolerance_cents=1,
    )

    # Active quotes: Bid 45c, Ask 55c
    bot.current_bid_id = "bid_1"
    bot.current_bid_price = 45
    bot.current_bid_size = 5

    bot.current_ask_id = "ask_1"
    bot.current_ask_price = 55
    bot.current_ask_size = 5

    bot.om.cancel_order = AsyncMock(return_value=True)
    bot.om.place_order = AsyncMock(return_value="new_bid_order")

    # Requested new quotes: Bid 47c (diff=2 >= 1), Ask 55c -> Bid must update
    await bot._update_quotes(47, 55)

    bot.om.cancel_order.assert_called_once_with("bid_1")
    assert bot.om.place_order.call_count == 1


# ---------------------------------------------------------------------------
# 5. CODERABBIT REVIEW REFINEMENT TESTS
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_expiration_blackout_unwind_quote_size_clamped_to_inventory():
    """
    The reduce-only IOC is sized to the actual position, not the larger quote size.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-EXPIRING",
        order_size=10,  # quote_size would normally be 10
        blackout_enabled=True,
        expiration_blackout_seconds=1800,
    )

    now = time.time()
    bot._last_market_status_check = now
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    bot._market_close_time = now_utc + datetime.timedelta(minutes=15)

    # Open inventory is only 2 contracts (less than order_size 10)
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=2)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    _mock_blackout_liquidation(bot, 2)

    with patch("strategy.market_maker.asyncio.sleep", new=AsyncMock()):
        await bot._tick()

    bot.om.place_order.assert_awaited_once()
    _assert_blackout_liquidation_order(bot, "sell", 2, 49)
    assert bot.inv_manager._fetch_ticker_positions.call_count == 2


@pytest.mark.asyncio
async def test_danger_zone_blackout_allows_exit_leg():
    """
    Danger-zone blackout should only suppress quotes that add risk.
    When short at 18c (<= 20c), the BID is the exit/covering leg and must NOT be suppressed.
    When long at 85c (>= 80c), the ASK is the exit/liquidating leg and must NOT be suppressed.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-DANGER",
        order_size=1,
        min_mid_price=10.0,
        max_mid_price=90.0,
        blackout_enabled=True,
        blackout_danger_price_low=20.0,
        blackout_danger_price_high=80.0,
    )

    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot._update_quotes = AsyncMock()

    # 1. Short inventory (-2) at 18c (mid <= 20c): BID must be permitted to cover
    bot.inv_manager.get_position = MagicMock(return_value=-2)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(17, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(19, 10))
    await bot._tick()
    call_args_short = bot._update_quotes.call_args[0]
    assert call_args_short[0] is not None  # BID allowed for short

    # 2. Long inventory (+2) at 85c (mid >= 80c): ASK must be permitted to liquidate
    bot._update_quotes.reset_mock()
    bot._mid_price_history.clear()
    bot._fast_market_until = 0.0
    bot.inv_manager.get_position = MagicMock(return_value=2)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(84, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(86, 10))
    await bot._tick()
    call_args_long = bot._update_quotes.call_args[0]
    assert call_args_long[1] is not None  # ASK allowed for long


@pytest.mark.asyncio
async def test_quote_replacement_tolerance_zero_unchanged_price_skips():
    """
    When quote_replacement_tolerance_cents is 0, an unchanged price (delta == 0)
    must NOT trigger an order cancellation and replacement.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-TOLERANCE",
        order_size=5,
        quote_replacement_tolerance_cents=0,
    )

    bot.current_bid_id = "bid_1"
    bot.current_bid_price = 45
    bot.current_bid_size = 5
    bot.current_ask_id = "ask_1"
    bot.current_ask_price = 55
    bot.current_ask_size = 5

    bot.om.cancel_order = AsyncMock()
    bot.om.place_order = AsyncMock()

    # Prices are identical (45, 55) -> delta == 0 -> should skip update even with tolerance=0
    await bot._update_quotes(45, 55)

    bot.om.cancel_order.assert_not_called()
    bot.om.place_order.assert_not_called()


@pytest.mark.asyncio
async def test_rotate_market_same_shard_skips_sweep():
    """
    When rotating to a market that resides on the same shard (e.g. Shard 3 to Shard 3),
    rotate_market must skip sweep_shard_to_shard0 to prevent wasteful capital churn.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-A",
        auto_sweep_reverse_enabled=True,
    )
    bot.exchange_index = 3

    bot._cancel_all_quotes = AsyncMock(return_value=True)
    bot.om.reconcile_resting_orders = AsyncMock(return_value={"cancelled": [], "orphans": []})
    bot.inv_manager._fetch_ticker_positions = MagicMock(return_value={})
    bot.ob_manager.unsubscribe = AsyncMock()
    bot.ob_manager.subscribe = AsyncMock()
    bot.om.record_pnl_snapshot_async = AsyncMock()
    bot.sweep_shard_to_shard0 = AsyncMock(return_value=True)
    bot.ensure_shard_collateral = AsyncMock(return_value=True)
    bot._refresh_market_metadata = AsyncMock()

    # Both old market and new market map to Shard 3
    with patch("strategy.market_maker.get_market_exchange_index", return_value=3):
        assert await bot.rotate_market("KXTEST-B") is True

    bot.sweep_shard_to_shard0.assert_not_called()
    assert bot.exchange_index == 3


@pytest.mark.asyncio
async def test_stop_skips_sweep_if_quotes_not_cancelled():
    """
    In bot.stop(), if quotes_cancelled is False, reverse sweep must NOT run
    to avoid pulling collateral away from unconfirmed resting orders.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-SWEEP",
        auto_sweep_reverse_enabled=True,
    )
    setup_healthy_feed(bot)
    bot.exchange_index = 3

    bot._cancel_all_quotes = AsyncMock(return_value=False)
    bot._escalate_to_kill_switch = AsyncMock(return_value=False)
    bot.sweep_shard_to_shard0 = AsyncMock(return_value=True)
    bot.om.record_pnl_snapshot_async = AsyncMock()

    await bot.stop()

    bot.sweep_shard_to_shard0.assert_not_called()


@pytest.mark.asyncio
async def test_danger_zone_blackout_suppresses_quote_prices_entering_danger_zone():
    """
    Even when mid_price is strictly above blackout_danger_price_low (e.g. 26.5c > 25c),
    if optimal_bid falls into the danger zone (<= 25c), BUY YES must be suppressed for flat/long inventory.
    Symmetrically for SELL YES when optimal_ask >= blackout_danger_price_high (75c).
    When carrying opposing inventory (short near low danger zone), exit BID must stay active.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-QUOTE-DANGER",
        gamma=0.5,
        min_spread=8,
        order_size=5,
        min_mid_price=15,
        max_mid_price=85,
        blackout_enabled=True,
        blackout_danger_price_low=25,
        blackout_danger_price_high=75,
        max_position_contracts=0,
    )
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot._update_quotes = AsyncMock()

    # 1. Flat at Mid=26.5c (> 25c), half-spread=4 -> Bid=22c <= 25c -> suppress Bid
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(25, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(28, 10))
    await bot._tick()
    bid_low, ask_low = bot._update_quotes.call_args[0]
    assert bid_low is None
    assert ask_low is not None

    # 2. Short -2 at Mid=26.5c -> exit BID <= 25c remains allowed to unwind short
    bot._update_quotes.reset_mock()
    bot._mid_price_history.clear()
    bot._fast_market_until = 0.0
    bot.inv_manager.get_position = MagicMock(return_value=-2)
    await bot._tick()
    bid_cover, _ = bot._update_quotes.call_args[0]
    assert bid_cover is not None

    # 3. Flat at Mid=73.5c (< 75c), half-spread=4 -> Ask=78c >= 75c -> suppress Ask
    bot._update_quotes.reset_mock()
    bot._mid_price_history.clear()
    bot._fast_market_until = 0.0
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(72, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(75, 10))
    await bot._tick()
    bid_high, ask_high = bot._update_quotes.call_args[0]
    assert bid_high is not None
    assert ask_high is None


@pytest.mark.asyncio
async def test_post_clamp_danger_zone_check_suppresses_shifted_quotes_preserving_exits():
    """
    If top-of-book moves into the danger zone while old quotes are being cancelled so that
    _clamp_passive_prices shifts exec_bid_price <= danger_low or exec_ask_price >= danger_high,
    _update_quotes must suppress accumulating quotes while still allowing opposite-inventory exits.
    """
    # 1. BID path: safe 28/32 book shifts to 23/25 during cancel -> clamp pushes 28 -> 24 <= 25
    bot_bid = AvellanedaStoikovBot(
        ticker="KXTEST-POST-CLAMP-BID",
        gamma=0.5,
        min_spread=4,
        order_size=5,
        min_mid_price=15,
        max_mid_price=85,
        blackout_enabled=True,
        blackout_danger_price_low=25,
        blackout_danger_price_high=75,
        max_position_contracts=0,
        passive_maker_clamp_enabled=True,
        quote_advance_tolerance_cents=1,
    )
    bot_bid.inv_manager.get_balance = MagicMock(return_value=10000)
    bot_bid.inv_manager.get_position = MagicMock(return_value=0)
    bot_bid.current_bid_id = "old-bid"
    bot_bid.current_bid_price = 27
    bot_bid.current_bid_size = 5
    bot_bid.ob_manager.get_best_bid = MagicMock(return_value=(28, 10))
    bot_bid.ob_manager.get_best_ask = MagicMock(return_value=(32, 10))

    async def shift_to_low_danger(cid):
        bot_bid.ob_manager.get_best_bid = MagicMock(return_value=(23, 10))
        bot_bid.ob_manager.get_best_ask = MagicMock(return_value=(25, 10))
        return True

    bot_bid.om.cancel_order = AsyncMock(side_effect=shift_to_low_danger)
    bot_bid.om.place_order = AsyncMock(return_value="new-order")
    await bot_bid._tick()
    buy_calls = [c for c in bot_bid.om.place_order.await_args_list if c.kwargs.get("action") == "buy"]
    sell_calls = [c for c in bot_bid.om.place_order.await_args_list if c.kwargs.get("action") == "sell"]
    assert buy_calls == []
    assert len(sell_calls) == 1

    # Short inventory (-2) on the same shifted 23/25 book MUST still place cover BID at 24c
    bot_bid.om.place_order.reset_mock()
    bot_bid._mid_price_history.clear()
    bot_bid._fast_market_until = 0.0
    bot_bid.current_bid_id = None
    bot_bid.current_bid_price = None
    bot_bid.current_ask_id = None
    bot_bid.current_ask_price = None
    bot_bid.inv_manager.get_position = MagicMock(return_value=-2)
    await bot_bid._tick()
    cover_buys = [c for c in bot_bid.om.place_order.await_args_list if c.kwargs.get("action") == "buy"]
    assert len(cover_buys) == 1
    assert cover_buys[0].kwargs["price"] <= 25

    # 2. ASK path: safe 68/72 book shifts to 76/78 during cancel -> clamp pushes 72 -> 77 >= 75
    bot_ask = AvellanedaStoikovBot(
        ticker="KXTEST-POST-CLAMP-ASK",
        gamma=0.5,
        min_spread=4,
        order_size=5,
        min_mid_price=15,
        max_mid_price=85,
        blackout_enabled=True,
        blackout_danger_price_low=25,
        blackout_danger_price_high=75,
        max_position_contracts=0,
        passive_maker_clamp_enabled=True,
        quote_advance_tolerance_cents=1,
    )
    bot_ask.inv_manager.get_balance = MagicMock(return_value=10000)
    bot_ask.inv_manager.get_position = MagicMock(return_value=0)
    bot_ask.current_ask_id = "old-ask"
    bot_ask.current_ask_price = 73
    bot_ask.current_ask_size = 5
    bot_ask.ob_manager.get_best_bid = MagicMock(return_value=(68, 10))
    bot_ask.ob_manager.get_best_ask = MagicMock(return_value=(72, 10))

    async def shift_to_high_danger(cid):
        bot_ask.ob_manager.get_best_bid = MagicMock(return_value=(76, 10))
        bot_ask.ob_manager.get_best_ask = MagicMock(return_value=(78, 10))
        return True

    bot_ask.om.cancel_order = AsyncMock(side_effect=shift_to_high_danger)
    bot_ask.om.place_order = AsyncMock(return_value="new-order")
    await bot_ask._tick()
    sell_calls_high = [c for c in bot_ask.om.place_order.await_args_list if c.kwargs.get("action") == "sell"]
    buy_calls_high = [c for c in bot_ask.om.place_order.await_args_list if c.kwargs.get("action") == "buy"]
    assert sell_calls_high == []
    assert len(buy_calls_high) == 1

    # Long inventory (+2) on shifted 76/78 book MUST still place liquidation ASK at 77c
    bot_ask.om.place_order.reset_mock()
    bot_ask._mid_price_history.clear()
    bot_ask._fast_market_until = 0.0
    bot_ask.current_bid_id = None
    bot_ask.current_bid_price = None
    bot_ask.current_ask_id = None
    bot_ask.current_ask_price = None
    bot_ask.inv_manager.get_position = MagicMock(return_value=2)
    await bot_ask._tick()
    exit_sells = [c for c in bot_ask.om.place_order.await_args_list if c.kwargs.get("action") == "sell"]
    assert len(exit_sells) == 1
    assert exit_sells[0].kwargs["price"] >= 75



