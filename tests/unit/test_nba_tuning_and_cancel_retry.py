"""
Unit tests for NBA Polymarket-led parameter tuning, per-quote position ratio cap,
and Shard 3 DELETE 404 fast retry.
"""

import asyncio
import importlib
import os
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import config
from execution.order_manager import OrderManager
from strategy.market_maker import AvellanedaStoikovBot


def test_calibrated_nba_and_polymarket_defaults():
    override_keys = (
        "RISK_GAMMA",
        "MIN_SPREAD",
        "POLYMARKET_ANCHOR_WEIGHT",
        "POLYMARKET_SHIELD_PULL_CENTS",
        "BLACKOUT_DANGER_PRICE_LOW",
        "BLACKOUT_DANGER_PRICE_HIGH",
        "EXPIRATION_BUFFER_MINUTES_NBA",
        "MAX_QUOTE_POSITION_RATIO",
    )
    clean_env = {k: v for k, v in os.environ.items() if k not in override_keys}
    try:
        with patch.dict(os.environ, clean_env, clear=True), patch("dotenv.load_dotenv"):
            importlib.reload(config)
            assert config.RISK_GAMMA == pytest.approx(0.15)
            assert config.MIN_SPREAD == 5
            assert config.POLYMARKET_ANCHOR_WEIGHT == pytest.approx(0.75)
            assert config.POLYMARKET_SHIELD_PULL_CENTS == pytest.approx(2.0)
            assert config.BLACKOUT_DANGER_PRICE_LOW == 30
            assert config.BLACKOUT_DANGER_PRICE_HIGH == 70
            assert config.EXPIRATION_BUFFER_MINUTES_NBA == 25
            assert config.MAX_QUOTE_POSITION_RATIO == pytest.approx(0.35)
    finally:
        importlib.reload(config)


@pytest.mark.asyncio
async def test_max_quote_position_ratio_prevents_single_fill_cap_saturation():
    """With max_position_contracts=15 and ratio=0.35, passive quotes cap at 5 even when order_dollars computes 10."""
    bot = AvellanedaStoikovBot(
        ticker="KXNBAGAME-TEST",
        gamma=0.15,
        min_spread=5,
        order_dollars=5.0,  # at 50c mid -> 10 contracts
        max_hedge_inventory=20,
        max_position_contracts=15,
        max_quote_position_ratio=0.35,
    )
    bot.ob_manager.get_best_bid = MagicMock(return_value=(48, 50))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(52, 50))
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot._update_quotes = AsyncMock()

    await bot._tick()

    assert bot._current_quote_size == 10
    assert bot._current_bid_quote_size == 5
    assert bot._current_ask_quote_size == 5


@pytest.mark.asyncio
async def test_max_quote_position_ratio_preserved_on_passive_pause_exit_but_exempt_for_ioc_hedge():
    """Passive pause exits keep the ratio cap (5, not 8); emergency IOC hedges remain uncapped."""
    bot = AvellanedaStoikovBot(
        ticker="KXNBAGAME-PAUSE-CAP",
        gamma=0.15,
        min_spread=5,
        order_dollars=5.0,  # at 50c mid -> 10 contracts
        max_hedge_inventory=20,
        max_position_contracts=15,
        max_quote_position_ratio=0.35,
        post_fill_pause_seconds=12.0,
    )
    bot.ob_manager.get_best_bid = MagicMock(return_value=(48, 50))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(52, 50))
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot._update_quotes = AsyncMock()

    # Long 8 during active post-fill pause -> passive ASK exit must remain capped at 5 (not 8)
    bot.inv_manager.get_position = MagicMock(return_value=8)
    bot._last_fill_time = time.time()
    await bot._tick()
    assert bot._current_ask_quote_size == 5

    # Short -8 during active post-fill pause -> passive BID exit must remain capped at 5 (not 8)
    bot.inv_manager.get_position = MagicMock(return_value=-8)
    bot._last_fill_time = time.time()
    await bot._tick()
    assert bot._current_bid_quote_size == 5

    # Emergency IOC hedge (inv=20 >= hedge_threshold=20) -> exempt from passive ratio cap
    bot.inv_manager.get_position = MagicMock(return_value=20)
    bot._last_fill_time = 0.0
    await bot._tick()
    assert bot._is_reduce_only is True
    assert bot._current_ask_quote_size == 10


def _make_om() -> OrderManager:
    with patch.object(OrderManager, "_init_db_pool"), patch.object(OrderManager, "_init_db"):
        om = OrderManager()
    om.rate_limiter = MagicMock()
    om.rate_limiter.acquire = AsyncMock()
    om._update_db_order_status = MagicMock()
    return om


@pytest.mark.asyncio
async def test_cancel_order_fast_404_retry_succeeds_without_reconciliation():
    """When DELETE returns 404 while status=resting, a fast 150ms DELETE retry clears the order immediately."""
    om = _make_om()
    om.active_orders["cid-1"] = {
        "ticker": "KXNBAGAME-TEST",
        "kalshi_order_id": "kord-1",
        "exchange_index": 3,
    }
    resp_404 = MagicMock(status_code=404, text="not found")
    resp_200 = MagicMock(status_code=200, text="ok")
    om._delete_request = MagicMock(side_effect=[resp_404, resp_200])
    om.get_order_status = AsyncMock(return_value={"status": "resting", "remaining_count": 5})
    om.reconcile_resting_orders = AsyncMock(return_value=1)

    with patch("execution.order_manager.asyncio.sleep", new=AsyncMock()):
        ok = await om.cancel_order("cid-1")

    assert ok is True
    assert "cid-1" not in om.active_orders
    assert om._delete_request.call_count == 2
    om.reconcile_resting_orders.assert_not_called()


@pytest.mark.asyncio
async def test_cancel_order_fast_404_retry_falls_back_to_reconciliation_when_still_404():
    """If the fast 150ms DELETE retry also returns 404 while still resting, fall back to reconcile_resting_orders."""
    om = _make_om()
    om.active_orders["cid-2"] = {
        "ticker": "KXNBAGAME-TEST",
        "kalshi_order_id": "kord-2",
        "exchange_index": 3,
    }
    resp_404 = MagicMock(status_code=404, text="not found")
    om._delete_request = MagicMock(side_effect=[resp_404, resp_404])
    om.get_order_status = AsyncMock(return_value={"status": "resting", "remaining_count": 5})
    om.reconcile_resting_orders = AsyncMock(return_value=1)

    with patch("execution.order_manager.asyncio.sleep", new=AsyncMock()):
        ok = await om.cancel_order("cid-2")

    assert ok is True
    assert "cid-2" not in om.active_orders
    assert om._delete_request.call_count == 2
    om.reconcile_resting_orders.assert_awaited_once()
