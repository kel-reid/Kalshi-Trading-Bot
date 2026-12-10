"""
Unit tests for Stage 2 Hybrid Fair-Value Blending & MarketMaker Anchor Integration.
"""

import asyncio
import math
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from data.polymarket_feed import PolymarketFeed, PolymarketTopOfBook
from strategy.fair_value import compute_blended_fair_value
from strategy.market_maker import AvellanedaStoikovBot
from utils.metrics import (
    HYBRID_ANCHOR_CANDIDATE_WEIGHT,
    HYBRID_ANCHOR_STATES_TOTAL,
    HYBRID_ANCHOR_WEIGHT,
    HYBRID_FAIR_VALUE_CENTS,
    KALSHI_MID_PRICE_CENTS,
    POLYMARKET_ANCHOR_DIVERGENCE_CENTS,
    POLYMARKET_ANCHOR_PRICE_CENTS,
)
from utils.polymarket_discovery import PolymarketMatch


def test_fair_value_fallbacks_when_disabled_missing_stale_or_wide():
    # Disabled
    res = compute_blended_fair_value(50.0, None, base_weight=0.0)
    assert res.fair_value_cents == 50.0
    assert res.effective_weight == 0.0
    assert res.reason == "disabled"

    # Missing book
    res = compute_blended_fair_value(50.0, None, base_weight=0.4)
    assert res.fair_value_cents == 50.0
    assert res.effective_weight == 0.0
    assert res.reason == "no_anchor"

    # Invalid / empty book
    empty_book = PolymarketTopOfBook(token_id="tok-1")
    res = compute_blended_fair_value(50.0, empty_book, base_weight=0.4)
    assert res.fair_value_cents == 50.0
    assert res.reason == "invalid_anchor"

    # Stale book (> max_age_seconds)
    stale_book = PolymarketTopOfBook(
        token_id="tok-1",
        best_bid_cents=58.0,
        best_bid_size=10.0,
        best_ask_cents=60.0,
        best_ask_size=10.0,
        updated_at=100.0,
    )
    res = compute_blended_fair_value(50.0, stale_book, base_weight=0.4, max_age_seconds=3.0, now=105.0)
    assert res.fair_value_cents == 50.0
    assert res.effective_weight == 0.0
    assert res.reason == "stale"

    # Wide spread (> max_spread_cents)
    wide_book = PolymarketTopOfBook(
        token_id="tok-1",
        best_bid_cents=40.0,
        best_bid_size=10.0,
        best_ask_cents=50.0,
        best_ask_size=10.0,
        updated_at=100.0,
    )
    res = compute_blended_fair_value(50.0, wide_book, base_weight=0.4, max_age_seconds=3.0, max_spread_cents=6.0, now=100.5)
    assert res.fair_value_cents == 50.0
    assert res.effective_weight == 0.0
    assert res.reason == "wide_spread"


def test_fair_value_blending_decay_and_divergence_clamp():
    # Fresh (age=0.0) with 2c spread out of 6c max -> spread_factor = 4/6 = 2/3
    # base_weight = 0.6 -> effective_weight = 0.4
    book = PolymarketTopOfBook(
        token_id="tok-1",
        best_bid_cents=59.0,
        best_bid_size=10.0,
        best_ask_cents=61.0,
        best_ask_size=10.0,
        updated_at=100.0,
    )
    res = compute_blended_fair_value(
        kalshi_mid_cents=50.0,
        polymarket_book=book,
        base_weight=0.6,
        max_age_seconds=3.0,
        max_spread_cents=6.0,
        max_divergence_cents=20.0,
        now=100.0,
    )
    assert res.reason == "blended"
    assert res.anchor_price_cents == 60.0
    assert res.effective_weight == pytest.approx(0.4, abs=1e-6)
    # 50 + 0.4 * (60 - 50) = 54.0
    assert res.fair_value_cents == pytest.approx(54.0, abs=1e-4)

    # Divergence clamp caps delta at 5.0c -> 50 + 0.4 * 5.0 = 52.0
    clamped = compute_blended_fair_value(
        kalshi_mid_cents=50.0,
        polymarket_book=book,
        base_weight=0.6,
        max_age_seconds=3.0,
        max_spread_cents=6.0,
        max_divergence_cents=5.0,
        now=100.0,
    )
    assert clamped.fair_value_cents == pytest.approx(52.0, abs=1e-4)


def test_market_maker_shadow_vs_active_anchor():
    bot_shadow = AvellanedaStoikovBot(
        ticker="KXNBAGAME-26NOV29PHXUTA-PHX",
        gamma=1.0,
        min_spread=6,
        order_size=1,
        polymarket_anchor_enabled=True,
        polymarket_anchor_shadow_mode=True,
        polymarket_anchor_weight=0.6,
        polymarket_max_age_seconds=5.0,
        polymarket_max_spread_cents=6.0,
    )
    feed = PolymarketFeed()
    feed.subscribe_token("tok-phx")
    feed.process_message(
        {
            "event_type": "book",
            "asset_id": "tok-phx",
            "bids": [{"price": "0.59", "size": "10"}],
            "asks": [{"price": "0.61", "size": "10"}],
        }
    )
    bot_shadow.polymarket_feed = feed
    bot_shadow.polymarket_match = PolymarketMatch(
        kalshi_ticker="KXNBAGAME-26NOV29PHXUTA-PHX",
        condition_id="0x1",
        question="Suns vs Jazz",
        slug="nba-phx-uta",
        target_outcome="Phoenix Suns",
        opposing_outcome="Utah Jazz",
        target_token_id="tok-phx",
        opposing_token_id="tok-uta",
        game_start_time=None,
        end_date=None,
        sports_market_type="moneyline",
    )

    # Shadow mode keeps pure Kalshi mid and exports applied weight = 0.0
    ticker = bot_shadow.ticker
    eff_mid, fv = bot_shadow._compute_effective_mid(50.0)
    assert eff_mid == 50.0
    assert fv is not None
    assert fv.fair_value_cents > 50.0
    assert HYBRID_ANCHOR_WEIGHT.labels(ticker=ticker)._value.get() == 0.0
    assert HYBRID_ANCHOR_CANDIDATE_WEIGHT.labels(ticker=ticker)._value.get() == fv.effective_weight

    # Active mode uses blended fair value and exports applied weight
    bot_shadow.polymarket_anchor_shadow_mode = False
    eff_mid_active, fv_active = bot_shadow._compute_effective_mid(50.0)
    assert eff_mid_active == fv_active.fair_value_cents
    assert eff_mid_active > 50.0

    # Prometheus metrics reflect latest anchor telemetry
    assert KALSHI_MID_PRICE_CENTS.labels(ticker=ticker)._value.get() == 50.0
    assert POLYMARKET_ANCHOR_PRICE_CENTS.labels(ticker=ticker)._value.get() == 60.0
    assert HYBRID_FAIR_VALUE_CENTS.labels(ticker=ticker)._value.get() == fv_active.fair_value_cents
    assert HYBRID_ANCHOR_WEIGHT.labels(ticker=ticker)._value.get() == fv_active.effective_weight
    assert HYBRID_ANCHOR_CANDIDATE_WEIGHT.labels(ticker=ticker)._value.get() == fv_active.effective_weight
    assert POLYMARKET_ANCHOR_DIVERGENCE_CENTS.labels(ticker=ticker)._value.get() == 10.0
    assert HYBRID_ANCHOR_STATES_TOTAL.labels(ticker=ticker, reason="blended")._value.get() >= 2.0

    # Empty book invalidates anchor gauges instead of retaining stale values
    feed.process_message({"event_type": "book", "asset_id": "tok-phx", "bids": [], "asks": []})
    bot_shadow._compute_effective_mid(51.0)
    assert math.isnan(POLYMARKET_ANCHOR_PRICE_CENTS.labels(ticker=ticker)._value.get())
    assert math.isnan(POLYMARKET_ANCHOR_DIVERGENCE_CENTS.labels(ticker=ticker)._value.get())

    # Early return (disabled / no_match) still records Kalshi midpoint and fallback state
    bot_shadow.polymarket_match = None
    bot_shadow._compute_effective_mid(52.0)
    assert KALSHI_MID_PRICE_CENTS.labels(ticker=ticker)._value.get() == 52.0
    assert HYBRID_FAIR_VALUE_CENTS.labels(ticker=ticker)._value.get() == 52.0
    assert HYBRID_ANCHOR_WEIGHT.labels(ticker=ticker)._value.get() == 0.0
    assert HYBRID_ANCHOR_STATES_TOTAL.labels(ticker=ticker, reason="no_match")._value.get() >= 1.0


def test_market_maker_polymarket_init_error_isolated_and_stop_clean():
    async def _run():
        bot = AvellanedaStoikovBot(
            ticker="KXNBAGAME-26NOV29PHXUTA-PHX",
            gamma=1.0,
            min_spread=6,
            order_size=1,
            polymarket_anchor_enabled=True,
        )
        # Failure during discovery must not raise
        with patch("strategy.market_maker.discover_polymarket_match", side_effect=RuntimeError("gamma down")):
            await bot._init_polymarket_anchor()
        assert bot.polymarket_feed is None

        # Successful init + clean stop
        mock_match = PolymarketMatch(
            kalshi_ticker="KXNBAGAME-26NOV29PHXUTA-PHX",
            condition_id="0x1",
            question="Suns vs Jazz",
            slug="nba-phx-uta",
            target_outcome="Phoenix Suns",
            opposing_outcome="Utah Jazz",
            target_token_id="tok-phx",
            opposing_token_id="tok-uta",
            game_start_time=None,
            end_date=None,
            sports_market_type="moneyline",
        )
        mock_feed = MagicMock(spec=PolymarketFeed)
        mock_feed.fetch_rest_book_async = AsyncMock(return_value=None)

        async def _idle_connect():
            await asyncio.sleep(10)

        mock_feed.connect = _idle_connect
        with (
            patch("strategy.market_maker.discover_polymarket_match", return_value=mock_match),
            patch("strategy.market_maker.PolymarketFeed", return_value=mock_feed),
        ):
            await bot._init_polymarket_anchor()
            assert bot.polymarket_feed is mock_feed
            assert bot._polymarket_task is not None
            await bot._stop_polymarket_anchor()
            assert bot.polymarket_feed is None
            assert bot._polymarket_task is None
            mock_feed.stop.assert_called_once()

    asyncio.run(_run())


def test_rotate_market_aborts_and_restores_anchor_if_fill_during_teardown():
    async def _run():
        bot = AvellanedaStoikovBot(
            ticker="KXNBAGAME-26NOV29PHXUTA-PHX",
            gamma=1.0,
            min_spread=6,
            order_size=1,
            polymarket_anchor_enabled=True,
            auto_sweep_reverse_enabled=False,
        )
        bot._cancel_all_quotes = AsyncMock(return_value=True)
        bot.om.reconcile_resting_orders = AsyncMock(return_value=[])
        bot.om.record_pnl_snapshot_async = AsyncMock()
        bot._verified_ticker_positions = AsyncMock(return_value={0: 0})
        bot.ensure_shard_collateral = AsyncMock(return_value=True)
        bot._refresh_market_metadata = AsyncMock()
        bot.ob_manager.subscribe = AsyncMock()
        bot.ob_manager.unsubscribe = AsyncMock()
        bot.inv_manager.get_position = MagicMock(return_value=0)
        bot.inv_manager._fill_count = 10

        async def _stop_and_inject_fill():
            # Simulate a delayed fill arriving while anchor teardown yields
            bot.inv_manager._fill_count = 11

        bot._stop_polymarket_anchor = AsyncMock(side_effect=_stop_and_inject_fill)
        bot._init_polymarket_anchor = AsyncMock()

        with patch("strategy.market_maker.get_market_exchange_index", return_value=0):
            rotated = await bot.rotate_market("KXNBAGAME-26NOV29LALBOS-LAL")

        assert rotated is False
        assert bot.ticker == "KXNBAGAME-26NOV29PHXUTA-PHX"
        bot.ob_manager.unsubscribe.assert_any_await(["KXNBAGAME-26NOV29LALBOS-LAL"])
        bot.ob_manager.subscribe.assert_any_await(["KXNBAGAME-26NOV29PHXUTA-PHX"])
        bot._init_polymarket_anchor.assert_awaited_once()

    asyncio.run(_run())
