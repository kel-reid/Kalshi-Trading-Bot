"""
Unit & invariant tests for Batch C (Adaptive Edge & Fill Quality):
1. Kalshi maker fee math (0.0175) and order-level fee rounding
2. Time-bucketed realized volatility (invariant to 80ms tick rate) & WS-fed updates
3. Real-time 5s / 15s / 30s FillMarkoutTracker, Prometheus metrics, and adaptive spread padding
4. Asymmetric queue-preserving quote replacement tolerance (retreat fast, advance conservatively)
"""

from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from strategy.dynamic_spread import (
    DEFAULT_KALSHI_FEE_RATE,
    DEFAULT_KALSHI_MAKER_FEE_RATE,
    RollingVolatilityEstimator,
    calculate_fee_cents,
    calculate_optimal_spread,
    calculate_spread_floor_cents,
)
from strategy.market_maker import AvellanedaStoikovBot
from strategy.markout_tracker import FillMarkoutTracker
from utils.metrics import (
    KALSHI_FILL_MARKOUT_CENTS,
    KALSHI_MARKOUT_SPREAD_PADDING_CENTS,
)


# ---------------------------------------------------------------------------
# 1. Maker Fee Math & Order-Level Fee Rounding
# ---------------------------------------------------------------------------


def test_maker_fee_rate_and_order_level_spread_floor():
    # At 50c, maker fee = 0.0175 * 50 * 50 / 100 = 0.4375c (4x lower than 1.75c taker fee)
    assert calculate_fee_cents(50.0, fee_rate=DEFAULT_KALSHI_MAKER_FEE_RATE) == pytest.approx(0.4375, abs=1e-4)

    # Taker (0.07) at 50c with 1.5c target edge -> ceil(4.0 + 1.5) = 6c
    taker_floor = calculate_spread_floor_cents(
        50.0, target_edge_cents=1.5, fee_rate=DEFAULT_KALSHI_FEE_RATE, min_floor_cents=2, order_size=10
    )
    assert taker_floor == 6

    # Maker (0.0175) at 50c, order_size=1 -> ceil(0.4375)=1c/leg -> round-trip 2c + 1.5c -> 4c
    maker_floor_1 = calculate_spread_floor_cents(
        50.0, target_edge_cents=1.5, fee_rate=DEFAULT_KALSHI_MAKER_FEE_RATE, min_floor_cents=2, order_size=1
    )
    assert maker_floor_1 == 4

    # Maker (0.0175) at 50c, order_size=10 -> ceil(4.375)/10 = 0.50c/leg -> round-trip 1.0c + 1.5c -> 3c
    maker_floor_10 = calculate_spread_floor_cents(
        50.0, target_edge_cents=1.5, fee_rate=DEFAULT_KALSHI_MAKER_FEE_RATE, min_floor_cents=2, order_size=10
    )
    assert maker_floor_10 == 3

    # Invalid order_size falls back safely to order_size=1
    assert calculate_spread_floor_cents(
        50.0, target_edge_cents=1.5, fee_rate=DEFAULT_KALSHI_MAKER_FEE_RATE, min_floor_cents=2, order_size=0
    ) == 4


@pytest.mark.asyncio
async def test_market_maker_defaults_to_maker_fee_rate_allowing_tighter_calm_spreads():
    """
    With Batch C maker fee default (0.0175) and order_size=10, a calm 50c market with
    min_dynamic_spread_cents=4 quotes a 4c spread instead of being hard-floored at 6c by taker math.
    """
    now = 1_700_000_000.0
    bot = AvellanedaStoikovBot(
        ticker="KXMAKER-SPREAD",
        gamma=1.5,
        dynamic_spread_enabled=True,
        target_edge_cents=1.5,
        min_dynamic_spread_cents=4,
        max_dynamic_spread_cents=15,
        order_size=10,
        polymarket_anchor_enabled=False,
        blackout_enabled=False,
    )
    assert bot.kalshi_fee_rate == pytest.approx(DEFAULT_KALSHI_MAKER_FEE_RATE, abs=1e-6)
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot._update_quotes = AsyncMock()
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 200))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 200))

    # Populate 5 calm 1-second bars so realized volatility settles to 0.10c
    for sec in range(5):
        bot.volatility_estimator.update(50.0, timestamp=now - (5 - sec))

    with patch("time.time", return_value=now):
        await bot._tick()

    bid, ask = bot._update_quotes.call_args[0]
    assert ask - bid == 4


# ---------------------------------------------------------------------------
# 2. Time-Bucketed Realized Volatility (80ms Tick-Rate Invariance)
# ---------------------------------------------------------------------------


def test_bucketed_volatility_is_invariant_to_80ms_tick_spam():
    """
    Repeating identical midpoint observations every 80ms inside each 1-second bar must NOT
    dilute realized volatility down to the 0.10c floor when the market moves across seconds.
    """
    est_bucketed = RollingVolatilityEstimator(window_seconds=30.0, min_samples=3, bucket_seconds=1.0)
    est_unbucketed = RollingVolatilityEstimator(window_seconds=30.0, min_samples=3, bucket_seconds=0.0)

    bar_prices = [50.0, 52.0, 49.0, 53.0, 48.0, 52.0]
    t0 = 1000.0
    for sec, px in enumerate(bar_prices):
        # 12 ticks per second (~80ms apart) at the bar's price
        for sub in range(12):
            ts = t0 + sec + sub * 0.08
            est_bucketed.update(px, timestamp=ts)
            est_unbucketed.update(px, timestamp=ts)

    assert est_bucketed.sample_count() == len(bar_prices)
    vol_bucketed = est_bucketed.get_realized_volatility(now=t0 + len(bar_prices))
    vol_unbucketed = est_unbucketed.get_realized_volatility(now=t0 + len(bar_prices))

    # Bucketed volatility reflects true ~3-4c/s swings; unbucketed is diluted by ~70 zeros
    assert vol_bucketed > 3.0
    assert vol_bucketed > vol_unbucketed * 2.5


@pytest.mark.asyncio
async def test_ws_orderbook_events_feed_volatility_estimator_directly():
    bot = AvellanedaStoikovBot(
        ticker="KXWS-VOL",
        dynamic_spread_enabled=True,
        volatility_bucket_seconds=1.0,
        order_size=1,
    )
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    with patch("time.time", return_value=2000.0):
        await bot._on_ws_tick_event({"type": "orderbook_delta", "msg": {"market_ticker": "KXWS-VOL"}})
    bot.ob_manager.get_best_bid = MagicMock(return_value=(51, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(53, 10))
    with patch("time.time", return_value=2001.0):
        await bot._on_ws_tick_event({"type": "orderbook_delta", "msg": {"market_ticker": "KXWS-VOL"}})

    assert bot.volatility_estimator.sample_count() == 2


# ---------------------------------------------------------------------------
# 3. Real-Time 5s / 15s / 30s Fill Markout Tracker & Adaptive Spread Padding
# ---------------------------------------------------------------------------


def test_markout_tracker_horizons_directions_volume_weighting_and_padding():
    tracker = FillMarkoutTracker(horizons=(5.0, 15.0, 30.0), min_samples=3, max_age_seconds=300.0)
    t0 = 1000.0

    # Record 3 fills (BUY YES, SELL YES, duplicate rejected, malformed rejected)
    assert tracker.record_fill("KX-M", "buy", "yes", 50.0, 10.0, timestamp=t0, fill_identity="f1") is True
    assert tracker.record_fill("KX-M", "buy", "yes", 50.0, 10.0, timestamp=t0, fill_identity="f1") is False  # dup
    assert tracker.record_fill("KX-M", "buy", "yes", 0.0, 10.0, timestamp=t0) is False  # invalid price
    assert tracker.record_fill("KX-M", "buy", "yes", 50.0, 0.0, timestamp=t0) is False  # invalid count

    assert tracker.record_fill("KX-M", "sell", "yes", 50.0, 10.0, timestamp=t0 + 1.0, fill_identity="f2") is True
    # BUY NO @ 48c == SELL YES @ 52c
    assert tracker.record_fill("KX-M", "buy", "no", 48.0, 2.0, timestamp=t0 + 2.0, fill_identity="f3") is True
    assert tracker.pending_count() == 3

    # At t0+5s: only f1 settles 5s horizon; mid dropped to 47c -> BUY @ 50c markout = -3.0c
    settled_5 = tracker.on_mid_price("KX-M", 47.0, now=t0 + 5.0)
    assert len(settled_5) == 1
    assert settled_5[0].horizon_seconds == 5.0
    assert settled_5[0].markout_cents == -3.0
    # Fewer than min_samples (3) -> rolling markout None, padding 0
    assert tracker.get_rolling_markout(5.0, now=t0 + 5.0) is None
    assert tracker.get_adaptive_spread_padding_cents(5.0, now=t0 + 5.0) == 0

    # At t0+17s: all 3 fills have settled both 5s and 15s horizons!
    # Suppose mid rose to 53c:
    # - f1 (BUY 10 @ 50c): 15s markout = +3.0c
    # - f2 (SELL 10 @ 50c): 5s & 15s markout = -3.0c
    # - f3 (SELL YES 2 @ 52c): 5s & 15s markout = 52 - 53 = -1.0c
    settled_17 = tracker.on_mid_price("KX-M", 53.0, now=t0 + 17.0)
    assert len(settled_17) == 5  # f1(15s), f2(5s,15s), f3(5s,15s)
    # 15s volume-weighted markout = (10*3 + 10*(-3) + 2*(-1)) / 22 = -2/22 = -0.0909c
    m15 = tracker.get_rolling_markout(15.0, now=t0 + 17.0)
    assert m15 == pytest.approx(-2.0 / 22.0, abs=1e-4)
    # Above -1.0c threshold -> padding 0
    assert tracker.get_adaptive_spread_padding_cents(15.0, adverse_threshold_cents=-1.0, now=t0 + 17.0) == 0

    # Now simulate 3 toxic BUY fills at 55c where mid crashes to 52c (-3.0c markout)
    t1 = t0 + 50.0
    for idx in range(3):
        tracker.record_fill("KX-M", "buy", "yes", 55.0, 20.0, timestamp=t1 + idx, fill_identity=f"tox-{idx}")
    tracker.on_mid_price("KX-M", 52.0, now=t1 + 20.0)
    # Rolling 15s markout is now strongly negative (< -2.0c) -> adaptive padding triggers!
    m15_tox = tracker.get_rolling_markout(15.0, now=t1 + 20.0)
    assert m15_tox is not None and m15_tox < -2.0
    pad = tracker.get_adaptive_spread_padding_cents(
        15.0, adverse_threshold_cents=-1.0, max_padding_cents=4, now=t1 + 20.0
    )
    assert 2 <= pad <= 4

    # After max_age_seconds (300s) elapses, stale toxic samples expire -> padding returns to 0
    assert tracker.get_adaptive_spread_padding_cents(15.0, now=t1 + 400.0) == 0


@pytest.mark.asyncio
async def test_market_maker_markout_ws_ingestion_adaptive_widening_and_rotation_reset():
    """
    End-to-end: WS fills feed markout_tracker -> 15s toxic markout widens dynamic spread &
    exports Prometheus gauges -> rotate_market() resets markout_tracker cleanly.
    """
    now = 1_700_000_000.0
    ticker = "KXMARKOUT-E2E"
    bot = AvellanedaStoikovBot(
        ticker=ticker,
        gamma=1.0,
        dynamic_spread_enabled=True,
        target_edge_cents=1.5,
        min_dynamic_spread_cents=4,
        max_dynamic_spread_cents=12,
        order_size=10,
        markout_adaptive_spread_enabled=True,
        markout_adverse_threshold_cents=-1.0,
        markout_max_padding_cents=4,
        markout_min_samples=3,
        polymarket_anchor_enabled=False,
        blackout_enabled=False,
        post_fill_pause_seconds=0.0,
    )
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot._update_quotes = AsyncMock()
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 200))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 200))

    # Populate calm volatility bars at 50c -> baseline spread = 4c
    for sec in range(5):
        bot.volatility_estimator.update(50.0, timestamp=now - (5 - sec))
    with patch("time.time", return_value=now):
        await bot._tick()
    bid_calm, ask_calm = bot._update_quotes.call_args[0]
    assert ask_calm - bid_calm == 4
    assert KALSHI_MARKOUT_SPREAD_PADDING_CENTS.labels(ticker=ticker)._value.get() == 0.0

    # Deliver 3 toxic Kalshi v2 SELL YES fills @ 48c via WS (including side='no', book_side='ask' canonicalization!)
    for idx in range(3):
        with patch("time.time", return_value=now + idx):
            await bot._on_ws_tick_event(
                {
                    "type": "fill",
                    "msg": {
                        "market_ticker": ticker,
                        "trade_id": f"ws-tox-{idx}",
                        "side": "no" if idx == 2 else "yes",
                        "action": "sell",
                        "book_side": "ask",
                        "outcome_side": "no",
                        "count_fp": "10.00",
                        "yes_price_dollars": "0.4800",
                    },
                }
            )
    assert bot.markout_tracker.pending_count() == 3

    # 20s later, market sits at 51.0c (every 48c sell has -3.0c 15s markout -> +2c adaptive padding!)
    bot._update_quotes.reset_mock()
    bot.ob_manager.get_best_bid = MagicMock(return_value=(50, 200))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(52, 200))
    for sec in range(5):
        bot.volatility_estimator.update(51.0, timestamp=now + 16 + sec)
    with patch("time.time", return_value=now + 20.0):
        await bot._tick()

    bid_tox, ask_tox = bot._update_quotes.call_args[0]
    # 4c base + ceil(abs(-3.0 - (-1.0))) = +2c padding -> 6c spread!
    assert ask_tox - bid_tox == 6
    assert KALSHI_FILL_MARKOUT_CENTS.labels(ticker=ticker, horizon="15s")._value.get() == pytest.approx(-3.0, abs=1e-4)
    assert KALSHI_MARKOUT_SPREAD_PADDING_CENTS.labels(ticker=ticker)._value.get() == 2.0

    # Rotate market -> markout_tracker clears completely
    bot._cancel_all_quotes = AsyncMock(return_value=True)
    bot.om.reconcile_resting_orders = AsyncMock(return_value={"cancelled": [], "orphans": []})
    bot.liquidate_inventory = AsyncMock(return_value=True)
    bot.ob_manager.unsubscribe = AsyncMock(return_value=True)
    bot.ob_manager.subscribe = AsyncMock(return_value=True)
    bot.om.record_pnl_snapshot_async = AsyncMock(return_value=True)
    bot.inv_manager._fetch_ticker_positions = MagicMock(return_value={})

    assert await bot.rotate_market("KXMARKOUT-NEW") is True
    assert bot.markout_tracker.pending_count() == 0
    assert bot.markout_tracker.settled_count(15.0) == 0


# ---------------------------------------------------------------------------
# 4. Asymmetric Queue-Preserving Quote Replacement Tolerance
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_asymmetric_quote_replacement_tolerance_retreats_fast_and_preserves_queue_on_advance():
    """
    With retreat tolerance = 1c and advance tolerance = 2c:
    - Retreating BID (45 -> 44) or ASK (55 -> 56) replaces immediately on 1c move.
    - Advancing BID (45 -> 46) or ASK (55 -> 54) stays resting to preserve FIFO queue priority.
    - Advancing by 2c (45 -> 47 or 55 -> 53) replaces normally.
    - Emergency reduce-only hedge (_is_reduce_only=True) bypasses advance tolerance.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXASYM-TOL",
        order_size=5,
        quote_replacement_tolerance_cents=1,
        quote_advance_tolerance_cents=2,
        blackout_enabled=False,
    )
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot.om.cancel_order = AsyncMock(return_value=True)
    bot.om.place_order = AsyncMock(return_value="ord-new")

    # 1. Advancing BID (+1c: 45 -> 46) and advancing ASK (-1c: 55 -> 54) -> BOTH skipped!
    bot.current_bid_id, bot.current_bid_price, bot.current_bid_size = "bid-1", 45, 5
    bot.current_ask_id, bot.current_ask_price, bot.current_ask_size = "ask-1", 55, 5
    await bot._update_quotes(46, 54)
    bot.om.cancel_order.assert_not_awaited()
    bot.om.place_order.assert_not_awaited()
    assert (bot.current_bid_price, bot.current_ask_price) == (45, 55)

    # 2. Retreating BID (-1c: 45 -> 44) and retreating ASK (+1c: 55 -> 56) -> BOTH replaced immediately!
    await bot._update_quotes(44, 56)
    assert bot.om.cancel_order.await_count == 2
    assert (bot.current_bid_price, bot.current_ask_price) == (44, 56)

    # 3. Advancing BID by 2c (44 -> 46) and ASK by 2c (56 -> 54) -> BOTH replaced!
    bot.om.cancel_order.reset_mock()
    bot.om.place_order.reset_mock()
    await bot._update_quotes(46, 54)
    assert bot.om.cancel_order.await_count == 2
    assert (bot.current_bid_price, bot.current_ask_price) == (46, 54)

    # 4. Passive inventory-reducing exit (long +3, _is_reduce_only=False) advancing ASK by 1c (54 -> 53)
    # MUST step tighter immediately without waiting for advance_tol!
    bot.om.cancel_order.reset_mock()
    bot.om.place_order.reset_mock()
    bot.inv_manager.get_position = MagicMock(return_value=3)
    bot._is_reduce_only = False
    bot.current_bid_id, bot.current_bid_price, bot.current_bid_size = None, None, None
    await bot._update_quotes(None, 53)
    bot.om.cancel_order.assert_awaited_once_with("ord-new")
    bot.om.place_order.assert_awaited_once()
    assert bot.current_ask_price == 53

    # 5. Emergency reduce-only exit (_is_reduce_only=True) advancing ASK by 1c (53 -> 52) -> replaced immediately!
    bot.om.cancel_order.reset_mock()
    bot.om.place_order.reset_mock()
    bot.inv_manager.get_position = MagicMock(return_value=10)
    bot._is_reduce_only = True
    await bot._update_quotes(None, 52)
    bot.om.cancel_order.assert_awaited_once_with("ord-new")
    bot.om.place_order.assert_awaited_once()


# ---------------------------------------------------------------------------
# 5. PR #100 CodeRabbit Review Regression Tests
# ---------------------------------------------------------------------------


def test_docker_compose_forwards_all_batch_b_and_c_env_vars():
    """All Batch B & Batch C config variables must be forwarded by docker-compose.yml."""
    from pathlib import Path

    compose_text = (Path(__file__).resolve().parents[2] / "docker-compose.yml").read_text()
    required_vars = [
        "VOLATILITY_BUCKET_SECONDS",
        "KALSHI_MAKER_FEE_RATE",
        "QUOTE_ADVANCE_TOLERANCE_CENTS",
        "MARKOUT_ADAPTIVE_SPREAD_ENABLED",
        "MARKOUT_ADVERSE_THRESHOLD_CENTS",
        "MARKOUT_MAX_PADDING_CENTS",
        "MARKOUT_MIN_SAMPLES",
        "KALSHI_MICROPRICE_ENABLED",
        "KALSHI_MICROPRICE_MAX_SHIFT_CENTS",
        "POLYMARKET_SHIELD_ENABLED",
        "POLYMARKET_SHIELD_WIDEN_CENTS",
        "POLYMARKET_SHIELD_PULL_CENTS",
        "POLYMARKET_SHIELD_BUFFER_CENTS",
    ]
    for var in required_vars:
        assert f"- {var}" in compose_text, f"{var} missing from docker-compose.yml"


def test_bucketed_volatility_rejects_out_of_order_stale_buckets():
    """Stale pre-await timestamps must not append behind newer WS buckets or distort volatility."""
    est = RollingVolatilityEstimator(window_seconds=30.0, min_samples=3, bucket_seconds=1.0)
    est.update(50.0, timestamp=1000.2)
    est.update(51.0, timestamp=1001.5)
    est.update(52.0, timestamp=1002.8)
    assert est.sample_count() == 3

    # Out-of-order stale bucket (1001.1 < 1002) must be ignored
    est.update(99.0, timestamp=1001.1)
    assert est.sample_count() == 3
    assert [p for _, p in est._history] == [50.0, 51.0, 52.0]

    # Older timestamp within current bucket (1002.2 < 1002.8) must not overwrite newer close
    est.update(99.0, timestamp=1002.2)
    assert est._history[-1] == (1002.8, 52.0)

    # Newer timestamp within current bucket (1002.9 >= 1002.8) updates close in-place
    est.update(52.5, timestamp=1002.9)
    assert est._history[-1] == (1002.9, 52.5)


@pytest.mark.asyncio
async def test_markout_gauge_clears_to_nan_after_samples_expire():
    """When settled markout samples expire without new fills, the Prometheus gauge clears to NaN."""
    import math

    now = 1_700_000_000.0
    ticker = "KXMARKOUT-EXPIRE-GAUGE"
    bot = AvellanedaStoikovBot(
        ticker=ticker,
        gamma=1.0,
        min_spread=4,
        order_size=1,
        markout_min_samples=3,
        polymarket_anchor_enabled=False,
        blackout_enabled=False,
        post_fill_pause_seconds=0.0,
    )
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot._update_quotes = AsyncMock()
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    for idx in range(3):
        bot.markout_tracker.record_fill(ticker, "sell", "yes", 48.0, 10.0, timestamp=now + idx, fill_identity=f"e-{idx}")

    # Settle at t+20s -> 15s gauge publishes -2.0c (48 - 50)
    with patch("time.time", return_value=now + 20.0):
        await bot._tick()
    assert KALSHI_FILL_MARKOUT_CENTS.labels(ticker=ticker, horizon="15s")._value.get() == pytest.approx(-2.0, abs=1e-4)

    # Advance past max_age_seconds (1800s) with NO new fills -> gauge clears to NaN
    with patch("time.time", return_value=now + 2000.0):
        await bot._tick()
    assert math.isnan(KALSHI_FILL_MARKOUT_CENTS.labels(ticker=ticker, horizon="15s")._value.get())


@pytest.mark.asyncio
async def test_dynamic_spread_fee_floor_uses_post_cap_submitted_quantity():
    """
    With order_size=10 and max_position_contracts=1 (so both submitted legs are capped to 1 contract),
    the fee floor MUST use 1-contract rounding (4c at 50.5c with 1.5c target edge), not 10-contract (3c).
    """
    now = 1_700_000_000.0
    bot = AvellanedaStoikovBot(
        ticker="KXFEE-POST-CAP",
        gamma=1.0,
        dynamic_spread_enabled=True,
        target_edge_cents=1.5,
        min_dynamic_spread_cents=2,
        max_dynamic_spread_cents=15,
        order_size=10,
        max_position_contracts=1,
        polymarket_anchor_enabled=False,
        blackout_enabled=False,
    )
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot._update_quotes = AsyncMock()
    bot.ob_manager.get_best_bid = MagicMock(return_value=(50, 200))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 200))
    for sec in range(5):
        bot.volatility_estimator.update(50.5, timestamp=now - (5 - sec))

    with patch("time.time", return_value=now):
        await bot._tick()

    bid, ask = bot._update_quotes.call_args[0]
    assert (ask - bid) >= 4


def test_spread_floor_per_leg_rounding_handles_unequal_sawtooth_quantities():
    """
    At 50.5c (0.4375c maker fee) with 1.9c target edge:
    - q=2 rounds to 0.50c/contract (symmetric 2 vs 2 -> ceil(1.0 + 1.9) = 3c)
    - q=3 rounds to 0.6667c/contract (unequal 2 vs 3 -> ceil(0.5 + 0.6667 + 1.9) = 4c)
    Per-leg rounding must produce 4c regardless of argument order and forward via calculate_optimal_spread.
    """
    floor_2_2 = calculate_spread_floor_cents(
        50.5,
        target_edge_cents=1.9,
        fee_rate=DEFAULT_KALSHI_MAKER_FEE_RATE,
        min_floor_cents=2,
        order_size=2,
        opposing_order_size=2,
    )
    assert floor_2_2 == 3

    floor_2_3 = calculate_spread_floor_cents(
        50.5,
        target_edge_cents=1.9,
        fee_rate=DEFAULT_KALSHI_MAKER_FEE_RATE,
        min_floor_cents=2,
        order_size=2,
        opposing_order_size=3,
    )
    floor_3_2 = calculate_spread_floor_cents(
        50.5,
        target_edge_cents=1.9,
        fee_rate=DEFAULT_KALSHI_MAKER_FEE_RATE,
        min_floor_cents=2,
        order_size=3,
        opposing_order_size=2,
    )
    assert floor_2_3 == 4
    assert floor_3_2 == 4

    # Invalid opposing_order_size falls back to conservative 1-contract rounding (1.0c + 0.5c + 1.9c -> 4c)
    assert (
        calculate_spread_floor_cents(
            50.5,
            target_edge_cents=1.9,
            fee_rate=DEFAULT_KALSHI_MAKER_FEE_RATE,
            min_floor_cents=2,
            order_size=2,
            opposing_order_size=0,
        )
        == 4
    )

    # calculate_optimal_spread forwards opposing_order_size to the fee floor
    spread_2_3 = calculate_optimal_spread(
        mid_price_cents=50.5,
        realized_volatility_cents=0.1,
        gamma=1.0,
        book_depth=500,
        target_edge_cents=1.9,
        fee_rate=DEFAULT_KALSHI_MAKER_FEE_RATE,
        min_spread_cents=2,
        max_spread_cents=15,
        order_size=2,
        opposing_order_size=3,
    )
    assert spread_2_3 == 4


@pytest.mark.asyncio
async def test_dynamic_spread_guards_unequal_headroom_and_post_cancel_shrink_while_preserving_uncapped_amortization():
    """
    1. With position caps active (e.g. max_position_contracts=5, inv=3 -> unequal headroom 2 vs 3,
       or inv=0 where an in-flight fill during cancel can shrink headroom down to 1), _tick() uses
       the strict single-contract upper bound (4c at 50.5c with 1.9c edge).
    2. Without caps or exit-sizing active (max_position_contracts=0, inv=0, order_size=10),
       post-cancel sizing cannot shrink, so _tick() preserves exact 10-contract amortization (3c).
    """
    now = 1_700_000_000.0

    # Case A: Position-capped with unequal headroom (inv=3, max_pos=5, order_size=3 -> bid=2, ask=3)
    bot_capped = AvellanedaStoikovBot(
        ticker="KXFEE-UNEQUAL-CAP",
        gamma=0.1,
        dynamic_spread_enabled=True,
        target_edge_cents=1.9,
        min_dynamic_spread_cents=2,
        max_dynamic_spread_cents=15,
        order_size=3,
        max_position_contracts=5,
        polymarket_anchor_enabled=False,
        blackout_enabled=False,
    )
    bot_capped.inv_manager.get_balance = MagicMock(return_value=10000)
    bot_capped.inv_manager.get_position = MagicMock(return_value=3)
    bot_capped._update_quotes = AsyncMock()
    bot_capped.ob_manager.get_best_bid = MagicMock(return_value=(50, 500))
    bot_capped.ob_manager.get_best_ask = MagicMock(return_value=(51, 500))
    for sec in range(5):
        bot_capped.volatility_estimator.update(50.5, timestamp=now - (5 - sec))

    with patch("time.time", return_value=now):
        await bot_capped._tick()

    bid_cap, ask_cap = bot_capped._update_quotes.call_args[0]
    assert (ask_cap - bid_cap) >= 4

    # Case B: Uncapped flat quoting (order_size=10, target_edge=1.5c -> exact 10-contract floor = 3c)
    bot_uncapped = AvellanedaStoikovBot(
        ticker="KXFEE-UNCAPPED",
        gamma=0.1,
        dynamic_spread_enabled=True,
        target_edge_cents=1.5,
        min_dynamic_spread_cents=2,
        max_dynamic_spread_cents=15,
        order_size=10,
        max_position_contracts=0,
        polymarket_anchor_enabled=False,
        blackout_enabled=False,
    )
    bot_uncapped.inv_manager.get_balance = MagicMock(return_value=10000)
    bot_uncapped.inv_manager.get_position = MagicMock(return_value=0)
    bot_uncapped._update_quotes = AsyncMock()
    bot_uncapped.ob_manager.get_best_bid = MagicMock(return_value=(50, 500))
    bot_uncapped.ob_manager.get_best_ask = MagicMock(return_value=(51, 500))
    for sec in range(5):
        bot_uncapped.volatility_estimator.update(50.5, timestamp=now - (5 - sec))

    with patch("time.time", return_value=now):
        await bot_uncapped._tick()

    bid_uncap, ask_uncap = bot_uncapped._update_quotes.call_args[0]
    assert (ask_uncap - bid_uncap) == 3

    # Case C: Uncapped but in post-fill pause exit mode (inv=2 can shrink to 1 during cancel -> 4c floor)
    bot_pause_exit = AvellanedaStoikovBot(
        ticker="KXFEE-PAUSE-EXIT",
        gamma=0.1,
        dynamic_spread_enabled=True,
        target_edge_cents=1.9,
        min_dynamic_spread_cents=2,
        max_dynamic_spread_cents=15,
        order_size=10,
        max_position_contracts=0,
        post_fill_pause_seconds=10.0,
        polymarket_anchor_enabled=False,
        blackout_enabled=False,
    )
    bot_pause_exit.inv_manager.get_balance = MagicMock(return_value=10000)
    bot_pause_exit.inv_manager.get_position = MagicMock(return_value=2)
    bot_pause_exit.inv_manager.get_last_fill_time = MagicMock(return_value=now - 1.0)
    bot_pause_exit._update_quotes = AsyncMock()
    bot_pause_exit.ob_manager.get_best_bid = MagicMock(return_value=(50, 500))
    bot_pause_exit.ob_manager.get_best_ask = MagicMock(return_value=(51, 500))
    for sec in range(5):
        bot_pause_exit.volatility_estimator.update(50.5, timestamp=now - (5 - sec))

    with patch("time.time", return_value=now):
        await bot_pause_exit._tick()

    bid_pe, ask_pe = bot_pause_exit._update_quotes.call_args[0]
    assert bid_pe is None
    # Reservation price ~ 50.5 - 2*0.1 = 50.3c; with 4c floor -> ask = ceil(50.3 + 2.0) = 53c (vs 52c at 3c floor)
    assert ask_pe >= 53


def test_markout_tracker_rolling_capacity_accommodates_large_min_samples():
    """Setting min_samples > default 20 expands deque capacity so get_rolling_markout() can activate."""
    tracker = FillMarkoutTracker(min_samples=21, rolling_window_size=20)
    assert tracker.rolling_window_size == 21

    t0 = 1000.0
    for idx in range(21):
        tracker.record_fill("KX-LARGE", "buy", "yes", 50.0, 1.0, timestamp=t0 + idx, fill_identity=f"l-{idx}")
    tracker.on_mid_price("KX-LARGE", 47.0, now=t0 + 60.0)

    assert tracker.settled_count(15.0) == 21
    assert tracker.get_rolling_markout(15.0, now=t0 + 60.0) == pytest.approx(-3.0, abs=1e-4)
    assert tracker.get_adaptive_spread_padding_cents(15.0, adverse_threshold_cents=-1.0, now=t0 + 60.0) == 2

