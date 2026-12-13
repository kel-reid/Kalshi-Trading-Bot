"""
Unit & invariant tests for Batch B (Adverse-Selection Shield):
1. Kalshi L1 volume-imbalance microprice (pure helper, OrderbookManager, MarketMaker integration)
2. Polymarket asymmetric stale-side shield (widen/pull/ratchet + shadow/stale/hedge invariants)
3. Drift-history preservation across Fast-Market triggers and market rotation
4. Tick-loop INFO log throttling on 80ms event-driven ticks
"""

import logging
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from data.orderbook_manager import OrderbookManager
from data.polymarket_feed import PolymarketFeed, PolymarketTopOfBook
from strategy.fair_value import (
    FairValueEstimate,
    apply_polymarket_stale_side_shield,
    compute_orderbook_microprice,
)
from strategy.market_maker import AvellanedaStoikovBot
from utils.metrics import KALSHI_MID_PRICE_CENTS
from utils.polymarket_discovery import PolymarketMatch


# ---------------------------------------------------------------------------
# 1. Kalshi L1 Microprice
# ---------------------------------------------------------------------------


def test_compute_orderbook_microprice_imbalance_and_shift_cap():
    # Equal sizes -> exact arithmetic midpoint
    assert compute_orderbook_microprice((49.0, 10.0), (51.0, 10.0)) == 50.0

    # Heavy ask pressure -> microprice shifts down toward bid
    micro_sell = compute_orderbook_microprice((49.0, 5.0), (51.0, 500.0), max_shift_cents=1.5)
    assert micro_sell is not None
    assert micro_sell == pytest.approx((49.0 * 500.0 + 51.0 * 5.0) / 505.0, abs=1e-4)
    assert micro_sell < 49.05

    # Heavy bid pressure -> microprice shifts up toward ask
    micro_buy = compute_orderbook_microprice((49.0, 500.0), (51.0, 5.0), max_shift_cents=1.5)
    assert micro_buy is not None
    assert micro_buy == pytest.approx((49.0 * 5.0 + 51.0 * 500.0) / 505.0, abs=1e-4)
    assert micro_buy > 50.95

    # Wide illiquid spread: raw microprice would jump -9.98c, but shift is capped at 1.5c
    capped = compute_orderbook_microprice((40.0, 1.0), (60.0, 1000.0), max_shift_cents=1.5)
    assert capped == 48.5

    # Uncapped when max_shift_cents=None
    uncapped = compute_orderbook_microprice((40.0, 1.0), (60.0, 1000.0), max_shift_cents=None)
    assert uncapped is not None and uncapped < 40.1


def test_compute_orderbook_microprice_boundary_and_malformed_inputs():
    assert compute_orderbook_microprice(None, (51.0, 10.0)) is None
    assert compute_orderbook_microprice((49.0, 10.0), None) is None
    assert compute_orderbook_microprice((), (51.0, 10.0)) is None
    assert compute_orderbook_microprice((float("nan"), 10.0), (51.0, 10.0)) is None

    # Non-positive / bool / missing sizes fall back cleanly to raw mid
    assert compute_orderbook_microprice((48.0, 0.0), (52.0, 10.0)) == 50.0
    assert compute_orderbook_microprice((48.0, -5.0), (52.0, 10.0)) == 50.0
    assert compute_orderbook_microprice((48.0, True), (52.0, 10.0)) == 50.0
    assert compute_orderbook_microprice((48.0,), (52.0,)) == 50.0

    # Crossed book falls back cleanly to raw mid
    assert compute_orderbook_microprice((52.0, 100.0), (48.0, 1.0)) == 50.0


def test_orderbook_manager_get_microprice_from_live_snapshot_and_delta():
    ws = MagicMock()
    ob = OrderbookManager(ws)
    ticker = "KXNFLGAME-TEST-MICRO"
    ob._handle_snapshot(
        {
            "market_ticker": ticker,
            "yes_dollars_fp": [["0.4900", "5.00"]],
            "no_dollars_fp": [["0.4900", "500.00"]],  # Implied YES ask = 51c, qty = 500
        }
    )
    micro = ob.get_microprice(ticker)
    assert micro is not None
    assert micro < 49.1

    # Add bid depth so sizes balance -> microprice returns to 50.0c
    ob._handle_delta(
        {
            "market_ticker": ticker,
            "side": "yes",
            "price_dollars": "0.4900",
            "delta_fp": "495.00",
        }
    )
    assert ob.get_microprice(ticker) == 50.0


@pytest.mark.asyncio
async def test_market_maker_microprice_shifts_quotes_while_preserving_mtm_mid_invariant():
    """
    Quoting fair value uses Kalshi L1 microprice when sizes are skewed,
    while inv_manager.update_orderbook_mid() remains anchored to arithmetic mid_price.
    """
    bot_micro = AvellanedaStoikovBot(
        ticker="KXTEST-MICRO",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        kalshi_microprice_enabled=True,
        kalshi_microprice_max_shift_cents=1.5,
        passive_maker_clamp_enabled=False,
        polymarket_anchor_enabled=False,
        blackout_enabled=False,
    )
    bot_raw = AvellanedaStoikovBot(
        ticker="KXTEST-RAW",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        kalshi_microprice_enabled=False,
        passive_maker_clamp_enabled=False,
        polymarket_anchor_enabled=False,
        blackout_enabled=False,
    )

    for bot in (bot_micro, bot_raw):
        bot.inv_manager.get_balance = MagicMock(return_value=10000)
        bot.inv_manager.get_position = MagicMock(return_value=0)
        bot.inv_manager.update_orderbook_mid = MagicMock()
        bot._update_quotes = AsyncMock()
        # Bid=48 (qty 2), Ask=52 (qty 500) -> raw mid = 50.0c, capped micro = 48.5c
        bot.ob_manager.get_best_bid = MagicMock(return_value=(48, 2))
        bot.ob_manager.get_best_ask = MagicMock(return_value=(52, 500))
        await bot._tick()

    # Accounting invariant: BOTH mark-to-market against arithmetic mid 50.0c
    bot_micro.inv_manager.update_orderbook_mid.assert_called_with("KXTEST-MICRO", 50.0)
    bot_raw.inv_manager.update_orderbook_mid.assert_called_with("KXTEST-RAW", 50.0)

    # Raw bot quotes symmetrically around 50.0c -> (48, 52)
    assert bot_raw._update_quotes.call_args[0] == (48, 52)
    # Microprice bot shifts down to 48.5c -> floor(46.5)=46, ceil(50.5)=51
    assert bot_micro._update_quotes.call_args[0] == (46, 51)


# ---------------------------------------------------------------------------
# 2. Polymarket Asymmetric Stale-Side Shield
# ---------------------------------------------------------------------------


def _blended_fv(kalshi_mid: float, poly_anchor: float, weight: float = 0.2) -> FairValueEstimate:
    return FairValueEstimate(
        kalshi_mid_cents=kalshi_mid,
        fair_value_cents=round(kalshi_mid + weight * (poly_anchor - kalshi_mid), 4),
        anchor_price_cents=poly_anchor,
        effective_weight=weight,
        reason="blended",
    )


def test_polymarket_shield_widen_and_pull_asymmetry():
    # Positive moderate divergence (+2.0c): widens ASK above anchor+1.5c (=54c), keeps BID untouched
    res = apply_polymarket_stale_side_shield(
        optimal_bid=48,
        optimal_ask=52,
        kalshi_ref_cents=50.0,
        fair_value_estimate=_blended_fv(50.0, 52.0),
        inventory=0,
        widen_threshold_cents=1.5,
        pull_threshold_cents=3.0,
        buffer_cents=1.5,
    )
    assert res.action == "widen_ask"
    assert res.bid == 48
    assert res.ask == 54

    # Negative moderate divergence (-2.0c): widens BID below anchor-1.5c (=46c), keeps ASK untouched
    res_neg = apply_polymarket_stale_side_shield(
        optimal_bid=48,
        optimal_ask=52,
        kalshi_ref_cents=50.0,
        fair_value_estimate=_blended_fv(50.0, 48.0),
        inventory=0,
        widen_threshold_cents=1.5,
        pull_threshold_cents=3.0,
        buffer_cents=1.5,
    )
    assert res_neg.action == "widen_bid"
    assert res_neg.bid == 46
    assert res_neg.ask == 52

    # Large positive divergence (+3.5c) while flat or short -> pulls ASK completely, keeps BID
    for inv in (0, -5):
        res_pull = apply_polymarket_stale_side_shield(
            optimal_bid=48,
            optimal_ask=53,
            kalshi_ref_cents=50.0,
            fair_value_estimate=_blended_fv(50.0, 53.5),
            inventory=inv,
            widen_threshold_cents=1.5,
            pull_threshold_cents=3.0,
            buffer_cents=1.5,
        )
        assert res_pull.action == "pull_ask"
        assert res_pull.bid == 48
        assert res_pull.ask is None

    # Large positive divergence (+3.5c) while LONG (+5) -> keeps exit ASK, ratchets above 53.5+1.5=55c
    res_ratchet_ask = apply_polymarket_stale_side_shield(
        optimal_bid=48,
        optimal_ask=53,
        kalshi_ref_cents=50.0,
        fair_value_estimate=_blended_fv(50.0, 53.5),
        inventory=5,
        widen_threshold_cents=1.5,
        pull_threshold_cents=3.0,
        buffer_cents=1.5,
    )
    assert res_ratchet_ask.action == "ratchet_exit_ask"
    assert res_ratchet_ask.bid == 48
    assert res_ratchet_ask.ask == 55

    # Large negative divergence (-3.5c) while flat or long -> pulls BID completely, keeps ASK
    for inv in (0, 5):
        res_pull_bid = apply_polymarket_stale_side_shield(
            optimal_bid=47,
            optimal_ask=53,
            kalshi_ref_cents=50.0,
            fair_value_estimate=_blended_fv(50.0, 46.5),
            inventory=inv,
            widen_threshold_cents=1.5,
            pull_threshold_cents=3.0,
            buffer_cents=1.5,
        )
        assert res_pull_bid.action == "pull_bid"
        assert res_pull_bid.bid is None
        assert res_pull_bid.ask == 53

    # Large negative divergence (-3.5c) while SHORT (-5) -> keeps covering BID, ratchets below 46.5-1.5=45c
    res_ratchet_bid = apply_polymarket_stale_side_shield(
        optimal_bid=47,
        optimal_ask=53,
        kalshi_ref_cents=50.0,
        fair_value_estimate=_blended_fv(50.0, 46.5),
        inventory=-5,
        widen_threshold_cents=1.5,
        pull_threshold_cents=3.0,
        buffer_cents=1.5,
    )
    assert res_ratchet_bid.action == "ratchet_exit_bid"
    assert res_ratchet_bid.bid == 45
    assert res_ratchet_bid.ask == 53


def test_polymarket_shield_strict_no_op_in_shadow_stale_wide_or_small_div():
    fv = _blended_fv(50.0, 55.0)
    # Shadow mode must NEVER modify quotes
    res_shadow = apply_polymarket_stale_side_shield(
        48, 52, 50.0, fv, inventory=0, shadow_mode=True
    )
    assert res_shadow.action == "none"
    assert (res_shadow.bid, res_shadow.ask) == (48, 52)

    # Stale / wide / zero-weight must NEVER modify quotes
    for reason in ("stale", "wide_spread", "no_anchor", "invalid_anchor"):
        bad_fv = FairValueEstimate(50.0, 50.0, 56.0, 0.0, reason)
        res_bad = apply_polymarket_stale_side_shield(48, 52, 50.0, bad_fv, inventory=0)
        assert res_bad.action == "none"
        assert (res_bad.bid, res_bad.ask) == (48, 52)

    # Small divergence (< 1.5c) -> no-op
    small_fv = _blended_fv(50.0, 51.0)
    res_small = apply_polymarket_stale_side_shield(48, 52, 50.0, small_fv, inventory=0)
    assert res_small.action == "none"
    assert (res_small.bid, res_small.ask) == (48, 52)


def _attach_polymarket_feed(bot: AvellanedaStoikovBot, poly_bid: float, poly_ask: float) -> None:
    feed = PolymarketFeed()
    feed.subscribe_token("tok-test")
    feed.process_message(
        {
            "event_type": "book",
            "asset_id": "tok-test",
            "bids": [{"price": f"{poly_bid / 100.0:.4f}", "size": "100"}],
            "asks": [{"price": f"{poly_ask / 100.0:.4f}", "size": "100"}],
        }
    )
    bot.polymarket_feed = feed
    bot.polymarket_match = PolymarketMatch(
        kalshi_ticker=bot.ticker,
        condition_id="0x1",
        question="Test Game",
        slug="test-game",
        target_outcome="Team A",
        opposing_outcome="Team B",
        target_token_id="tok-test",
        opposing_token_id="tok-opp",
        game_start_time=None,
        end_date=None,
        sports_market_type="moneyline",
    )


@pytest.mark.asyncio
async def test_market_maker_polymarket_shield_e2e_and_hedge_precedence():
    now = 1_700_000_000.0
    bot = AvellanedaStoikovBot(
        ticker="KXNFLGAME-SHIELD-TEST",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        polymarket_anchor_enabled=True,
        polymarket_anchor_shadow_mode=False,
        polymarket_anchor_weight=0.20,
        polymarket_max_age_seconds=5.0,
        polymarket_max_spread_cents=6.0,
        polymarket_shield_enabled=True,
        polymarket_shield_widen_cents=1.5,
        polymarket_shield_pull_cents=3.0,
        polymarket_shield_buffer_cents=1.5,
        blackout_enabled=False,
        post_fill_pause_seconds=0.0,
    )
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot._update_quotes = AsyncMock()
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    # Polymarket surges to 54.0c (+4.0c above Kalshi 50.0c) while flat -> ASK pulled, BID stays
    _attach_polymarket_feed(bot, 53.5, 54.5)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    with patch("time.time", return_value=now):
        await bot._tick()
    bid, ask = bot._update_quotes.call_args[0]
    assert bid is not None
    assert ask is None

    # Shadow mode -> shield disabled, BOTH sides quoted
    bot._update_quotes.reset_mock()
    bot.polymarket_anchor_shadow_mode = True
    with patch("time.time", return_value=now + 0.1):
        await bot._tick()
    bid_s, ask_s = bot._update_quotes.call_args[0]
    assert bid_s is not None and ask_s is not None

    # Emergency active hedge (inv=+5 >= hedge_threshold=5) with Polymarket plunging -4c:
    # Active hedge crossing ask at best_bid=49 must NEVER be blocked by shield
    bot._update_quotes.reset_mock()
    bot.polymarket_anchor_shadow_mode = False
    _attach_polymarket_feed(bot, 45.5, 46.5)
    bot.inv_manager.get_position = MagicMock(return_value=5)
    with patch("time.time", return_value=now + 0.2):
        await bot._tick()
    bid_h, ask_h = bot._update_quotes.call_args[0]
    assert bid_h is None
    assert ask_h == 49


# ---------------------------------------------------------------------------
# 3. Drift-History Preservation Across Fast-Market Triggers
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_drift_history_preserved_across_fast_market_trigger_and_quiesce():
    """
    When a sharp adverse move trips the Fast-Market velocity circuit breaker while holding
    long inventory, _mid_price_history clears for velocity re-arming, but _drift_price_history
    MUST remain intact so adverse_drift_shift actively retreats the exit ask.
    """
    now = 1_700_000_000.0

    def _make_bot(momentum_enabled: bool) -> AvellanedaStoikovBot:
        bot = AvellanedaStoikovBot(
            ticker="KXDRIFT-FAST",
            gamma=0.5,
            min_spread=4,
            order_size=1,
            momentum_skew_enabled=momentum_enabled,
            momentum_gamma_factor=0.0,  # Isolate pure adverse_drift_shift effect
            price_velocity_threshold_cents=4.0,
            price_velocity_window_seconds=20.0,
            price_velocity_quiesce_seconds=30.0,
            passive_maker_clamp_enabled=False,
            polymarket_anchor_enabled=False,
            blackout_enabled=False,
            post_fill_pause_seconds=0.0,
        )
        bot.inv_manager.get_balance = MagicMock(return_value=10000)
        bot.inv_manager.get_position = MagicMock(return_value=2)
        bot._cancel_all_quotes = AsyncMock(return_value=True)
        bot._update_quotes = AsyncMock()
        return bot

    bot_with_drift = _make_bot(momentum_enabled=True)
    bot_no_drift = _make_bot(momentum_enabled=False)

    # Tick 1: mid = 56.0c
    for b in (bot_with_drift, bot_no_drift):
        b.ob_manager.get_best_bid = MagicMock(return_value=(55, 10))
        b.ob_manager.get_best_ask = MagicMock(return_value=(57, 10))
        with patch("time.time", return_value=now):
            await b._tick()

    # Tick 2: mid crashes -6.0c to 50.0c -> triggers Fast Market!
    # Velocity buffer clears, but drift buffer preserves (56.0 -> 50.0) => adverse_drift_shift = +3.0c!
    for b in (bot_with_drift, bot_no_drift):
        b._update_quotes.reset_mock()
        b.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
        b.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))
        with patch("time.time", return_value=now + 2.0):
            await b._tick()

    assert len(bot_with_drift._mid_price_history) == 0  # Velocity breaker cleared
    assert len(bot_with_drift._drift_price_history) == 2  # Drift buffer preserved!
    assert bot_with_drift._fast_market_until == now + 2.0 + 30.0

    bid_d, ask_d = bot_with_drift._update_quotes.call_args[0]
    bid_n, ask_n = bot_no_drift._update_quotes.call_args[0]
    assert bid_d is None and bid_n is None  # Accumulating bid suppressed in Fast Market
    # Without drift: R = 50 - (2*0.5) = 49 -> ask = 51
    # With preserved drift (-6c * 0.5 = 3c): R = 50 - 1 - 3 = 46 -> ask = 48!
    assert ask_n == 51
    assert ask_d == 48

    # Tick 3 (inside 30s Fast Market quiesce): drift continues to drop to 48.0c (-8c total -> 4c shift)
    for b in (bot_with_drift, bot_no_drift):
        b._update_quotes.reset_mock()
        b.ob_manager.get_best_bid = MagicMock(return_value=(47, 10))
        b.ob_manager.get_best_ask = MagicMock(return_value=(49, 10))
        with patch("time.time", return_value=now + 5.0):
            await b._tick()

    assert len(bot_with_drift._drift_price_history) == 3
    _, ask_d_q = bot_with_drift._update_quotes.call_args[0]
    _, ask_n_q = bot_no_drift._update_quotes.call_args[0]
    assert ask_n_q == 49
    assert ask_d_q == 45  # R = 48 - 1 - 4 = 43 -> ask = 45!


@pytest.mark.asyncio
async def test_drift_history_works_when_velocity_disabled_and_clears_on_rotation():
    now = 1_700_000_000.0
    bot = AvellanedaStoikovBot(
        ticker="KXOLD-DRIFT",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        momentum_skew_enabled=True,
        momentum_gamma_factor=0.0,
        price_velocity_threshold_cents=0.0,  # Velocity breaker disabled
        passive_maker_clamp_enabled=False,
        polymarket_anchor_enabled=False,
        blackout_enabled=False,
        post_fill_pause_seconds=0.0,
    )
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=2)
    bot._update_quotes = AsyncMock()

    bot.ob_manager.get_best_bid = MagicMock(return_value=(53, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(55, 10))
    with patch("time.time", return_value=now):
        await bot._tick()

    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))
    with patch("time.time", return_value=now + 2.0):
        await bot._tick()

    assert len(bot._drift_price_history) == 2
    # R = 50 - 1 - (4 * 0.5) = 47 -> bid=45, ask=49
    assert bot._update_quotes.call_args[0] == (45, 49)

    # Rotate market -> clears BOTH _mid_price_history and _drift_price_history
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot._cancel_all_quotes = AsyncMock(return_value=True)
    bot.om.reconcile_resting_orders = AsyncMock(return_value={"cancelled": [], "orphans": []})
    bot.liquidate_inventory = AsyncMock(return_value=True)
    bot.ob_manager.unsubscribe = AsyncMock(return_value=True)
    bot.ob_manager.subscribe = AsyncMock(return_value=True)
    bot.om.record_pnl_snapshot_async = AsyncMock(return_value=True)
    bot.inv_manager._fetch_ticker_positions = MagicMock(return_value={})

    assert await bot.rotate_market("KXNEW-DRIFT") is True
    assert len(bot._mid_price_history) == 0
    assert len(bot._drift_price_history) == 0


# ---------------------------------------------------------------------------
# 4. Tick-Loop INFO Log Throttling
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_as_math_info_log_throttled_for_identical_fast_ticks(caplog):
    now = 1_700_000_000.0
    bot = AvellanedaStoikovBot(
        ticker="KXLOG-THROTTLE",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        polymarket_anchor_enabled=False,
        blackout_enabled=False,
        post_fill_pause_seconds=0.0,
    )
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot._update_quotes = AsyncMock()
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 10))

    with caplog.at_level(logging.INFO, logger="MarketMaker"):
        # 5 identical ticks within 0.4s -> logs only once
        for i in range(5):
            with patch("time.time", return_value=now + i * 0.08):
                await bot._tick()
        as_logs = [r for r in caplog.records if "[A-S MATH]" in r.getMessage()]
        assert len(as_logs) == 1

        # Quote change immediately logs even within < 1.0s
        bot.ob_manager.get_best_bid = MagicMock(return_value=(50, 10))
        bot.ob_manager.get_best_ask = MagicMock(return_value=(52, 10))
        with patch("time.time", return_value=now + 0.45):
            await bot._tick()
        as_logs = [r for r in caplog.records if "[A-S MATH]" in r.getMessage()]
        assert len(as_logs) == 2

        # Same quote after >= 1.0s logs again
        with patch("time.time", return_value=now + 1.5):
            await bot._tick()
        as_logs = [r for r in caplog.records if "[A-S MATH]" in r.getMessage()]
        assert len(as_logs) == 3


# ---------------------------------------------------------------------------
# 5. PR #99 Review Regression Tests (Metrics, Pause Ratchet, Tolerance, Hedge Intent)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_kalshi_mid_price_metric_publishes_arithmetic_mid_not_microprice():
    """KALSHI_MID_PRICE_CENTS reports arithmetic mid (50.0c) while quoting uses microprice (48.5c)."""
    now = 1_700_000_000.0
    ticker_no_anchor = "KXMETRIC-MID-NO-ANCHOR"
    ticker_with_anchor = "KXMETRIC-MID-WITH-ANCHOR"

    for ticker, with_anchor in ((ticker_no_anchor, False), (ticker_with_anchor, True)):
        bot = AvellanedaStoikovBot(
            ticker=ticker,
            gamma=0.5,
            min_spread=4,
            order_size=1,
            kalshi_microprice_enabled=True,
            kalshi_microprice_max_shift_cents=1.5,
            polymarket_anchor_enabled=with_anchor,
            polymarket_anchor_shadow_mode=False,
            polymarket_anchor_weight=0.20,
            polymarket_max_age_seconds=5.0,
            polymarket_max_spread_cents=6.0,
            passive_maker_clamp_enabled=False,
            blackout_enabled=False,
        )
        bot.inv_manager.get_balance = MagicMock(return_value=10000)
        bot.inv_manager.get_position = MagicMock(return_value=0)
        bot._update_quotes = AsyncMock()
        # Arithmetic mid = 50.0c, capped microprice = 48.5c
        bot.ob_manager.get_best_bid = MagicMock(return_value=(48, 2))
        bot.ob_manager.get_best_ask = MagicMock(return_value=(52, 500))
        if with_anchor:
            _attach_polymarket_feed(bot, 49.5, 50.5)
        with patch("time.time", return_value=now):
            await bot._tick()
        assert KALSHI_MID_PRICE_CENTS.labels(ticker=ticker)._value.get() == 50.0


@pytest.mark.asyncio
async def test_shield_ratchet_replaces_unsafe_resting_pause_exit_and_keeps_safe_exit():
    """
    During a Fast Market pause, a resting exit ask below shield's min_safe_ask MUST be replaced
    (with full cancel + pause-exit verification), while an already-safe exit ask stays untouched.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXSHIELD-PAUSE-RATCHET",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        quote_replacement_tolerance_cents=1,
        blackout_enabled=False,
    )
    bot.inv_manager.get_position = MagicMock(return_value=2)
    bot._pause_accumulating_side = True
    bot._current_ask_quote_size = 1
    bot.current_ask_id = "ask-stale-52"
    bot.current_ask_price = 52
    bot.current_ask_size = 1
    bot.om.cancel_order = AsyncMock(return_value=True)
    bot.om.place_order = AsyncMock(return_value="ask-ratchet-56")
    bot._verify_pause_exit_inventory = AsyncMock(return_value=2)

    # Shield demands min_safe_ask=56; resting 52 violates it -> MUST cancel, verify, and replace at 56
    bot._shield_min_ask = 56
    bot._shield_max_bid = None
    await bot._update_quotes(new_bid=None, new_ask=56)

    bot.om.cancel_order.assert_awaited_once_with("ask-stale-52")
    bot._verify_pause_exit_inventory.assert_awaited_once()
    bot.om.place_order.assert_awaited_once()
    assert bot.current_ask_id == "ask-ratchet-56"
    assert bot.current_ask_price == 56

    # Next tick: resting ask is already 56 (>= 56) -> pause guard keeps it untouched without churn
    bot.om.cancel_order.reset_mock()
    bot.om.place_order.reset_mock()
    bot._verify_pause_exit_inventory.reset_mock()
    await bot._update_quotes(new_bid=None, new_ask=56)
    bot.om.cancel_order.assert_not_awaited()
    bot.om.place_order.assert_not_awaited()


@pytest.mark.asyncio
async def test_shield_safety_bounds_override_quote_replacement_tolerance():
    """
    With quote_replacement_tolerance_cents=3, a resting 54c ask MUST still be replaced
    when shield requires 55c (delta=1 < 3), and a resting 46c bid MUST be replaced when
    shield requires 45c, while ordinary non-violating moves still respect tolerance.
    """
    bot = AvellanedaStoikovBot(
        ticker="KXSHIELD-TOLERANCE",
        gamma=0.5,
        min_spread=4,
        order_size=1,
        quote_replacement_tolerance_cents=3,
        blackout_enabled=False,
    )
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot.om.cancel_order = AsyncMock(return_value=True)
    bot.om.place_order = AsyncMock(side_effect=["ask-55", "bid-45"])

    # 1. Resting ask at 54c violates shield_min_ask=55c -> replaced despite tolerance=3
    bot.current_ask_id = "ask-54"
    bot.current_ask_price = 54
    bot.current_ask_size = 1
    bot.current_bid_id = "bid-48"
    bot.current_bid_price = 48
    bot.current_bid_size = 1
    bot._shield_min_ask = 55
    bot._shield_max_bid = None
    await bot._update_quotes(new_bid=48, new_ask=55)
    bot.om.cancel_order.assert_awaited_once_with("ask-54")
    assert bot.current_ask_price == 55
    assert bot.current_bid_id == "bid-48"

    # 2. Resting bid at 46c violates shield_max_bid=45c -> replaced despite tolerance=3
    bot.om.cancel_order.reset_mock()
    bot.current_bid_price = 46
    bot._shield_min_ask = None
    bot._shield_max_bid = 45
    await bot._update_quotes(new_bid=45, new_ask=55)
    bot.om.cancel_order.assert_awaited_once_with("bid-48")
    assert bot.current_bid_price == 45

    # 3. Ordinary 1c ask move without shield violation stays suppressed by tolerance=3
    bot.om.cancel_order.reset_mock()
    bot._shield_min_ask = None
    bot._shield_max_bid = None
    await bot._update_quotes(new_bid=45, new_ask=54)
    bot.om.cancel_order.assert_not_awaited()
    assert bot.current_ask_price == 55


@pytest.mark.asyncio
async def test_flat_inventory_shield_entry_quote_uses_ordinary_failure_handling():
    """
    When inventory is flat and the shield pulls one side (leaving bid-only entry quote),
    ordinary placement failures MUST respect error cooldown and MUST NOT increment
    _consecutive_hedge_failures or trigger the synchronous KillSwitch.
    """
    with patch("strategy.market_maker.get_market_exchange_index", return_value=0):
        bot = AvellanedaStoikovBot(
            ticker="KXSHIELD-FLAT-ENTRY",
            gamma=0.5,
            min_spread=4,
            order_size=1,
            blackout_enabled=False,
        )
        bot.inv_manager.get_position = MagicMock(return_value=0)
        bot.om.place_order = AsyncMock(return_value=None)
        bot.ensure_shard_collateral = AsyncMock(return_value=False)

        kill_switch_mock = MagicMock()
        kill_switch_mock.trigger_synchronous = MagicMock()

        with patch("execution.kill_switch.KillSwitch", return_value=kill_switch_mock):
            with patch("strategy.market_maker.send_alert", new_callable=AsyncMock) as alert_mock:
                # Simulate 4 consecutive ticks with shield bid-only entry quote (past error cooldown)
                for _ in range(4):
                    bot._last_order_error_time = 0.0
                    await bot._update_quotes(new_bid=48, new_ask=None)

                assert bot._consecutive_hedge_failures == 0
                assert bot._market_inactive is False
                kill_switch_mock.trigger_synchronous.assert_not_called()
                alert_mock.assert_not_awaited()

                # And within error cooldown, subsequent flat single-sided placement IS throttled
                bot.om.place_order.reset_mock()
                await bot._update_quotes(new_bid=48, new_ask=None)
                bot.om.place_order.assert_not_awaited()


# ---------------------------------------------------------------------------
# 6. Kalshi v2 WS vs REST SELL YES (book_side='ask') Fill Parity & Accounting
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_inventory_manager_ws_and_rest_v2_ask_sell_deduplicate_without_crash():
    """
    Live Kalshi v2 WS emits side='yes' and REST emits side='no' for the exact same
    SELL YES (book_side='ask', outcome_side='no') fill. Reconciling the REST fill
    after WS delivery (or vice versa) MUST deduplicate cleanly without raising
    ValueError('Conflicting fill side') or double-counting inventory.
    """
    from datetime import datetime, timezone
    from data.inventory_manager import InventoryManager

    ws_client = MagicMock()
    inv = InventoryManager(ws_client)
    inv._session_start_time = datetime(2026, 12, 13, 18, 0, 0, tzinfo=timezone.utc)
    inv.balance_cents = 10000.0
    ticker = "KXNFLGAME-26DEC13KCCIN-KC"

    # First open +10 YES @ 40c
    await inv._handle_message(
        {
            "type": "fill",
            "msg": {
                "trade_id": "buy-1",
                "order_id": "ord-buy-1",
                "market_ticker": ticker,
                "side": "yes",
                "action": "buy",
                "book_side": "bid",
                "outcome_side": "yes",
                "count_fp": "10.00",
                "yes_price_dollars": "0.4000",
                "fee_cost": "0.040000",
                "ts": 1797191700,
            },
        }
    )
    assert inv.get_position(ticker) == 10

    # WS delivers SELL 10 YES @ 48c (side='yes', book_side='ask', outcome_side='no')
    await inv._handle_message(
        {
            "type": "fill",
            "msg": {
                "trade_id": "sell-1",
                "order_id": "ord-sell-1",
                "market_ticker": ticker,
                "side": "yes",
                "action": "sell",
                "book_side": "ask",
                "outcome_side": "no",
                "purchased_side": "no",
                "count_fp": "10.00",
                "yes_price_dollars": "0.4800",
                "fee_cost": "0.043700",
                "ts": 1797191782,
            },
        }
    )
    assert inv.get_position(ticker) == 0
    realized_after_ws = inv.get_realized_pnl(ticker)
    # Gross profit = 10 * (48 - 40) = +80.0c; fees = 4.0c + 4.37c = 8.37c -> net +71.63c
    assert realized_after_ws == pytest.approx(71.63, abs=1e-4)

    # REST reconnect reconciles the EXACT same fill with Kalshi v2 side='no'
    applied = inv.apply_reconciled_fill(
        {
            "fill_id": "sell-1",
            "trade_id": "sell-1",
            "order_id": "ord-sell-1",
            "market_ticker": ticker,
            "side": "no",
            "action": "sell",
            "book_side": "ask",
            "outcome_side": "no",
            "count_fp": "10.00",
            "yes_price_dollars": "0.4800",
            "no_price_dollars": "0.5200",
            "fee_cost": "0.043700",
            "created_time": "2026-12-13T19:56:22.877459Z",
        }
    )
    assert applied is False  # Deduplicated cleanly!
    assert inv.get_position(ticker) == 0
    assert inv.get_realized_pnl(ticker) == pytest.approx(71.63, abs=1e-4)


def test_inventory_manager_rest_only_v2_ask_sell_matches_ws_sign_price_and_pnl_invariant():
    """
    When a Kalshi v2 SELL YES fill is missed on WS and recovered ONLY via REST
    (side='no', action='sell', book_side='ask', outcome_side='no'), it MUST:
    - subtract YES inventory (-count), NOT invert to +count,
    - price using yes_price_dollars (48c), NOT no_price_dollars (52c),
    - preserve Total PnL == Realized + Unrealized identically to WS delivery.
    Also verify true conflicting non-ask fills still raise ValueError.
    """
    from datetime import datetime, timezone
    from data.inventory_manager import InventoryManager

    inv = InventoryManager(MagicMock())
    inv._session_start_time = datetime(2026, 12, 13, 18, 0, 0, tzinfo=timezone.utc)
    inv.balance_cents = 10000.0
    ticker = "KXNFLGAME-26DEC13DENNYJ-DEN"

    # Open +10 YES @ 60c via REST
    assert inv.apply_reconciled_fill(
        {
            "fill_id": "buy-rest-1",
            "trade_id": "buy-rest-1",
            "order_id": "ord-b1",
            "market_ticker": ticker,
            "side": "yes",
            "action": "buy",
            "book_side": "bid",
            "outcome_side": "yes",
            "count_fp": "10.00",
            "yes_price_dollars": "0.6000",
            "no_price_dollars": "0.4000",
            "fee_cost": "0.040000",
            "created_time": "2026-12-13T19:55:00.000000Z",
        }
    ) is True
    assert inv.get_position(ticker) == 10

    # Missed WS sell recovered ONLY via REST: SELL 8 YES @ 67c (REST sends side='no', book_side='ask')
    assert inv.apply_reconciled_fill(
        {
            "fill_id": "sell-rest-1",
            "trade_id": "sell-rest-1",
            "order_id": "ord-s1",
            "market_ticker": ticker,
            "side": "no",
            "action": "sell",
            "book_side": "ask",
            "outcome_side": "no",
            "count_fp": "8.00",
            "yes_price_dollars": "0.6700",
            "no_price_dollars": "0.3300",
            "fee_cost": "0.031000",
            "created_time": "2026-12-13T19:56:42.392724Z",
        }
    ) is True

    # Position must be 10 - 8 = +2 (NOT 10 + 8 = +18!)
    assert inv.get_position(ticker) == 2
    inv.update_orderbook_mid(ticker, 65.0)
    summary = inv.get_pnl_summary(ticker)
    # Closed 8 lots: 8*(67-60) = +56c gross - (8/10 * 4.0c entry fee = 3.2c) - 3.1c exit fee = +49.7c realized
    assert summary["realized_pnl_cents"] == pytest.approx(49.7, abs=1e-4)
    # Open 2 lots @ 60c marked to 65c: +10c gross - 0.8c deferred entry fee = +9.2c unrealized
    assert summary["unrealized_pnl_cents"] == pytest.approx(9.2, abs=1e-4)
    # Strict conserved identity: Total PnL = Realized + Unrealized
    assert summary["total_pnl_cents"] == pytest.approx(
        summary["realized_pnl_cents"] + summary["unrealized_pnl_cents"], abs=1e-4
    )

    # Negative check: true conflicting side on non-ask fill MUST still raise ValueError
    with pytest.raises(ValueError, match="Conflicting fill side"):
        inv.apply_reconciled_fill(
            {
                "fill_id": "buy-rest-1",
                "trade_id": "buy-rest-1",
                "order_id": "ord-b1",
                "market_ticker": ticker,
                "side": "no",
                "action": "buy",
                "count_fp": "10.00",
                "no_price_dollars": "0.4000",
                "fee_cost": "0.040000",
                "created_time": "2026-12-13T19:55:00.000000Z",
            }
        )


