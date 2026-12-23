"""
Unit tests for Prometheus PnL, fee, and round-trip counter invariants:
1. KALSHI_ROUND_TRIPS_TOTAL emits profit/loss/scratch accurately across _rebuild_ticker_accounting()
   (triggered by reconciliation events or out-of-order fills) without skipping losses or double-counting.
2. Process-wide Prometheus realized PnL and fee offsets preserve cumulative ticker totals when a
   market re-enters a slot with a fresh InventoryManager.
3. Multi-session reset_market_session rotations on the same InventoryManager never re-emit
   earlier session outcomes and never drop new session outcomes on rebuild.
"""

from unittest.mock import MagicMock, patch
import pytest

from data.inventory_manager import InventoryManager


def test_round_trip_counter_emits_losses_on_reconciled_rebuild_without_double_counting():
    """
    Reproduces the Grafana 100% win-rate bug:
    - RT #1 (+40.65c profit) executes in-order before any reconciliation event.
    - A background reconciliation snapshot records a reconciliation_event (has_recon_events=True).
    - RT #2 (-34.28c loss) executes and takes the _rebuild_ticker_accounting() branch.
    Verify outcome='profit' is incremented once (not re-emitted on rebuild) and outcome='loss' is incremented once.
    """
    mock_ws = MagicMock()
    im = InventoryManager(mock_ws)
    ticker = "KXNBAGAME-26DEC22DETOKC-OKC"

    emitted = {"profit": 0, "loss": 0, "scratch": 0}

    def _fake_labels(ticker=None, outcome=None):
        ctr = MagicMock()
        ctr.inc.side_effect = lambda amount=1: emitted.__setitem__(outcome, emitted[outcome] + amount)
        return ctr

    with patch("data.inventory_manager.KALSHI_ROUND_TRIPS_TOTAL.labels", side_effect=_fake_labels):
        # RT #1: buy 5 @ 46c, sell 5 @ 55c -> profit (+40.65c)
        im._handle_fill({
            "fill_id": "f1", "market_ticker": ticker, "action": "buy", "side": "yes",
            "count": 5, "price": 46, "fee_cents": 2.18, "ts": 1000.0,
        })
        im._handle_fill({
            "fill_id": "f2", "market_ticker": ticker, "action": "sell", "side": "yes",
            "count": 5, "price": 55, "fee_cents": 2.17, "ts": 1060.0,
        })
        assert emitted == {"profit": 1, "loss": 0, "scratch": 0}

        # Background reconciliation records an event on the market (forces rebuild path on future fills)
        im.pnl_tracker.reconcile_inventory(ticker, 0, timestamp=1100.0)
        assert bool(im.pnl_tracker.get_or_create_market(ticker).reconciliation_events)

        # RT #2: buy 5 @ 46c, sell 5 @ 40c -> loss (-34.28c) via _rebuild_ticker_accounting()
        im._handle_fill({
            "fill_id": "f3", "market_ticker": ticker, "action": "buy", "side": "yes",
            "count": 5, "price": 46, "fee_cents": 2.18, "ts": 1200.0,
        })
        im._handle_fill({
            "fill_id": "f4", "market_ticker": ticker, "action": "sell", "side": "yes",
            "count": 5, "price": 40, "fee_cents": 2.10, "ts": 1260.0,
        })
        assert emitted == {"profit": 1, "loss": 1, "scratch": 0}

        # RT #3: out-of-order fill closing at break-even (scratch)
        im._handle_fill({
            "fill_id": "f5", "market_ticker": ticker, "action": "buy", "side": "yes",
            "count": 2, "price": 50, "fee_cents": 0.0, "ts": 1300.0,
        })
        im._handle_fill({
            "fill_id": "f6", "market_ticker": ticker, "action": "sell", "side": "yes",
            "count": 2, "price": 50, "fee_cents": 0.0, "ts": 1295.0,  # out-of-order timestamp
        })
        assert emitted == {"profit": 1, "loss": 1, "scratch": 1}


def test_prometheus_ticker_offsets_preserve_cumulative_pnl_and_fees_across_slot_reentry():
    """
    When a ticker re-enters a slot with a fresh InventoryManager after Session 1 (+40.65c realized,
    4.35c fees), setting Prometheus ticker offsets ensures gauge updates publish cumulative totals
    (+6.37c realized, 8.63c fees) rather than overwriting Session 1 with Session 2's -34.28c / 4.28c.
    """
    mock_ws = MagicMock()
    im = InventoryManager(mock_ws)
    ticker = "KXNBAGAME-26DEC22DETOKC-OKC"

    # Non-finite / invalid offsets are safely ignored
    im.set_prometheus_ticker_offsets("", realized_cents=10.0, fees_cents=1.0)
    im.set_prometheus_ticker_offsets(ticker, realized_cents=float("nan"), fees_cents=float("inf"))
    assert ticker not in im._prometheus_realized_offsets
    assert ticker not in im._prometheus_fees_offsets

    # Seed valid Session 1 offsets
    im.set_prometheus_ticker_offsets(ticker, realized_cents=40.65, fees_cents=4.35)

    realized_sets = []
    fees_sets = []

    def _realized_labels(ticker=None):
        g = MagicMock()
        g.set.side_effect = lambda val: realized_sets.append(val)
        return g

    def _fees_labels(ticker=None):
        g = MagicMock()
        g.set.side_effect = lambda val: fees_sets.append(val)
        return g

    with (
        patch("data.inventory_manager.KALSHI_REALIZED_PNL_CENTS.labels", side_effect=_realized_labels),
        patch("data.inventory_manager.KALSHI_FEES_PAID_CENTS.labels", side_effect=_fees_labels),
    ):
        # Startup hydration with an active position preserves Session 1 offset on Prometheus
        im.set_prometheus_ticker_offsets("KXHYDRATE-OFFSET", realized_cents=25.0, fees_cents=2.5)
        im._apply_positions([{"ticker": "KXHYDRATE-OFFSET", "position": 5}], is_startup=True)
        assert realized_sets[-1] == pytest.approx(25.0, abs=1e-4)
        assert fees_sets[-1] == pytest.approx(2.5, abs=1e-4)

        # Session 2: buy 5 @ 46c (2.18c fee), sell 5 @ 40c (2.10c fee) -> -34.28c realized, 4.28c fees
        # With Session 1 offsets (+40.65c realized, 4.35c fees), cumulative gauges publish +6.37c / 8.63c
        im._handle_fill({
            "fill_id": "s2-1", "market_ticker": ticker, "action": "buy", "side": "yes",
            "count": 5, "price": 46, "fee_cents": 2.18, "ts": 2000.0,
        })
        assert realized_sets[-1] == pytest.approx(40.65, abs=1e-4)
        assert fees_sets[-1] == pytest.approx(6.53, abs=1e-4)
        im._handle_fill({
            "fill_id": "s2-2", "market_ticker": ticker, "action": "sell", "side": "yes",
            "count": 5, "price": 40, "fee_cents": 2.10, "ts": 2060.0,
        })
        assert realized_sets[-1] == pytest.approx(6.37, abs=1e-4)
        assert fees_sets[-1] == pytest.approx(8.63, abs=1e-4)


def test_round_trip_counter_across_reset_market_session_and_rebuild():
    """
    After reset_market_session() on the same InventoryManager, Session 1 outcomes are emitted
    accurately even when hitting _rebuild_ticker_accounting(), without re-emitting Session 0 outcomes.
    """
    mock_ws = MagicMock()
    im = InventoryManager(mock_ws)
    ticker = "KXROTATE-PROM"

    emitted = {"profit": 0, "loss": 0, "scratch": 0}

    def _fake_labels(ticker=None, outcome=None):
        ctr = MagicMock()
        ctr.inc.side_effect = lambda amount=1: emitted.__setitem__(outcome, emitted[outcome] + amount)
        return ctr

    with patch("data.inventory_manager.KALSHI_ROUND_TRIPS_TOTAL.labels", side_effect=_fake_labels):
        # Session 0: 1 profit
        im._handle_fill({
            "fill_id": "r0-1", "market_ticker": ticker, "action": "buy", "side": "yes",
            "count": 5, "price": 40, "fee_cents": 0.0, "ts": 100.0,
        })
        im._handle_fill({
            "fill_id": "r0-2", "market_ticker": ticker, "action": "sell", "side": "yes",
            "count": 5, "price": 45, "fee_cents": 0.0, "ts": 110.0,
        })
        assert emitted == {"profit": 1, "loss": 0, "scratch": 0}

        # Rotate session on same InventoryManager + record reconciliation event
        im.reset_market_session(ticker)
        im.pnl_tracker.reconcile_inventory(ticker, 0, timestamp=150.0)

        # Session 1: 1 loss via rebuild path
        im._handle_fill({
            "fill_id": "r1-1", "market_ticker": ticker, "action": "buy", "side": "yes",
            "count": 5, "price": 50, "fee_cents": 0.0, "ts": 200.0,
        })
        im._handle_fill({
            "fill_id": "r1-2", "market_ticker": ticker, "action": "sell", "side": "yes",
            "count": 5, "price": 42, "fee_cents": 0.0, "ts": 210.0,
        })
        assert emitted == {"profit": 1, "loss": 1, "scratch": 0}


def test_round_trip_counter_caps_total_on_fifo_outcome_reclassification():
    """
    Regression test for CodeRabbit PR #109 finding #1:
    When a delayed out-of-order fill triggers chronological FIFO replay and reclassifies an
    already-emitted profit round-trip into a loss:
    - Monotonic KALSHI_ROUND_TRIPS_TOTAL stays bounded by total completed accounting matches
      without decrementing the Counter or overcounting.
    - Companion correction-aware Gauge KALSHI_ROUND_TRIPS_CURRENT publishes exact authoritative
      per-outcome totals both immediately after replay (profit=0, loss=1) and after subsequent
      fills (profit=0, loss=2).
    """
    mock_ws = MagicMock()
    im = InventoryManager(mock_ws)
    ticker = "KXRECLASSIFY-PROM"

    emitted = {"profit": 0, "loss": 0, "scratch": 0}
    current_gauge = {"profit": 0, "loss": 0, "scratch": 0}

    def _fake_labels(ticker=None, outcome=None):
        ctr = MagicMock()
        ctr.inc.side_effect = lambda amount=1: emitted.__setitem__(outcome, emitted[outcome] + amount)
        return ctr

    def _fake_current_labels(ticker=None, outcome=None):
        g = MagicMock()
        g.set.side_effect = lambda val: current_gauge.__setitem__(outcome, val)
        return g

    with (
        patch("data.inventory_manager.KALSHI_ROUND_TRIPS_TOTAL.labels", side_effect=_fake_labels),
        patch("data.inventory_manager.KALSHI_ROUND_TRIPS_CURRENT.labels", side_effect=_fake_current_labels),
    ):
        # 1. In-order buy @ 50c (T+20), sell @ 60c (T+30) -> emits 1 profit
        im._handle_fill({
            "fill_id": "rc-1", "market_ticker": ticker, "action": "buy", "side": "yes",
            "count": 1, "price": 50, "fee_cents": 0.0, "ts": 1020.0,
        })
        im._handle_fill({
            "fill_id": "rc-2", "market_ticker": ticker, "action": "sell", "side": "yes",
            "count": 1, "price": 60, "fee_cents": 0.0, "ts": 1030.0,
        })
        assert emitted == {"profit": 1, "loss": 0, "scratch": 0}
        assert sum(emitted.values()) == 1
        assert current_gauge == {"profit": 1, "loss": 0, "scratch": 0}

        # 2. Delayed earlier buy @ 70c (T+10) -> rebuild matches sell @ 60c against buy @ 70c (0 profit, 1 loss)
        im._handle_fill({
            "fill_id": "rc-0", "market_ticker": ticker, "action": "buy", "side": "yes",
            "count": 1, "price": 70, "fee_cents": 0.0, "ts": 1010.0,
        })
        market = im.pnl_tracker.get_or_create_market(ticker)
        assert market.winning_trades_count == 0
        assert market.losing_trades_count == 1
        # Counter must NOT overcount or decrement; correction-aware Gauge reflects exact rebuilt outcomes
        assert emitted == {"profit": 1, "loss": 0, "scratch": 0}
        assert sum(emitted.values()) == 1
        assert current_gauge == {"profit": 0, "loss": 1, "scratch": 0}

        # 3. Next genuine round-trip closes the remaining buy @ 50c at 45c -> accounting now has 2 losses
        im._handle_fill({
            "fill_id": "rc-3", "market_ticker": ticker, "action": "sell", "side": "yes",
            "count": 1, "price": 45, "fee_cents": 0.0, "ts": 1040.0,
        })
        assert market.losing_trades_count == 2
        assert emitted == {"profit": 1, "loss": 1, "scratch": 0}
        assert sum(emitted.values()) == 2
        assert current_gauge == {"profit": 0, "loss": 2, "scratch": 0}


def test_multislot_owned_ticker_prevents_sibling_gauge_overwrites_and_double_roundtrips():
    """
    Regression test for CodeRabbit PR #109 finding #2:
    In multi-slot mode, each slot's InventoryManager owns Prometheus publication for its own
    ticker. Account-wide REST position hydration and account-wide WebSocket fills on a sibling
    slot manager must not overwrite the owning manager's offset-adjusted gauges or double-count
    KALSHI_ROUND_TRIPS_TOTAL.
    """
    ticker_a = "KXNBAGAME-SLOT-A"
    ticker_b = "KXNBAGAME-SLOT-B"

    im_a = InventoryManager(MagicMock(), owned_ticker=ticker_a)
    im_b = InventoryManager(MagicMock(), owned_ticker=ticker_b)
    im_a.set_prometheus_ticker_offsets(ticker_a, realized_cents=40.65, fees_cents=4.35)

    realized_by_ticker = {}
    fees_by_ticker = {}
    rt_by_ticker = {}

    def _realized_labels(ticker=None):
        g = MagicMock()
        g.set.side_effect = lambda val: realized_by_ticker.setdefault(ticker, []).append(val)
        return g

    def _fees_labels(ticker=None):
        g = MagicMock()
        g.set.side_effect = lambda val: fees_by_ticker.setdefault(ticker, []).append(val)
        return g

    def _rt_labels(ticker=None, outcome=None):
        ctr = MagicMock()
        ctr.inc.side_effect = lambda amount=1: rt_by_ticker.__setitem__(
            (ticker, outcome), rt_by_ticker.get((ticker, outcome), 0) + amount
        )
        return ctr

    with (
        patch("data.inventory_manager.KALSHI_REALIZED_PNL_CENTS.labels", side_effect=_realized_labels),
        patch("data.inventory_manager.KALSHI_FEES_PAID_CENTS.labels", side_effect=_fees_labels),
        patch("data.inventory_manager.KALSHI_ROUND_TRIPS_TOTAL.labels", side_effect=_rt_labels),
    ):
        # Account-wide hydration runs on both managers:
        # im_a already tracks ticker_a (flat on re-entry), while im_b sees both tickers on the account
        im_a.positions[ticker_a] = 0
        im_a._apply_positions([{"ticker": ticker_b, "position": 3}], is_startup=False)
        im_b._apply_positions(
            [{"ticker": ticker_a, "position": 5}, {"ticker": ticker_b, "position": 3}],
            is_startup=True,
        )

        assert realized_by_ticker[ticker_a] == [pytest.approx(40.65, abs=1e-4)]
        assert fees_by_ticker[ticker_a] == [pytest.approx(4.35, abs=1e-4)]
        assert realized_by_ticker[ticker_b] == [pytest.approx(0.0, abs=1e-4)]
        assert fees_by_ticker[ticker_b] == [pytest.approx(0.0, abs=1e-4)]

        # Account-wide fills for ticker_a arrive on BOTH im_a and im_b
        fill_1 = {
            "fill_id": "ms-1", "market_ticker": ticker_a, "action": "buy", "side": "yes",
            "count": 5, "price": 46, "fee_cents": 2.18, "ts": 2000.0,
        }
        fill_2 = {
            "fill_id": "ms-2", "market_ticker": ticker_a, "action": "sell", "side": "yes",
            "count": 5, "price": 40, "fee_cents": 2.10, "ts": 2060.0,
        }
        im_a._handle_fill(fill_1)
        im_b._handle_fill(fill_1)
        im_a._handle_fill(fill_2)
        im_b._handle_fill(fill_2)

        # im_b never overwrote ticker_a's gauges or double-counted ticker_a's round-trip
        assert realized_by_ticker[ticker_a][-1] == pytest.approx(6.37, abs=1e-4)
        assert fees_by_ticker[ticker_a][-1] == pytest.approx(8.63, abs=1e-4)
        assert len(realized_by_ticker[ticker_a]) == 3  # 1 hydration + 2 fills from im_a only
        assert rt_by_ticker == {(ticker_a, "loss"): 1}


@pytest.mark.asyncio
async def test_market_maker_tick_preserves_prometheus_ticker_offsets():
    """
    Regression test for CodeRabbit PR #109 finding #3:
    AvellanedaStoikovBot._tick() must publish offset-aware realized PnL and fees paid via
    InventoryManager rather than overwriting cumulative gauges with raw single-visit totals.
    """
    from strategy.market_maker import AvellanedaStoikovBot

    ticker = "KXNBAGAME-TICK-OFFSET"
    with (
        patch("strategy.market_maker.KalshiWebsocketClient"),
        patch("strategy.market_maker.OrderbookManager"),
        patch("strategy.market_maker.OrderManager"),
        patch("strategy.market_maker.FillStore"),
    ):
        bot = AvellanedaStoikovBot(ticker=ticker, order_size=5, auto_rotate=False)

    assert bot.inv_manager._prometheus_owned_ticker == ticker
    bot.inv_manager.set_prometheus_ticker_offsets(ticker, realized_cents=40.65, fees_cents=4.35)
    bot.ob_manager.get_best_bid.return_value = None
    bot.ob_manager.get_best_ask.return_value = None

    realized_sets = []
    fees_sets = []

    def _realized_labels(ticker=None):
        g = MagicMock()
        g.set.side_effect = lambda val: realized_sets.append(val)
        return g

    def _fees_labels(ticker=None):
        g = MagicMock()
        g.set.side_effect = lambda val: fees_sets.append(val)
        return g

    with (
        patch("data.inventory_manager.KALSHI_REALIZED_PNL_CENTS.labels", side_effect=_realized_labels),
        patch("data.inventory_manager.KALSHI_FEES_PAID_CENTS.labels", side_effect=_fees_labels),
    ):
        # 1. Before any Session 2 fills, _tick() publishes Session 1 cumulative baseline (not 0.0)
        await bot._tick()
        assert realized_sets[-1] == pytest.approx(40.65, abs=1e-4)
        assert fees_sets[-1] == pytest.approx(4.35, abs=1e-4)

        # 2. After Session 2 fills (-34.28c realized, 4.28c fees), _tick() publishes +6.37c / 8.63c
        bot.inv_manager._handle_fill({
            "fill_id": "tk-1", "market_ticker": ticker, "action": "buy", "side": "yes",
            "count": 5, "price": 46, "fee_cents": 2.18, "ts": 3000.0,
        })
        bot.inv_manager._handle_fill({
            "fill_id": "tk-2", "market_ticker": ticker, "action": "sell", "side": "yes",
            "count": 5, "price": 40, "fee_cents": 2.10, "ts": 3060.0,
        })
        await bot._tick()
        assert realized_sets[-1] == pytest.approx(6.37, abs=1e-4)
        assert fees_sets[-1] == pytest.approx(8.63, abs=1e-4)
        # Raw accounting getters remain unmodified (single-visit truth)
        assert bot.inv_manager.pnl_tracker.get_realized_pnl(ticker) == pytest.approx(-34.28, abs=1e-4)
        assert bot.inv_manager.pnl_tracker.get_total_fees(ticker) == pytest.approx(4.28, abs=1e-4)
