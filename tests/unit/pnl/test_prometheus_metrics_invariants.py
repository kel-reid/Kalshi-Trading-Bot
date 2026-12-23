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
