"""
Unit tests verifying fixes for audit findings:
1. Timed-out order placement recovery and ambiguous-ticker reconciliation gating.
2. Short-position startup cost-basis hydration from Kalshi market_exposure (NO cost -> YES price).
3. Multi-market pooled stop-loss (realized + unrealized) and non-respawn on global stop-loss.
"""

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from data.inventory_manager import InventoryManager
from execution.order_manager import OrderManager
from strategy.market_maker import AvellanedaStoikovBot


# ---------------------------------------------------------------------------
# 1. Timed-out order placement recovery & reconciliation gating
# ---------------------------------------------------------------------------

def _make_order_manager() -> OrderManager:
    with patch.object(OrderManager, "_init_db_pool"), patch.object(OrderManager, "_init_db"):
        om = OrderManager()
    om.rate_limiter = MagicMock()
    om.rate_limiter.acquire = AsyncMock()
    om.rate_limiter.acquire_sync = MagicMock()
    om._update_db_order_status = MagicMock()
    return om


def test_place_order_timeout_recovers_accepted_resting_order():
    om = _make_order_manager()
    captured_cid = {}

    def fake_post(sign_path, payload):
        captured_cid["cid"] = payload["client_order_id"]
        return None  # Simulated lost HTTP reply after Kalshi accepted the order

    def fake_fetch(ticker=None):
        return [
            {
                "order_id": "kalshi-ord-recovered-1",
                "client_order_id": captured_cid["cid"],
                "ticker": "KXTEST-TIMEOUT",
                "exchange_index": 3,
            }
        ]

    om._post_request = fake_post
    om.fetch_resting_orders_sync = fake_fetch

    result = asyncio.run(
        om.place_order(
            ticker="KXTEST-TIMEOUT",
            side="yes",
            action="buy",
            count=7,
            price=45,
            exchange_index=3,
        )
    )

    assert result == captured_cid["cid"]
    assert result in om.active_orders
    assert om.active_orders[result]["kalshi_order_id"] == "kalshi-ord-recovered-1"
    assert om.has_ambiguous_orders("KXTEST-TIMEOUT") is False


def test_place_order_timeout_verified_absent_does_not_gate():
    om = _make_order_manager()
    om._post_request = MagicMock(return_value=None)
    om.fetch_resting_orders_sync = MagicMock(return_value=[])

    result = asyncio.run(
        om.place_order(
            ticker="KXTEST-ABSENT",
            side="yes",
            action="buy",
            count=7,
            price=45,
        )
    )

    assert result is None
    assert om.active_orders == {}
    assert om.has_ambiguous_orders("KXTEST-ABSENT") is False


def test_place_order_timeout_unverifiable_gates_quotes_until_reconciled():
    om = _make_order_manager()
    om._post_request = MagicMock(return_value=None)
    om.fetch_resting_orders_sync = MagicMock(return_value=None)

    result = asyncio.run(
        om.place_order(
            ticker="KXTEST-AMBIG",
            side="yes",
            action="buy",
            count=7,
            price=45,
        )
    )

    assert result is None
    assert om.has_ambiguous_orders("KXTEST-AMBIG") is True

    # Build a bot wired to this OrderManager and verify _update_quotes does NOT stack new orders
    bot = AvellanedaStoikovBot(ticker="KXTEST-AMBIG", auto_rotate=False)
    bot.om = om
    bot.om.place_order = AsyncMock(return_value="should-not-place")
    bot.om.reconcile_resting_orders = AsyncMock(return_value=None)
    bot.ob_manager.update_orderbook = MagicMock()
    bot.ob_manager.get_best_bid = MagicMock(return_value=(45, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(55, 10))

    # Within error cooldown: immediately skips placement without calling place_order or reconcile
    bot._last_order_error_time = time.time()
    asyncio.run(bot._update_quotes(44, 56))
    bot.om.place_order.assert_not_called()
    bot.om.reconcile_resting_orders.assert_not_called()

    # After cooldown expires, reconciliation fails -> still does NOT place new orders
    bot._last_order_error_time = time.time() - 10.0
    asyncio.run(bot._update_quotes(44, 56))
    bot.om.reconcile_resting_orders.assert_awaited_once()
    bot.om.place_order.assert_not_called()

    # Now let real reconcile_resting_orders succeed -> clears ambiguous flag
    om.fetch_resting_orders_sync = MagicMock(return_value=[])
    reconciled = asyncio.run(OrderManager.reconcile_resting_orders(om, ticker="KXTEST-AMBIG"))
    assert reconciled == 0
    assert om.has_ambiguous_orders("KXTEST-AMBIG") is False


# ---------------------------------------------------------------------------
# 2. Short-position startup cost-basis hydration
# ---------------------------------------------------------------------------

def test_startup_short_position_hydration_converts_no_exposure_to_yes_price():
    inv = InventoryManager(ws_client=MagicMock())
    positions = [
        # Short 10 YES @ 30c YES (= 10 NO @ 70c -> market_exposure = 700c)
        {"ticker": "KXSHORT-30", "position": -10, "market_exposure": 700},
        # Short 20 YES @ 70c YES (= 20 NO @ 30c -> market_exposure = 600c)
        {"ticker": "KXSHORT-70", "position": -20, "market_exposure": 600},
        # Long 10 YES @ 45c YES -> market_exposure = 450c
        {"ticker": "KXLONG-45", "position": 10, "market_exposure": 450},
        # Fixed-point dollar exposure fallback: short 20 YES @ 70c (= $6.00 NO cost)
        {"ticker": "KXSHORT-DOLLARS", "position_fp": "-20.0", "market_exposure_dollars": "6.00"},
        # Corrupt exposure > 100c/contract -> seeded uncosted (None)
        {"ticker": "KXSHORT-BAD", "position": -10, "market_exposure": 1500},
    ]

    assert inv._apply_positions(positions, is_startup=True) is True

    # Break-even short 10 @ 30c must show 0.0c unrealized PnL (not +$4.00)
    inv.pnl_tracker.update_mid_price("KXSHORT-30", 30.0)
    assert inv.get_unrealized_pnl("KXSHORT-30") == pytest.approx(0.0)
    # Price drops to 20c -> short profits +$1.00 (+100c)
    inv.pnl_tracker.update_mid_price("KXSHORT-30", 20.0)
    assert inv.get_unrealized_pnl("KXSHORT-30") == pytest.approx(100.0)
    # Price rises to 40c -> short loses -$1.00 (-100c)
    inv.pnl_tracker.update_mid_price("KXSHORT-30", 40.0)
    assert inv.get_unrealized_pnl("KXSHORT-30") == pytest.approx(-100.0)

    # Break-even short 20 @ 70c must show 0.0c unrealized PnL (not -$8.00)
    inv.pnl_tracker.update_mid_price("KXSHORT-70", 70.0)
    assert inv.get_unrealized_pnl("KXSHORT-70") == pytest.approx(0.0)

    # Long 10 @ 45c remains 45c
    inv.pnl_tracker.update_mid_price("KXLONG-45", 45.0)
    assert inv.get_unrealized_pnl("KXLONG-45") == pytest.approx(0.0)

    # Dollar-denominated fallback works identically
    inv.pnl_tracker.update_mid_price("KXSHORT-DOLLARS", 70.0)
    assert inv.get_unrealized_pnl("KXSHORT-DOLLARS") == pytest.approx(0.0)

    # Out-of-range exposure (> 100c/contract) stays uncosted
    bad_market = inv.pnl_tracker.get_or_create_market("KXSHORT-BAD")
    assert bad_market.open_lots[0].is_uncosted is True
    assert bad_market.open_lots[0].price_cents is None

    # Conservation invariant: closing short 10 @ 25c realizes +50c and unrealized becomes 0
    inv.pnl_tracker.record_fill("KXSHORT-30", side="yes", action="buy", price_cents=25, count=10, fee_cents=0.0)
    summary = inv.get_pnl_summary("KXSHORT-30")
    assert summary["realized_pnl_cents"] == pytest.approx(50.0)
    assert summary["unrealized_pnl_cents"] == pytest.approx(0.0)
    assert summary["total_pnl_cents"] == pytest.approx(
        summary["realized_pnl_cents"] + summary["unrealized_pnl_cents"]
    )


# ---------------------------------------------------------------------------
# 3. Multi-market pooled stop-loss & non-respawn on global stop-loss
# ---------------------------------------------------------------------------

def test_global_stop_loss_liquidation_retry_exits_cleanly_when_flat():
    """A latched auto_rotate=False bot stops cleanly once flat (after retry or already flat)."""
    # Case A: becomes flat after liquidation retry
    bot = AvellanedaStoikovBot(ticker="KXGAME-1", auto_rotate=False)
    bot.running = True
    bot._market_inactive = True
    bot._global_stop_loss_triggered = True
    bot._last_inactive_retry = 0.0
    bot.current_bid_id = None
    bot.current_ask_id = None
    bot.inv_manager.positions["KXGAME-1"] = 5

    async def fake_liquidate(ticker):
        bot.inv_manager.positions[ticker] = 0
        return True

    bot.liquidate_inventory = AsyncMock(side_effect=fake_liquidate)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(48, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(52, 10))

    asyncio.run(bot._tick())

    bot.liquidate_inventory.assert_awaited_once_with("KXGAME-1")
    assert bot.running is False
    assert bot._global_stop_loss_triggered is True

    # Case B: already flat before retry
    bot_flat = AvellanedaStoikovBot(ticker="KXGAME-2", auto_rotate=False)
    bot_flat.running = True
    bot_flat._market_inactive = True
    bot_flat._global_stop_loss_triggered = True
    bot_flat._last_inactive_retry = 0.0
    bot_flat.current_bid_id = None
    bot_flat.current_ask_id = None
    bot_flat.inv_manager.positions["KXGAME-2"] = 0
    bot_flat.liquidate_inventory = AsyncMock(return_value=True)

    asyncio.run(bot_flat._tick())

    bot_flat.liquidate_inventory.assert_not_called()
    assert bot_flat.running is False
    assert bot_flat._global_stop_loss_triggered is True


def test_targeted_reconciliation_preserves_ticker_ambiguity():
    om = _make_order_manager()
    om._mark_ticker_ambiguous("KXTEST-TARGET")
    om.fetch_resting_orders_sync = MagicMock(return_value=[])

    # Targeted reconciliation for a specific ASK must NOT clear ambiguity for the ticker
    reconciled = asyncio.run(
        om.reconcile_resting_orders(ticker="KXTEST-TARGET", target_client_order_id="ask-123")
    )
    assert reconciled == 0
    assert om.has_ambiguous_orders("KXTEST-TARGET") is True

    # Full ticker sweep clears ambiguity
    reconciled_full = asyncio.run(om.reconcile_resting_orders(ticker="KXTEST-TARGET"))
    assert reconciled_full == 0
    assert om.has_ambiguous_orders("KXTEST-TARGET") is False


def test_reconciliation_preserves_newer_ambiguity_generation():
    om = _make_order_manager()
    om._mark_ticker_ambiguous("KXTEST-GEN")

    def fake_fetch_during_race(ticker=None):
        # Simulate a newer placement timeout occurring while the older scan is in-flight
        om._mark_ticker_ambiguous("KXTEST-GEN")
        return []

    om.fetch_resting_orders_sync = fake_fetch_during_race

    # Ticker-specific older scan must NOT clear the newer ambiguity generation
    assert asyncio.run(om.reconcile_resting_orders(ticker="KXTEST-GEN")) == 0
    assert om.has_ambiguous_orders("KXTEST-GEN") is True

    # Portfolio-wide older scan must ALSO preserve a newer generation recorded mid-scan
    assert asyncio.run(om.reconcile_resting_orders(ticker=None)) == 0
    assert om.has_ambiguous_orders("KXTEST-GEN") is True

    # Subsequent clean scan (no newer ambiguity mid-scan) clears it
    om.fetch_resting_orders_sync = MagicMock(return_value=[])
    assert asyncio.run(om.reconcile_resting_orders(ticker=None)) == 0
    assert om.has_ambiguous_orders("KXTEST-GEN") is False


def test_passive_taper_exit_is_gated_by_ambiguity_and_fill_during_reconcile_defers_quote():
    om = _make_order_manager()
    om._mark_ticker_ambiguous("KXTEST-PASSIVE")

    bot = AvellanedaStoikovBot(ticker="KXTEST-PASSIVE", auto_rotate=False)
    bot.om = om
    bot.inv_manager.positions["KXTEST-PASSIVE"] = 1
    bot.inventory_taper_enabled = True
    bot._current_taper_factor = 0.3
    bot._is_reduce_only = False
    bot.om.place_order = AsyncMock(return_value="should-not-place")
    bot.ob_manager.get_best_bid = MagicMock(return_value=(45, 10))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(55, 10))

    # Passive single-sided ASK exit (is_hedge=True, is_reduce_only=False) must still be gated
    bot._last_order_error_time = time.time()
    asyncio.run(bot._update_quotes(None, 55))
    bot.om.place_order.assert_not_called()

    # If a fill arrives while awaiting reconcile_resting_orders(), quote update must defer
    bot._last_order_error_time = time.time() - 10.0

    async def fake_reconcile_with_fill(**kwargs):
        bot.inv_manager._fill_count += 1
        bot.inv_manager.positions["KXTEST-PASSIVE"] = 5
        return 0

    bot.om.reconcile_resting_orders = AsyncMock(side_effect=fake_reconcile_with_fill)
    asyncio.run(bot._update_quotes(44, 56))
    bot.om.reconcile_resting_orders.assert_awaited_once()
    bot.om.place_order.assert_not_called()


def test_main_wakes_immediately_on_global_stop_event_and_preserves_non_slot_pnl():
    """Global stop event wakes main.py while slot tasks are still running, halting all slots."""
    import main as main_module

    created_bots = []

    class FakeTracker:
        def __init__(self, markets_map):
            self.markets = {k: True for k in markets_map}
            self._summaries = markets_map

        def get_market_summary(self, ticker):
            return self._summaries.get(
                ticker,
                {"realized_pnl_cents": 0.0, "unrealized_pnl_cents": 0.0, "total_pnl_cents": 0.0, "total_fees_cents": 0.0},
            )

    class FakeBot:
        def __init__(self, ticker, **kwargs):
            self.ticker = ticker
            self.shard0_reserve_dollars = kwargs.get("shard0_reserve_dollars", 1.0)
            self._global_stop_loss_triggered = False
            self._global_stop_event = None
            self.om = MagicMock()
            self.om.rate_limiter = MagicMock()
            self.om.portfolio_rate_limiter = MagicMock()
            self.om._balance_cache = {}
            self.om._balance_cache_ttl = 5.0
            self.om.sync_and_recover_state = AsyncMock()
            self.inv_manager = MagicMock()
            if ticker == "KXGAME-A":
                # Include a closed non-slot market C at -400c on the initial primary tracker
                self.inv_manager.pnl_tracker = FakeTracker({
                    "KXGAME-A": {"realized_pnl_cents": 0.0, "unrealized_pnl_cents": 0.0, "total_pnl_cents": 0.0, "total_fees_cents": 0.0},
                    "KXNONSLOT-C": {"realized_pnl_cents": -400.0, "unrealized_pnl_cents": 0.0, "total_pnl_cents": -400.0, "total_fees_cents": 0.0},
                })
            elif ticker == "KXGAME-B":
                self.inv_manager.pnl_tracker = FakeTracker({
                    "KXGAME-B": {"realized_pnl_cents": -200.0, "unrealized_pnl_cents": 0.0, "total_pnl_cents": -200.0, "total_fees_cents": 0.0},
                })
            else:
                self.inv_manager.pnl_tracker = FakeTracker({
                    ticker: {"realized_pnl_cents": 0.0, "unrealized_pnl_cents": 0.0, "total_pnl_cents": 0.0, "total_fees_cents": 0.0},
                })
            self.inv_manager.reconcile_dirty_spool = AsyncMock(return_value=True)
            self.stopped = False
            self.stop_requested = False
            self._hold = asyncio.Event()
            created_bots.append(self)

        async def start(self):
            if self.ticker == "KXGAME-A":
                # Complete normally first so primary bot rotates to KXGAME-R1; non-slot C (-400c) must persist
                return
            if self.ticker == "KXGAME-R1":
                # Simulate KXGAME-B losing another 400c (to -600c) after A was replaced
                bot_b = next(b for b in created_bots if b.ticker == "KXGAME-B")
                bot_b.inv_manager.pnl_tracker._summaries["KXGAME-B"]["realized_pnl_cents"] = -600.0
                bot_b.inv_manager.pnl_tracker._summaries["KXGAME-B"]["total_pnl_cents"] = -600.0
                # Verify pooled PnL still includes non-slot C (-400c) + B (-600c) = -1000c
                pooled = self.inv_manager._global_pnl_provider()
                assert pooled["total_pnl_cents"] == pytest.approx(-1000.0)
                # Latch global stop without exiting the task -> global_stop_event must wake main.py immediately
                self._global_stop_loss_triggered = True
                if self._global_stop_event is not None:
                    self._global_stop_event.set()
            await self._hold.wait()

        def request_stop(self):
            self.stop_requested = True
            self._hold.set()

        async def stop(self):
            self.stopped = True
            return True

    with (
        patch("config.MAX_CONCURRENT_MARKETS", 2),
        patch("config.MAX_SESSION_LOSS_CENTS", 900),
        patch("main.AvellanedaStoikovBot", side_effect=FakeBot),
        patch("main.KillSwitch", return_value=MagicMock(trigger=AsyncMock(), trigger_synchronous=MagicMock())),
        patch("main._rebalance_shards_on_startup", new=AsyncMock()),
        patch("main._reconcile_all_existing_spools", new=AsyncMock()),
        patch("utils.market_discovery.discover_active_markets_async", new=AsyncMock(return_value=["KXGAME-A", "KXGAME-B"])),
        patch("utils.market_discovery.discover_active_market_async", new=AsyncMock(return_value="KXGAME-R1")),
        patch("utils.market_discovery.get_market_exchange_index", return_value=3),
    ):
        asyncio.run(main_module.main())

    assert [b.ticker for b in created_bots] == ["KXGAME-A", "KXGAME-B", "KXGAME-R1"]
    assert all(b.stopped for b in created_bots)
    assert all(b.stop_requested for b in created_bots)


def test_pooled_unrealized_losses_across_four_bots_trip_global_stop_loss():
    """Four concurrent bots each down $8.40 unrealized ($33.60 total) must trip the $9.00 stop-loss."""
    tickers = [f"KXGAME-{i}" for i in range(4)]
    bots = []
    for t in tickers:
        b = AvellanedaStoikovBot(ticker=t, auto_rotate=False)
        b.max_session_loss_cents = 900
        b.inv_manager.positions[t] = 42
        # Seed long 42 @ 60c, current mid 40c -> unrealized = -20c * 42 = -840c (-$8.40)
        b.inv_manager.pnl_tracker.seed_initial_inventory(t, 42, cost_basis_cents=60.0)
        b.inv_manager.pnl_tracker.update_mid_price(t, 40.0)
        b.ob_manager.get_best_bid = MagicMock(return_value=(39, 100))
        b.ob_manager.get_best_ask = MagicMock(return_value=(41, 100))
        b.liquidate_inventory = AsyncMock(return_value=True)
        b._cancel_all_quotes = AsyncMock(return_value=True)
        bots.append(b)

    def pooled_summary():
        realized = sum(b.inv_manager.pnl_tracker.get_market_summary(b.ticker)["realized_pnl_cents"] for b in bots)
        unrealized = sum(b.inv_manager.pnl_tracker.get_market_summary(b.ticker)["unrealized_pnl_cents"] for b in bots)
        fees = sum(b.inv_manager.pnl_tracker.get_market_summary(b.ticker)["total_fees_cents"] for b in bots)
        return {
            "realized_pnl_cents": realized,
            "unrealized_pnl_cents": unrealized,
            "total_pnl_cents": realized + unrealized,
            "total_fees_cents": fees,
        }

    for b in bots:
        b.inv_manager._global_pnl_provider = pooled_summary

    assert bots[0].inv_manager.get_global_pnl_summary()["total_pnl_cents"] == pytest.approx(-3360.0)

    with patch("strategy.market_maker.send_alert", new=AsyncMock()):
        asyncio.run(bots[0]._tick())

    assert bots[0]._global_stop_loss_triggered is True


def test_main_multi_market_does_not_respawn_after_global_stop_loss():
    """If a concurrent slot exits with _global_stop_loss_triggered=True, main.py halts all slots without respawning."""
    import main as main_module

    created_bots = []

    class FakeTracker:
        def __init__(self, ticker, realized=0.0, unrealized=0.0):
            self.ticker = ticker
            self.markets = {ticker: True}
            self._realized = realized
            self._unrealized = unrealized

        def get_market_summary(self, ticker):
            return {
                "realized_pnl_cents": self._realized,
                "unrealized_pnl_cents": self._unrealized,
                "total_pnl_cents": self._realized + self._unrealized,
                "total_fees_cents": 0.0,
            }

    class FakeBot:
        def __init__(self, ticker, **kwargs):
            self.ticker = ticker
            self.shard0_reserve_dollars = kwargs.get("shard0_reserve_dollars", 1.0)
            self._global_stop_loss_triggered = False
            self.om = MagicMock()
            self.om.rate_limiter = MagicMock()
            self.om.portfolio_rate_limiter = MagicMock()
            self.om._balance_cache = {}
            self.om._balance_cache_ttl = 5.0
            self.om.sync_and_recover_state = AsyncMock()
            self.inv_manager = MagicMock()
            self.inv_manager.pnl_tracker = FakeTracker(ticker)
            self.inv_manager.reconcile_dirty_spool = AsyncMock(return_value=True)
            self.stopped = False
            self.stop_requested = False
            self._hold = asyncio.Event()
            created_bots.append(self)

        async def start(self):
            if self.ticker == "KXGAME-A":
                self._global_stop_loss_triggered = True
                return
            await self._hold.wait()

        def request_stop(self):
            self.stop_requested = True
            self._hold.set()

        async def stop(self):
            self.stopped = True
            return True

    discover_replacement = AsyncMock(return_value="KXGAME-SHOULD-NOT-SPAWN")

    with (
        patch("config.MAX_CONCURRENT_MARKETS", 2),
        patch("config.MAX_SESSION_LOSS_CENTS", 900),
        patch("main.AvellanedaStoikovBot", side_effect=FakeBot),
        patch("main.KillSwitch", return_value=MagicMock(trigger=AsyncMock(), trigger_synchronous=MagicMock())),
        patch("main._rebalance_shards_on_startup", new=AsyncMock()),
        patch("main._reconcile_all_existing_spools", new=AsyncMock()),
        patch("utils.market_discovery.discover_active_markets_async", new=AsyncMock(return_value=["KXGAME-A", "KXGAME-B"])),
        patch("utils.market_discovery.discover_active_market_async", new=discover_replacement),
        patch("utils.market_discovery.get_market_exchange_index", return_value=3),
    ):
        asyncio.run(main_module.main())

    # Only the 2 initial bots should have been created; NO replacement bot spawned
    assert len(created_bots) == 2
    discover_replacement.assert_not_called()
    assert all(b.stopped for b in created_bots)
    assert all(b.stop_requested for b in created_bots)
