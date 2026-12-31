"""
Unit tests for PR #127:
  1. Fast passive inventory exit (reducing side pulled to fair ± offset, clamped strictly
     passive behind opposing touch, never self-crossing, applied before Kalshi shield).
  2. Tighter reducing-side replace tolerance (`exit_replace_tolerance_dollars`) while preserving
     the standard 1c tolerance on flat/accumulating quotes.
  3. Reduce-only IOC inventory flattening on `session_stop` (single-slot + orchestrator
     sibling slot flattening, deduplicated via `_session_stop_flattened`, fail-closed on
     unconfirmed cancel sweep or stale book).
  4. Config & docker-compose wiring.
"""

from __future__ import annotations

import asyncio
import base64
from decimal import Decimal
import pathlib
from unittest.mock import AsyncMock, MagicMock, patch

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
import pytest

import config
from data.kalshi_anchor_feed import KalshiAnchorQuote
from execution.exchange_gateway import (
    NormalizedBookLevel,
    NormalizedOpenOrder,
    NormalizedOrderResult,
    NormalizedOrderbook,
    NormalizedPosition,
)
from strategy.polymarket_us_market_maker import (
    PolymarketUSBotConfig,
    PolymarketUSMarketMaker,
)
from utils.polymarket_us_discovery import PolymarketUSMarketCandidate


def _make_bot(
    *,
    best_bid: Decimal = Decimal("0.437"),
    best_ask: Decimal = Decimal("0.438"),
    net_position: Decimal = Decimal("0"),
    min_spread_cents: float = 4.0,
    gamma: float = 0.10,
    fast_inventory_exit_enabled: bool = True,
    inventory_exit_offset_cents: float = 0.2,
    inventory_exit_max_loss_cents: float = 1.0,
    replace_tolerance_dollars: Decimal = Decimal("0.01"),
    exit_replace_tolerance_dollars: Decimal = Decimal("0.003"),
    ioc_flatten_slippage_cents: float = 3.0,
    ioc_reconcile_delay_seconds: float = 0.0,
    dry_run: bool = False,
    kalshi_anchor_feed=None,
    max_session_loss_cents: float = 300.0,
) -> PolymarketUSMarketMaker:
    client = MagicMock()
    cfg = PolymarketUSBotConfig(
        market_slug="aec-nba-chi-atl-2026-12-29-v2",
        tick_size=Decimal("0.001"),
        gamma=gamma,
        min_spread_cents=min_spread_cents,
        order_size=Decimal("5"),
        order_dollars=Decimal("5.0"),
        max_position_contracts=Decimal("5"),
        position_tighten_cents=8.0,
        position_stop_loss_cents=12.0,
        max_session_loss_cents=max_session_loss_cents,
        replace_tolerance_dollars=replace_tolerance_dollars,
        fast_inventory_exit_enabled=fast_inventory_exit_enabled,
        inventory_exit_offset_cents=inventory_exit_offset_cents,
        inventory_exit_max_loss_cents=inventory_exit_max_loss_cents,
        exit_replace_tolerance_dollars=exit_replace_tolerance_dollars,
        ioc_flatten_slippage_cents=ioc_flatten_slippage_cents,
        ioc_reconcile_delay_seconds=ioc_reconcile_delay_seconds,
        microprice_enabled=False,
        l2_imbalance_levels=0,
        markout_adaptive_spread_enabled=False,
        kalshi_anchor_enabled=kalshi_anchor_feed is not None,
        kalshi_anchor_shadow_mode=False,
        kalshi_shield_enabled=kalshi_anchor_feed is not None,
        kalshi_shield_widen_cents=0.6,
        kalshi_shield_pull_cents=1.0,
        kalshi_shield_buffer_cents=1.0,
        dry_run=dry_run,
    )
    bot = PolymarketUSMarketMaker(client, cfg, kalshi_anchor_feed=kalshi_anchor_feed)
    bot.hydrated_balance = True
    bot.hydrated_positions = True
    bot.net_position = net_position
    bot.available_dollars = Decimal("20.0")
    bot.total_equity_dollars = Decimal("20.0")
    bot.orderbook = NormalizedOrderbook(
        venue="polymarket_us",
        market_id=cfg.market_slug,
        bids=[NormalizedBookLevel(best_bid, Decimal("100"))],
        asks=[NormalizedBookLevel(best_ask, Decimal("100"))],
    )
    import time
    now_m = time.monotonic()
    bot._last_bid_update_mono = now_m
    bot._last_ask_update_mono = now_m
    return bot


class TestFastPassiveInventoryExit:
    def test_long_inventory_pulls_closing_ask_to_passive_fair_plus_offset(self):
        # Exact Dec 29 CHI-ATL scenario: long 5 @ 41.8c, book rallied to 0.437/0.438 (mid=43.75c),
        # min_spread=4.0c. Without fast exit, ask rests far behind at 0.453; WITH fast exit
        # (offset=0.2c), ask pulls immediately to ceil_tick(43.75 + 0.2) = $0.440 (passive > 0.437).
        bot_fast = _make_bot(net_position=Decimal("5"), fast_inventory_exit_enabled=True)
        bot_slow = _make_bot(net_position=Decimal("5"), fast_inventory_exit_enabled=False)

        f_bid, f_ask, f_bqty, f_aqty, f_mode = bot_fast.compute_target_quotes()
        _s_bid, s_ask, _, _, _ = bot_slow.compute_target_quotes()

        assert f_mode == "normal"
        assert f_bid is None and f_bqty == Decimal("0")  # at max_position=5 long
        assert f_ask == Decimal("0.440")
        assert f_ask > Decimal("0.437")  # strictly passive behind best_bid
        assert f_aqty == Decimal("5")
        assert s_ask is not None and s_ask > Decimal("0.450")  # old laggy exit was >1.2c worse

    def test_short_inventory_pulls_closing_bid_to_passive_fair_minus_offset_without_self_cross(self):
        # Short -3 (below max_position=5 so both sides quote): reducing BID pulls to
        # floor_tick(50.05 - 0.2) = $0.498 (passive < best_ask 0.501), never crossing ask.
        bot = _make_bot(
            best_bid=Decimal("0.500"),
            best_ask=Decimal("0.501"),
            net_position=Decimal("-3"),
            fast_inventory_exit_enabled=True,
            inventory_exit_offset_cents=0.2,
        )
        bid_px, ask_px, bid_qty, ask_qty, mode = bot.compute_target_quotes()
        assert mode == "normal"
        assert bid_px == Decimal("0.498")
        assert bid_px < Decimal("0.501")
        assert bid_qty == Decimal("5")
        assert ask_px is not None and ask_px > bid_px and ask_qty == Decimal("2")

        # When flat, fast exit has zero effect (symmetric 4.0c spread around 50.05c -> 0.480 / 0.521)
        bot_flat = _make_bot(
            best_bid=Decimal("0.500"),
            best_ask=Decimal("0.501"),
            net_position=Decimal("0"),
            fast_inventory_exit_enabled=True,
        )
        fb, fa, _, _, _ = bot_flat.compute_target_quotes()
        assert fb == Decimal("0.480")
        assert fa == Decimal("0.521")

    def test_fast_exit_max_loss_floor_prevents_panic_chasing_adverse_spikes_while_taking_profits(self):
        # Long 5 @ 60.0c with 5.0c spread and max_loss_cents=1.0:
        # 1. Book dips -2.0c to 58.0c (1-second NBA spike): fast-exit MUST floor ask at 59.0c
        #    (entry 60.0c - 1.0c), NOT chase down to 58.2c.
        bot_long = _make_bot(
            best_bid=Decimal("0.580"),
            best_ask=Decimal("0.581"),
            net_position=Decimal("5"),
            min_spread_cents=5.0,
            inventory_exit_offset_cents=0.2,
            inventory_exit_max_loss_cents=1.0,
        )
        bot_long.pnl_tracker.record_fill(bot_long.market_slug, "buy", "yes", 5.0, 60.0, 0.0)
        _, ask_dip, _, _, mode_dip = bot_long.compute_target_quotes()
        assert mode_dip == "normal"
        assert ask_dip == Decimal("0.590")

        # 2. Book rallies +2.0c to 62.0c (in profit): fast-exit pulls ask to 62.3c (fair 62.05 + 0.2)
        #    instead of resting a full half-spread away at 64.5c.
        bot_long.orderbook = NormalizedOrderbook(
            venue="polymarket_us",
            market_id=bot_long.market_slug,
            bids=[NormalizedBookLevel(Decimal("0.620"), Decimal("100"))],
            asks=[NormalizedBookLevel(Decimal("0.621"), Decimal("100"))],
        )
        _, ask_rally, _, _, mode_rally = bot_long.compute_target_quotes()
        assert mode_rally == "normal"
        assert ask_rally == Decimal("0.623")

        # Short -5 @ 65.1c with 5.0c spread and max_loss_cents=1.0:
        # 3. Book spikes +2.4c against us to 67.5c: fast-exit MUST cap bid at 66.1c (entry + 1.0c),
        #    NOT chase up to 67.3c.
        bot_short = _make_bot(
            best_bid=Decimal("0.675"),
            best_ask=Decimal("0.676"),
            net_position=Decimal("-5"),
            min_spread_cents=5.0,
            inventory_exit_offset_cents=0.2,
            inventory_exit_max_loss_cents=1.0,
        )
        bot_short.pnl_tracker.record_fill(bot_short.market_slug, "sell", "yes", 5.0, 65.1, 0.0)
        bid_spike, _, _, _, mode_spike = bot_short.compute_target_quotes()
        assert mode_spike == "normal"
        assert bid_spike == Decimal("0.661")

        # 4. Book drops +2.1c in our favor to 63.0c: fast-exit pulls bid to 62.8c immediately.
        bot_short.orderbook = NormalizedOrderbook(
            venue="polymarket_us",
            market_id=bot_short.market_slug,
            bids=[NormalizedBookLevel(Decimal("0.630"), Decimal("100"))],
            asks=[NormalizedBookLevel(Decimal("0.631"), Decimal("100"))],
        )
        bid_drop, _, _, _, mode_drop = bot_short.compute_target_quotes()
        assert mode_drop == "normal"
        assert bid_drop == Decimal("0.628")

        # 5. Larger normal-mode adverse move where base A-S quote itself would fall below
        #    entry - max_loss (long) or rise above entry + max_loss (short): merged closing
        #    quote MUST still respect the entry loss bound (PR #128 Comment 1).
        bot_long_big = _make_bot(
            best_bid=Decimal("0.555"),
            best_ask=Decimal("0.556"),
            net_position=Decimal("5"),
            min_spread_cents=5.0,
            inventory_exit_offset_cents=0.2,
            inventory_exit_max_loss_cents=1.0,
        )
        bot_long_big.pnl_tracker.record_fill(bot_long_big.market_slug, "buy", "yes", 5.0, 60.0, 0.0)
        _, ask_big, _, _, mode_big = bot_long_big.compute_target_quotes()
        assert mode_big == "normal"
        assert ask_big == Decimal("0.590")  # clamped >= 60.0c - 1.0c (NOT 57.6c)

        bot_short_big = _make_bot(
            best_bid=Decimal("0.645"),
            best_ask=Decimal("0.646"),
            net_position=Decimal("-5"),
            min_spread_cents=5.0,
            inventory_exit_offset_cents=0.2,
            inventory_exit_max_loss_cents=1.0,
        )
        bot_short_big.pnl_tracker.record_fill(bot_short_big.market_slug, "sell", "yes", 5.0, 60.0, 0.0)
        bid_big, _, _, _, mode_sbig = bot_short_big.compute_target_quotes()
        assert mode_sbig == "normal"
        assert bid_big == Decimal("0.610")  # clamped <= 60.0c + 1.0c (NOT 62.5c)

    def test_kalshi_stale_side_shield_still_ratchets_fast_exit_on_favorable_kalshi_jump(self):
        feed = MagicMock()
        # PM-US mid=43.75c, Kalshi jumped +2.0c to 45.75c while we are LONG 5:
        # Fast exit runs BEFORE shield, then shield ratchets our exit ASK up to >= ceil_tick(45.75 + 1.0) = $0.468
        import time
        now_m = time.monotonic()
        feed.get_quote.return_value = KalshiAnchorQuote(
            kalshi_ticker="KXNBAGAME-26DEC29CHIATL-CHI",
            pm_slug="aec-nba-chi-atl-2026-12-29-v2",
            target_is_long=True,
            best_bid_cents=45.25,
            best_ask_cents=46.25,
            best_bid_size=100.0,
            best_ask_size=100.0,
            mid_cents=45.75,
            microprice_cents=45.75,
            spread_cents=1.0,
            updated_mono=now_m,
        )
        bot = _make_bot(
            best_bid=Decimal("0.437"),
            best_ask=Decimal("0.438"),
            net_position=Decimal("5"),
            kalshi_anchor_feed=feed,
        )
        bot._last_bid_update_mono = now_m
        bot._last_ask_update_mono = now_m
        _, ask_px, _, ask_qty, mode = bot.compute_target_quotes(now_mono=now_m)
        assert mode == "normal"
        assert ask_qty == Decimal("5")
        assert ask_px == Decimal("0.468")

    @pytest.mark.asyncio
    async def test_sync_side_uses_tighter_tolerance_only_on_reducing_side(self):
        gw = MagicMock()
        gw.cancel_order.return_value = True
        gw.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id="aec-nba-chi-atl-2026-12-29-v2",
            client_order_id="cid-new",
            order_id="ord-new",
            status="resting",
            filled_quantity=Decimal("0"),
            remaining_quantity=Decimal("5"),
        )
        bot = _make_bot(
            net_position=Decimal("0"),
            replace_tolerance_dollars=Decimal("0.01"),
            exit_replace_tolerance_dollars=Decimal("0.003"),
        )
        bot.gateway = gw
        bot.private_ws = MagicMock(is_connected=True, connect_epoch=1)
        bot._last_synced_private_epoch = 1
        bot.active_ask_id = "ord-1"
        bot.active_ask_price = Decimal("0.445")
        bot.active_ask_qty = Decimal("5")

        # While FLAT: 0.5c move (< 1.0c tolerance) does NOT cancel/replace
        await bot._sync_side("sell", Decimal("0.440"), Decimal("5"))
        gw.cancel_order.assert_not_called()
        gw.place_order.assert_not_called()

        # While LONG (+5): same 0.5c move on reducing SELL (>= 0.3c exit tolerance) DOES replace!
        bot.net_position = Decimal("5")
        await bot._sync_side("sell", Decimal("0.440"), Decimal("5"))
        gw.cancel_order.assert_called_once_with("ord-1", bot.market_slug)
        gw.place_order.assert_called_once()
        assert bot.active_ask_price == Decimal("0.440")

    @pytest.mark.asyncio
    async def test_sync_side_zero_exit_tolerance_preserves_unchanged_quote_and_replaces_any_move(self):
        gw = MagicMock()
        gw.cancel_order.return_value = True
        gw.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id="aec-nba-chi-atl-2026-12-29-v2",
            client_order_id="cid-new",
            order_id="ord-new",
            status="resting",
            filled_quantity=Decimal("0"),
            remaining_quantity=Decimal("5"),
        )
        bot = _make_bot(
            net_position=Decimal("5"),
            replace_tolerance_dollars=Decimal("0.01"),
            exit_replace_tolerance_dollars=Decimal("0"),
        )
        bot.gateway = gw
        bot.private_ws = MagicMock(is_connected=True, connect_epoch=1)
        bot._last_synced_private_epoch = 1
        bot.active_ask_id = "ord-1"
        bot.active_ask_price = Decimal("0.440")
        bot.active_ask_qty = Decimal("5")

        # Identical target price with zero tolerance must preserve resting order (no cancel/replace churn)
        await bot._sync_side("sell", Decimal("0.440"), Decimal("5"))
        gw.cancel_order.assert_not_called()
        gw.place_order.assert_not_called()

        # Any non-zero tick move (even 0.1c) with zero exit tolerance replaces immediately
        await bot._sync_side("sell", Decimal("0.439"), Decimal("5"))
        gw.cancel_order.assert_called_once_with("ord-1", bot.market_slug)
        gw.place_order.assert_called_once()
        assert bot.active_ask_price == Decimal("0.439")


class TestSessionStopInventoryFlattening:
    @pytest.mark.asyncio
    async def test_session_stop_sweeps_and_flattens_open_position_once_via_reduce_only_ioc(self):
        bot = _make_bot(net_position=Decimal("5"), max_session_loss_cents=300.0)
        bot.pnl_tracker.record_fill(bot.market_slug, "buy", "yes", 5.0, 41.8, 0.0)
        # Seed realized loss of -310c to breach -300c session stop
        bot.pnl_tracker.get_or_create_market("other-mkt").realized_pnl_cents = -310.0

        bot.gateway = MagicMock()
        # First REST refresh confirms 5 YES open; post-IOC REST refresh confirms venue flat (0)
        bot.gateway.get_positions.side_effect = [
            [
                NormalizedPosition(
                    venue="polymarket_us",
                    market_id=bot.market_slug,
                    net_quantity=Decimal("5"),
                )
            ],
            [],
        ]
        bot.gateway.get_orderbook.return_value = bot.orderbook
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-ioc",
            order_id="ord-ioc",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        bot._drain_and_sweep = AsyncMock(return_value=True)
        bot.private_ws = None
        bot._last_reconcile_mono = 1e12  # skip periodic reconcile

        with patch("strategy.polymarket_us_market_maker.send_alert", new_callable=AsyncMock) as mock_alert:
            mode = await bot.execute_quote_cycle()

        assert mode == "session_stop"
        assert bot._session_stop_triggered is True
        assert bot._session_stop_flattened is True
        assert bot.net_position == Decimal("0")
        bot._drain_and_sweep.assert_awaited_once_with(reason="session_stop")
        bot.gateway.place_order.assert_called_once()
        req = bot.gateway.place_order.call_args[0][0]
        assert req.action == "sell"
        assert req.price_dollars == Decimal("0.407")  # best_bid (0.437) - 3.0c IOC slippage buffer
        assert req.quantity == Decimal("5")
        assert req.time_in_force == "ioc"
        assert req.post_only is False
        assert req.reduce_only is True
        assert "flatten:" in mock_alert.call_args[0][0]

        # Calling flatten_position_on_halt afterwards must NOT double-submit IOC
        res2 = await bot.flatten_position_on_halt(reason="session_stop")
        assert res2 == "already_flattened"
        assert bot.gateway.place_order.call_count == 1

    @pytest.mark.asyncio
    async def test_session_stop_refuses_ioc_when_cancel_sweep_unconfirmed_or_book_stale(self):
        # 1. Unconfirmed cancel sweep -> fail-closed RuntimeError, NO IOC submitted
        bot_unc = _make_bot(net_position=Decimal("5"), max_session_loss_cents=300.0)
        bot_unc.pnl_tracker.get_or_create_market("other-mkt").realized_pnl_cents = -350.0
        bot_unc.gateway = MagicMock()
        bot_unc.private_ws = None
        bot_unc._drain_and_sweep = AsyncMock(return_value=False)
        bot_unc._last_reconcile_mono = 1e12

        with patch("strategy.polymarket_us_market_maker.send_alert", new_callable=AsyncMock):
            with pytest.raises(RuntimeError, match="Fail-closed"):
                await bot_unc.execute_quote_cycle()
        bot_unc.gateway.place_order.assert_not_called()

        # 2. Stale orderbook + REST book refresh failure -> sweeps cleanly, skips IOC, stays retryable
        bot_stale = _make_bot(net_position=Decimal("5"), max_session_loss_cents=300.0)
        import time
        stale_t = time.monotonic() - 100.0
        bot_stale._last_bid_update_mono = stale_t
        bot_stale._last_ask_update_mono = stale_t
        bot_stale.pnl_tracker.get_or_create_market("other-mkt").realized_pnl_cents = -350.0
        bot_stale.gateway = MagicMock()
        bot_stale.gateway.get_positions.return_value = [
            NormalizedPosition(
                venue="polymarket_us",
                market_id=bot_stale.market_slug,
                net_quantity=Decimal("5"),
            )
        ]
        bot_stale.gateway.get_orderbook.side_effect = RuntimeError("rest timeout")
        bot_stale.private_ws = None
        bot_stale._drain_and_sweep = AsyncMock(return_value=True)
        bot_stale._last_reconcile_mono = 1e12

        with patch("strategy.polymarket_us_market_maker.send_alert", new_callable=AsyncMock):
            mode = await bot_stale.execute_quote_cycle()
        assert mode == "session_stop"
        assert bot_stale._session_stop_flattened is False
        bot_stale.gateway.place_order.assert_not_called()

        # Once REST book recovers, flatten_position_on_halt CAN still flatten (was NOT latched flattened)
        fresh_book = NormalizedOrderbook(
            venue="polymarket_us",
            market_id=bot_stale.market_slug,
            bids=[NormalizedBookLevel(Decimal("0.435"), Decimal("50"))],
            asks=[NormalizedBookLevel(Decimal("0.436"), Decimal("50"))],
        )
        bot_stale.gateway.get_orderbook.side_effect = None
        bot_stale.gateway.get_orderbook.return_value = fresh_book
        bot_stale.gateway.get_positions.side_effect = [
            [
                NormalizedPosition(
                    venue="polymarket_us",
                    market_id=bot_stale.market_slug,
                    net_quantity=Decimal("5"),
                )
            ],
            [],
        ]
        bot_stale.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot_stale.market_slug,
            client_order_id="cid-recover",
            order_id="ord-recover",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        recover_res = await bot_stale.flatten_position_on_halt(reason="session_stop")
        assert "SELL 5 YES @ $0.405" in recover_res  # 0.435 - 3.0c slippage
        assert bot_stale._session_stop_flattened is True
        assert bot_stale.net_position == Decimal("0")

    @pytest.mark.asyncio
    async def test_flatten_position_on_halt_refreshes_rest_position_and_book_and_retries_partial_fill(self):
        # Local bot thinks it is FLAT (0) and its WS book is stale (WS stopped during halt),
        # but REST reveals a 5-contract fill caught during the cancel sweep!
        # First IOC partially fills 2 @ $0.436 (3 remaining); second IOC fills remaining 3 @ $0.434.
        bot = _make_bot(net_position=Decimal("0"))
        import time
        stale_t = time.monotonic() - 120.0
        bot._last_bid_update_mono = stale_t
        bot._last_ask_update_mono = stale_t
        bot._drain_and_sweep = AsyncMock(return_value=True)
        bot.private_ws = None

        bot.gateway = MagicMock()
        bot.gateway.get_positions.side_effect = [
            [NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))],
            [NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("3"))],
            [],
        ]
        bot.gateway.get_orderbook.side_effect = [
            NormalizedOrderbook(
                venue="polymarket_us",
                market_id=bot.market_slug,
                bids=[NormalizedBookLevel(Decimal("0.436"), Decimal("2"))],
                asks=[NormalizedBookLevel(Decimal("0.437"), Decimal("50"))],
            ),
            NormalizedOrderbook(
                venue="polymarket_us",
                market_id=bot.market_slug,
                bids=[NormalizedBookLevel(Decimal("0.434"), Decimal("50"))],
                asks=[NormalizedBookLevel(Decimal("0.436"), Decimal("50"))],
            ),
        ]
        bot.gateway.place_order.side_effect = [
            NormalizedOrderResult(
                venue="polymarket_us",
                market_id=bot.market_slug,
                client_order_id="cid-p1",
                order_id="ord-p1",
                status="cancelled",
                filled_quantity=Decimal("2"),
                remaining_quantity=Decimal("3"),
            ),
            NormalizedOrderResult(
                venue="polymarket_us",
                market_id=bot.market_slug,
                client_order_id="cid-p2",
                order_id="ord-p2",
                status="filled",
                filled_quantity=Decimal("3"),
                remaining_quantity=Decimal("0"),
            ),
        ]

        res = await bot.flatten_position_on_halt(reason="session_stop", max_attempts=3)
        assert "SELL 3 YES @ $0.374" in res  # attempt 2 escalates slippage to 6.0c (0.434 - 0.060)
        assert bot._session_stop_flattened is True
        assert bot.net_position == Decimal("0")
        assert bot.gateway.place_order.call_count == 2
        req1 = bot.gateway.place_order.call_args_list[0][0][0]
        req2 = bot.gateway.place_order.call_args_list[1][0][0]
        assert req1.quantity == Decimal("5") and req1.price_dollars == Decimal("0.406")  # 0.436 - 3c
        assert req2.quantity == Decimal("3") and req2.price_dollars == Decimal("0.374")  # 0.434 - 6c

    @pytest.mark.asyncio
    async def test_flatten_position_on_halt_reconciles_async_unknown_ioc_and_escalates_slippage(self):
        # Empirically observed Polymarket US IOC behavior: HTTP 200 returns {"id": ..., "executions": []}
        # which maps to status="unknown" with an order_id.
        # Attempt 1 (SHORT -5, best_ask=0.558 -> BUY @ 0.588 with 3c slippage): async ack, REST shows
        # order NOT open and position STILL -5 (expired unfilled) -> MUST NOT wedge ambiguous latch!
        # Attempt 2 (best_ask=0.590 -> BUY @ 0.650 with 6c escalated slippage): async ack, REST shows
        # order NOT open and position now 0 -> resolves filled and marks _session_stop_flattened=True!
        bot = _make_bot(net_position=Decimal("-5"), ioc_flatten_slippage_cents=3.0)
        bot._drain_and_sweep = AsyncMock(return_value=True)
        bot.private_ws = None
        bot.gateway = MagicMock()
        bot.gateway.get_open_orders.return_value = []
        # Authoritative GET /v1/order confirms ord-a1 expired unfilled (0 fills), permitting safe retry
        bot.gateway.get_order.side_effect = [
            NormalizedOrderResult(
                venue="polymarket_us",
                market_id=bot.market_slug,
                order_id="ord-a1",
                client_order_id="cid-a1",
                status="rejected",
                filled_quantity=Decimal("0"),
                remaining_quantity=Decimal("0"),
            ),
            NormalizedOrderResult(
                venue="polymarket_us",
                market_id=bot.market_slug,
                order_id="ord-a2",
                client_order_id="cid-a2",
                status="filled",
                filled_quantity=Decimal("5"),
                remaining_quantity=Decimal("0"),
            ),
        ]
        bot.gateway.get_orderbook.side_effect = [
            NormalizedOrderbook(
                venue="polymarket_us",
                market_id=bot.market_slug,
                bids=[NormalizedBookLevel(Decimal("0.557"), Decimal("50"))],
                asks=[NormalizedBookLevel(Decimal("0.558"), Decimal("50"))],
            ),
            NormalizedOrderbook(
                venue="polymarket_us",
                market_id=bot.market_slug,
                bids=[NormalizedBookLevel(Decimal("0.589"), Decimal("50"))],
                asks=[NormalizedBookLevel(Decimal("0.590"), Decimal("50"))],
            ),
        ]
        bot.gateway.get_positions.side_effect = [
            [NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("-5"))],
            [NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("-5"))],
            [NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("-5"))],
            [],
            [],
        ]
        bot.gateway.place_order.side_effect = [
            NormalizedOrderResult(
                venue="polymarket_us",
                market_id=bot.market_slug,
                client_order_id="cid-a1",
                order_id="ord-a1",
                status="unknown",
            ),
            NormalizedOrderResult(
                venue="polymarket_us",
                market_id=bot.market_slug,
                client_order_id="cid-a2",
                order_id="ord-a2",
                status="unknown",
            ),
        ]

        res = await bot.flatten_position_on_halt(reason="session_stop", max_attempts=3)
        assert "reconciled_flat" in res
        assert bot._session_stop_flattened is True
        assert bot._ambiguous_order_latch is False
        assert bot.net_position == Decimal("0")
        assert bot.gateway.place_order.call_count == 2
        req1 = bot.gateway.place_order.call_args_list[0][0][0]
        req2 = bot.gateway.place_order.call_args_list[1][0][0]
        assert req1.action == "buy" and req1.price_dollars == Decimal("0.588")
        assert req2.action == "buy" and req2.price_dollars == Decimal("0.650")

    @pytest.mark.asyncio
    async def test_async_unknown_ioc_latches_ambiguous_if_order_still_open_or_missing_order_id(self):
        # Case 1: order_id unexpectedly appears in open orders -> MUST latch ambiguous and refuse retry
        bot1 = _make_bot(net_position=Decimal("5"))
        bot1._drain_and_sweep = AsyncMock(return_value=True)
        bot1.private_ws = None
        bot1.gateway = MagicMock()
        bot1.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot1.market_slug, net_quantity=Decimal("5"))
        ]
        bot1.gateway.get_orderbook.return_value = bot1.orderbook
        bot1.gateway.get_open_orders.return_value = [
            NormalizedOpenOrder(
                venue="polymarket_us",
                market_id=bot1.market_slug,
                order_id="ord-stuck",
                client_order_id="cid-stuck",
                action="sell",
                side="yes",
                price_dollars=Decimal("0.407"),
                quantity=Decimal("5"),
                remaining_quantity=Decimal("5"),
                status="resting",
            )
        ]
        bot1.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot1.market_slug,
            client_order_id="cid-stuck",
            order_id="ord-stuck",
            status="unknown",
        )
        res1 = await bot1.flatten_position_on_halt(reason="session_stop", max_attempts=3)
        assert "still_open" in res1
        assert bot1._ambiguous_order_latch is True
        assert bot1._session_stop_flattened is False
        assert bot1.gateway.place_order.call_count == 1

        # Case 2: status="unknown" with order_id=None (HTTP 5xx / transport ambiguity) -> MUST latch ambiguous
        bot2 = _make_bot(net_position=Decimal("5"))
        bot2._drain_and_sweep = AsyncMock(return_value=True)
        bot2.private_ws = None
        bot2.gateway = MagicMock()
        bot2.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot2.market_slug, net_quantity=Decimal("5"))
        ]
        bot2.gateway.get_orderbook.return_value = bot2.orderbook
        bot2.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot2.market_slug,
            client_order_id="cid-500",
            order_id=None,
            status="unknown",
        )
        res2 = await bot2.flatten_position_on_halt(reason="session_stop", max_attempts=3)
        assert "status=unknown" in res2
        assert bot2._ambiguous_order_latch is True
        assert bot2._session_stop_flattened is False
        assert bot2.gateway.place_order.call_count == 1

    @pytest.mark.asyncio
    async def test_reconcile_async_ioc_outcome_defensive_branches(self):
        # 1. Non-zero reconcile delay + get_open_orders exception -> fail closed
        bot = _make_bot(net_position=Decimal("5"), ioc_reconcile_delay_seconds=0.001)
        bot.gateway = MagicMock()
        bot.gateway.get_open_orders.side_effect = RuntimeError("open orders timeout")
        code, note = await bot._reconcile_async_ioc_outcome("ord-1", Decimal("5"), 1, "base")
        assert code == "unknown" and "open_order_check_failed" in note
        assert bot._ambiguous_order_latch is True

        # 2. get_open_orders clear, but REST position refresh fails -> fail closed
        bot._ambiguous_order_latch = False
        bot.gateway.get_open_orders.side_effect = None
        bot.gateway.get_open_orders.return_value = []
        bot.gateway.get_positions.side_effect = RuntimeError("positions timeout")
        code, note = await bot._reconcile_async_ioc_outcome("ord-2", Decimal("5"), 1, "base")
        assert code == "unknown" and "pos_reconcile_failed" in note
        assert bot._ambiguous_order_latch is True

        # 3. Unexpected sign reversal (+5 -> -2) -> fail closed
        bot._ambiguous_order_latch = False
        bot.net_position = Decimal("5")
        bot.gateway.get_positions.side_effect = None
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("-2"))
        ]
        code, note = await bot._reconcile_async_ioc_outcome("ord-3", Decimal("5"), 1, "base")
        assert code == "unknown" and "unexpected_reversal" in note
        assert bot._ambiguous_order_latch is True

        # 4. Async partial fill (+5 -> +2) with authoritative terminal order status -> partial WITHOUT latching
        bot._ambiguous_order_latch = False
        bot.net_position = Decimal("5")
        bot.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            order_id="ord-4",
            client_order_id="cid-4",
            status="partial",
            filled_quantity=Decimal("3"),
            remaining_quantity=Decimal("0"),
        )
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("2"))
        ]
        code, note = await bot._reconcile_async_ioc_outcome("ord-4", Decimal("5"), 1, "base")
        assert code == "partial" and "reconciled_partial" in note
        assert bot._ambiguous_order_latch is False
        assert bot.net_position == Decimal("2")

    @pytest.mark.asyncio
    async def test_stale_rest_position_after_filled_async_ioc_does_not_submit_second_ioc(self):
        # PR #128 Comment 2: IOC filled on venue (get_order confirms filled=5), get_open_orders is empty,
        # but REST get_positions() lags and still returns 5 contracts -> MUST fail closed (ambiguous latch)
        # and MUST NOT submit a second IOC that could reverse the position!
        bot = _make_bot(net_position=Decimal("5"))
        bot._drain_and_sweep = AsyncMock(return_value=True)
        bot.private_ws = None
        bot.gateway = MagicMock()
        bot.gateway.get_open_orders.return_value = []
        bot.gateway.get_orderbook.return_value = bot.orderbook
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))
        ]
        bot.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            order_id="ord-filled-stale",
            client_order_id="cid-fs",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-fs",
            order_id="ord-filled-stale",
            status="unknown",
        )

        res = await bot.flatten_position_on_halt(reason="session_stop", max_attempts=3)
        assert "stale_position_after_fill" in res
        assert bot._ambiguous_order_latch is True
        assert bot._session_stop_flattened is False
        assert bot.gateway.place_order.call_count == 1  # NO duplicate IOC submitted!

    @pytest.mark.asyncio
    async def test_session_stop_does_not_trust_ws_local_zero_without_post_ioc_rest_confirmation(self):
        # PR #128 Comment 3: REST initially confirms 5; during book refresh a delayed WS position frame
        # drops local net_position to 3; IOC sells 3 (filled) and WS execution drops local net_position to 0
        # while venue still holds 2. Loop MUST re-check REST (discovering 2) and submit [3, 2]!
        bot = _make_bot(net_position=Decimal("5"))
        bot._drain_and_sweep = AsyncMock(return_value=True)
        bot.private_ws = None
        bot.gateway = MagicMock()

        venue_pos = [Decimal("5")]

        def _get_positions():
            if venue_pos[0] == Decimal("0"):
                return []
            return [NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=venue_pos[0])]

        book_calls = [0]

        def _get_orderbook(_slug):
            book_calls[0] += 1
            if book_calls[0] == 1:
                # Delayed private WS position frame lowers local inventory 5 -> 3 right before IOC sizing
                bot.net_position = Decimal("3")
            return bot.orderbook

        submitted_qtys = []

        def _place_order(req):
            submitted_qtys.append(req.quantity)
            venue_pos[0] -= req.quantity
            # Simulate pre-ack private WS fill subtracting filled qty from local net_position (3 -> 0)
            bot.net_position -= req.quantity
            return NormalizedOrderResult(
                venue="polymarket_us",
                market_id=bot.market_slug,
                client_order_id="cid",
                order_id=f"ord-{len(submitted_qtys)}",
                status="filled",
                filled_quantity=req.quantity,
                remaining_quantity=Decimal("0"),
            )

        bot.gateway.get_positions.side_effect = _get_positions
        bot.gateway.get_orderbook.side_effect = _get_orderbook
        bot.gateway.place_order.side_effect = _place_order

        res = await bot.flatten_position_on_halt(reason="session_stop", max_attempts=3)
        assert submitted_qtys == [Decimal("3"), Decimal("2")]
        assert venue_pos[0] == Decimal("0")
        assert bot._session_stop_flattened is True
        assert "SELL 2 YES" in res

    def test_polymarket_us_client_get_order_parses_live_schema(self):
        from execution.polymarket_us_client import PolymarketUSClient

        client = PolymarketUSClient(auth=MagicMock())
        resp_filled = MagicMock(status_code=200)
        resp_filled.json.return_value = {
            "order": {
                "id": "ENC81F8037S0",
                "marketSlug": "aec-nba-phi-pho-2026-12-30-v2",
                "quantity": 5,
                "cumQuantity": 5,
                "leavesQuantity": 0,
                "state": "ORDER_STATE_FILLED",
            }
        }
        resp_canceled = MagicMock(status_code=200)
        resp_canceled.json.return_value = {
            "order": {
                "id": "ENC81QEG17S5",
                "marketSlug": "aec-nba-ny-uta-2026-12-30-v2",
                "quantity": 5,
                "cumQuantity": 0,
                "leavesQuantity": 0,
                "state": "ORDER_STATE_CANCELED",
            }
        }
        resp_open = MagicMock(status_code=200)
        resp_open.json.return_value = {
            "order": {
                "id": "ORD-OPEN",
                "marketSlug": "aec-nba-ny-uta-2026-12-30-v2",
                "quantity": 5,
                "cumQuantity": 1,
                "leavesQuantity": 4,
                "state": "ORDER_STATE_PARTIALLY_FILLED",
            }
        }
        resp_404 = MagicMock(status_code=404)
        resp_canceled_no_cum = MagicMock(status_code=200)
        resp_canceled_no_cum.json.return_value = {
            "order": {
                "id": "ORD-CANC-NOCUM",
                "marketSlug": "aec-nba-ny-uta-2026-12-30-v2",
                "quantity": 5,
                "leavesQuantity": 0,
                "state": "ORDER_STATE_CANCELED",
            }
        }

        client._request = MagicMock(side_effect=[resp_filled, resp_canceled, resp_open, resp_404, resp_canceled_no_cum])
        r1 = client.get_order("ENC81F8037S0")
        assert r1 is not None and r1.status == "filled" and r1.filled_quantity == Decimal("5") and r1.remaining_quantity == Decimal("0")
        r2 = client.get_order("ENC81QEG17S5")
        assert r2 is not None and r2.status == "rejected" and r2.filled_quantity == Decimal("0") and r2.remaining_quantity == Decimal("0")
        r3 = client.get_order("ORD-OPEN")
        assert r3 is not None and r3.status == "resting" and r3.filled_quantity == Decimal("1") and r3.remaining_quantity == Decimal("4")
        assert client.get_order("MISSING") is None
        assert client.get_order("") is None
        r5 = client.get_order("ORD-CANC-NOCUM")
        assert r5 is not None and r5.status == "unknown"

    @pytest.mark.asyncio
    async def test_canceled_order_omitting_cum_qty_with_stale_position_fails_closed_without_retry(self):
        # Follow-up on PR #128 Comment 2: if GET /v1/order/{id} returns ORDER_STATE_CANCELED
        # without cumQuantity (mapped to status="unknown"), reconciliation MUST treat it as
        # inconclusive and fail closed when REST position is stale, submitting NO second IOC.
        from execution.polymarket_us_client import PolymarketUSClient

        client = PolymarketUSClient(auth=MagicMock())
        resp_canceled_no_cum = MagicMock(status_code=200)
        resp_canceled_no_cum.json.return_value = {
            "order": {
                "id": "ord-canc-nocum",
                "marketSlug": "aec-nba-chi-atl-2026-12-29-v2",
                "quantity": 5,
                "leavesQuantity": 0,
                "state": "ORDER_STATE_CANCELED",
            }
        }
        client._request = MagicMock(return_value=resp_canceled_no_cum)

        bot = _make_bot(net_position=Decimal("5"))
        bot._drain_and_sweep = AsyncMock(return_value=True)
        bot.private_ws = None
        bot.gateway = MagicMock()
        bot.gateway.get_open_orders.return_value = []
        bot.gateway.get_orderbook.return_value = bot.orderbook
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))
        ]
        bot.gateway.get_order.side_effect = client.get_order
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-nocum",
            order_id="ord-canc-nocum",
            status="unknown",
        )

        res = await bot.flatten_position_on_halt(reason="session_stop", max_attempts=3)
        assert "order_status_unconfirmed" in res
        assert bot._ambiguous_order_latch is True
        assert bot._session_stop_flattened is False
        assert bot.gateway.place_order.call_count == 1

    @pytest.mark.asyncio
    async def test_flatten_ioc_and_bounded_loop_error_and_exhaustion_branches(self):
        # 1. Ambiguous latch blocks _flatten_open_position_ioc directly
        bot = _make_bot(net_position=Decimal("5"))
        bot.gateway = MagicMock()
        bot._ambiguous_order_latch = True
        code, note = await bot._flatten_open_position_ioc("session_stop")
        assert code == "ambiguous_hold" and note == "blocked_ambiguous_order"

        # 2. Stale book with refresh_book=False skips cleanly
        bot._ambiguous_order_latch = False
        bot._last_bid_update_mono = 0.0
        bot._last_ask_update_mono = 0.0
        code, note = await bot._flatten_open_position_ioc("underwater_stop_loss", refresh_book=False)
        assert code == "skipped_stale_book" and note == "skipped_stale_book"

        # 3. Missing touch (fresh timestamps, empty bids) -> skipped_no_touch
        import time
        now_m = time.monotonic()
        bot._last_bid_update_mono = now_m
        bot._last_ask_update_mono = now_m
        bot.orderbook = NormalizedOrderbook(
            venue="polymarket_us",
            market_id=bot.market_slug,
            bids=[],
            asks=[NormalizedBookLevel(Decimal("0.438"), Decimal("50"))],
        )
        code, note = await bot._flatten_open_position_ioc("underwater_stop_loss", refresh_book=False)
        assert code == "skipped_no_touch" and note == "skipped_no_touch"

        # 4. place_order exception sets _ambiguous_order_latch and returns unknown
        bot.orderbook = NormalizedOrderbook(
            venue="polymarket_us",
            market_id=bot.market_slug,
            bids=[NormalizedBookLevel(Decimal("0.437"), Decimal("50"))],
            asks=[NormalizedBookLevel(Decimal("0.438"), Decimal("50"))],
        )
        bot.gateway.place_order.side_effect = RuntimeError("network boom")
        code, note = await bot._flatten_open_position_ioc("underwater_stop_loss", refresh_book=False)
        assert code == "unknown" and "error=network boom" in note
        assert bot._ambiguous_order_latch is True

        # 5. _flatten_until_flat_ioc returns position_reconcile_failed when REST positions fail
        bot._ambiguous_order_latch = False
        bot.gateway.get_positions.side_effect = RuntimeError("pos err")
        res_pos_err = await bot._flatten_until_flat_ioc(reason="session_stop", max_attempts=2)
        assert res_pos_err == "position_reconcile_failed"
        assert bot._session_stop_flattened is False

        # 6. _flatten_until_flat_ioc exhausts max_attempts on persistent rejections
        bot.gateway.place_order.reset_mock()
        bot.gateway.get_positions.side_effect = None
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))
        ]
        bot.gateway.get_orderbook.return_value = bot.orderbook
        bot.gateway.place_order.side_effect = None
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-rej",
            order_id="ord-rej",
            status="rejected",
            filled_quantity=Decimal("0"),
            remaining_quantity=Decimal("0"),
        )
        res_exh = await bot._flatten_until_flat_ioc(reason="session_stop", max_attempts=2)
        assert res_exh.startswith("incomplete_after_2_attempts")
        assert bot._session_stop_flattened is False
        assert bot.gateway.place_order.call_count == 2

    @pytest.mark.asyncio
    async def test_flatten_position_on_halt_blocks_blind_retry_on_ambiguous_unknown_ioc(self):
        bot = _make_bot(net_position=Decimal("5"))
        bot._drain_and_sweep = AsyncMock(return_value=True)
        bot.private_ws = None
        bot.gateway = MagicMock()
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))
        ]
        bot.gateway.get_orderbook.return_value = bot.orderbook
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-unk",
            order_id="ord-unk",
            status="unknown",
            filled_quantity=Decimal("0"),
            remaining_quantity=Decimal("5"),
        )

        res1 = await bot.flatten_position_on_halt(reason="session_stop", max_attempts=3)
        assert "status=unknown" in res1
        assert bot._ambiguous_order_latch is True
        assert bot._session_stop_flattened is False
        assert bot.gateway.place_order.call_count == 1  # MUST NOT blindly retry ambiguous order

        res2 = await bot.flatten_position_on_halt(reason="session_stop", max_attempts=3)
        assert res2 == "blocked_ambiguous_order"
        assert bot.gateway.place_order.call_count == 1

    @pytest.mark.asyncio
    async def test_flatten_position_on_halt_fails_closed_when_rest_book_refresh_fails_even_with_fresh_cache(self):
        # Cached book is completely fresh (within max_book_age_seconds), but REST get_orderbook fails.
        # Because refresh_book=True is required on halt, the flatten MUST fail closed without falling
        # back to the unverified cached touch, and remain retryable once REST book refresh recovers.
        bot = _make_bot(net_position=Decimal("5"))
        assert bot.is_book_stale() is False
        bot._drain_and_sweep = AsyncMock(return_value=True)
        bot.private_ws = None
        bot.gateway = MagicMock()
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))
        ]
        bot.gateway.get_orderbook.side_effect = RuntimeError("rest book unavailable")

        res_fail = await bot.flatten_position_on_halt(reason="session_stop", max_attempts=3)
        assert res_fail == "skipped_stale_book"
        assert bot._session_stop_flattened is False
        bot.gateway.place_order.assert_not_called()

        # Once REST book refresh succeeds, a subsequent halt flatten submits the IOC at the fresh REST touch
        bot.gateway.get_orderbook.side_effect = None
        bot.gateway.get_orderbook.return_value = NormalizedOrderbook(
            venue="polymarket_us",
            market_id=bot.market_slug,
            bids=[NormalizedBookLevel(Decimal("0.425"), Decimal("50"))],
            asks=[NormalizedBookLevel(Decimal("0.426"), Decimal("50"))],
        )
        bot.gateway.get_positions.side_effect = [
            [NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))],
            [],
        ]
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-ok",
            order_id="ord-ok",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )

        res_ok = await bot.flatten_position_on_halt(reason="session_stop", max_attempts=3)
        assert "SELL 5 YES @ $0.395" in res_ok  # 0.425 - 3.0c slippage
        assert bot._session_stop_flattened is True
        assert bot.net_position == Decimal("0")
        bot.gateway.place_order.assert_called_once()

    @pytest.mark.asyncio
    async def test_orchestrator_flattens_sibling_slot_on_session_stop_and_config_compose_wired(self, monkeypatch):
        import main as main_mod

        compose = (pathlib.Path(__file__).resolve().parents[2] / "docker-compose.yml").read_text(encoding="utf-8")
        pm_section = compose.split("polymarket-bot:", 1)[1].split("recorder:", 1)[0]
        for var in (
            "POLYMARKET_FAST_INVENTORY_EXIT_ENABLED",
            "POLYMARKET_INVENTORY_EXIT_OFFSET_CENTS",
            "POLYMARKET_INVENTORY_EXIT_MAX_LOSS_CENTS",
            "POLYMARKET_EXIT_REPLACE_TOLERANCE_CENTS",
            "POLYMARKET_IOC_FLATTEN_SLIPPAGE_CENTS",
        ):
            assert hasattr(config, var), f"Missing {var} in config.py"
            assert var in pm_section, f"Missing {var} in docker-compose.yml"

        priv = Ed25519PrivateKey.generate()
        secret_b64 = base64.b64encode(
            priv.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption())
        ).decode("ascii")

        monkeypatch.setattr(config, "POLYMARKET_BOT_ENABLED", True)
        monkeypatch.setattr(config, "POLYMARKET_DRY_RUN", False)
        monkeypatch.setattr(config, "POLYMARKET_KEY_ID", "pm-test-key")
        monkeypatch.setattr(config, "POLYMARKET_SECRET_KEY", secret_b64)
        monkeypatch.setattr(config, "POLYMARKET_TARGET_SLUG", "")
        monkeypatch.setattr(config, "POLYMARKET_MAX_CONCURRENT_MARKETS", 2)
        monkeypatch.setattr(config, "POLYMARKET_MAX_SESSION_LOSS_CENTS", 300.0)
        monkeypatch.setattr(config, "POLYMARKET_KALSHI_ANCHOR_ENABLED", False)

        flattened_slugs = []

        class _FakeSlot:
            def __init__(self, client, cfg, **_kwargs):
                self.market_slug = cfg.market_slug
                self.cfg = cfg
                self._stopped = asyncio.Event()
                self._session_stop_triggered = (cfg.market_slug == "slug-tripped")
                self.net_position = Decimal("5") if cfg.market_slug == "slug-sibling" else Decimal("0")

            def request_stop(self):
                self._stopped.set()

            async def drain_inflight_submissions(self, timeout_seconds=None):
                return True

            async def start(self):
                if self.market_slug == "slug-tripped":
                    return None  # immediately exits on session_stop
                await self._stopped.wait()

            async def stop(self):
                self._stopped.set()
                return True

            async def flatten_position_on_halt(self, reason="session_stop"):
                flattened_slugs.append((self.market_slug, reason))
                if self.market_slug == "slug-tripped":
                    return "already_flattened"
                self.net_position = Decimal("0")
                return "submitted reduce-only IOC SELL 5 YES @ $0.437 (status=filled)"

        c1 = PolymarketUSMarketCandidate(slug="slug-tripped", title="T", league="nba")
        c2 = PolymarketUSMarketCandidate(slug="slug-sibling", title="S", league="nba")
        c3 = PolymarketUSMarketCandidate(slug="slug-locally-flat", title="F", league="nba")

        monkeypatch.setattr(config, "POLYMARKET_MAX_CONCURRENT_MARKETS", 3)

        with patch("utils.metrics.start_metrics_server"), \
             patch("main.signal.signal"), \
             patch("utils.alerting.send_alert", new_callable=AsyncMock) as mock_alert, \
             patch("utils.polymarket_us_discovery.discover_polymarket_us_markets", return_value=[c1, c2, c3]), \
             patch("strategy.polymarket_us_market_maker.PolymarketUSMarketMaker", _FakeSlot):
            await asyncio.wait_for(main_mod.run_polymarket_us_orchestrator(), timeout=3.0)

        # Every live slot (including locally-flat ones!) must have flatten_position_on_halt invoked
        assert {slug for slug, _ in flattened_slugs} == {"slug-tripped", "slug-sibling", "slug-locally-flat"}
        assert all(reason == "session_stop" for _, reason in flattened_slugs)
        alert_msg = mock_alert.call_args[0][0]
        assert "slug-sibling" in alert_msg
        assert "slug-tripped" not in alert_msg  # already_flattened omitted from summary
