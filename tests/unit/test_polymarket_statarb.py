"""
Unit tests for PR #129: Event-Driven Price-Capped Kalshi-Lead IOC StatArb on Polymarket US.
"""

from __future__ import annotations

import asyncio
import base64
import datetime
from decimal import Decimal
import pathlib
import time
from unittest.mock import AsyncMock, MagicMock, patch

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
import pytest

import config
from data.cross_venue_shadow import PolymarketUSMatch
from data.kalshi_anchor_feed import KalshiAnchorFeed, KalshiAnchorQuote
from execution.exchange_gateway import (
    NormalizedBookLevel,
    NormalizedOpenOrder,
    NormalizedOrderResult,
    NormalizedOrderbook,
    NormalizedPosition,
)
from strategy.polymarket_us_statarb import (
    PolymarketUSStatArb,
    PolymarketUSStatArbConfig,
)
from utils.polymarket_us_discovery import PolymarketUSMarketCandidate


def _make_statarb_bot(
    *,
    best_bid: Decimal = Decimal("0.500"),
    best_ask: Decimal = Decimal("0.501"),
    bid_size: Decimal = Decimal("50"),
    ask_size: Decimal = Decimal("50"),
    net_position: Decimal = Decimal("0"),
    min_edge_cents: float = 1.5,
    hold_seconds: float = 5.0,
    cooldown_seconds: float = 5.0,
    miss_cooldown_seconds: float = 0.5,
    max_session_loss_cents: float = 100.0,
    dry_run: bool = False,
    kalshi_anchor_feed=None,
    end_time: datetime.datetime | None = None,
) -> PolymarketUSStatArb:
    cfg = PolymarketUSStatArbConfig(
        market_slug="aec-nba-phi-pho-2026-12-30-v2",
        tick_size=Decimal("0.001"),
        order_size=Decimal("5"),
        order_dollars=Decimal("5.0"),
        max_position_contracts=Decimal("5"),
        position_stop_loss_cents=6.0,
        max_session_loss_cents=max_session_loss_cents,
        statarb_min_edge_cents=min_edge_cents,
        statarb_hold_seconds=hold_seconds,
        statarb_cooldown_seconds=cooldown_seconds,
        statarb_miss_cooldown_seconds=miss_cooldown_seconds,
        statarb_max_kalshi_spread_cents=3.0,
        statarb_max_quote_age_seconds=2.0,
        statarb_price_low_cents=20.0,
        statarb_price_high_cents=80.0,
        statarb_min_touch_depth=Decimal("5"),
        statarb_cap_offset_cents=0.1,
        ioc_flatten_slippage_cents=3.0,
        ioc_reconcile_delay_seconds=0.0,
        dry_run=dry_run,
        end_time=end_time,
    )
    bot = PolymarketUSStatArb(MagicMock(), cfg, kalshi_anchor_feed=kalshi_anchor_feed)
    bot.hydrated_balance = True
    bot.hydrated_positions = True
    bot.net_position = net_position
    bot.available_dollars = Decimal("41.0")
    bot.total_equity_dollars = Decimal("41.0")
    bot.orderbook = NormalizedOrderbook(
        venue="polymarket_us",
        market_id=cfg.market_slug,
        bids=[NormalizedBookLevel(best_bid, bid_size)],
        asks=[NormalizedBookLevel(best_ask, ask_size)],
    )
    now_m = time.monotonic()
    bot._last_bid_update_mono = now_m
    bot._last_ask_update_mono = now_m
    bot._bid_depth_real = True
    bot._ask_depth_real = True
    bot._last_reconcile_mono = now_m
    bot.private_ws = None
    return bot


def _make_kalshi_quote(
    *,
    bid_c: float,
    ask_c: float,
    updated_mono: float,
    slug: str = "aec-nba-phi-pho-2026-12-30-v2",
) -> KalshiAnchorQuote:
    return KalshiAnchorQuote(
        kalshi_ticker="KXNBAGAME-26DEC30PHIPHX-PHI",
        pm_slug=slug,
        target_is_long=True,
        best_bid_cents=bid_c,
        best_ask_cents=ask_c,
        best_bid_size=500.0,
        best_ask_size=500.0,
        mid_cents=(bid_c + ask_c) / 2.0,
        microprice_cents=(bid_c + ask_c) / 2.0,
        spread_cents=round(ask_c - bid_c, 4),
        updated_mono=updated_mono,
    )


class TestKalshiAnchorQuoteListeners:
    @pytest.mark.asyncio
    async def test_kalshi_anchor_feed_notifies_listeners_on_ws_updates_and_isolates_errors(self):
        fake_ws = MagicMock()
        fake_ws.subscribe = AsyncMock()
        fake_ws.unsubscribe = AsyncMock()
        fake_ws.add_message_handler = MagicMock()
        clock = [100.0]
        feed = KalshiAnchorFeed(ws_client=fake_ws, mono_clock=lambda: clock[0])

        match = PolymarketUSMatch(
            kalshi_ticker="KXNBAGAME-26DEC30PHIPHX-PHI",
            pm_slug="aec-nba-phi-pho-2026-12-30-v2",
            league="nba",
            target_is_long=True,
            long_team="76ers",
            short_team="Suns",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0,
            game_start_time=None,
            end_time=None,
        )
        await feed.attach_match(match)

        received = []
        surviving = []

        def _bad_listener(_q):
            raise RuntimeError("boom")

        def _good_listener(q):
            received.append(q)

        def _surviving_listener(q):
            surviving.append(q)

        feed.add_quote_listener(match.pm_slug, _bad_listener)
        feed.add_quote_listener(match.pm_slug, _good_listener)
        feed.add_quote_listener(match.pm_slug, _surviving_listener)

        await feed._handle_ws_message(
            {
                "type": "orderbook_snapshot",
                "sid": 1,
                "seq": 1,
                "msg": {
                    "market_ticker": match.kalshi_ticker,
                    "yes": [[52, 100]],
                    "no": [[47, 100]],
                },
            }
        )
        assert len(received) == 1
        assert len(surviving) == 1
        assert received[0].best_bid_cents == 52.0
        assert received[0].best_ask_cents == 53.0

        feed.remove_quote_listener(match.pm_slug, _good_listener)
        clock[0] = 101.0
        await feed._handle_ws_message(
            {
                "type": "orderbook_delta",
                "sid": 1,
                "seq": 2,
                "msg": {
                    "market_ticker": match.kalshi_ticker,
                    "side": "yes",
                    "price": 52,
                    "delta": 200,
                },
            }
        )
        assert len(surviving) == 2  # second quote stayed valid (52/53) and was delivered
        assert surviving[1].best_bid_size == 300.0
        assert len(received) == 1  # unregistered listener no longer called


class TestStatArbSignalEvaluation:
    def test_evaluate_buy_and_sell_signals_respect_cap_sizing_and_all_guardrails(self):
        bot = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"))
        now_m = bot._last_bid_update_mono

        # 1. Valid BUY signal: Kalshi 52.0 / 53.0 vs PM 50.0 / 50.1 -> buy_edge = +1.9c >= 1.5c
        q_buy = _make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=now_m)
        sig_buy = bot.evaluate_entry_signal(q_buy, now_mono=now_m)
        assert sig_buy is not None
        assert sig_buy.action == "buy"
        assert sig_buy.limit_price_dollars == Decimal("0.519")  # k_bid 52.0 - 0.1c cap offset
        assert sig_buy.quantity == Decimal("5")
        assert sig_buy.edge_cents == pytest.approx(1.9)

        # 2. Valid SELL signal: Kalshi 47.0 / 48.0 vs PM 50.0 / 50.1 -> sell_edge = +2.0c >= 1.5c
        q_sell = _make_kalshi_quote(bid_c=47.0, ask_c=48.0, updated_mono=now_m)
        sig_sell = bot.evaluate_entry_signal(q_sell, now_mono=now_m)
        assert sig_sell is not None
        assert sig_sell.action == "sell"
        assert sig_sell.limit_price_dollars == Decimal("0.481")  # k_ask 48.0 + 0.1c cap offset
        assert sig_sell.quantity == Decimal("5")
        assert sig_sell.edge_cents == pytest.approx(2.0)

        # 3. Insufficient edge (< 1.5c) -> None
        assert bot.evaluate_entry_signal(_make_kalshi_quote(bid_c=51.5, ask_c=52.5, updated_mono=now_m), now_mono=now_m) is None

        # 4. Wide Kalshi spread (> 3.0c) -> None
        assert bot.evaluate_entry_signal(_make_kalshi_quote(bid_c=52.0, ask_c=56.0, updated_mono=now_m), now_mono=now_m) is None

        # 5. Stale Kalshi quote (> 2.0s) -> None
        assert bot.evaluate_entry_signal(_make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=now_m - 3.0), now_mono=now_m) is None

        # 6. Stale PM book (> 2.0s) -> None
        assert bot.evaluate_entry_signal(q_buy, now_mono=now_m + 3.0) is None

        # 7. Insufficient top-of-book depth (< 5 contracts) -> None
        bot_thin = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"), ask_size=Decimal("4"))
        assert bot_thin.evaluate_entry_signal(
            _make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=bot_thin._last_bid_update_mono),
            now_mono=bot_thin._last_bid_update_mono,
        ) is None

        # 8. Outside 20c-80c probability band -> None
        bot_ext = _make_statarb_bot(best_bid=Decimal("0.150"), best_ask=Decimal("0.151"))
        assert bot_ext.evaluate_entry_signal(
            _make_kalshi_quote(bid_c=18.0, ask_c=19.0, updated_mono=bot_ext._last_bid_update_mono),
            now_mono=bot_ext._last_bid_update_mono,
        ) is None

        # 9. Non-zero inventory or cooldown or ambiguous latch -> None
        bot.net_position = Decimal("5")
        assert bot.evaluate_entry_signal(q_buy, now_mono=now_m) is None
        bot.net_position = Decimal("0")
        bot._cooldown_until_mono = now_m + 5.0
        assert bot.evaluate_entry_signal(q_buy, now_mono=now_m) is None
        bot._cooldown_until_mono = 0.0
        bot._ambiguous_order_latch = True
        assert bot.evaluate_entry_signal(q_buy, now_mono=now_m) is None


class TestStatArbExecutionAndExitLifecycle:
    @pytest.mark.asyncio
    async def test_live_async_entry_reconciliation_hold_and_5s_ioc_exit_lifecycle(self):
        bot = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"), hold_seconds=5.0)
        now_m = bot._last_bid_update_mono
        sig = bot.evaluate_entry_signal(_make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=now_m), now_mono=now_m)
        assert sig is not None

        # 1. First entry: async unknown ack -> GET /v1/order confirms ORDER_STATE_CANCELED (0 fills) + REST flat
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-miss",
            order_id="ord-miss",
            status="unknown",
        )
        bot.gateway.get_open_orders.return_value = []
        bot.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-miss",
            order_id="ord-miss",
            status="rejected",
            filled_quantity=Decimal("0"),
            remaining_quantity=Decimal("0"),
        )
        bot.gateway.get_positions.return_value = []

        r_miss = await bot._execute_entry_signal(sig)
        assert r_miss == "rejected"
        assert bot._entries_missed == 1
        assert bot._ambiguous_order_latch is False
        assert bot.net_position == Decimal("0")

        # 2. Second entry (after miss cooldown expires): async unknown ack -> GET /v1/order confirms filled 5
        bot._cooldown_until_mono = 0.0
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-hit",
            order_id="ord-hit",
            status="unknown",
        )
        bot.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-hit",
            order_id="ord-hit",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))
        ]

        r_hit = await bot._execute_entry_signal(sig)
        assert r_hit == "filled"
        assert bot._entries_filled == 1
        assert bot.net_position == Decimal("5")
        assert bot._position_opened_mono is not None

        # 3. Before 5.0s hold expires: execute_quote_cycle holds cleanly without exiting
        mode_hold = await bot.execute_quote_cycle()
        assert mode_hold == "holding"

        # 4. After 5.0s hold expires: exits via reduce-only IOC WITHOUT setting _session_stop_flattened
        bot._position_opened_mono = time.monotonic() - 6.0
        bot._drain_and_sweep = AsyncMock(return_value=True)
        bot.gateway.get_orderbook.return_value = NormalizedOrderbook(
            venue="polymarket_us",
            market_id=bot.market_slug,
            bids=[NormalizedBookLevel(Decimal("0.520"), Decimal("50"))],
            asks=[NormalizedBookLevel(Decimal("0.521"), Decimal("50"))],
        )
        bot.gateway.get_positions.side_effect = [
            [NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))],
            [],
        ]
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-exit",
            order_id="ord-exit",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        mode_exit = await bot.execute_quote_cycle()
        assert mode_exit == "statarb_hold_exit"
        assert bot.net_position == Decimal("0")
        assert bot._position_opened_mono is None
        assert bot._session_stop_flattened is False  # MUST remain False so later session_stop still works!
        exit_req = bot.gateway.place_order.call_args[0][0]
        assert exit_req.action == "sell" and exit_req.time_in_force == "ioc" and exit_req.reduce_only is True
        assert exit_req.price_dollars == Decimal("0.490")  # 0.520 - 3.0c crossing slippage

    @pytest.mark.asyncio
    async def test_stale_position_after_filled_async_entry_fails_closed_and_dry_run_skips_orders(self):
        # 1. Dry-run logs signal and sets cooldown without calling place_order
        bot_dry = _make_statarb_bot(dry_run=True)
        sig = bot_dry.evaluate_entry_signal(
            _make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=bot_dry._last_bid_update_mono),
            now_mono=bot_dry._last_bid_update_mono,
        )
        assert sig is not None
        assert await bot_dry._execute_entry_signal(sig) == "dry_run_signal"
        bot_dry.gateway.place_order.assert_not_called()

        # 2. Live async entry where get_order confirms filled=5 but REST positions still shows 0 -> ambiguous latch!
        bot_stale = _make_statarb_bot(dry_run=False)
        bot_stale.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot_stale.market_slug,
            client_order_id="cid-st",
            order_id="ord-st",
            status="unknown",
        )
        bot_stale.gateway.get_open_orders.return_value = []
        bot_stale.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot_stale.market_slug,
            client_order_id="cid-st",
            order_id="ord-st",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        bot_stale.gateway.get_positions.return_value = []  # stale REST still shows 0

        res = await bot_stale._execute_entry_signal(sig)
        assert res == "unknown"
        assert bot_stale._ambiguous_order_latch is True

    @pytest.mark.asyncio
    async def test_session_stop_and_orphan_exit_paths(self):
        # 1. Orphan position discovered without _position_opened_mono flattens immediately
        bot_orph = _make_statarb_bot(net_position=Decimal("5"))
        bot_orph._drain_and_sweep = AsyncMock(return_value=True)
        bot_orph.gateway.get_orderbook.return_value = bot_orph.orderbook
        bot_orph.gateway.get_positions.side_effect = [
            [NormalizedPosition(venue="polymarket_us", market_id=bot_orph.market_slug, net_quantity=Decimal("5"))],
            [],
        ]
        bot_orph.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot_orph.market_slug,
            client_order_id="cid-orph",
            order_id="ord-orph",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        mode_orph = await bot_orph.execute_quote_cycle()
        assert mode_orph == "statarb_orphan_exit"
        assert bot_orph.net_position == Decimal("0")
        assert bot_orph._session_stop_flattened is False

        # 2. Pooled session_stop flattens and sets _session_stop_flattened=True
        bot_ss = _make_statarb_bot(net_position=Decimal("5"), max_session_loss_cents=100.0)
        bot_ss.pnl_tracker.get_or_create_market("other").realized_pnl_cents = -120.0
        bot_ss._drain_and_sweep = AsyncMock(return_value=True)
        bot_ss.gateway.get_orderbook.return_value = bot_ss.orderbook
        bot_ss.gateway.get_positions.side_effect = [
            [NormalizedPosition(venue="polymarket_us", market_id=bot_ss.market_slug, net_quantity=Decimal("5"))],
            [],
        ]
        bot_ss.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot_ss.market_slug,
            client_order_id="cid-ss",
            order_id="ord-ss",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        with patch("strategy.polymarket_us_statarb.send_alert", new_callable=AsyncMock):
            mode_ss = await bot_ss.execute_quote_cycle()
        assert mode_ss == "session_stop"
        assert bot_ss._session_stop_triggered is True
        assert bot_ss._session_stop_flattened is True
        assert bot_ss.net_position == Decimal("0")

    @pytest.mark.asyncio
    async def test_event_driven_callback_dedup_defensive_reconcile_and_lifecycle_modes(self):
        # 1. Event-driven callback fires entry task on Kalshi WS tick and suppresses overlapping bursts
        bot = _make_statarb_bot(dry_run=True)
        bot._running = True
        q = _make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=bot._last_bid_update_mono)
        bot._on_kalshi_quote_update(q)
        assert bot._entry_task is not None
        # Second immediate burst while task is active MUST NOT overwrite/spawn duplicate task
        first_task = bot._entry_task
        bot._on_kalshi_quote_update(q)
        assert bot._entry_task is first_task
        res = await first_task
        assert res == "dry_run_signal"
        assert bot._signals_seen == 1

        # 2. _reconcile_async_entry_ioc defensive branches
        bot2 = _make_statarb_bot(dry_run=False)
        bot2.gateway.get_open_orders.side_effect = RuntimeError("boom")
        c1, n1 = await bot2._reconcile_async_entry_ioc("o1", 1, "base")
        assert c1 == "unknown" and "open_order_check_failed" in n1 and bot2._ambiguous_order_latch is True

        bot2._ambiguous_order_latch = False
        bot2.gateway.get_open_orders.side_effect = None
        bot2.gateway.get_open_orders.return_value = [
            NormalizedOpenOrder(
                venue="polymarket_us",
                market_id=bot2.market_slug,
                order_id="o2",
                client_order_id="c2",
                action="buy",
                side="yes",
                price_dollars=Decimal("0.519"),
                quantity=Decimal("5"),
                remaining_quantity=Decimal("5"),
                status="resting",
            )
        ]
        c2, n2 = await bot2._reconcile_async_entry_ioc("o2", 1, "base")
        assert c2 == "unknown" and "still_open" in n2 and bot2._ambiguous_order_latch is True

        bot2._ambiguous_order_latch = False
        bot2.gateway.get_open_orders.return_value = []
        bot2.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot2.market_slug,
            order_id="o3",
            client_order_id="c3",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        # Unexpected entry direction (-5 when expecting +5)
        bot2.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot2.market_slug, net_quantity=Decimal("-5"))
        ]
        c3, n3 = await bot2._reconcile_async_entry_ioc("o3", 1, "base")
        assert c3 == "unknown" and "unexpected_entry_direction" in n3 and bot2._ambiguous_order_latch is True

        # Order status unconfirmed -> fail closed
        bot2._ambiguous_order_latch = False
        bot2.gateway.get_order.return_value = None
        bot2.gateway.get_positions.return_value = []
        c4, n4 = await bot2._reconcile_async_entry_ioc("o4", 1, "base")
        assert c4 == "unknown" and "order_status_unconfirmed" in n4 and bot2._ambiguous_order_latch is True

        # 3. execute_quote_cycle modes: not_hydrated, ambiguous_hold, watching, expiring, settled
        bot3 = _make_statarb_bot()
        bot3.hydrated_balance = False
        assert await bot3.execute_quote_cycle() == "not_hydrated"
        bot3.hydrated_balance = True

        bot3._ambiguous_order_latch = True
        bot3._reconcile_ambiguous_orders = AsyncMock(return_value=False)
        assert await bot3.execute_quote_cycle() == "ambiguous_hold"
        bot3._reconcile_ambiguous_orders = AsyncMock(return_value=True)
        bot3._ambiguous_order_latch = False
        assert await bot3.execute_quote_cycle() == "watching"

        # Expiring while flat
        bot_exp = _make_statarb_bot(
            end_time=datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=5)
        )
        bot_exp._drain_and_sweep = AsyncMock(return_value=True)
        assert await bot_exp.execute_quote_cycle() == "expiring"

        # Settled zombie-game rotation when flat at extreme mid (<=3c) for >= settled_hold_seconds
        bot_set = _make_statarb_bot(best_bid=Decimal("0.010"), best_ask=Decimal("0.011"))
        bot_set._drain_and_sweep = AsyncMock(return_value=True)
        assert await bot_set.execute_quote_cycle() == "watching"
        bot_set._settled_since_mono = time.monotonic() - 400.0
        assert await bot_set.execute_quote_cycle() == "settled"

        # 4. start() registers and unregisters quote listener on kalshi_anchor_feed cleanly
        feed = MagicMock()
        bot_life = _make_statarb_bot(kalshi_anchor_feed=feed)
        with patch.object(PolymarketUSStatArb.__mro__[1], "start", new_callable=AsyncMock):
            await bot_life.start()
        feed.add_quote_listener.assert_called_once_with(bot_life.market_slug, bot_life._on_kalshi_quote_update)
        feed.remove_quote_listener.assert_called_once_with(bot_life.market_slug, bot_life._on_kalshi_quote_update)

    @pytest.mark.asyncio
    async def test_private_ws_readiness_epoch_reconcile_and_reducing_exits_during_gap(self):
        bot = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"), hold_seconds=5.0)
        fake_priv = MagicMock()
        fake_priv.is_connected = False
        fake_priv.connect_epoch = 0
        bot.private_ws = fake_priv
        bot._last_synced_private_epoch = 1

        now_m = bot._last_bid_update_mono
        q = _make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=now_m)
        # Disconnected private WS blocks new entries in both evaluation and execution
        assert bot.evaluate_entry_signal(q, now_mono=now_m) is None

        bot_sig = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"))
        sig = bot_sig.evaluate_entry_signal(q, now_mono=bot_sig._last_bid_update_mono)
        assert sig is not None
        assert await bot._execute_entry_signal(sig) == "skipped"

        # Monitor alerts on disconnect and returns private_ws_gap when flat
        with patch("strategy.polymarket_us_statarb.send_alert", new_callable=AsyncMock) as mock_alert:
            assert await bot.execute_quote_cycle() == "private_ws_gap"
            mock_alert.assert_awaited_once()
        assert bot._last_synced_private_epoch == 0

        # Open position MUST still exit via REST IOC even while private WS is disconnected!
        bot.net_position = Decimal("5")
        bot._position_opened_mono = time.monotonic() - 6.0
        bot._drain_and_sweep = AsyncMock(return_value=True)
        bot.gateway.get_orderbook.return_value = bot.orderbook
        bot.gateway.get_positions.side_effect = [
            [NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))],
            [],
        ]
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-gap-exit",
            order_id="ord-gap-exit",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        assert await bot.execute_quote_cycle() == "statarb_hold_exit"
        assert bot.net_position == Decimal("0")

        # Reconnect epoch 2: blocked until execute_quote_cycle reconciles epoch 2
        fake_priv.is_connected = True
        fake_priv.connect_epoch = 2
        assert bot.evaluate_entry_signal(q, now_mono=now_m) is None

        bot._cooldown_until_mono = 0.0
        bot.gateway.get_positions.side_effect = None
        bot.gateway.get_positions.return_value = []
        bot.gateway.get_open_orders.return_value = []
        bot.gateway.get_balance.return_value = MagicMock(
            available_dollars=Decimal("41.0"),
            total_equity_dollars=Decimal("41.0"),
        )
        assert await bot.execute_quote_cycle() == "watching"
        assert bot._last_synced_private_epoch == 2
        assert bot.evaluate_entry_signal(q, now_mono=now_m) is not None

    @pytest.mark.asyncio
    async def test_nonterminal_resting_and_partial_entry_acks_reconcile_instead_of_rejecting(self):
        bot = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"))
        sig = bot.evaluate_entry_signal(
            _make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=bot._last_bid_update_mono),
            now_mono=bot._last_bid_update_mono,
        )
        assert sig is not None

        # 1. status="resting" with 0 fills and 5 remaining MUST NOT be classified as rejected
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-rest",
            order_id="ord-rest",
            status="resting",
            filled_quantity=Decimal("0"),
            remaining_quantity=Decimal("5"),
        )
        bot.gateway.get_open_orders.return_value = []
        bot.gateway.get_order.return_value = None  # still unconfirmed
        bot.gateway.get_positions.return_value = []

        res_rest = await bot._execute_entry_signal(sig)
        assert res_rest == "unknown"
        assert bot._entries_missed == 0
        assert bot._ambiguous_order_latch is True
        assert bot._pending_ambiguous_entry is not None
        assert bot._pending_ambiguous_entry.order_id == "ord-rest"

        # 2. status="partial" with positive remaining_quantity MUST reconcile by order_id
        bot2 = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"))
        bot2.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot2.market_slug,
            client_order_id="cid-part",
            order_id="ord-part",
            status="partial",
            filled_quantity=Decimal("2"),
            remaining_quantity=Decimal("3"),
        )
        bot2.gateway.get_open_orders.return_value = []
        bot2.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot2.market_slug,
            client_order_id="cid-part",
            order_id="ord-part",
            status="partial",
            filled_quantity=Decimal("2"),
            remaining_quantity=Decimal("0"),
        )
        bot2.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot2.market_slug, net_quantity=Decimal("2"))
        ]
        res_part = await bot2._execute_entry_signal(sig)
        assert res_part == "partial"
        assert bot2.net_position == Decimal("2")
        assert bot2._ambiguous_order_latch is False
        bot2.gateway.get_order.assert_called_with("ord-part")

    @pytest.mark.asyncio
    async def test_ambiguous_recovery_preserves_confirmed_entry_fill_until_rest_catches_up(self):
        bot = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"))
        sig = bot.evaluate_entry_signal(
            _make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=bot._last_bid_update_mono),
            now_mono=bot._last_bid_update_mono,
        )
        assert sig is not None

        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-lag",
            order_id="ord-lag",
            status="unknown",
        )
        bot.gateway.get_open_orders.return_value = []
        bot.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-lag",
            order_id="ord-lag",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        bot.gateway.get_positions.return_value = []  # REST position still lags at 0

        assert await bot._execute_entry_signal(sig) == "unknown"
        assert bot._ambiguous_order_latch is True
        assert bot._pending_ambiguous_entry is not None
        assert bot._pending_ambiguous_entry.confirmed_filled_qty == Decimal("5")

        # Recovery cycle while REST still returns 0 MUST NOT clear the latch!
        assert await bot._reconcile_ambiguous_orders() is False
        assert bot._ambiguous_order_latch is True
        assert bot._pending_ambiguous_entry is not None
        assert await bot.execute_quote_cycle() == "ambiguous_hold"
        assert bot._ambiguous_order_latch is True

        # Once REST catches up and reports +5, recovery clears latch and transitions to holding!
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))
        ]
        mode = await bot.execute_quote_cycle()
        assert mode == "holding"
        assert bot._ambiguous_order_latch is False
        assert bot._pending_ambiguous_entry is None
        assert bot.net_position == Decimal("5")
        assert bot._position_opened_mono is not None

    @pytest.mark.asyncio
    async def test_periodic_portfolio_reconciliation_elapsed_and_failure_keeps_exits_active(self):
        # 1. Elapsed reconcile_interval_seconds invokes _reconcile_portfolio_state() without AttributeError
        bot = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"))
        bot._last_reconcile_mono = time.monotonic() - (bot.cfg.reconcile_interval_seconds + 5.0)
        bot.gateway.get_positions.return_value = []
        bot.gateway.get_open_orders.return_value = []
        bot.gateway.get_balance.return_value = MagicMock(
            available_dollars=Decimal("41.0"),
            total_equity_dollars=Decimal("41.0"),
        )
        assert await bot.execute_quote_cycle() == "watching"
        assert bot._reconcile_healthy is True

        # 2. Failed periodic reconciliation blocks NEW entries while still executing timed exits!
        bot._last_reconcile_mono = time.monotonic() - (bot.cfg.reconcile_interval_seconds + 5.0)
        bot.gateway.get_balance.side_effect = RuntimeError("rest balance timeout")
        assert await bot.execute_quote_cycle() == "reconcile_failed"
        assert bot._reconcile_healthy is False

        q = _make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=bot._last_bid_update_mono)
        assert bot.evaluate_entry_signal(q, now_mono=bot._last_bid_update_mono) is None

        # Open position whose 5s hold has expired MUST still flatten even while reconcile is failing
        bot.net_position = Decimal("5")
        bot._position_opened_mono = time.monotonic() - 6.0
        bot._drain_and_sweep = AsyncMock(return_value=True)
        bot.gateway.get_orderbook.return_value = bot.orderbook
        bot.gateway.get_positions.side_effect = [
            [NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))],
            [NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))],
            [],
        ]
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-rec-exit",
            order_id="ord-rec-exit",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        assert await bot.execute_quote_cycle() == "statarb_hold_exit"
        assert bot.net_position == Decimal("0")

    @pytest.mark.asyncio
    async def test_monitor_rechecks_exit_reason_inside_trade_lock_preventing_premature_orphan_exit(self):
        bot = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"), hold_seconds=5.0)
        sig = bot.evaluate_entry_signal(
            _make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=bot._last_bid_update_mono),
            now_mono=bot._last_bid_update_mono,
        )
        assert sig is not None

        fill_visible = asyncio.Event()
        release_entry = asyncio.Event()

        async def _slow_submit(_req):
            # Simulate private WS updating net_position BEFORE entry sets _position_opened_mono
            bot.net_position = Decimal("5")
            fill_visible.set()
            await release_entry.wait()
            return NormalizedOrderResult(
                venue="polymarket_us",
                market_id=bot.market_slug,
                client_order_id="cid-race",
                order_id="ord-race",
                status="filled",
                filled_quantity=Decimal("5"),
                remaining_quantity=Decimal("0"),
            )

        bot._submit_order_tracked = _slow_submit
        bot._flatten_until_flat_ioc = AsyncMock(return_value="flattened")

        entry_task = asyncio.create_task(bot._execute_entry_signal(sig))
        await fill_visible.wait()
        # Start monitor while entry holds _trade_lock and _position_opened_mono is still None
        monitor_task = asyncio.create_task(bot.execute_quote_cycle())
        await asyncio.sleep(0.02)
        release_entry.set()

        entry_res, monitor_res = await asyncio.gather(entry_task, monitor_task)
        assert entry_res == "filled"
        assert monitor_res == "holding"
        bot._flatten_until_flat_ioc.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_ambiguous_recovery_unfilled_mismatch_and_stop_loss_expiry_exits(self):
        # 1. Pending entry with unconfirmed status keeps latch until GET /v1/order confirms rejected
        bot = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"))
        bot._latch_ambiguous_entry(
            order_id="ord-unc",
            expected_sign=1,
            confirmed_filled_qty=Decimal("0"),
            opened_mono=time.monotonic(),
        )
        bot.gateway.get_open_orders.return_value = []
        bot.gateway.get_order.return_value = None
        assert await bot._reconcile_ambiguous_orders() is False
        assert bot._ambiguous_order_latch is True

        # Confirm rejected -> clears latch and pending entry cleanly
        bot.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-unc",
            order_id="ord-unc",
            status="rejected",
            filled_quantity=Decimal("0"),
            remaining_quantity=Decimal("0"),
        )
        bot.gateway.get_positions.return_value = []
        assert await bot._reconcile_ambiguous_orders() is True
        assert bot._ambiguous_order_latch is False
        assert bot._pending_ambiguous_entry is None

        # 2. Confirmed fill with opposite-sign REST position keeps latch armed
        bot._latch_ambiguous_entry(
            order_id="ord-flip",
            expected_sign=1,
            confirmed_filled_qty=Decimal("5"),
            opened_mono=time.monotonic(),
        )
        bot.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-flip",
            order_id="ord-flip",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("-5"))
        ]
        assert await bot._reconcile_ambiguous_orders() is False
        assert bot._ambiguous_order_latch is True

        # 3. Stop-loss exit fires before 5s hold expires when underwater beyond threshold
        bot_sl = _make_statarb_bot(
            best_bid=Decimal("0.400"),
            best_ask=Decimal("0.401"),
            net_position=Decimal("5"),
            hold_seconds=30.0,
        )
        bot_sl._position_opened_mono = time.monotonic()
        bot_sl.pnl_tracker.record_fill(bot_sl.market_slug, "buy", "yes", 5, 50.0, fee_cents=0.0)
        bot_sl._drain_and_sweep = AsyncMock(return_value=True)
        bot_sl.gateway.get_orderbook.return_value = bot_sl.orderbook
        bot_sl.gateway.get_positions.side_effect = [
            [NormalizedPosition(venue="polymarket_us", market_id=bot_sl.market_slug, net_quantity=Decimal("5"))],
            [],
        ]
        bot_sl.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot_sl.market_slug,
            client_order_id="cid-sl",
            order_id="ord-sl",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        assert await bot_sl.execute_quote_cycle() == "statarb_stop_loss"
        assert bot_sl.net_position == Decimal("0")

        # 4. Expiring slot with open inventory flattens immediately and returns "expiring"
        bot_ex = _make_statarb_bot(
            net_position=Decimal("5"),
            hold_seconds=30.0,
            end_time=datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(minutes=5),
        )
        bot_ex._position_opened_mono = time.monotonic()
        bot_ex._drain_and_sweep = AsyncMock(return_value=True)
        bot_ex.gateway.get_orderbook.return_value = bot_ex.orderbook
        bot_ex.gateway.get_positions.side_effect = [
            [NormalizedPosition(venue="polymarket_us", market_id=bot_ex.market_slug, net_quantity=Decimal("5"))],
            [],
        ]
        bot_ex.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot_ex.market_slug,
            client_order_id="cid-ex",
            order_id="ord-ex",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        assert await bot_ex.execute_quote_cycle() == "expiring"
        assert bot_ex.net_position == Decimal("0")

    @pytest.mark.asyncio
    async def test_partial_fill_recovery_keeps_latch_until_order_confirmed_terminal_even_when_rest_reflects_partial(
        self,
    ):
        bot = _make_statarb_bot(best_bid=Decimal("0.500"), best_ask=Decimal("0.501"))
        sig = bot.evaluate_entry_signal(
            _make_kalshi_quote(bid_c=52.0, ask_c=53.0, updated_mono=bot._last_bid_update_mono),
            now_mono=bot._last_bid_update_mono,
        )
        assert sig is not None

        # Nonterminal partial ack: 2 filled, 3 still remaining; get_order stays nonterminal (remaining=3)
        bot.gateway.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-part-unc",
            order_id="ord-part-unc",
            status="partial",
            filled_quantity=Decimal("2"),
            remaining_quantity=Decimal("3"),
        )
        bot.gateway.get_open_orders.return_value = []
        bot.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-part-unc",
            order_id="ord-part-unc",
            status="partial",
            filled_quantity=Decimal("2"),
            remaining_quantity=Decimal("3"),
        )
        # REST position already reflects the initial 2 contracts, while remaining 3 are unconfirmed!
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("2"))
        ]

        assert await bot._execute_entry_signal(sig) == "unknown"
        assert bot._ambiguous_order_latch is True
        assert bot._pending_ambiguous_entry is not None
        assert bot._pending_ambiguous_entry.confirmed_filled_qty == Decimal("2")
        assert bot._pending_ambiguous_entry.terminal_confirmed is False

        # Recovery MUST keep the latch set even though REST already reports +2!
        assert await bot._reconcile_ambiguous_orders() is False
        assert bot._ambiguous_order_latch is True
        assert await bot.execute_quote_cycle() == "ambiguous_hold"
        assert bot._ambiguous_order_latch is True

        # Now order is confirmed terminal with all 5 filled, while REST still only reflects 2 -> MUST stay latched!
        bot.gateway.get_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=bot.market_slug,
            client_order_id="cid-part-unc",
            order_id="ord-part-unc",
            status="filled",
            filled_quantity=Decimal("5"),
            remaining_quantity=Decimal("0"),
        )
        assert await bot._reconcile_ambiguous_orders() is False
        assert bot._ambiguous_order_latch is True
        assert bot._pending_ambiguous_entry is not None
        assert bot._pending_ambiguous_entry.terminal_confirmed is True
        assert bot._pending_ambiguous_entry.confirmed_filled_qty == Decimal("5")

        # Once REST catches up to +5, recovery clears the latch cleanly and transitions to holding
        bot.gateway.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=bot.market_slug, net_quantity=Decimal("5"))
        ]
        assert await bot.execute_quote_cycle() == "holding"
        assert bot._ambiguous_order_latch is False
        assert bot._pending_ambiguous_entry is None
        assert bot.net_position == Decimal("5")
        assert bot._position_opened_mono is not None


class TestStatArbConfigComposeAndOrchestratorWiring:
    @pytest.mark.asyncio
    async def test_config_compose_and_orchestrator_statarb_mode(self, monkeypatch):
        import main as main_mod

        compose = (pathlib.Path(__file__).resolve().parents[2] / "docker-compose.yml").read_text(encoding="utf-8")
        pm_section = compose.split("polymarket-bot:", 1)[1].split("recorder:", 1)[0]
        for var in (
            "POLYMARKET_STRATEGY_MODE",
            "POLYMARKET_STATARB_MIN_EDGE_CENTS",
            "POLYMARKET_STATARB_HOLD_SECONDS",
            "POLYMARKET_STATARB_COOLDOWN_SECONDS",
            "POLYMARKET_STATARB_MISS_COOLDOWN_SECONDS",
            "POLYMARKET_STATARB_MAX_KALSHI_SPREAD_CENTS",
            "POLYMARKET_STATARB_MAX_QUOTE_AGE_SECONDS",
            "POLYMARKET_STATARB_PRICE_LOW_CENTS",
            "POLYMARKET_STATARB_PRICE_HIGH_CENTS",
            "POLYMARKET_STATARB_MIN_TOUCH_DEPTH",
            "POLYMARKET_STATARB_CAP_OFFSET_CENTS",
        ):
            assert hasattr(config, var), f"Missing {var} in config.py"
            assert var in pm_section, f"Missing {var} in docker-compose.yml"

        priv = Ed25519PrivateKey.generate()
        secret_b64 = base64.b64encode(
            priv.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption())
        ).decode("ascii")

        monkeypatch.setattr(config, "POLYMARKET_BOT_ENABLED", True)
        monkeypatch.setattr(config, "POLYMARKET_DRY_RUN", True)
        monkeypatch.setattr(config, "POLYMARKET_STRATEGY_MODE", "statarb")
        monkeypatch.setattr(config, "POLYMARKET_KEY_ID", "pm-test-key")
        monkeypatch.setattr(config, "POLYMARKET_SECRET_KEY", secret_b64)
        monkeypatch.setattr(config, "POLYMARKET_TARGET_SLUG", "")
        monkeypatch.setattr(config, "POLYMARKET_MAX_CONCURRENT_MARKETS", 2)

        # 1. Fail closed when Kalshi WS credentials are missing in statarb mode
        with patch("utils.metrics.start_metrics_server"), \
             patch("main.signal.signal"), \
             patch("data.kalshi_anchor_feed.has_kalshi_ws_credentials", return_value=False):
            with pytest.raises(ValueError, match="POLYMARKET_STRATEGY_MODE=statarb requires Kalshi WS credentials"):
                await main_mod.run_polymarket_us_orchestrator()

        # 2. Launches ONLY Kalshi-matched candidates using PolymarketUSStatArb
        launched = []

        class _FakeStatArbSlot:
            def __init__(self, client, cfg, **_kwargs):
                self.market_slug = cfg.market_slug
                self.cfg = cfg
                self._session_stop_triggered = True  # exit cleanly on first completion
                self.net_position = Decimal("0")
                launched.append((cfg.market_slug, isinstance(cfg, PolymarketUSStatArbConfig)))

            def request_stop(self):
                pass

            async def start(self):
                return None

            async def stop(self):
                return True

        c_matched = PolymarketUSMarketCandidate(slug="aec-nba-phi-pho-2026-12-30-v2", title="Matched", league="nba")
        c_unmatched = PolymarketUSMarketCandidate(slug="aec-nba-no-match-2026-12-30-v2", title="Unmatched", league="nba")
        k_match = PolymarketUSMatch(
            kalshi_ticker="KXNBAGAME-26DEC30PHIPHX-PHI",
            pm_slug=c_matched.slug,
            league="nba",
            target_is_long=True,
            long_team="76ers",
            short_team="Suns",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.0,
            game_start_time=None,
            end_time=None,
        )
        fake_feed = MagicMock()
        fake_feed.start = AsyncMock()
        fake_feed.stop = AsyncMock()
        fake_feed.attach_match = AsyncMock()
        fake_feed.detach_slug = AsyncMock()

        with patch("utils.metrics.start_metrics_server"), \
             patch("main.signal.signal"), \
             patch("utils.alerting.send_alert", new_callable=AsyncMock), \
             patch("data.kalshi_anchor_feed.has_kalshi_ws_credentials", return_value=True), \
             patch("data.kalshi_anchor_feed.KalshiAnchorFeed", return_value=fake_feed), \
             patch(
                 "data.kalshi_anchor_feed.discover_kalshi_matches_for_polymarket_candidates_async",
                 new_callable=AsyncMock,
                 return_value={c_matched.slug: k_match},
             ), \
             patch("utils.polymarket_us_discovery.discover_polymarket_us_markets", return_value=[c_matched, c_unmatched]), \
             patch("strategy.polymarket_us_statarb.PolymarketUSStatArb", _FakeStatArbSlot):
            await asyncio.wait_for(main_mod.run_polymarket_us_orchestrator(), timeout=3.0)

        assert launched == [(c_matched.slug, True)]

    @pytest.mark.asyncio
    async def test_statarb_orchestrator_applies_kalshi_eligibility_before_consuming_initial_and_replacement_capacity(
        self, monkeypatch
    ):
        import main as main_mod

        priv = Ed25519PrivateKey.generate()
        secret_b64 = base64.b64encode(
            priv.private_bytes(serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption())
        ).decode("ascii")

        monkeypatch.setattr(config, "POLYMARKET_BOT_ENABLED", True)
        monkeypatch.setattr(config, "POLYMARKET_DRY_RUN", True)
        monkeypatch.setattr(config, "POLYMARKET_STRATEGY_MODE", "statarb")
        monkeypatch.setattr(config, "POLYMARKET_KEY_ID", "pm-test-key")
        monkeypatch.setattr(config, "POLYMARKET_SECRET_KEY", secret_b64)
        monkeypatch.setattr(config, "POLYMARKET_TARGET_SLUG", "")
        monkeypatch.setattr(config, "POLYMARKET_MAX_CONCURRENT_MARKETS", 2)

        c_unmatched_1 = PolymarketUSMarketCandidate(slug="aec-nba-unmatched-1", title="U1", league="nba")
        c_matched_1 = PolymarketUSMarketCandidate(slug="aec-nba-matched-1", title="M1", league="nba")
        c_matched_2 = PolymarketUSMarketCandidate(slug="aec-nba-matched-2", title="M2", league="nba")
        c_unmatched_rep = PolymarketUSMarketCandidate(slug="aec-nba-unmatched-rep", title="UR", league="nba")
        c_matched_rep = PolymarketUSMarketCandidate(slug="aec-nba-matched-rep", title="MR", league="nba")
        c_matched_extra = PolymarketUSMarketCandidate(slug="aec-nba-matched-extra", title="ME", league="nba")

        def _mk_match(slug: str, ticker: str) -> PolymarketUSMatch:
            return PolymarketUSMatch(
                kalshi_ticker=ticker,
                pm_slug=slug,
                league="nba",
                target_is_long=True,
                long_team="A",
                short_team="B",
                tick_size=Decimal("0.001"),
                fee_coefficient=0.0,
                game_start_time=None,
                end_time=None,
            )

        all_matches = {
            c_matched_1.slug: _mk_match(c_matched_1.slug, "K-M1"),
            c_matched_2.slug: _mk_match(c_matched_2.slug, "K-M2"),
            c_matched_rep.slug: _mk_match(c_matched_rep.slug, "K-MR"),
            c_matched_extra.slug: _mk_match(c_matched_extra.slug, "K-ME"),
        }

        launched: list[str] = []
        attached: list[str] = []
        discovery_limits: list[int] = []
        slot_gates: dict[str, asyncio.Event] = {}

        class _CoordinatedSlot:
            def __init__(self, client, cfg, **_kwargs):
                self.market_slug = cfg.market_slug
                self.cfg = cfg
                self._session_stop_triggered = False
                self.net_position = Decimal("0")
                launched.append(cfg.market_slug)
                gate = asyncio.Event()
                slot_gates[cfg.market_slug] = gate
                if cfg.market_slug == c_matched_1.slug:
                    # Retire slot 1 immediately to trigger replacement backfill
                    gate.set()
                elif cfg.market_slug == c_matched_rep.slug:
                    # Once replacement launches, trigger clean halt
                    self._session_stop_triggered = True
                    gate.set()

            def request_stop(self):
                slot_gates[self.market_slug].set()

            async def start(self):
                await slot_gates[self.market_slug].wait()

            async def stop(self):
                return True

        fake_feed = MagicMock()
        fake_feed.start = AsyncMock()
        fake_feed.stop = AsyncMock()
        fake_feed.detach_slug = AsyncMock()

        async def _record_attach(match):
            attached.append(match.pm_slug)

        fake_feed.attach_match = AsyncMock(side_effect=_record_attach)

        disc_calls = [0]

        def _fake_discover(_client, *, leagues, limit, moneyline_only):
            discovery_limits.append(limit)
            disc_calls[0] += 1
            if disc_calls[0] == 1:
                # Top-ranked candidate is unmatched; next 2 are matched; 4th is extra matched
                return [c_unmatched_1, c_matched_1, c_matched_2, c_matched_extra]
            # Replacement pool starts with an unmatched candidate before the eligible matched replacement
            return [c_unmatched_rep, c_matched_rep, c_matched_extra]

        async def _fake_match(cands):
            return {c.slug: all_matches[c.slug] for c in cands if c.slug in all_matches}

        with patch("utils.metrics.start_metrics_server"), \
             patch("main.signal.signal"), \
             patch("utils.alerting.send_alert", new_callable=AsyncMock), \
             patch("data.kalshi_anchor_feed.has_kalshi_ws_credentials", return_value=True), \
             patch("data.kalshi_anchor_feed.KalshiAnchorFeed", return_value=fake_feed), \
             patch("data.kalshi_anchor_feed.discover_kalshi_matches_for_polymarket_candidates_async", side_effect=_fake_match), \
             patch("utils.polymarket_us_discovery.discover_polymarket_us_markets", side_effect=_fake_discover), \
             patch("strategy.polymarket_us_statarb.PolymarketUSStatArb", _CoordinatedSlot):
            await asyncio.wait_for(main_mod.run_polymarket_us_orchestrator(), timeout=3.0)

        # Wider discovery limits used in StatArb mode
        assert discovery_limits[0] >= 6
        assert discovery_limits[1] >= 8
        # Unmatched candidates skipped; full capacity of 2 filled initially, then slot 1 replaced by c_matched_rep
        assert launched == [c_matched_1.slug, c_matched_2.slug, c_matched_rep.slug]
        # Never over-attached unselected extra candidates
        assert attached == [c_matched_1.slug, c_matched_2.slug, c_matched_rep.slug]
