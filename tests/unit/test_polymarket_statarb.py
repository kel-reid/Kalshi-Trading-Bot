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

        def _bad_listener(_q):
            raise RuntimeError("boom")

        def _good_listener(q):
            received.append(q)

        feed.add_quote_listener(match.pm_slug, _bad_listener)
        feed.add_quote_listener(match.pm_slug, _good_listener)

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
                    "price": 53,
                    "delta": 200,
                },
            }
        )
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
