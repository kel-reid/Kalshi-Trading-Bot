"""
Unit tests for PR #112:
- PolymarketUSMarketMaker (Avellaneda-Stoikov quoting, tick quantization, fail-closed hydration,
  private WS fill ingestion + conserved PnL accounting, risk guardrails, ambiguous-order latch)
- PolymarketUSKillSwitch
- main.run_polymarket_us_orchestrator() standby & dispatch behavior
"""

from __future__ import annotations

import asyncio
import datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch

import pytest

from execution.exchange_gateway import (
    NormalizedBalance,
    NormalizedBookLevel,
    NormalizedOpenOrder,
    NormalizedOrderResult,
    NormalizedOrderbook,
    NormalizedPosition,
)
from strategy.polymarket_us_market_maker import (
    PolymarketUSBotConfig,
    PolymarketUSKillSwitch,
    PolymarketUSMarketMaker,
    quantize_bid_ask,
)


def _make_gateway(
    *,
    avail: str = "200.00",
    equity: str = "200.00",
    positions: list[NormalizedPosition] | None = None,
    open_orders: list[NormalizedOpenOrder] | None = None,
    best_bid: str = "0.490",
    best_ask: str = "0.510",
) -> MagicMock:
    gw = MagicMock()
    gw.venue = "polymarket_us"
    gw.auth = None
    gw.get_balance.return_value = NormalizedBalance(
        venue="polymarket_us",
        available_dollars=Decimal(avail),
        total_equity_dollars=Decimal(equity),
    )
    gw.get_positions.return_value = positions or []
    gw.get_open_orders.return_value = open_orders or []
    gw.cancel_all_orders.return_value = 0
    gw.cancel_order.return_value = True
    gw.get_orderbook.return_value = NormalizedOrderbook(
        venue="polymarket_us",
        market_id="aec-nba-por-was-2026-12-26-v2",
        bids=[NormalizedBookLevel(Decimal(best_bid), Decimal("50"))],
        asks=[NormalizedBookLevel(Decimal(best_ask), Decimal("50"))],
        timestamp_ms=1700000000000,
    )
    gw.place_order.return_value = NormalizedOrderResult(
        venue="polymarket_us",
        market_id="aec-nba-por-was-2026-12-26-v2",
        order_id="ord-1",
        client_order_id="cid-1",
        status="resting",
        filled_quantity=Decimal("0"),
        remaining_quantity=Decimal("5"),
    )
    return gw


class TestQuantizeBidAsk:
    def test_subcent_tick_quantization_and_passive_clamping(self):
        # 0.001 tick rounds bid down and ask up
        bid, ask = quantize_bid_ask(
            Decimal("0.5005"),
            Decimal("0.015"),
            Decimal("0.001"),
            best_bid=Decimal("0.495"),
            best_ask=Decimal("0.505"),
        )
        assert bid == Decimal("0.485")
        assert ask == Decimal("0.516")

        # Aggressive reservation skew is passively clamped behind opposing touch
        bid_c, ask_c = quantize_bid_ask(
            Decimal("0.520"),
            Decimal("0.005"),
            Decimal("0.001"),
            best_bid=Decimal("0.495"),
            best_ask=Decimal("0.505"),
        )
        assert bid_c == Decimal("0.504")  # strictly below best_ask 0.505
        assert ask_c == Decimal("0.525")

    def test_cent_tick_and_invalid_tick_rejected(self):
        bid, ask = quantize_bid_ask(Decimal("0.50"), Decimal("0.02"), Decimal("0.01"))
        assert bid == Decimal("0.48")
        assert ask == Decimal("0.52")

        with pytest.raises(ValueError, match="Invalid tick_size"):
            quantize_bid_ask(Decimal("0.50"), Decimal("0.02"), Decimal("0"))


class TestFailClosedHydration:
    @pytest.mark.asyncio
    async def test_hydration_requires_both_balance_and_positions(self):
        gw = _make_gateway()
        gw.get_balance.side_effect = RuntimeError("balance API 503")
        bot = PolymarketUSMarketMaker(gw, PolymarketUSBotConfig(market_slug="aec-nba-por-was-2026-12-26-v2"))
        assert await bot.hydrate_state() is False
        assert bot.is_hydrated is False
        _, _, _, _, mode = bot.compute_target_quotes()
        assert mode == "not_hydrated"

        gw2 = _make_gateway()
        gw2.get_positions.side_effect = RuntimeError("positions timeout")
        bot2 = PolymarketUSMarketMaker(gw2, PolymarketUSBotConfig(market_slug="aec-nba-por-was-2026-12-26-v2"))
        assert await bot2.hydrate_state() is False
        assert bot2.hydrated_balance is True
        assert bot2.hydrated_positions is False
        assert bot2.is_hydrated is False

    @pytest.mark.asyncio
    async def test_hydration_orphan_cleanup_live_vs_dry_run(self):
        orphan = NormalizedOpenOrder(
            venue="polymarket_us",
            market_id="aec-nba-por-was-2026-12-26-v2",
            order_id="orphan-1",
            client_order_id="cid-orphan",
            action="buy",
            side="yes",
            price_dollars=Decimal("0.45"),
            quantity=Decimal("5"),
            remaining_quantity=Decimal("5"),
            status="open",
        )
        # Dry-run skips orphan cancel mutations
        gw_dry = _make_gateway(open_orders=[orphan])
        bot_dry = PolymarketUSMarketMaker(
            gw_dry, PolymarketUSBotConfig(market_slug="aec-nba-por-was-2026-12-26-v2", dry_run=True)
        )
        assert await bot_dry.hydrate_state() is True
        gw_dry.cancel_all_orders.assert_not_called()

        # Live mode cancels orphans and fails closed if any remain open
        gw_live_stuck = _make_gateway(open_orders=[orphan])
        gw_live_stuck.get_open_orders.side_effect = [[orphan], [orphan]]
        bot_live_stuck = PolymarketUSMarketMaker(
            gw_live_stuck, PolymarketUSBotConfig(market_slug="aec-nba-por-was-2026-12-26-v2", dry_run=False)
        )
        assert await bot_live_stuck.hydrate_state() is False
        gw_live_stuck.cancel_all_orders.assert_called_once_with("aec-nba-por-was-2026-12-26-v2")

        # Live mode succeeds when orphan cancel verifies 0 remaining
        gw_live_ok = _make_gateway(open_orders=[orphan])
        gw_live_ok.get_open_orders.side_effect = [[orphan], []]
        bot_live_ok = PolymarketUSMarketMaker(
            gw_live_ok, PolymarketUSBotConfig(market_slug="aec-nba-por-was-2026-12-26-v2", dry_run=False)
        )
        assert await bot_live_ok.hydrate_state() is True


class TestWebSocketsAndPnLInvariants:
    @pytest.mark.asyncio
    async def test_private_ws_fills_preserve_total_pnl_invariant_and_rebates(self):
        slug = "aec-nba-por-was-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.500", best_ask="0.520")
        bot = PolymarketUSMarketMaker(gw, PolymarketUSBotConfig(market_slug=slug, tick_size=Decimal("0.001")))
        assert await bot.hydrate_state() is True

        # 1. Generic ORDER resting snapshot must NOT fabricate a fill from order total "quantity"
        bot.handle_private_ws_message({
            "type": "ORDER",
            "order": {
                "id": "ord-open-1",
                "marketSlug": slug,
                "intent": "ORDER_INTENT_BUY_LONG",
                "quantity": "5",
                "price": {"value": "0.490"},
                "state": "OPEN",
            },
        })
        assert bot.net_position == Decimal("0")

        # 2. Malformed fill price (>= 1.0) dropped at boundary before state mutation
        bot.handle_private_ws_message({
            "execution": {
                "executionId": "bad-px",
                "marketSlug": slug,
                "intent": "ORDER_INTENT_BUY_LONG",
                "lastFilledQuantity": "5",
                "lastFilledPrice": {"value": "1.25"},
            }
        })
        assert bot.net_position == Decimal("0")
        assert "bad-px" not in bot._seen_fill_ids

        # 3. Open long 4 @ $0.50 with maker rebate (-$0.004 = -0.4c)
        bot.handle_private_ws_message({
            "execution": {
                "executionId": "exec-1",
                "marketSlug": slug,
                "intent": "ORDER_INTENT_BUY_LONG",
                "lastFilledQuantity": "4",
                "lastFilledPrice": {"value": "0.500"},
                "fee": {"value": "-0.004"},
            }
        })
        assert bot.net_position == Decimal("4")

        # Duplicate executionId is ignored
        bot.handle_private_ws_message({
            "execution": {
                "executionId": "exec-1",
                "marketSlug": slug,
                "intent": "ORDER_INTENT_BUY_LONG",
                "lastFilledQuantity": "4",
                "lastFilledPrice": {"value": "0.500"},
                "fee": {"value": "-0.004"},
            }
        })
        assert bot.net_position == Decimal("4")

        # Mark moves to 0.54 via public WS update -> check Total = Realized + Unrealized
        bot.handle_public_ws_message({
            "marketData": {
                "marketSlug": slug,
                "bids": [{"px": {"value": "0.530"}, "qty": "20"}],
                "offers": [{"px": {"value": "0.550"}, "qty": "20"}],
            }
        })
        s1 = bot.pnl_tracker.get_market_summary(slug)
        assert s1["total_pnl_cents"] == pytest.approx(s1["realized_pnl_cents"] + s1["unrealized_pnl_cents"], abs=1e-6)
        assert s1["unrealized_pnl_cents"] == pytest.approx(4 * 4.0 + 0.4, abs=1e-4)

        # 4. Partial close 2 @ $0.54 with -$0.002 rebate (via SELL_LONG)
        bot.handle_private_ws_message({
            "execution": {
                "executionId": "exec-2",
                "marketSlug": slug,
                "intent": "ORDER_INTENT_SELL_LONG",
                "lastFilledQuantity": "2",
                "lastFilledPrice": {"value": "0.540"},
                "fee": {"value": "-0.002"},
            }
        })
        assert bot.net_position == Decimal("2")
        s2 = bot.pnl_tracker.get_market_summary(slug)
        assert s2["total_pnl_cents"] == pytest.approx(s2["realized_pnl_cents"] + s2["unrealized_pnl_cents"], abs=1e-6)
        assert s2["realized_pnl_cents"] == pytest.approx(2 * 4.0 + 0.2 + 0.2, abs=1e-4)

        # 5. Full close remaining 2 @ $0.55 (0 fee) -> position flat, unrealized == 0
        bot.handle_private_ws_message({
            "execution": {
                "executionId": "exec-3",
                "marketSlug": slug,
                "intent": "ORDER_INTENT_SELL_LONG",
                "lastFilledQuantity": "2",
                "lastFilledPrice": {"value": "0.550"},
                "fee": {"value": "0.000"},
            }
        })
        assert bot.net_position == Decimal("0")
        s3 = bot.pnl_tracker.get_market_summary(slug)
        assert s3["unrealized_pnl_cents"] == pytest.approx(0.0, abs=1e-6)
        assert s3["total_pnl_cents"] == pytest.approx(s3["realized_pnl_cents"], abs=1e-6)
        # Gross: 2*(54-50) + 2*(55-50) = 18c; rebates: +0.4c + 0.2c = +0.6c -> 18.6c
        assert s3["realized_pnl_cents"] == pytest.approx(18.6, abs=1e-4)


class TestRiskGuardrailsAndExecution:
    @pytest.mark.asyncio
    async def test_danger_band_underwater_tighten_and_stop_loss_ioc(self):
        slug = "aec-nba-por-was-2026-12-26-v2"
        pos = NormalizedPosition(
            venue="polymarket_us",
            market_id=slug,
            net_quantity=Decimal("4"),
            avg_entry_price_dollars=Decimal("0.550"),
        )
        gw = _make_gateway(positions=[pos], best_bid="0.490", best_ask="0.510")
        cfg = PolymarketUSBotConfig(
            market_slug=slug,
            tick_size=Decimal("0.001"),
            position_tighten_cents=5.0,
            position_stop_loss_cents=8.0,
            dry_run=False,
        )
        bot = PolymarketUSMarketMaker(gw, cfg)
        assert await bot.hydrate_state() is True

        # Mid is 50c vs entry 55c -> 5.0c adverse -> tighten mode (passive exit only at best_ask)
        bid_px, ask_px, bid_qty, ask_qty, mode = bot.compute_target_quotes()
        assert mode == "tighten"
        assert bid_px is None and bid_qty == Decimal("0")
        assert ask_px == Decimal("0.510") and ask_qty == Decimal("4")

        # Price drops further: mid 46c vs entry 55c -> 9.0c adverse -> stop_loss IOC cross at best_bid
        bot.handle_public_ws_message({
            "marketData": {"marketSlug": slug, "bestBid": {"value": "0.455"}, "bestOffer": {"value": "0.465"}}
        })
        mode_run = await bot.execute_quote_cycle()
        assert mode_run == "stop_loss"
        gw.cancel_all_orders.assert_called_with(slug)
        gw.place_order.assert_called_once()
        placed_req = gw.place_order.call_args.args[0]
        assert placed_req.action == "sell"
        assert placed_req.price_dollars == Decimal("0.455")
        assert placed_req.quantity == Decimal("4")
        assert placed_req.time_in_force == "ioc"
        assert placed_req.post_only is False
        assert placed_req.reduce_only is True

        # Danger band when flat suppresses both sides
        gw_flat = _make_gateway(best_bid="0.200", best_ask="0.220")
        bot_flat = PolymarketUSMarketMaker(gw_flat, cfg)
        assert await bot_flat.hydrate_state() is True
        b, a, bq, aq, m = bot_flat.compute_target_quotes()
        assert m == "danger_band"
        assert b is None and a is None and bq == Decimal("0") and aq == Decimal("0")

    @pytest.mark.asyncio
    async def test_expiry_cutoff_and_session_stop_loss(self):
        slug = "aec-nba-por-was-2026-12-26-v2"
        now = datetime.datetime(2026, 12, 26, 20, 0, 0, tzinfo=datetime.timezone.utc)
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")
        cfg = PolymarketUSBotConfig(
            market_slug=slug,
            expiration_buffer_minutes=25,
            end_time=now + datetime.timedelta(minutes=20),
            dry_run=False,
        )
        bot = PolymarketUSMarketMaker(gw, cfg)
        assert await bot.hydrate_state() is True
        _, _, _, _, mode = bot.compute_target_quotes(now=now)
        assert mode == "expiring"

        # Session stop-loss triggers cleanly when realized loss exceeds limit
        cfg2 = PolymarketUSBotConfig(market_slug=slug, max_session_loss_cents=50.0, dry_run=False)
        bot2 = PolymarketUSMarketMaker(gw, cfg2)
        assert await bot2.hydrate_state() is True
        bot2.pnl_tracker.record_fill(slug, "buy", "yes", 10, 60.0)
        bot2.pnl_tracker.record_fill(slug, "sell", "yes", 10, 50.0)  # -100c loss
        mode2 = await bot2.execute_quote_cycle()
        assert mode2 == "session_stop"
        assert bot2._session_stop_triggered is True
        gw.cancel_all_orders.assert_called_with(slug)

    @pytest.mark.asyncio
    async def test_ambiguous_order_latch_and_reconciliation(self):
        slug = "aec-nba-por-was-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")
        gw.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=slug,
            order_id=None,
            client_order_id="cid-unk",
            status="unknown",
            filled_quantity=Decimal("0"),
            remaining_quantity=Decimal("0"),
        )
        bot = PolymarketUSMarketMaker(
            gw, PolymarketUSBotConfig(market_slug=slug, tick_size=Decimal("0.001"), dry_run=False)
        )
        assert await bot.hydrate_state() is True

        await bot.execute_quote_cycle()
        assert bot._ambiguous_order_latch is True

        # If open orders fail to clear during reconciliation, stay latched and refuse to quote
        orphan = NormalizedOpenOrder(
            venue="polymarket_us",
            market_id=slug,
            order_id="unk-1",
            client_order_id="cid-unk-1",
            action="buy",
            side="yes",
            price_dollars=Decimal("0.48"),
            quantity=Decimal("5"),
            remaining_quantity=Decimal("5"),
            status="open",
        )
        gw.get_open_orders.side_effect = [[orphan], [orphan]]
        mode_hold = await bot.execute_quote_cycle()
        assert mode_hold == "ambiguous_hold"
        assert bot._ambiguous_order_latch is True

        # Once open orders clear and positions reconcile, latch releases
        gw.get_open_orders.side_effect = [[orphan], []]
        gw.place_order.return_value = NormalizedOrderResult(
            venue="polymarket_us",
            market_id=slug,
            order_id="ord-fresh",
            client_order_id="cid-fresh",
            status="resting",
            filled_quantity=Decimal("0"),
            remaining_quantity=Decimal("5"),
        )
        mode_resumed = await bot.execute_quote_cycle()
        assert mode_resumed == "normal"
        assert bot._ambiguous_order_latch is False

    @pytest.mark.asyncio
    async def test_kill_switch_verification(self):
        gw = _make_gateway()
        ks = PolymarketUSKillSwitch(gw, market_slug="slug-1")
        assert await ks.trigger("test") is True
        gw.cancel_all_orders.assert_called_once_with("slug-1")

        gw.get_open_orders.return_value = [
            NormalizedOpenOrder(
                venue="polymarket_us",
                market_id="slug-1",
                order_id="stuck-1",
                client_order_id="cid-stuck",
                action="buy",
                side="yes",
                price_dollars=Decimal("0.50"),
                quantity=Decimal("1"),
                remaining_quantity=Decimal("1"),
                status="open",
            )
        ]
        assert await ks.trigger("test-stuck") is False


class TestPolymarketUSOrchestratorStandby:
    @pytest.mark.asyncio
    async def test_standby_mode_starts_metrics_and_exits_cleanly_without_keys(self, monkeypatch):
        import config
        import main as main_mod

        monkeypatch.setattr(config, "EXCHANGE", "polymarket_us")
        monkeypatch.setattr(config, "POLYMARKET_BOT_ENABLED", False)
        monkeypatch.setattr(config, "POLYMARKET_KEY_ID", None)
        monkeypatch.setattr(config, "POLYMARKET_SECRET_KEY", None)

        captured_handlers = {}

        def _fake_signal(sig, handler):
            captured_handlers[sig] = handler

        with patch("utils.metrics.start_metrics_server") as mock_metrics, \
             patch("main.signal.signal", side_effect=_fake_signal):
            task = asyncio.create_task(main_mod.main())
            await asyncio.sleep(0.05)
            mock_metrics.assert_called_once_with(8000)
            assert len(captured_handlers) >= 1
            # Trigger graceful SIGTERM shutdown
            next(iter(captured_handlers.values()))(15, None)
            await asyncio.wait_for(task, timeout=2.0)
