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
import logging
import time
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
        gw_live_stuck.get_open_orders.return_value = [orphan]
        bot_live_stuck = PolymarketUSMarketMaker(
            gw_live_stuck,
            PolymarketUSBotConfig(
                market_slug="aec-nba-por-was-2026-12-26-v2",
                dry_run=False,
                cancel_verify_delays=(0.0, 0.0),
            ),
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
        assert placed_req.price_dollars == Decimal("0.425")  # best_bid (0.455) - 3.0c IOC slippage buffer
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
            gw,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                dry_run=False,
                cancel_verify_delays=(0.0, 0.0),
            ),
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
        gw.get_open_orders.return_value = [orphan]
        mode_hold = await bot.execute_quote_cycle()
        assert mode_hold == "ambiguous_hold"
        assert bot._ambiguous_order_latch is True

        # Once open orders clear after async propagation delay (returns [orphan] on first poll, then []),
        # latch releases cleanly without false failure
        gw.get_open_orders.side_effect = [[orphan], [orphan], []]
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
        ks = PolymarketUSKillSwitch(gw, market_slug="slug-1", cancel_verify_delays=(0.0, 0.0))
        assert await ks.trigger("test") is True
        gw.cancel_all_orders.assert_called_once_with("slug-1")

        stuck_order = NormalizedOpenOrder(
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
        # Async cancel propagation: still visible on first poll, cleared on second -> succeeds!
        gw.get_open_orders.side_effect = [[stuck_order], []]
        assert await ks.trigger("test-async-clear") is True

        # Truly stuck order across all polls -> fails closed
        gw.get_open_orders.side_effect = None
        gw.get_open_orders.return_value = [stuck_order]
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
             patch("main.signal.signal", side_effect=_fake_signal), \
             patch("logging.basicConfig") as mock_basic_config:
            task = asyncio.create_task(main_mod.main())
            await asyncio.sleep(0.05)
            mock_metrics.assert_called_once_with(8000)
            mock_basic_config.assert_called_once()
            assert mock_basic_config.call_args.kwargs["level"] == logging.INFO
            assert len(captured_handlers) >= 1
            # Trigger graceful SIGTERM shutdown
            next(iter(captured_handlers.values()))(15, None)
            await asyncio.wait_for(task, timeout=2.0)

    @pytest.mark.asyncio
    async def test_enabled_orchestrator_uses_secret_key_and_retains_pooled_pnl(self, monkeypatch):
        import base64
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives import serialization
        import config
        import main as main_mod
        from utils.polymarket_us_discovery import PolymarketUSMarketCandidate

        priv = Ed25519PrivateKey.generate()
        raw_32 = priv.private_bytes(
            serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption()
        )
        secret_b64 = base64.b64encode(raw_32).decode("ascii")

        monkeypatch.setattr(config, "EXCHANGE", "polymarket_us")
        monkeypatch.setattr(config, "POLYMARKET_BOT_ENABLED", True)
        monkeypatch.setattr(config, "POLYMARKET_DRY_RUN", True)
        monkeypatch.setattr(config, "POLYMARKET_KEY_ID", "pm-live-key")
        monkeypatch.setattr(config, "POLYMARKET_SECRET_KEY", secret_b64)
        monkeypatch.setattr(config, "POLYMARKET_TARGET_SLUG", "")
        monkeypatch.setattr(config, "POLYMARKET_MAX_CONCURRENT_MARKETS", 1)
        monkeypatch.setattr(config, "POLYMARKET_MAX_SESSION_LOSS_CENTS", 100.0)

        created_trackers = []

        class _FakeSlot:
            def __init__(self, client, cfg, **kwargs):
                self.client = client
                self.market_slug = cfg.market_slug
                self.pnl_tracker = kwargs["pnl_tracker"]
                self._session_stop_triggered = False
                created_trackers.append(self.pnl_tracker)

            def request_stop(self):
                pass

            async def drain_inflight_submissions(self):
                return True

            async def start(self):
                # Cycle 1 incurs -60c loss; cycle 2 incurs another -50c loss (pooled -110c <= -100c)
                if len(created_trackers) == 1:
                    self.pnl_tracker.record_fill("slug-a", "buy", "yes", 10, 56.0)
                    self.pnl_tracker.record_fill("slug-a", "sell", "yes", 10, 50.0)
                else:
                    self.pnl_tracker.record_fill("slug-b", "buy", "yes", 10, 55.0)
                    self.pnl_tracker.record_fill("slug-b", "sell", "yes", 10, 50.0)

            async def stop(self):
                return True

        cands = [
            [PolymarketUSMarketCandidate(slug="slug-a", title="A", league="nba")],
            [PolymarketUSMarketCandidate(slug="slug-b", title="B", league="nba")],
            [PolymarketUSMarketCandidate(slug="slug-c", title="C", league="nba")],
        ]

        with patch("utils.metrics.start_metrics_server"), \
             patch("main.signal.signal"), \
             patch("utils.polymarket_us_discovery.discover_polymarket_us_markets", side_effect=cands), \
             patch("strategy.polymarket_us_market_maker.PolymarketUSMarketMaker", _FakeSlot):
            await asyncio.wait_for(main_mod.run_polymarket_us_orchestrator(), timeout=3.0)

        # Should stop after cycle 2 because pooled loss (-110c) breached -100c limit, sharing one tracker
        assert len(created_trackers) == 2
        assert created_trackers[0] is created_trackers[1]


class TestPR112ReviewHardening:
    def test_docker_compose_uses_on_failure_restart_policy(self):
        from pathlib import Path

        compose_text = Path("docker-compose.yml").read_text(encoding="utf-8")
        pm_section = compose_text.split("polymarket-bot:", 1)[1].split("recorder:", 1)[0]
        assert "restart: on-failure" in pm_section
        assert "restart: always" not in pm_section

    def test_public_ws_receives_gateway_auth_headers(self):
        import base64
        from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
        from cryptography.hazmat.primitives import serialization
        from auth.polymarket_us_auth import PolymarketUSAuth

        priv = Ed25519PrivateKey.generate()
        raw_32 = priv.private_bytes(
            serialization.Encoding.Raw, serialization.PrivateFormat.Raw, serialization.NoEncryption()
        )
        auth = PolymarketUSAuth(key_id="ws-auth-key", secret_key=base64.b64encode(raw_32).decode("ascii"))
        gw = _make_gateway()
        gw.auth = auth
        bot = PolymarketUSMarketMaker(gw, PolymarketUSBotConfig(market_slug="slug-auth"))
        assert bot.public_ws.auth is auth
        headers = bot.public_ws.build_handshake_headers()
        assert headers["X-PM-Access-Key"] == "ws-auth-key"
        assert "X-PM-Signature" in headers

    @pytest.mark.asyncio
    async def test_hydration_cancels_orphans_before_fetching_positions(self):
        slug = "aec-nba-por-was-2026-12-26-v2"
        call_order = []
        orphan = NormalizedOpenOrder(
            venue="polymarket_us",
            market_id=slug,
            order_id="orphan-pre",
            client_order_id="cid-o",
            action="buy",
            side="yes",
            price_dollars=Decimal("0.48"),
            quantity=Decimal("5"),
            remaining_quantity=Decimal("5"),
            status="open",
        )
        gw = _make_gateway()
        open_calls = {"n": 0}

        def _get_open(mkt):
            call_order.append("get_open_orders")
            open_calls["n"] += 1
            return [orphan] if open_calls["n"] == 1 else []

        def _cancel_all(mkt):
            call_order.append("cancel_all_orders")
            return 1

        def _get_pos():
            call_order.append("get_positions")
            return [
                NormalizedPosition(
                    venue="polymarket_us",
                    market_id=slug,
                    net_quantity=Decimal("2"),
                    avg_entry_price_dollars=Decimal("0.48"),
                )
            ]

        gw.get_open_orders.side_effect = _get_open
        gw.cancel_all_orders.side_effect = _cancel_all
        gw.get_positions.side_effect = _get_pos

        bot = PolymarketUSMarketMaker(gw, PolymarketUSBotConfig(market_slug=slug, dry_run=False))
        assert await bot.hydrate_state() is True
        assert call_order.index("cancel_all_orders") < call_order.index("get_positions")
        assert bot.net_position == Decimal("2")

    @pytest.mark.asyncio
    async def test_documented_private_ws_execution_balance_and_position_envelopes(self):
        slug = "aec-nba-por-was-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.500", best_ask="0.520")
        bot = PolymarketUSMarketMaker(gw, PolymarketUSBotConfig(market_slug=slug))
        assert await bot.hydrate_state() is True
        bot.active_bid_id = "ord-doc-1"

        # Documented `orderSubscriptionUpdate.execution` envelope with `lastShares`, `lastPx`, nested `order`
        bot.handle_private_ws_message({
            "subscriptionType": "SUBSCRIPTION_TYPE_ORDER",
            "orderSubscriptionUpdate": {
                "execution": {
                    "id": "exec-doc-1",
                    "lastShares": "3",
                    "lastPx": {"value": "0.505", "currency": "USD"},
                    "fee": {"value": "-0.003"},
                    "order": {
                        "id": "ord-doc-1",
                        "marketSlug": slug,
                        "intent": "ORDER_INTENT_BUY_LONG",
                        "state": "ORDER_STATE_FILLED",
                    },
                }
            },
        })
        assert bot.net_position == Decimal("3")
        assert bot.active_bid_id is None  # cleared by terminal ORDER_STATE_FILLED

        # Duplicate execution id is ignored
        bot.handle_private_ws_message({
            "orderSubscriptionUpdate": {
                "execution": {
                    "id": "exec-doc-1",
                    "lastShares": "3",
                    "lastPx": {"value": "0.505"},
                    "order": {"id": "ord-doc-1", "marketSlug": slug, "intent": "ORDER_INTENT_BUY_LONG"},
                }
            }
        })
        assert bot.net_position == Decimal("3")

        # Documented `accountBalancesSnapshot.balances`
        bot.handle_private_ws_message({
            "accountBalancesSnapshot": {
                "balances": [{"buyingPower": "312.50", "currentBalance": "325.00"}]
            }
        })
        assert bot.available_dollars == Decimal("312.50")
        assert bot.total_equity_dollars == Decimal("325.00")

        # Documented `accountBalancesUpdate.balanceChange.afterBalance`
        bot.handle_private_ws_message({
            "accountBalancesUpdate": {
                "balanceChange": {
                    "afterBalance": {"buyingPower": "300.00", "currentBalance": "324.50"}
                }
            }
        })
        assert bot.available_dollars == Decimal("300.00")
        assert bot.total_equity_dollars == Decimal("324.50")

        # Documented `positionSubscriptionUpdate` reconciles drift
        bot.handle_private_ws_message({
            "positionSubscriptionUpdate": {
                "positions": {slug: {"netPosition": "5"}}
            }
        })
        assert bot.net_position == Decimal("5")

    @pytest.mark.asyncio
    async def test_stale_book_cancels_quotes_and_ratio_cap_enforces_one_contract_floor(self):
        slug = "aec-nba-por-was-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")
        cfg = PolymarketUSBotConfig(
            market_slug=slug,
            tick_size=Decimal("0.001"),
            order_size=Decimal("5"),
            max_position_contracts=Decimal("5"),
            max_quote_position_ratio=0.1,  # 5 * 0.1 = 0.5 -> must floor to 1, NOT bypass to 5
            max_book_age_seconds=10.0,
            dry_run=False,
        )
        bot = PolymarketUSMarketMaker(gw, cfg)
        assert await bot.hydrate_state() is True

        bid_px, ask_px, bid_qty, ask_qty, mode = bot.compute_target_quotes()
        assert mode == "normal"
        assert bid_qty == Decimal("1")
        assert ask_qty == Decimal("1")

        # Place live quotes, then age book past max_book_age_seconds -> stale_book cancels quotes
        await bot.execute_quote_cycle()
        assert bot.active_bid_id == "ord-1"
        bot._last_bid_update_mono = bot._last_bid_update_mono - 20.0
        bot._last_ask_update_mono = bot._last_ask_update_mono - 20.0
        mode_stale = await bot.execute_quote_cycle()
        assert mode_stale == "stale_book"
        assert gw.cancel_order.call_count >= 1
        assert bot.active_bid_id is None
        assert bot.active_ask_id is None

        # Follow-up #3: A bid-only WS update after expiry MUST NOT revive a stale ask side
        bot.handle_public_ws_message({
            "marketData": {
                "marketSlug": slug,
                "bids": [{"px": {"value": "0.495"}, "qty": "25"}],
            }
        })
        assert bot.is_book_stale() is True
        _, _, _, _, mode_one_sided = bot.compute_target_quotes()
        assert mode_one_sided == "stale_book"

        # Once the ask side also receives a fresh update, quoting resumes normally
        bot.handle_public_ws_message({
            "marketData": {
                "marketSlug": slug,
                "offers": [{"px": {"value": "0.515"}, "qty": "25"}],
            }
        })
        assert bot.is_book_stale() is False
        _, _, _, _, mode_fresh = bot.compute_target_quotes()
        assert mode_fresh == "normal"

    @pytest.mark.asyncio
    async def test_failed_cancellation_blocks_stop_loss_ioc_and_raises_on_session_stop(self):
        slug = "aec-nba-por-was-2026-12-26-v2"
        pos = NormalizedPosition(
            venue="polymarket_us",
            market_id=slug,
            net_quantity=Decimal("4"),
            avg_entry_price_dollars=Decimal("0.550"),
        )
        stuck = NormalizedOpenOrder(
            venue="polymarket_us",
            market_id=slug,
            order_id="stuck-bid",
            client_order_id="cid-s",
            action="buy",
            side="yes",
            price_dollars=Decimal("0.450"),
            quantity=Decimal("4"),
            remaining_quantity=Decimal("4"),
            status="open",
        )
        gw = _make_gateway(positions=[pos], best_bid="0.455", best_ask="0.465")
        bot = PolymarketUSMarketMaker(
            gw,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                position_stop_loss_cents=8.0,
                max_session_loss_cents=50.0,
                dry_run=False,
            ),
        )
        assert await bot.hydrate_state() is True
        bot.active_bid_id = "stuck-bid"
        gw.get_open_orders.return_value = [stuck]  # KillSwitch verification fails!

        # 1. Stop-loss MUST NOT submit IOC or clear active_bid_id when cancellation fails
        res_mode = await bot.execute_quote_cycle()
        assert res_mode == "ambiguous_hold"
        assert bot._ambiguous_order_latch is True
        assert bot.active_bid_id == "stuck-bid"
        gw.place_order.assert_not_called()

        # 2. Session stop-loss MUST raise RuntimeError when cancellation fails
        bot._ambiguous_order_latch = False
        bot.pnl_tracker.record_fill(slug, "buy", "yes", 10, 60.0)
        bot.pnl_tracker.record_fill(slug, "sell", "yes", 10, 50.0)  # -100c loss
        with pytest.raises(RuntimeError, match="could not confirm order cancellation"):
            await bot.execute_quote_cycle()

    @pytest.mark.asyncio
    async def test_private_ws_gap_reconnect_reconciliation_and_subscription_enums(self):
        slug = "aec-nba-por-was-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")

        class _StubWS:
            def __init__(self):
                self.is_connected = False
                self.connect_epoch = 0
                self.subs = []

            def add_message_handler(self, fn):
                pass

            def register_subscription(self, sub_type, slugs=None):
                self.subs.append((sub_type, slugs))

            async def run(self):
                await asyncio.sleep(10)

            async def stop(self):
                self.is_connected = False

        pub_ws = _StubWS()
        priv_ws = _StubWS()
        bot = PolymarketUSMarketMaker(
            gw,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                reconcile_interval_seconds=60.0,
                dry_run=False,
            ),
            public_ws=pub_ws,
            private_ws=priv_ws,
        )
        assert await bot.hydrate_state() is True

        # 1. Disconnected private WS suspends quoting with private_ws_gap
        assert await bot.execute_quote_cycle() == "private_ws_gap"
        gw.place_order.assert_not_called()

        # 2. Private WS connects (epoch=1) and exchange shows drifted position=2 -> reconciles before quoting
        priv_ws.is_connected = True
        priv_ws.connect_epoch = 1
        gw.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=slug, net_quantity=Decimal("2"))
        ]
        assert await bot.execute_quote_cycle() == "normal"
        assert bot.net_position == Decimal("2")
        assert bot._last_synced_private_epoch == 1

        # 3. Sub-second reconnect (epoch=2) triggers fresh reconciliation even if is_connected stayed True
        priv_ws.connect_epoch = 2
        gw.get_positions.return_value = [
            NormalizedPosition(venue="polymarket_us", market_id=slug, net_quantity=Decimal("3"))
        ]
        assert await bot.execute_quote_cycle() == "normal"
        assert bot.net_position == Decimal("3")
        assert bot._last_synced_private_epoch == 2

        # 4. start() registers documented SUBSCRIPTION_TYPE_* enum strings
        bot.cfg = PolymarketUSBotConfig(market_slug=slug, dry_run=True)
        task = asyncio.create_task(bot.start())
        await asyncio.sleep(0.05)
        bot.request_stop()
        await asyncio.wait_for(task, timeout=2.0)
        assert ("SUBSCRIPTION_TYPE_MARKET_DATA", [slug]) in pub_ws.subs
        assert ("SUBSCRIPTION_TYPE_ORDER", None) in priv_ws.subs
        assert ("SUBSCRIPTION_TYPE_POSITION", None) in priv_ws.subs
        assert ("SUBSCRIPTION_TYPE_ACCOUNT_BALANCE", None) in priv_ws.subs

    @pytest.mark.asyncio
    async def test_stop_drains_inflight_order_submission_before_kill_switch_sweep(self):
        import threading

        slug = "aec-nba-por-was-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")
        events = []
        entered = threading.Event()
        release = threading.Event()

        def _slow_place(req):
            events.append("place_started")
            entered.set()
            release.wait(timeout=2.0)
            events.append("place_finished")
            return NormalizedOrderResult(
                venue="polymarket_us",
                market_id=slug,
                order_id="late-ord",
                client_order_id="cid-late",
                status="resting",
                filled_quantity=Decimal("0"),
                remaining_quantity=req.quantity,
            )

        def _cancel_all(mkt):
            events.append("cancel_all")
            return 1

        gw.place_order.side_effect = _slow_place
        gw.cancel_all_orders.side_effect = _cancel_all

        bot = PolymarketUSMarketMaker(
            gw, PolymarketUSBotConfig(market_slug=slug, tick_size=Decimal("0.001"), dry_run=False)
        )
        assert await bot.hydrate_state() is True

        quote_task = asyncio.create_task(bot.execute_quote_cycle())
        await asyncio.to_thread(entered.wait, 2.0)

        # Start stop() while place_order is still in-flight, then release worker thread
        stop_task = asyncio.create_task(bot.stop())
        await asyncio.sleep(0.05)
        assert "cancel_all" not in events  # stop() MUST wait for in-flight place_order first!
        release.set()

        stopped_ok = await asyncio.wait_for(stop_task, timeout=3.0)
        await asyncio.gather(quote_task, return_exceptions=True)
        assert stopped_ok is True
        assert events.index("place_finished") < events.index("cancel_all")

    @pytest.mark.asyncio
    async def test_stop_final_sweep_runs_after_submission_exceeding_drain_timeout(self):
        import threading

        slug = "aec-nba-por-was-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")
        events = []
        entered = threading.Event()
        release = threading.Event()

        def _very_slow_place(req):
            events.append("place_started")
            entered.set()
            release.wait(timeout=2.0)
            events.append("place_finished")
            return NormalizedOrderResult(
                venue="polymarket_us",
                market_id=slug,
                order_id="straggler-ord",
                client_order_id="cid-straggler",
                status="resting",
                filled_quantity=Decimal("0"),
                remaining_quantity=req.quantity,
            )

        def _cancel_all(mkt):
            events.append("cancel_all")
            return 1

        gw.place_order.side_effect = _very_slow_place
        gw.cancel_all_orders.side_effect = _cancel_all

        bot = PolymarketUSMarketMaker(
            gw,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                drain_timeout_seconds=0.05,
                dry_run=False,
            ),
        )
        assert await bot.hydrate_state() is True

        quote_task = asyncio.create_task(bot.execute_quote_cycle())
        await asyncio.to_thread(entered.wait, 2.0)

        # Hold submission past drain_timeout_seconds (0.05s); interim sweep runs, then straggler finishes,
        # then FINAL sweep MUST run after place_finished!
        stop_task = asyncio.create_task(bot.stop())
        await asyncio.sleep(0.12)
        assert "cancel_all" in events  # interim sweep ran without leaving resting orders exposed
        assert not stop_task.done()    # stop() MUST still be waiting for the straggler before final sweep
        release.set()

        stopped_ok = await asyncio.wait_for(stop_task, timeout=3.0)
        await asyncio.gather(quote_task, return_exceptions=True)
        assert stopped_ok is True
        last_cancel_idx = len(events) - 1 - events[::-1].index("cancel_all")
        assert events.index("place_finished") < last_cancel_idx

    @pytest.mark.asyncio
    async def test_ws_publishes_connected_after_replay_and_rechecks_private_ws_before_submit(self):
        from data.polymarket_us_ws import PolymarketUSWebSocketClient

        # 1. PolymarketUSWebSocketClient must NOT publish is_connected=True before replay & epoch advance
        observed_during_send = []

        class _ReplayCheckWS:
            def __init__(self, ws_client):
                self._ws_client = ws_client

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def send(self, data):
                observed_during_send.append((self._ws_client.is_connected, self._ws_client.connect_epoch))

            def __aiter__(self):
                return self

            async def __anext__(self):
                # Once iteration begins, replay finished so connected=True and epoch=1
                assert self._ws_client.is_connected is True
                assert self._ws_client.connect_epoch == 1
                raise StopAsyncIteration

        ws_client_holder = {}

        def _connect_fn(url, **kwargs):
            return _ReplayCheckWS(ws_client_holder["client"])

        ws_client = PolymarketUSWebSocketClient(connect_fn=_connect_fn)
        ws_client_holder["client"] = ws_client
        ws_client.register_subscription("SUBSCRIPTION_TYPE_MARKET_DATA", ["slug-1"])
        await ws_client.connect_once()
        assert observed_during_send == [(False, 0)]
        assert ws_client.connect_epoch == 1

        # 2. Mid-reconciliation drop/reconnect AND pre-submit disconnect must abort order submission
        slug = "aec-nba-por-was-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")

        class _FlakyPrivWS:
            def __init__(self):
                self.is_connected = True
                self.connect_epoch = 1

            async def stop(self):
                self.is_connected = False

        priv_ws = _FlakyPrivWS()
        bot = PolymarketUSMarketMaker(
            gw,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                post_fill_pause_seconds=0.0,
                dry_run=False,
            ),
            private_ws=priv_ws,
        )
        assert await bot.hydrate_state() is True

        # Drop private WS during awaited reconciliation -> must NOT mark epoch synced or place orders
        def _pos_while_dropping():
            priv_ws.is_connected = False
            return []

        gw.get_positions.side_effect = _pos_while_dropping
        assert await bot.execute_quote_cycle() == "private_ws_gap"
        assert bot._last_synced_private_epoch == 0
        gw.place_order.assert_not_called()

        # Reconnect cleanly, then drop private WS during replace-cancel right before place_order -> must abort submit
        priv_ws.is_connected = True
        priv_ws.connect_epoch = 2
        gw.get_positions.side_effect = None
        gw.get_positions.return_value = []
        gw.get_open_orders.return_value = [
            NormalizedOpenOrder(
                venue="polymarket_us",
                market_id=slug,
                order_id="old-bid",
                client_order_id="cid-old",
                action="buy",
                side="yes",
                price_dollars=Decimal("0.400"),
                quantity=Decimal("5"),
                remaining_quantity=Decimal("5"),
                status="open",
            )
        ]
        bot.active_bid_id = "old-bid"
        bot.active_bid_price = Decimal("0.400")
        bot.active_bid_qty = Decimal("5")

        def _cancel_while_dropping(oid, mkt):
            priv_ws.is_connected = False
            return True

        gw.cancel_order.side_effect = _cancel_while_dropping
        await bot.execute_quote_cycle()
        gw.cancel_order.assert_called_once_with("old-bid", slug)
        gw.place_order.assert_not_called()

    @pytest.mark.asyncio
    async def test_stale_one_sided_book_does_not_corrupt_pnl_or_trigger_false_session_stop(self):
        slug = "aec-nba-por-was-2026-12-26-v2"
        # Hold 10 contracts long @ 50c; max_session_loss_cents = 100c
        pos = NormalizedPosition(
            venue="polymarket_us",
            market_id=slug,
            net_quantity=Decimal("10"),
            avg_entry_price_dollars=Decimal("0.500"),
        )
        gw = _make_gateway(positions=[pos], best_bid="0.490", best_ask="0.510")
        cfg = PolymarketUSBotConfig(
            market_slug=slug,
            tick_size=Decimal("0.001"),
            max_book_age_seconds=10.0,
            max_session_loss_cents=100.0,
            dry_run=True,
        )
        bot = PolymarketUSMarketMaker(gw, cfg)
        assert await bot.hydrate_state() is True
        initial_mid = bot.pnl_tracker.get_or_create_market(slug).last_mid_price
        assert initial_mid == pytest.approx(50.0, abs=1e-4)

        # Expire both sides, then deliver a crash bid-only update (0.05) while ask (0.51) is stale!
        # Mid with stale ask would be 28c -> -220c unrealized loss -> would falsely breach -100c stop.
        bot._last_bid_update_mono -= 20.0
        bot._last_ask_update_mono -= 20.0
        bot.handle_public_ws_message({
            "marketData": {
                "marketSlug": slug,
                "bids": [{"px": {"value": "0.050"}, "qty": "10"}],
            }
        })
        # Stale midpoint MUST NOT overwrite last_mid_price in PnLTracker
        assert bot.pnl_tracker.get_or_create_market(slug).last_mid_price == pytest.approx(50.0, abs=1e-4)
        # compute_target_quotes MUST return stale_book (NOT false session_stop)
        _, _, _, _, mode = bot.compute_target_quotes()
        assert mode == "stale_book"
        assert bot._session_stop_triggered is False

        # Realized-loss protection MUST still trigger session_stop even while book is stale!
        bot.pnl_tracker.record_fill(slug, "sell", "yes", 10, 35.0)  # -150c realized loss <= -100c
        _, _, _, _, mode_realized = bot.compute_target_quotes()
        assert mode_realized == "session_stop"
        assert bot._session_stop_triggered is True

    @pytest.mark.asyncio
    async def test_reconciliation_retries_when_private_ws_fill_races_in_flight_rest_snapshot(self):
        import threading

        slug = "aec-nba-por-was-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")

        class _StubPrivWS:
            def __init__(self):
                self.is_connected = True
                self.connect_epoch = 1

            async def stop(self):
                self.is_connected = False

        priv_ws = _StubPrivWS()
        bot = PolymarketUSMarketMaker(
            gw,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                post_fill_pause_seconds=0.0,
                dry_run=False,
            ),
            private_ws=priv_ws,
        )
        assert await bot.hydrate_state() is True

        entered_first = threading.Event()
        release_first = threading.Event()
        call_count = {"n": 0}

        def _racing_get_positions():
            call_count["n"] += 1
            if call_count["n"] == 1:
                entered_first.set()
                release_first.wait(timeout=2.0)
                # Stale pre-fill snapshot: 0 contracts
                return []
            # Retry snapshot reflects the fill that landed during attempt 1: 3 contracts
            return [
                NormalizedPosition(
                    venue="polymarket_us",
                    market_id=slug,
                    net_quantity=Decimal("3"),
                    avg_entry_price_dollars=Decimal("0.500"),
                )
            ]

        gw.get_positions.side_effect = _racing_get_positions

        cycle_task = asyncio.create_task(bot.execute_quote_cycle())
        await asyncio.to_thread(entered_first.wait, 2.0)

        # Deliver a live private WS fill WHILE get_positions() attempt 1 is in flight!
        bot.handle_private_ws_message({
            "orderSubscriptionUpdate": {
                "execution": {
                    "id": "exec-race-1",
                    "lastShares": "3",
                    "lastPx": {"value": "0.500"},
                    "order": {
                        "id": "ord-race-1",
                        "marketSlug": slug,
                        "intent": "ORDER_INTENT_BUY_LONG",
                        "state": "ORDER_STATE_FILLED",
                    },
                }
            }
        })
        assert bot.net_position == Decimal("3")
        release_first.set()

        mode = await asyncio.wait_for(cycle_task, timeout=3.0)
        assert mode == "normal"
        # Attempt 1's stale 0 snapshot MUST NOT overwrite the 3-contract fill; retry ran cleanly
        assert call_count["n"] == 2
        assert bot.net_position == Decimal("3")
        assert bot._last_synced_private_epoch == 1

    @pytest.mark.asyncio
    async def test_pre_ack_terminal_ws_rejection_prevents_installing_dead_order(self):
        import threading

        slug = "aec-nba-por-was-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")
        entered = threading.Event()
        release = threading.Event()

        def _slow_ack(req):
            if req.action == "buy":
                entered.set()
                release.wait(timeout=2.0)
                return NormalizedOrderResult(
                    venue="polymarket_us",
                    market_id=slug,
                    order_id="rej-before-ack",
                    client_order_id="cid-rej",
                    status="resting",
                    filled_quantity=Decimal("0"),
                    remaining_quantity=req.quantity,
                )
            return NormalizedOrderResult(
                venue="polymarket_us",
                market_id=slug,
                order_id="healthy-ask",
                client_order_id="cid-ask",
                status="resting",
                filled_quantity=Decimal("0"),
                remaining_quantity=req.quantity,
            )

        gw.place_order.side_effect = _slow_ack
        bot = PolymarketUSMarketMaker(
            gw, PolymarketUSBotConfig(market_slug=slug, tick_size=Decimal("0.001"), dry_run=False)
        )
        assert await bot.hydrate_state() is True

        cycle_task = asyncio.create_task(bot.execute_quote_cycle())
        await asyncio.to_thread(entered.wait, 2.0)

        # Terminal WS rejection arrives BEFORE the async HTTP 200 ack returns!
        bot.handle_private_ws_message({
            "orderSubscriptionUpdate": {
                "order": {
                    "id": "rej-before-ack",
                    "marketSlug": slug,
                    "state": "ORDER_STATE_REJECTED",
                }
            }
        })
        release.set()

        await asyncio.wait_for(cycle_task, timeout=3.0)
        # Rejected order MUST NOT be installed as active_bid_id; healthy ask IS installed
        assert bot.active_bid_id is None
        assert bot.active_ask_id == "healthy-ask"

    @pytest.mark.asyncio
    async def test_stop_loss_recomputes_exit_after_cancel_polling_fill(self):
        slug = "aec-nba-por-was-2026-12-26-v2"
        pos = NormalizedPosition(
            venue="polymarket_us",
            market_id=slug,
            net_quantity=Decimal("4"),
            avg_entry_price_dollars=Decimal("0.550"),
        )
        gw = _make_gateway(positions=[pos], best_bid="0.455", best_ask="0.465")
        cfg = PolymarketUSBotConfig(
            market_slug=slug,
            tick_size=Decimal("0.001"),
            position_stop_loss_cents=8.0,
            cancel_verify_delays=(0.0, 0.0),
            dry_run=False,
        )
        bot = PolymarketUSMarketMaker(gw, cfg)
        assert await bot.hydrate_state() is True

        # Case 1: Buy fill adds 2 more contracts (4 -> 6) during cancel sweep -> IOC must sell 6, not 4!
        def _cancel_adds_position(mkt):
            bot.handle_private_ws_message({
                "orderSubscriptionUpdate": {
                    "execution": {
                        "id": "exec-sl-add",
                        "lastShares": "2",
                        "lastPx": {"value": "0.455"},
                        "order": {"id": "ord-sl-1", "marketSlug": slug, "intent": "ORDER_INTENT_BUY_LONG"},
                    }
                }
            })
            return 1

        gw.cancel_all_orders.side_effect = _cancel_adds_position
        mode = await bot.execute_quote_cycle()
        assert mode == "stop_loss"
        gw.place_order.assert_called_once()
        ioc_req = gw.place_order.call_args.args[0]
        assert ioc_req.action == "sell"
        assert ioc_req.quantity == Decimal("6")
        assert ioc_req.price_dollars == Decimal("0.425")  # best_bid (0.455) - 3.0c IOC slippage buffer

        # Case 2: Position flattens to 0 during cancel sweep -> MUST skip IOC submission entirely!
        gw.place_order.reset_mock()
        # Move mid down to 42.0c so avg entry (~51.83c) is >= 8c underwater (stop_loss)
        bot.handle_public_ws_message({
            "marketData": {
                "marketSlug": slug,
                "bids": [{"px": {"value": "0.415"}, "qty": "20"}],
                "offers": [{"px": {"value": "0.425"}, "qty": "20"}],
            }
        })

        def _cancel_flattens_position(mkt):
            bot.handle_private_ws_message({
                "orderSubscriptionUpdate": {
                    "execution": {
                        "id": "exec-sl-flat",
                        "lastShares": "6",
                        "lastPx": {"value": "0.415"},
                        "order": {"id": "ord-sl-2", "marketSlug": slug, "intent": "ORDER_INTENT_SELL_LONG"},
                    }
                }
            })
            return 1

        gw.cancel_all_orders.side_effect = _cancel_flattens_position
        mode2 = await bot.execute_quote_cycle()
        assert mode2 == "stop_loss"
        assert bot.net_position == Decimal("0")
        gw.place_order.assert_not_called()

    @pytest.mark.asyncio
    async def test_polymarket_us_slack_alerts_use_exchange_header_and_fire_on_risk_events(self, monkeypatch):
        import config
        import utils.alerting as alerting_mod

        alerting_mod.reset_alert_history()
        monkeypatch.setattr(config, "EXCHANGE", "polymarket_us")
        monkeypatch.setattr(alerting_mod, "ALERT_WEBHOOK_URL", "https://hooks.slack.com/services/T00/B00/XXX")

        posted_payloads = []

        def _fake_post(url, json=None, headers=None, timeout=5):
            posted_payloads.append(json)
            resp = MagicMock(status_code=200, text="ok")
            return resp

        with patch("utils.alerting.requests.post", side_effect=_fake_post):
            await alerting_mod.send_alert("Test Polymarket US live alert", bypass_throttle=True)
            assert len(posted_payloads) == 1
            assert posted_payloads[0]["text"].startswith("*Polymarket US Bot Alert*")

        # Verify PolymarketUSMarketMaker executes risk-reducing sweeps/IOCs BEFORE awaiting Slack alerts
        slug = "aec-nba-det-chi-2026-12-26-v2"
        call_order = []
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")
        gw.cancel_all_orders.side_effect = lambda mkt: (call_order.append("cancel_all"), 1)[1]
        bot = PolymarketUSMarketMaker(
            gw,
            PolymarketUSBotConfig(
                market_slug=slug,
                max_session_loss_cents=50.0,
                cancel_verify_delays=(0.0, 0.0),
                dry_run=False,
            ),
        )
        assert await bot.hydrate_state() is True
        bot.pnl_tracker.record_fill(slug, "buy", "yes", 10, 60.0)
        bot.pnl_tracker.record_fill(slug, "sell", "yes", 10, 50.0)  # -100c loss

        async def _record_alert(msg, *args, **kwargs):
            call_order.append(("alert", msg))

        with patch("strategy.polymarket_us_market_maker.send_alert", side_effect=_record_alert):
            mode = await bot.execute_quote_cycle()
        assert mode == "session_stop"
        assert call_order[0] == "cancel_all"
        assert call_order[1][0] == "alert"
        assert "SESSION STOP-LOSS" in call_order[1][1]

        # Verify underwater stop-loss submits IOC exit BEFORE awaiting Slack alert
        sl_order = []
        pos = NormalizedPosition(
            venue="polymarket_us",
            market_id=slug,
            net_quantity=Decimal("4"),
            avg_entry_price_dollars=Decimal("0.550"),
        )
        gw2 = _make_gateway(positions=[pos], best_bid="0.455", best_ask="0.465")

        def _place_rec(req):
            sl_order.append("place_ioc")
            return NormalizedOrderResult(
                venue="polymarket_us",
                market_id=slug,
                order_id="ioc-1",
                client_order_id="cid-ioc",
                status="filled",
                filled_quantity=req.quantity,
                remaining_quantity=Decimal("0"),
            )

        gw2.place_order.side_effect = _place_rec
        bot2 = PolymarketUSMarketMaker(
            gw2,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                position_stop_loss_cents=8.0,
                cancel_verify_delays=(0.0, 0.0),
                dry_run=False,
            ),
        )
        assert await bot2.hydrate_state() is True

        async def _record_sl_alert(msg, *args, **kwargs):
            sl_order.append(("alert", msg))

        with patch("strategy.polymarket_us_market_maker.send_alert", side_effect=_record_sl_alert):
            mode_sl = await bot2.execute_quote_cycle()
        assert mode_sl == "stop_loss"
        assert sl_order[0] == "place_ioc"
        assert sl_order[1][0] == "alert"
        assert "underwater stop-loss" in sl_order[1][1]


class TestPolymarketUSAdverseSelectionShields:
    """Step 2 / PR #116: Post-fill pause, price velocity breaker, L1/L2 microprice, and markout padding."""

    @pytest.mark.asyncio
    async def test_post_fill_pause_inventory_aware_and_underwater_bypass(self):
        slug = "aec-nba-lal-bos-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.495", best_ask="0.505")
        cfg = PolymarketUSBotConfig(
            market_slug=slug,
            tick_size=Decimal("0.001"),
            order_size=Decimal("5"),
            max_position_contracts=Decimal("10"),
            post_fill_pause_seconds=12.0,
            position_tighten_cents=5.0,
            position_stop_loss_cents=8.0,
            price_velocity_threshold_cents=0.0,  # isolate post-fill pause
            dry_run=False,
        )
        bot = PolymarketUSMarketMaker(gw, cfg)
        assert await bot.hydrate_state() is True

        # Place initial two-sided resting quotes
        assert await bot.execute_quote_cycle() == "normal"
        assert bot.active_bid_id is not None
        assert bot.active_ask_id is not None

        # 1. Opening BUY fill (+3 YES @ 50c) triggers post_fill_pause:
        #    accumulating BID must be cancelled/suppressed while strictly reducing ASK stays active
        bot.handle_private_ws_message({
            "orderSubscriptionUpdate": {
                "execution": {
                    "id": "exec-pfp-1",
                    "lastShares": "3",
                    "lastPx": {"value": "0.500"},
                    "order": {"id": "ord-pfp-1", "marketSlug": slug, "intent": "ORDER_INTENT_BUY_LONG"},
                }
            }
        })
        assert bot.net_position == Decimal("3")
        bid_px, ask_px, bid_qty, ask_qty, mode = bot.compute_target_quotes()
        assert mode == "post_fill_pause"
        assert bid_px is None and bid_qty == Decimal("0")
        assert ask_px is not None and ask_qty == Decimal("3")

        # Live execute_quote_cycle cancels the resting bid while keeping reducing ask
        gw.cancel_order.reset_mock()
        old_bid_id = bot.active_bid_id
        assert await bot.execute_quote_cycle() == "post_fill_pause"
        assert bot.active_bid_id is None
        gw.cancel_order.assert_any_call(old_bid_id, slug)

        # 2. Underwater tighten (>=5c) and stop_loss (>=8c) MUST bypass post_fill_pause
        bot.handle_public_ws_message({
            "marketData": {
                "marketSlug": slug,
                "bids": [{"px": {"value": "0.440"}, "qty": "20"}],
                "offers": [{"px": {"value": "0.450"}, "qty": "20"}],
            }
        })  # mid = 44.5c -> 5.5c underwater
        _, t_ask, _, t_qty, t_mode = bot.compute_target_quotes()
        assert t_mode == "tighten"
        assert t_ask == Decimal("0.450") and t_qty == Decimal("3")

        bot.handle_public_ws_message({
            "marketData": {
                "marketSlug": slug,
                "bids": [{"px": {"value": "0.410"}, "qty": "20"}],
                "offers": [{"px": {"value": "0.420"}, "qty": "20"}],
            }
        })  # mid = 41.5c -> 8.5c underwater
        _, sl_ask, _, sl_qty, sl_mode = bot.compute_target_quotes()
        assert sl_mode == "stop_loss"
        assert sl_ask == Decimal("0.410") and sl_qty == Decimal("3")

        # 3. Closing SELL fill flattens inventory to 0 -> post_fill_pause withdraws BOTH sides
        bot.handle_public_ws_message({
            "marketData": {
                "marketSlug": slug,
                "bids": [{"px": {"value": "0.495"}, "qty": "20"}],
                "offers": [{"px": {"value": "0.505"}, "qty": "20"}],
            }
        })
        bot.handle_private_ws_message({
            "orderSubscriptionUpdate": {
                "execution": {
                    "id": "exec-pfp-2",
                    "lastShares": "3",
                    "lastPx": {"value": "0.500"},
                    "order": {"id": "ord-pfp-2", "marketSlug": slug, "intent": "ORDER_INTENT_SELL_LONG"},
                }
            }
        })
        assert bot.net_position == Decimal("0")
        b_flat, a_flat, bq_flat, aq_flat, m_flat = bot.compute_target_quotes()
        assert m_flat == "post_fill_pause"
        assert b_flat is None and a_flat is None
        assert bq_flat == Decimal("0") and aq_flat == Decimal("0")

        # 4. Once post_fill_pause_seconds elapses, normal two-sided quoting resumes
        now_after = bot._last_fill_mono + 12.5
        bot._last_bid_update_mono = now_after
        bot._last_ask_update_mono = now_after
        b_res, a_res, bq_res, aq_res, m_res = bot.compute_target_quotes(now_mono=now_after)
        assert m_res == "normal"
        assert b_res is not None and a_res is not None
        assert bq_res > Decimal("0") and aq_res > Decimal("0")

    @pytest.mark.asyncio
    async def test_price_velocity_circuit_breaker_quiesce_and_no_retrigger_extension(self):
        from utils.metrics import SAFEGUARD_EVENTS_TOTAL

        slug = "aec-nba-den-phx-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.495", best_ask="0.505")
        cfg = PolymarketUSBotConfig(
            market_slug=slug,
            tick_size=Decimal("0.001"),
            order_size=Decimal("5"),
            max_position_contracts=Decimal("10"),
            post_fill_pause_seconds=0.0,
            price_velocity_threshold_cents=4.0,
            price_velocity_window_seconds=20.0,
            price_velocity_quiesce_seconds=30.0,
            dry_run=True,
        )
        bot = PolymarketUSMarketMaker(gw, cfg)
        assert await bot.hydrate_state() is True

        before_count = SAFEGUARD_EVENTS_TOTAL.labels(safeguard="price_velocity", ticker=slug)._value.get()

        # Controlled monotonic clock: start at t=1000.0 with mid=50.0c, jump to mid=54.5c at t=1005.0 (+4.5c >= 4.0c)
        t0 = 1000.0
        bot._velocity_min_dq.clear()
        bot._velocity_max_dq.clear()
        bot._velocity_quiesce_until_mono = 0.0
        bot._last_bid_update_mono = t0
        bot._last_ask_update_mono = t0
        bot._record_mid_from_book(bot.orderbook, now_mono=t0, now_wall=1700000000.0)
        assert bot.compute_target_quotes(now_mono=t0)[4] == "normal"

        # Jump +4.5c in 5s -> triggers 30s quiesce ending at t=1035.0
        t1 = t0 + 5.0
        bot.orderbook = NormalizedOrderbook(
            venue="polymarket_us",
            market_id=slug,
            bids=[NormalizedBookLevel(price_dollars=Decimal("0.540"), quantity=Decimal("20"))],
            asks=[NormalizedBookLevel(price_dollars=Decimal("0.550"), quantity=Decimal("20"))],
        )
        bot._last_bid_update_mono = t1
        bot._last_ask_update_mono = t1
        bot._record_mid_from_book(bot.orderbook, now_mono=t1, now_wall=1700000005.0)
        assert bot._velocity_quiesce_until_mono == pytest.approx(t1 + 30.0, abs=1e-6)
        assert len(bot._velocity_min_dq) == 0 and len(bot._velocity_max_dq) == 0  # cleared on breach
        after_count = SAFEGUARD_EVENTS_TOTAL.labels(safeguard="price_velocity", ticker=slug)._value.get()
        assert after_count == before_count + 1

        # While flat during quiesce -> both sides withdrawn
        b, a, bq, aq, mode = bot.compute_target_quotes(now_mono=t1 + 1.0)
        assert mode == "velocity_pause"
        assert b is None and a is None and bq == Decimal("0") and aq == Decimal("0")

        # Subsequent flat ticks during quiesce MUST NOT extend quiesce_until past t1 + 30.0
        t_mid = t1 + 10.0
        bot._last_bid_update_mono = t_mid
        bot._last_ask_update_mono = t_mid
        bot._record_mid_from_book(bot.orderbook, now_mono=t_mid, now_wall=1700000015.0)
        assert bot._velocity_quiesce_until_mono == pytest.approx(t1 + 30.0, abs=1e-6)

        # If holding long inventory during velocity_pause -> suppress bid, keep strictly reducing ask
        bot.net_position = Decimal("3")
        bot.pnl_tracker.record_fill(slug, "buy", "yes", 3, 54.0)
        b_inv, a_inv, bq_inv, aq_inv, m_inv = bot.compute_target_quotes(now_mono=t_mid)
        assert m_inv == "velocity_pause"
        assert b_inv is None and bq_inv == Decimal("0")
        assert a_inv is not None and aq_inv == Decimal("3")

        # After quiesce expires at t1 + 30.5 -> normal two-sided quoting resumes
        t_done = t1 + 30.5
        bot._last_bid_update_mono = t_done
        bot._last_ask_update_mono = t_done
        b_ok, a_ok, bq_ok, aq_ok, m_ok = bot.compute_target_quotes(now_mono=t_done)
        assert m_ok == "normal"
        assert b_ok is not None and a_ok is not None

    @pytest.mark.asyncio
    async def test_l1_microprice_and_top_k_l2_depth_imbalance_skew_with_raw_mid_pnl_invariant(self):
        slug = "aec-nba-gsw-lac-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")

        cfg_skew = PolymarketUSBotConfig(
            market_slug=slug,
            tick_size=Decimal("0.001"),
            min_spread_cents=4.0,
            microprice_enabled=True,
            microprice_max_shift_cents=1.5,
            l2_imbalance_levels=5,
            l2_imbalance_max_shift_cents=1.0,
            price_velocity_threshold_cents=0.0,
            dry_run=True,
        )
        cfg_plain = PolymarketUSBotConfig(
            market_slug=slug,
            tick_size=Decimal("0.001"),
            min_spread_cents=4.0,
            microprice_enabled=False,
            l2_imbalance_levels=0,
            price_velocity_threshold_cents=0.0,
            dry_run=True,
        )
        bot_skew = PolymarketUSMarketMaker(gw, cfg_skew)
        bot_plain = PolymarketUSMarketMaker(gw, cfg_plain)
        assert await bot_skew.hydrate_state() is True
        assert await bot_plain.hydrate_state() is True

        # Unsorted WS book with heavy top-5 bid depth vs thin ask depth (arithmetic mid = 50.0c)
        bid_heavy_msg = {
            "marketData": {
                "marketSlug": slug,
                "bids": [
                    {"px": {"value": "0.486"}, "qty": "100"},
                    {"px": {"value": "0.490"}, "qty": "200"},  # top bid out of order
                    {"px": {"value": "0.488"}, "qty": "150"},
                    {"px": {"value": "0.487"}, "qty": "100"},
                    {"px": {"value": "0.489"}, "qty": "150"},
                    {"px": {"value": "0.400"}, "qty": "9999"},  # 6th level ignored by top-5
                ],
                "offers": [
                    {"px": {"value": "0.514"}, "qty": "5"},
                    {"px": {"value": "0.510"}, "qty": "5"},  # top ask out of order
                    {"px": {"value": "0.512"}, "qty": "5"},
                    {"px": {"value": "0.511"}, "qty": "5"},
                    {"px": {"value": "0.513"}, "qty": "5"},
                ],
            }
        }
        bot_skew.handle_public_ws_message(bid_heavy_msg)
        bot_plain.handle_public_ws_message(bid_heavy_msg)

        # Arithmetic midpoint invariant preserved in PnLTracker (must remain 50.0c, NOT skewed fair price!)
        assert bot_skew.pnl_tracker.get_or_create_market(slug).last_mid_price == pytest.approx(50.0, abs=1e-4)

        b_plain, a_plain, _, _, _ = bot_plain.compute_target_quotes()
        b_bid_heavy, a_bid_heavy, _, _, _ = bot_skew.compute_target_quotes()
        assert b_bid_heavy is not None and b_plain is not None
        assert a_bid_heavy is not None and a_plain is not None
        # Bid-heavy book shifts reservation UP -> higher bid AND higher ask than plain midpoint
        assert b_bid_heavy > b_plain
        assert a_bid_heavy > a_plain

        # Flip to heavy ask depth -> shifts reservation DOWN -> lower bid AND lower ask
        ask_heavy_msg = {
            "marketData": {
                "marketSlug": slug,
                "bids": [
                    {"px": {"value": "0.490"}, "qty": "5"},
                    {"px": {"value": "0.489"}, "qty": "5"},
                ],
                "offers": [
                    {"px": {"value": "0.510"}, "qty": "250"},
                    {"px": {"value": "0.511"}, "qty": "250"},
                ],
            }
        }
        bot_skew.handle_public_ws_message(ask_heavy_msg)
        b_ask_heavy, a_ask_heavy, _, _, _ = bot_skew.compute_target_quotes()
        assert b_ask_heavy is not None and a_ask_heavy is not None
        assert b_ask_heavy < b_plain
        assert a_ask_heavy < a_plain

    @pytest.mark.asyncio
    async def test_markout_tracker_settles_and_widens_spread_on_adverse_fills(self, caplog):
        slug = "aec-nba-nyk-mia-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.495", best_ask="0.505")
        cfg = PolymarketUSBotConfig(
            market_slug=slug,
            tick_size=Decimal("0.001"),
            min_spread_cents=4.0,
            post_fill_pause_seconds=0.0,
            price_velocity_threshold_cents=0.0,
            microprice_enabled=False,
            l2_imbalance_levels=0,
            markout_adaptive_spread_enabled=True,
            markout_adverse_threshold_cents=-1.0,
            markout_max_padding_cents=4,
            markout_min_samples=3,
            dry_run=True,
        )
        bot = PolymarketUSMarketMaker(gw, cfg)
        assert await bot.hydrate_state() is True

        # Baseline spread before any markout samples
        b_base, a_base, _, _, m_base = bot.compute_target_quotes()
        assert m_base == "normal"
        assert b_base is not None and a_base is not None
        base_width = a_base - b_base

        # Record 3 toxic BUY fills @ 54.0c backdated 20s ago so 5s & 15s horizons are immediately due
        t_fill = time.time() - 20.0
        for idx in range(3):
            assert bot.markout_tracker.record_fill(
                ticker=slug,
                action="buy",
                side="yes",
                fill_price_cents=54.0,
                count=2.0,
                timestamp=t_fill,
                fill_identity=f"toxic-fill-{idx}",
            ) is True

        # Quiet book: execute_quote_cycle() evaluates due markouts against live mid (50.0c -> -4.0c markout!)
        # Excess adverse = |-4.0 - (-1.0)| = 3.0c -> adaptive spread padding = +3c!
        with caplog.at_level("INFO", logger="PolymarketUSMarketMaker"):
            mode = await bot.execute_quote_cycle()
        assert mode == "normal"
        assert any("[MARKOUT]" in rec.message for rec in caplog.records)
        assert bot.markout_tracker.get_rolling_markout(horizon_seconds=15.0) == pytest.approx(-4.0, abs=1e-4)

        b_padded, a_padded, _, _, _ = bot.compute_target_quotes()
        assert b_padded is not None and a_padded is not None
        padded_width = a_padded - b_padded
        assert padded_width > base_width
        # +3c spread padding widens ask-bid by ~$0.030
        assert padded_width - base_width >= Decimal("0.025")

        # Disabling markout_adaptive_spread_enabled removes padding immediately
        bot.cfg = PolymarketUSBotConfig(
            market_slug=slug,
            tick_size=Decimal("0.001"),
            min_spread_cents=4.0,
            post_fill_pause_seconds=0.0,
            price_velocity_threshold_cents=0.0,
            microprice_enabled=False,
            l2_imbalance_levels=0,
            markout_adaptive_spread_enabled=False,
            dry_run=True,
        )
        b_off, a_off, _, _, _ = bot.compute_target_quotes()
        assert b_off is not None and a_off is not None
        assert (a_off - b_off) == base_width

    def test_shield_env_vars_wired_in_config_and_docker_compose(self):
        import pathlib
        import config

        expected_vars = (
            "POLYMARKET_POST_FILL_PAUSE_SECONDS",
            "POLYMARKET_PRICE_VELOCITY_THRESHOLD_CENTS",
            "POLYMARKET_PRICE_VELOCITY_WINDOW_SECONDS",
            "POLYMARKET_PRICE_VELOCITY_QUIESCE_SECONDS",
            "POLYMARKET_MICROPRICE_ENABLED",
            "POLYMARKET_MICROPRICE_MAX_SHIFT_CENTS",
            "POLYMARKET_L2_IMBALANCE_LEVELS",
            "POLYMARKET_L2_IMBALANCE_MAX_SHIFT_CENTS",
            "POLYMARKET_MARKOUT_ADAPTIVE_SPREAD_ENABLED",
            "POLYMARKET_MARKOUT_ADVERSE_THRESHOLD_CENTS",
            "POLYMARKET_MARKOUT_MAX_PADDING_CENTS",
            "POLYMARKET_MARKOUT_MIN_SAMPLES",
        )
        compose_text = (pathlib.Path(__file__).resolve().parents[3] / "docker-compose.yml").read_text()
        for var in expected_vars:
            assert hasattr(config, var), f"Missing {var} in config.py"
            assert var in compose_text, f"Missing {var} in docker-compose.yml"

    @pytest.mark.asyncio
    async def test_velocity_breaker_retains_extrema_across_high_frequency_ticks(self):
        slug = "aec-nba-dal-sas-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.495", best_ask="0.505")
        bot = PolymarketUSMarketMaker(
            gw,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                post_fill_pause_seconds=0.0,
                price_velocity_threshold_cents=4.0,
                price_velocity_window_seconds=20.0,
                price_velocity_quiesce_seconds=30.0,
                dry_run=True,
            ),
        )
        assert await bot.hydrate_state() is True
        bot._velocity_min_dq.clear()
        bot._velocity_max_dq.clear()
        bot._velocity_quiesce_until_mono = 0.0

        # t=0: 50.0c, t=1: 52.0c, then 300 identical 52.0c updates across t=2..14, then t=15: 54.0c
        t0 = 2000.0
        bot._update_velocity_breaker(50.0, t0)
        bot._update_velocity_breaker(52.0, t0 + 1.0)
        for i in range(300):
            bot._update_velocity_breaker(52.0, t0 + 2.0 + (i * 12.0 / 300.0))
        # Coalescing keeps deque memory tiny while preserving the 50.0c extremum from t0
        assert len(bot._velocity_min_dq) <= 2
        assert bot._velocity_min_dq[0][1] == pytest.approx(50.0)
        assert bot._velocity_quiesce_until_mono == 0.0

        # At t=15s (still within 20s window), 54.0c completes the 4.0c move and MUST trigger!
        bot._update_velocity_breaker(54.0, t0 + 15.0)
        assert bot._velocity_quiesce_until_mono == pytest.approx(t0 + 45.0, abs=1e-6)

    @pytest.mark.asyncio
    async def test_markout_metrics_clear_and_reset_padding_gauge_when_samples_expire(self):
        from utils.metrics import KALSHI_FILL_MARKOUT_CENTS, KALSHI_MARKOUT_SPREAD_PADDING_CENTS

        slug = "aec-nba-mil-atl-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.495", best_ask="0.505")
        bot = PolymarketUSMarketMaker(
            gw,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                markout_adaptive_spread_enabled=True,
                markout_adverse_threshold_cents=-1.0,
                markout_max_padding_cents=4,
                markout_min_samples=3,
                dry_run=True,
            ),
        )
        assert await bot.hydrate_state() is True

        t_fill = 1700000000.0
        for idx in range(3):
            bot.markout_tracker.record_fill(
                ticker=slug,
                action="buy",
                side="yes",
                fill_price_cents=54.0,
                count=2.0,
                timestamp=t_fill,
                fill_identity=f"exp-fill-{idx}",
            )

        # At t_fill + 20s, 5s & 15s horizons settle at -4.0c -> padding = 3c published to Prometheus
        bot._evaluate_markouts(50.0, now_wall=t_fill + 20.0)
        assert KALSHI_MARKOUT_SPREAD_PADDING_CENTS.labels(ticker=slug)._value.get() == 3.0
        assert (slug, "15s") in KALSHI_FILL_MARKOUT_CENTS._metrics
        assert KALSHI_FILL_MARKOUT_CENTS.labels(ticker=slug, horizon="15s")._value.get() == pytest.approx(-4.0)

        # Advance past max_age_seconds (1800s) with NO new fills -> settled=[] MUST still refresh gauges!
        bot._evaluate_markouts(50.0, now_wall=t_fill + 2000.0)
        assert KALSHI_MARKOUT_SPREAD_PADDING_CENTS.labels(ticker=slug)._value.get() == 0.0
        assert (slug, "5s") not in KALSHI_FILL_MARKOUT_CENTS._metrics
        assert (slug, "15s") not in KALSHI_FILL_MARKOUT_CENTS._metrics

    @pytest.mark.asyncio
    async def test_synthetic_bbo_placeholder_excluded_from_microprice_and_l2_skew(self):
        slug = "aec-nba-chi-ind-2026-12-26-v2"
        gw = _make_gateway(best_bid="0.490", best_ask="0.510")
        bot = PolymarketUSMarketMaker(
            gw,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                microprice_enabled=True,
                microprice_max_shift_cents=1.5,
                l2_imbalance_levels=5,
                l2_imbalance_max_shift_cents=1.0,
                price_velocity_threshold_cents=0.0,
                dry_run=True,
            ),
        )
        assert await bot.hydrate_state() is True

        # Populate balanced real L2 depth: 50 on bid, 50 on ask -> fair = 50.0c
        bot.handle_public_ws_message({
            "marketData": {
                "marketSlug": slug,
                "bids": [{"px": {"value": "0.490"}, "qty": "50"}],
                "offers": [{"px": {"value": "0.510"}, "qty": "50"}],
            }
        })
        assert bot._bid_depth_real is True and bot._ask_depth_real is True
        assert bot._compute_fair_price_cents(bot.orderbook, 50.0) == pytest.approx(50.0, abs=1e-6)

        # Bid-only lightweight BBO tick inserts synthetic qty=1 on bids while retaining qty=50 on asks:
        # fair price MUST remain raw arithmetic midpoint 50.0c (NOT skewed to ~48.08c!)
        bot.handle_public_ws_message({
            "marketDataLite": {
                "marketSlug": slug,
                "bestBid": "0.490",
            }
        })
        assert bot._bid_depth_real is False and bot._ask_depth_real is True
        assert bot._compute_fair_price_cents(bot.orderbook, 50.0) == pytest.approx(50.0, abs=1e-6)

        # Once a full L2 bid snapshot arrives again, real depth skew resumes cleanly
        bot.handle_public_ws_message({
            "marketData": {
                "marketSlug": slug,
                "bids": [{"px": {"value": "0.490"}, "qty": "200"}],
            }
        })
        assert bot._bid_depth_real is True and bot._ask_depth_real is True
        assert bot._compute_fair_price_cents(bot.orderbook, 50.0) > 50.5

    @pytest.mark.asyncio
    async def test_pause_exit_rechecks_inventory_after_cancel_long_and_short(self):
        slug = "aec-nba-okc-min-2026-12-26-v2"

        # --- Long case 1: old resting ask fills completely during replace-cancel -> suppress new sell ---
        gw_long_flat = _make_gateway(best_bid="0.495", best_ask="0.505")
        bot_lf = PolymarketUSMarketMaker(
            gw_long_flat,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                order_size=Decimal("5"),
                max_position_contracts=Decimal("10"),
                post_fill_pause_seconds=12.0,
                price_velocity_threshold_cents=0.0,
                dry_run=False,
            ),
        )
        assert await bot_lf.hydrate_state() is True
        # Open +3 long via WS fill (arms post_fill_pause) while a 5-contract ask is resting
        bot_lf.active_ask_id = "old-ask-5"
        bot_lf.active_ask_price = Decimal("0.520")
        bot_lf.active_ask_qty = Decimal("5")
        bot_lf.handle_private_ws_message({
            "orderSubscriptionUpdate": {
                "execution": {
                    "id": "exec-long-open-1",
                    "lastShares": "3",
                    "lastPx": {"value": "0.500"},
                    "order": {"id": "ord-lo-1", "marketSlug": slug, "intent": "ORDER_INTENT_BUY_LONG"},
                }
            }
        })
        assert bot_lf.net_position == Decimal("3")

        def _cancel_flattens_long(oid, mkt):
            bot_lf.handle_private_ws_message({
                "orderSubscriptionUpdate": {
                    "execution": {
                        "id": "exec-long-flat-1",
                        "lastShares": "3",
                        "lastPx": {"value": "0.520"},
                        "order": {"id": oid, "marketSlug": slug, "intent": "ORDER_INTENT_SELL_LONG"},
                    }
                }
            })
            return True

        gw_long_flat.cancel_order.side_effect = _cancel_flattens_long
        mode = await bot_lf.execute_quote_cycle()
        assert mode == "post_fill_pause"
        assert bot_lf.net_position == Decimal("0")
        gw_long_flat.place_order.assert_not_called()

        # --- Long case 2: partial fill (1 of 3) during replace-cancel -> clamp new sell to 2 ---
        gw_long_part = _make_gateway(best_bid="0.495", best_ask="0.505")
        bot_lp = PolymarketUSMarketMaker(
            gw_long_part,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                order_size=Decimal("5"),
                max_position_contracts=Decimal("10"),
                post_fill_pause_seconds=12.0,
                price_velocity_threshold_cents=0.0,
                dry_run=False,
            ),
        )
        assert await bot_lp.hydrate_state() is True
        bot_lp.active_ask_id = "old-ask-part"
        bot_lp.active_ask_price = Decimal("0.520")
        bot_lp.active_ask_qty = Decimal("5")
        bot_lp.handle_private_ws_message({
            "orderSubscriptionUpdate": {
                "execution": {
                    "id": "exec-long-open-2",
                    "lastShares": "3",
                    "lastPx": {"value": "0.500"},
                    "order": {"id": "ord-lo-2", "marketSlug": slug, "intent": "ORDER_INTENT_BUY_LONG"},
                }
            }
        })

        def _cancel_partial_long(oid, mkt):
            bot_lp.handle_private_ws_message({
                "orderSubscriptionUpdate": {
                    "execution": {
                        "id": "exec-long-part-1",
                        "lastShares": "1",
                        "lastPx": {"value": "0.520"},
                        "order": {"id": oid, "marketSlug": slug, "intent": "ORDER_INTENT_SELL_LONG"},
                    }
                }
            })
            return True

        gw_long_part.cancel_order.side_effect = _cancel_partial_long
        mode_lp = await bot_lp.execute_quote_cycle()
        assert mode_lp == "post_fill_pause"
        gw_long_part.place_order.assert_called_once()
        req_lp = gw_long_part.place_order.call_args.args[0]
        assert req_lp.action == "sell"
        assert req_lp.quantity == Decimal("2")

        # --- Short case: symmetric partial fill (2 of 3) during replace-cancel -> clamp new buy to 1 ---
        gw_short = _make_gateway(best_bid="0.495", best_ask="0.505")
        bot_sp = PolymarketUSMarketMaker(
            gw_short,
            PolymarketUSBotConfig(
                market_slug=slug,
                tick_size=Decimal("0.001"),
                order_size=Decimal("5"),
                max_position_contracts=Decimal("10"),
                post_fill_pause_seconds=12.0,
                price_velocity_threshold_cents=0.0,
                dry_run=False,
            ),
        )
        assert await bot_sp.hydrate_state() is True
        bot_sp.active_bid_id = "old-bid-5"
        bot_sp.active_bid_price = Decimal("0.480")
        bot_sp.active_bid_qty = Decimal("5")
        bot_sp.active_ask_id = "old-ask-accum"
        bot_sp.active_ask_price = Decimal("0.510")
        bot_sp.active_ask_qty = Decimal("5")
        bot_sp.handle_private_ws_message({
            "orderSubscriptionUpdate": {
                "execution": {
                    "id": "exec-short-open-1",
                    "lastShares": "3",
                    "lastPx": {"value": "0.500"},
                    "order": {"id": "ord-so-1", "marketSlug": slug, "intent": "ORDER_INTENT_SELL_LONG"},
                }
            }
        })
        assert bot_sp.net_position == Decimal("-3")

        cancel_order_seq = []

        def _cancel_partial_short(oid, mkt):
            cancel_order_seq.append(oid)
            if oid == "old-bid-5":
                bot_sp.handle_private_ws_message({
                    "orderSubscriptionUpdate": {
                        "execution": {
                            "id": "exec-short-part-1",
                            "lastShares": "2",
                            "lastPx": {"value": "0.480"},
                            "order": {"id": oid, "marketSlug": slug, "intent": "ORDER_INTENT_BUY_LONG"},
                        }
                    }
                })
            return True

        gw_short.cancel_order.side_effect = _cancel_partial_short
        mode_sp = await bot_sp.execute_quote_cycle()
        assert mode_sp == "post_fill_pause"
        # Accumulating ask MUST be cancelled before the reducing bid replace-cancel runs
        assert cancel_order_seq == ["old-ask-accum", "old-bid-5"]
        gw_short.place_order.assert_called_once()
        req_sp = gw_short.place_order.call_args.args[0]
        assert req_sp.action == "buy"
        assert req_sp.quantity == Decimal("1")
