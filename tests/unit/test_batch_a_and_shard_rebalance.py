import asyncio
import datetime
from unittest.mock import AsyncMock, MagicMock, patch

import main as bot_main
from data.polymarket_feed import PolymarketFeed
from execution.order_manager import OrderManager
from strategy.market_maker import AvellanedaStoikovBot


def _make_resp(status_code: int, payload=None, text=""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.text = text
    resp.json.return_value = payload if payload is not None else {}
    return resp


def test_rebalance_shards_on_startup_sweeps_idle_shard3_to_shard0():
    om = MagicMock()
    om.get_portfolio_balances = MagicMock(side_effect=[
        {
            "total_balance_dollars": 188.43,
            "shard_balances": {0: 1.0049, 1: 0.0, 2: 0.0, 3: 187.427},
        },
        {
            "total_balance_dollars": 188.43,
            "shard_balances": {0: 188.4249, 3: 0.007},
        },
    ])
    om.transfer_intra_exchange = MagicMock(return_value=True)
    om.invalidate_balance_cache = MagicMock()

    ticker_shards = {
        "KXNFLGAME-A": 0,
        "KXNFLGAME-B": 0,
        "KXNFLGAME-C": 0,
    }

    async def _run():
        with patch("main.asyncio.sleep", new_callable=AsyncMock):
            await bot_main._rebalance_shards_on_startup(om, ticker_shards)

    asyncio.run(_run())

    om.transfer_intra_exchange.assert_called_once_with(
        source_shard=3,
        destination_shard=0,
        amount_dollars=187.42,
    )
    om.invalidate_balance_cache.assert_called()


def test_rebalance_shards_on_startup_mixed_shards_proportional():
    om = MagicMock()
    om.get_portfolio_balances = MagicMock(side_effect=[
        {
            "total_balance_dollars": 200.0,
            "shard_balances": {0: 10.0, 3: 190.0},
        },
        {
            "total_balance_dollars": 200.0,
            "shard_balances": {0: 100.0, 3: 100.0},
        },
    ])
    om.transfer_intra_exchange = MagicMock(return_value=True)
    om.invalidate_balance_cache = MagicMock()

    # 2 markets on Shard 0, 2 markets on Shard 3 -> target $100 each -> move $90 from Shard 3 -> Shard 0
    ticker_shards = {
        "KXNFLGAME-A": 0,
        "KXNFLGAME-B": 0,
        "KXNBAGAME-C": 3,
        "KXNBAGAME-D": 3,
    }

    async def _run():
        with patch("main.asyncio.sleep", new_callable=AsyncMock):
            await bot_main._rebalance_shards_on_startup(om, ticker_shards)

    asyncio.run(_run())

    om.transfer_intra_exchange.assert_called_once_with(
        source_shard=3,
        destination_shard=0,
        amount_dollars=90.0,
    )


def test_place_order_defaults_post_only_on_gtc_and_handles_cross_rejection():
    om = OrderManager()
    om.rate_limiter = MagicMock()
    om.rate_limiter.acquire = AsyncMock()
    om._update_db_order_status = MagicMock()

    captured_payloads = []

    def _capture_post(path, payload):
        captured_payloads.append(dict(payload))
        if len(captured_payloads) == 3:
            return _make_resp(
                400,
                {"error": {"code": "invalid_order", "details": "post only cross"}},
                text='{"error":{"code":"invalid_order","details":"post only cross"}}',
            )
        return _make_resp(201, {"order_id": f"ord-{len(captured_payloads)}", "exchange_index": 0})

    async def _run():
        with patch.object(om, "_post_request", side_effect=_capture_post):
            # 1. GTC defaults to post_only=True
            cid_gtc = await om.place_order("KXNFLGAME-TEST", "yes", "buy", 5, 45, exchange_index=0)
            assert cid_gtc is not None
            assert captured_payloads[0]["post_only"] is True

            # 2. IOC omits post_only
            cid_ioc = await om.place_order(
                "KXNFLGAME-TEST", "yes", "sell", 5, 45,
                exchange_index=0, reduce_only=True, time_in_force="immediate_or_cancel",
            )
            assert cid_ioc is not None
            assert "post_only" not in captured_payloads[1]

            # 3. post_only cross rejection returns None and records per-side timestamp
            cid_cross = await om.place_order("KXNFLGAME-TEST", "yes", "buy", 5, 46, exchange_index=0)
            assert cid_cross is None
            assert ("KXNFLGAME-TEST", "yes", "buy") in om._post_only_cross_ts

    asyncio.run(_run())


def test_late_taper_unwind_places_passive_gtc_not_taker_ioc():
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-PASSIVE-TAPER",
        order_size=10,
        max_hedge_inventory=20,
        blackout_enabled=True,
        expiration_blackout_seconds=1800,
        inventory_taper_enabled=True,
        inventory_taper_window_seconds=1800,
        auto_rotate=False,
    )
    # 7.5 minutes before blackout -> taper_factor = 0.25 (< 0.50)
    bot._market_close_time = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=1800 + 450)
    bot._last_market_status_check = 9999999999.0
    bot.inv_manager.get_balance = MagicMock(return_value=10000)
    bot.inv_manager.get_position = MagicMock(return_value=1)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 100))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 100))
    bot.om.place_order = AsyncMock(return_value="cid-passive-ask")

    async def _run():
        await bot._tick()

    asyncio.run(_run())

    # Should place passive GTC ASK (no IOC, no reduce_only), capped at open inventory (1), suppressing BID
    bot.om.place_order.assert_awaited_once()
    kwargs = bot.om.place_order.call_args.kwargs
    assert kwargs["action"] == "sell"
    assert kwargs["count"] == 1
    assert "time_in_force" not in kwargs
    assert "reduce_only" not in kwargs
    # Passive maker clamp guarantees ask >= best_bid + 1 (50c)
    assert kwargs["price"] >= 50


def test_event_driven_tick_wakeup_on_kalshi_ws_and_polymarket():
    bot = AvellanedaStoikovBot(ticker="KXNFLGAME-WAKE", auto_rotate=False)
    assert not bot._tick_event.is_set()

    async def _run():
        # Other ticker does not wake
        await bot._on_ws_tick_event({"type": "orderbook_delta", "msg": {"market_ticker": "OTHER"}})
        assert not bot._tick_event.is_set()

        # Matching ticker wakes immediately
        await bot._on_ws_tick_event({"type": "orderbook_delta", "msg": {"market_ticker": "KXNFLGAME-WAKE"}})
        assert bot._tick_event.is_set()

        bot._tick_event.clear()

        # Polymarket feed update wakes immediately via on_update callback
        feed = PolymarketFeed(on_update=lambda _tid: bot._tick_event.set())
        feed.subscribe_token("tok-1")
        feed.process_message({
            "event_type": "book",
            "asset_id": "tok-1",
            "bids": [{"price": "0.52", "size": "100"}],
            "asks": [{"price": "0.54", "size": "100"}],
        })
        assert bot._tick_event.is_set()

    asyncio.run(_run())


def test_update_quotes_places_bid_and_ask_concurrently():
    bot = AvellanedaStoikovBot(ticker="KXNFLGAME-PAR", order_size=5, auto_rotate=False)
    bot.inv_manager.get_position = MagicMock(return_value=0)
    bot.ob_manager.get_best_bid = MagicMock(return_value=(45, 50))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(55, 50))

    in_flight = 0
    max_concurrent = 0

    async def _slow_place_order(**kwargs):
        nonlocal in_flight, max_concurrent
        in_flight += 1
        max_concurrent = max(max_concurrent, in_flight)
        await asyncio.sleep(0.05)
        in_flight -= 1
        return f"cid-{kwargs['action']}"

    bot.om.place_order = AsyncMock(side_effect=_slow_place_order)

    async def _run():
        await bot._update_quotes(46, 54)

    asyncio.run(_run())

    assert max_concurrent == 2
    assert bot.current_bid_id == "cid-buy"
    assert bot.current_ask_id == "cid-sell"


def test_rebalance_shards_skips_when_any_shard_unconfirmed_none():
    om = MagicMock()
    om.get_portfolio_balances = MagicMock(return_value={
        "total_balance_dollars": 100.0,
        "shard_balances": {0: 0.0, 3: 100.0},
    })
    om.transfer_intra_exchange = MagicMock(return_value=True)

    async def _run():
        await bot_main._rebalance_shards_on_startup(om, {"KXNBAGAME-A": None})

    asyncio.run(_run())
    om.transfer_intra_exchange.assert_not_called()


def test_rebalance_shards_waits_for_full_expected_settlement_not_partial():
    om = MagicMock()
    om.get_portfolio_balances = MagicMock(side_effect=[
        {
            "total_balance_dollars": 100.0,
            "shard_balances": {0: 0.0, 2: 1.0, 3: 99.0},
        },
        # Poll 1: only the $1 transfer settled so far -> MUST continue polling
        {
            "total_balance_dollars": 100.0,
            "shard_balances": {0: 1.0, 2: 0.0, 3: 99.0},
        },
        # Poll 2: full $100 settled -> confirmed
        {
            "total_balance_dollars": 100.0,
            "shard_balances": {0: 100.0, 2: 0.0, 3: 0.0},
        },
    ])
    om.transfer_intra_exchange = MagicMock(return_value=True)
    om.invalidate_balance_cache = MagicMock()

    async def _run():
        with patch("main.asyncio.sleep", new_callable=AsyncMock):
            await bot_main._rebalance_shards_on_startup(om, {"KXNFLGAME-A": 0})

    asyncio.run(_run())
    assert om.transfer_intra_exchange.call_count == 2
    assert om.get_portfolio_balances.call_count == 3


def test_single_market_startup_recovers_orphans_before_rebalancing(monkeypatch):
    import config

    monkeypatch.setattr(config, "MAX_CONCURRENT_MARKETS", 1)
    call_order = []

    class FakeSingleBot:
        def __init__(self, **kwargs):
            self.ticker = kwargs["ticker"]
            self.exchange_index = 0
            self.skip_startup_recovery = False
            self.om = MagicMock()
            self.om.sync_and_recover_state = AsyncMock(side_effect=lambda: call_order.append("recover"))
            self.om.get_portfolio_balances = MagicMock(side_effect=[
                {"total_balance_dollars": 50.0, "shard_balances": {0: 0.0, 3: 50.0}},
                {"total_balance_dollars": 50.0, "shard_balances": {0: 50.0, 3: 0.0}},
            ])
            self.om.transfer_intra_exchange = MagicMock(side_effect=lambda **kw: call_order.append("transfer") or True)
            self.om.invalidate_balance_cache = MagicMock()
            self.inv_manager = MagicMock()
            self.request_stop = MagicMock()
            self.stop = AsyncMock(return_value=True)
            self.start = AsyncMock(side_effect=lambda: call_order.append("start"))

    created = []
    orig_init = FakeSingleBot.__init__

    def _track(self, **kwargs):
        orig_init(self, **kwargs)
        created.append(self)

    FakeSingleBot.__init__ = _track

    async def _run():
        with (
            patch("utils.market_discovery.discover_active_market_async", AsyncMock(return_value="KXNFLGAME-ONLY")),
            patch.object(bot_main, "AvellanedaStoikovBot", FakeSingleBot),
            patch.object(bot_main, "KillSwitch", return_value=MagicMock(trigger=AsyncMock(), trigger_synchronous=MagicMock())),
            patch.object(bot_main.signal, "signal"),
            patch("main.asyncio.sleep", new_callable=AsyncMock),
        ):
            await bot_main.main()

    asyncio.run(_run())
    assert call_order == ["recover", "transfer", "start"]
    assert created[0].skip_startup_recovery is True


def test_late_taper_passive_exit_skips_replacement_if_filled_during_cancel():
    bot = AvellanedaStoikovBot(
        ticker="KXTEST-TAPER-RACE",
        order_size=10,
        max_position_contracts=0,  # Position cap disabled -> exit guard alone must protect
        max_hedge_inventory=20,
        inventory_taper_enabled=True,
        auto_rotate=False,
    )
    bot._current_taper_factor = 0.25
    bot._is_reduce_only = False
    bot._pause_accumulating_side = False
    bot.current_ask_id = "old-ask"
    bot.current_ask_price = 52
    bot.current_ask_size = 1
    bot._current_ask_quote_size = 1

    # Simulate old ASK filling during cancellation -> inventory drops to 0 before placement
    inv_state = {"pos": 1}

    async def _cancel_that_triggers_fill(cid):
        inv_state["pos"] = 0
        return True

    bot.inv_manager.get_position = MagicMock(side_effect=lambda _t: inv_state["pos"])
    bot.om.cancel_order = AsyncMock(side_effect=_cancel_that_triggers_fill)
    bot.om.place_order = AsyncMock(return_value="should-not-place")
    bot.ob_manager.get_best_bid = MagicMock(return_value=(49, 100))
    bot.ob_manager.get_best_ask = MagicMock(return_value=(51, 100))

    async def _run():
        await bot._update_quotes(None, 51)

    asyncio.run(_run())
    bot.om.cancel_order.assert_awaited_once_with("old-ask")
    bot.om.place_order.assert_not_awaited()
