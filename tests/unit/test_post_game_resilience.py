import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

from data.fill_store import _normalize
from data.inventory_manager import InventoryManager
from execution.order_manager import OrderManager
from strategy.market_maker import AvellanedaStoikovBot


def _make_resp(status_code: int, payload=None, headers=None, text=""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.text = text
    resp.json.return_value = payload if payload is not None else {}
    return resp


def test_order_manager_balance_cache_shared_with_inventory_manager():
    om = OrderManager()
    om.rate_limiter = MagicMock()
    om.portfolio_rate_limiter = MagicMock()

    inv = InventoryManager(
        MagicMock(),
        rate_limiter=om.rate_limiter,
        portfolio_rate_limiter=om.portfolio_rate_limiter,
        balance_cache=om._balance_cache,
        balance_cache_ttl=om._balance_cache_ttl,
    )

    payload = {
        "balance": 19535,
        "balance_dollars": 195.35,
        "portfolio_value": 0,
        "balance_breakdown": [
            {"exchange_index": 0, "balance": 1.00},
            {"exchange_index": 3, "balance": 194.35},
        ],
    }

    with (
        patch("execution.order_manager.get_auth_headers", return_value={}),
        patch("data.inventory_manager.get_auth_headers", return_value={}),
        patch("requests.get", return_value=_make_resp(200, payload)) as mock_get,
    ):
        bal1 = om.get_portfolio_balances()
        assert bal1["total_balance_dollars"] == 195.35
        assert bal1["shard_balances"][3] == 194.35

        # Both OM and InventoryManager reuse the shared cached snapshot
        bal2 = om.get_portfolio_balances()
        assert bal2 == bal1
        assert inv._fetch_balance() == 19535
        assert mock_get.call_count == 1

        # Invalidation forces a fresh fetch
        om.invalidate_balance_cache()
        om.get_portfolio_balances()
        assert mock_get.call_count == 2

        # force_refresh bypasses the cache directly
        om.get_portfolio_balances(force_refresh=True)
        assert mock_get.call_count == 3


def test_order_manager_balance_429_exhaustion_returns_none_not_zero():
    om = OrderManager()
    om.rate_limiter = MagicMock()
    om.portfolio_rate_limiter = MagicMock()

    resp_429 = _make_resp(429, {"error": "rate limited"}, headers={"Retry-After": "2.0"})

    with (
        patch("execution.order_manager.get_auth_headers", return_value={}),
        patch("requests.get", return_value=resp_429) as mock_get,
        patch("time.sleep") as mock_sleep,
    ):
        res = om.get_portfolio_balances()

    assert res is None
    assert mock_get.call_count == 4
    assert mock_sleep.call_count == 3
    for call in mock_sleep.call_args_list:
        delay = call[0][0]
        assert 2.0 <= delay <= 2.35


def test_inventory_manager_acquires_portfolio_rate_limiter():
    global_limiter = MagicMock()
    portfolio_limiter = MagicMock()
    inv = InventoryManager(
        MagicMock(),
        rate_limiter=global_limiter,
        portfolio_rate_limiter=portfolio_limiter,
    )

    with (
        patch("data.inventory_manager.get_auth_headers", return_value={}),
        patch("data.inventory_manager.requests.get", return_value=_make_resp(200, {"balance": 5000})),
    ):
        assert inv._fetch_balance() == 5000

    portfolio_limiter.acquire_sync.assert_called_once()
    global_limiter.acquire_sync.assert_called_once()


def test_fill_store_preserves_none_created_time_for_rest_enrichment():
    ws_ms = _normalize({
        "fill_id": "f-ms",
        "market_ticker": "KXNBAGAME-TEST",
        "ts_ms": 1797120000500,
    })
    assert ws_ms["created_time"] is None

    rest_fill = _normalize({
        "fill_id": "f-rest",
        "market_ticker": "KXNBAGAME-TEST",
        "created_time": "2026-12-13T00:41:49.696263Z",
        "ts_ms": 1797120000500,
    })
    assert rest_fill["created_time"] == "2026-12-13T00:41:49.696263Z"


def test_ensure_shard_collateral_handles_none_balance():
    bot = object.__new__(AvellanedaStoikovBot)
    bot.ticker = "KXNBAGAME-ORLPHI-PHI"
    bot.exchange_index = 3
    bot._last_shard_rebalance_time = 0.0
    bot.shard0_reserve_dollars = 1.0
    bot.order_dollars = 5.0
    bot.auto_sweep_shard0_enabled = False
    bot.auto_sweep_reverse_enabled = False
    bot.om = MagicMock()
    bot.om.get_portfolio_balances = MagicMock(return_value=None)

    async def _run():
        assert await bot.ensure_shard_collateral() is False

    asyncio.run(_run())


def test_ensure_shard_collateral_invalidates_cache_on_settlement_poll():
    bot = object.__new__(AvellanedaStoikovBot)
    bot.ticker = "KXNBAGAME-ORLPHI-PHI"
    bot.exchange_index = 3
    bot._last_shard_rebalance_time = 0.0
    bot.shard0_reserve_dollars = 1.0
    bot.order_dollars = 5.0
    bot.auto_sweep_shard0_enabled = False
    bot.auto_sweep_reverse_enabled = False
    bot.om = OrderManager()
    bot.om.rate_limiter = MagicMock()
    bot.om.portfolio_rate_limiter = MagicMock()

    pre_transfer = _make_resp(200, {
        "balance": 5000,
        "balance_dollars": 50.0,
        "balance_breakdown": [
            {"exchange_index": 0, "balance": 50.0},
            {"exchange_index": 3, "balance": 0.0},
        ],
    })
    unsettled = _make_resp(200, {
        "balance": 5000,
        "balance_dollars": 50.0,
        "balance_breakdown": [
            {"exchange_index": 0, "balance": 50.0},
            {"exchange_index": 3, "balance": 0.0},
        ],
    })
    settled = _make_resp(200, {
        "balance": 5000,
        "balance_dollars": 50.0,
        "balance_breakdown": [
            {"exchange_index": 0, "balance": 35.0},
            {"exchange_index": 3, "balance": 15.0},
        ],
    })

    async def _run():
        with (
            patch("execution.order_manager.get_auth_headers", return_value={}),
            patch("requests.get", side_effect=[pre_transfer, unsettled, settled]) as mock_get,
            patch.object(bot.om, "transfer_intra_exchange", return_value=True),
            patch("strategy.market_maker.asyncio.sleep", new_callable=AsyncMock),
        ):
            ok = await bot.ensure_shard_collateral(min_required_dollars=15.0)
            assert ok is True
            # Initial fetch + Attempt 1 (unsettled) + Attempt 2 (settled; cache invalidated)
            assert mock_get.call_count == 3

    asyncio.run(_run())


def test_main_per_slot_rotation_rebinds_killswitch_and_excludes_finished_event(monkeypatch):
    import config
    import main as bot_main

    monkeypatch.setattr(config, "MAX_CONCURRENT_MARKETS", 2)
    monkeypatch.setattr(config, "ORDER_DOLLARS", 10.0)
    monkeypatch.setattr(config, "ORDER_SIZE", 4)
    monkeypatch.setattr(config, "MAX_POSITION_CONTRACTS", 20)
    monkeypatch.setattr(config, "MAX_HEDGE_INVENTORY", 30)

    created_bots = []
    kill_switch_oms = []
    slot1_release = asyncio.Event()
    slot0_replacement_started = asyncio.Event()

    class FakeBot:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.ticker = kwargs["ticker"]
            self.shard0_reserve_dollars = kwargs.get("shard0_reserve_dollars", 1.0)
            self.om = MagicMock()
            self.om.sync_and_recover_state = AsyncMock()
            self.om.rate_limiter = MagicMock()
            self.om.portfolio_rate_limiter = MagicMock()
            self.om._balance_cache = {"data": None, "raw": None, "ts": 0.0}
            self.om._balance_cache_ttl = 5.0
            self.inv_manager = MagicMock()
            self.inv_manager.reconcile_dirty_spool = AsyncMock(return_value=True)
            self.request_stop = MagicMock()
            self.stop = AsyncMock(return_value=True)
            created_bots.append(self)

        async def start(self):
            if self.ticker == "KXNBAGAME-GAME1-A":
                return None  # Slot 0 completes cleanly first
            if self.ticker == "KXNBAGAME-GAME3-C":
                slot0_replacement_started.set()
                slot1_release.set()
                return None
            await slot1_release.wait()
            return None

    def _make_killer(om):
        kill_switch_oms.append(om)
        k = MagicMock()
        k.om = om
        k.trigger = AsyncMock()
        k.trigger_synchronous = MagicMock()
        return k

    discovery_calls = []

    async def _fake_discover_replacement(target_preference=None, exclude_tickers=None):
        discovery_calls.append({"target_preference": target_preference, "exclude": set(exclude_tickers or [])})
        if len(discovery_calls) == 1:
            return "KXNBAGAME-GAME3-C"
        return None

    async def _fast_wait_for(coro, timeout=None):
        coro.close()
        raise asyncio.TimeoutError

    async def _run():
        with (
            patch(
                "utils.market_discovery.discover_active_markets_async",
                AsyncMock(return_value=["KXNBAGAME-GAME1-A", "KXNBAGAME-GAME2-B"]),
            ),
            patch("utils.market_discovery.discover_active_market_async", side_effect=_fake_discover_replacement),
            patch("utils.market_discovery.get_market_exchange_index", return_value=3),
            patch.object(bot_main, "AvellanedaStoikovBot", FakeBot),
            patch.object(bot_main, "KillSwitch", side_effect=_make_killer),
            patch.object(bot_main.signal, "signal"),
            patch("main.asyncio.wait_for", side_effect=_fast_wait_for),
        ):
            await bot_main.main()

    asyncio.run(_run())

    # Slot 0 completed and rotated to GAME3-C while GAME2-B kept running undisturbed
    assert [b.ticker for b in created_bots] == ["KXNBAGAME-GAME1-A", "KXNBAGAME-GAME2-B", "KXNBAGAME-GAME3-C"]
    # First replacement discovery excluded BOTH the active GAME2 event AND the finished GAME1 event
    first_excl = discovery_calls[0]["exclude"]
    assert {"KXNBAGAME-GAME1-A", "KXNBAGAME-GAME1", "KXNBAGAME-GAME2-B", "KXNBAGAME-GAME2"}.issubset(first_excl)
    # KillSwitch was rebound away from stopped Slot 0's OrderManager to live Slot 1's OrderManager
    assert kill_switch_oms[0] is created_bots[0].om
    assert kill_switch_oms[1] is created_bots[1].om
    # Replacement bot inherited shared rate limiters and balance cache
    assert created_bots[2].om.rate_limiter is created_bots[0].om.rate_limiter
    assert created_bots[2].om.portfolio_rate_limiter is created_bots[0].om.portfolio_rate_limiter
    assert created_bots[2].om._balance_cache is created_bots[0].om._balance_cache


def test_balance_cache_generation_blocks_inflight_stale_publish():
    om = OrderManager()
    om.rate_limiter = MagicMock()
    om.portfolio_rate_limiter = MagicMock()
    inv = InventoryManager(
        MagicMock(),
        rate_limiter=om.rate_limiter,
        portfolio_rate_limiter=om.portfolio_rate_limiter,
        balance_cache=om._balance_cache,
        balance_cache_ttl=om._balance_cache_ttl,
    )

    pre_transfer_payload = {
        "balance": 10000,
        "balance_dollars": 100.0,
        "balance_breakdown": [{"exchange_index": 0, "balance": 100.0}],
    }

    def _get_with_intervening_invalidation(*args, **kwargs):
        # Simulates Bot B completing a transfer & invalidating cache while Bot A's GET is in flight
        om.invalidate_balance_cache()
        return _make_resp(200, pre_transfer_payload)

    with (
        patch("execution.order_manager.get_auth_headers", return_value={}),
        patch("data.inventory_manager.get_auth_headers", return_value={}),
        patch("requests.get", side_effect=_get_with_intervening_invalidation),
    ):
        # 1. OrderManager in-flight GET returns its payload to caller, but MUST NOT repopulate cache
        assert om.get_portfolio_balances()["total_balance_dollars"] == 100.0
        assert om._balance_cache["data"] is None
        assert om._balance_cache["raw"] is None

        # 2. InventoryManager in-flight GET also MUST NOT repopulate cache after invalidation
        assert inv._fetch_balance() == 10000
        assert om._balance_cache["data"] is None
        assert om._balance_cache["raw"] is None


def test_inventory_manager_fill_invalidates_cached_balance():
    om = OrderManager()
    om.rate_limiter = MagicMock()
    om.portfolio_rate_limiter = MagicMock()
    inv = InventoryManager(
        MagicMock(),
        rate_limiter=om.rate_limiter,
        portfolio_rate_limiter=om.portfolio_rate_limiter,
        balance_cache=om._balance_cache,
        balance_cache_ttl=om._balance_cache_ttl,
    )

    pre_fill = _make_resp(200, {"balance": 10000, "balance_dollars": 100.0, "portfolio_value": 0})
    post_fill = _make_resp(200, {"balance": 9500, "balance_dollars": 95.0, "portfolio_value": 500})

    with (
        patch("data.inventory_manager.get_auth_headers", return_value={}),
        patch("data.inventory_manager.requests.get", side_effect=[pre_fill, post_fill]) as mock_get,
    ):
        # Populate cache before fill
        assert inv._fetch_balance() == 10000
        assert mock_get.call_count == 1

        # Commit a fill locally -> invalidates cache and advances _last_fill_monotonic
        inv._handle_fill({
            "market_ticker": "KXNBAGAME-TEST",
            "action": "buy",
            "side": "yes",
            "count": 10,
            "yes_price": 50,
            "fee_cents": 0,
            "trade_id": "t-1",
        })

        # Subsequent balance fetch MUST bypass pre-fill cached snapshot and hit REST
        assert inv._fetch_balance() == 9500
        assert mock_get.call_count == 2
