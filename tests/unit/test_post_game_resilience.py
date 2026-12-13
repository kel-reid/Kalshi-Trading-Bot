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
