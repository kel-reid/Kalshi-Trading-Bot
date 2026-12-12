"""
Unit tests for multi-market concurrent quoting discovery and orchestration.
"""

import asyncio
from unittest.mock import AsyncMock, MagicMock, patch

import config
import main as bot_main
from strategy.market_maker import AvellanedaStoikovBot
from utils.market_discovery import discover_active_markets


def test_discover_active_markets_returns_distinct_ordered_tickers():
    sequence = ["KXNBAGAME-26DEC12A-YES", "KXNBAGAME-26DEC12B-YES", "KXNCAAFGAME-26DEC12C-YES", None]
    seen_excludes = []

    def fake_discover(*args, **kwargs):
        seen_excludes.append(list(kwargs.get("exclude_tickers") or []))
        return sequence.pop(0)

    with patch("utils.market_discovery.discover_active_market", side_effect=fake_discover):
        result = discover_active_markets(max_markets=4, target_preference="SPORTS")

    assert result == ["KXNBAGAME-26DEC12A-YES", "KXNBAGAME-26DEC12B-YES", "KXNCAAFGAME-26DEC12C-YES"]
    assert seen_excludes == [
        [],
        ["KXNBAGAME-26DEC12A-YES", "KXNBAGAME-26DEC12A"],
        ["KXNBAGAME-26DEC12A-YES", "KXNBAGAME-26DEC12A", "KXNBAGAME-26DEC12B-YES", "KXNBAGAME-26DEC12B"],
        [
            "KXNBAGAME-26DEC12A-YES", "KXNBAGAME-26DEC12A",
            "KXNBAGAME-26DEC12B-YES", "KXNBAGAME-26DEC12B",
            "KXNCAAFGAME-26DEC12C-YES", "KXNCAAFGAME-26DEC12C",
        ],
    ]


def test_bot_skip_startup_recovery_flag_avoids_global_orphan_cancel():
    async def _run():
        bot = AvellanedaStoikovBot(
            ticker="KXNBAGAME-26DEC12GSWCLE-GSW",
            gamma=1.0,
            min_spread=6,
            order_size=1,
            skip_startup_recovery=True,
        )
        assert bot.skip_startup_recovery is True
        bot.om.sync_and_recover_state = AsyncMock()
        bot.ws_client.is_connected = True
        bot.ensure_shard_collateral = AsyncMock(return_value=False)

        with patch("strategy.market_maker.start_metrics_server"), patch("strategy.market_maker.send_alert", AsyncMock()):
            try:
                await bot._run_strategy()
            except RuntimeError:
                pass

        bot.om.sync_and_recover_state.assert_not_awaited()

    asyncio.run(_run())


def test_main_multi_market_splits_budget_and_recovers_once(monkeypatch):
    async def _run():
        tickers = [
            "KXNBAGAME-A",
            "KXNBAGAME-B",
            "KXNBAGAME-C",
            "KXNBAGAME-D",
        ]
        monkeypatch.setattr(config, "MAX_CONCURRENT_MARKETS", 4)
        monkeypatch.setattr(config, "ORDER_DOLLARS", 25.0)
        monkeypatch.setattr(config, "ORDER_SIZE", 5)
        monkeypatch.setattr(config, "MAX_POSITION_CONTRACTS", 50)
        monkeypatch.setattr(config, "MAX_HEDGE_INVENTORY", 75)

        created_bots = []

        class FakeBot:
            def __init__(self, **kwargs):
                self.kwargs = kwargs
                self.ticker = kwargs["ticker"]
                self.shard0_reserve_dollars = kwargs.get("shard0_reserve_dollars", 1.0)
                self.om = MagicMock()
                self.om.sync_and_recover_state = AsyncMock()
                self.om.get_portfolio_balances = MagicMock(
                    return_value={"total_balance_dollars": 195.0, "shard_balances": {0: 195.0, 3: 0.0}}
                )
                self.inv_manager = MagicMock()
                self.inv_manager.reconcile_dirty_spool = AsyncMock(return_value=True)
                self.request_stop = MagicMock()
                self.stop = AsyncMock(return_value=True)
                created_bots.append(self)

            async def start(self):
                return None

        fake_killer = MagicMock()
        fake_killer.trigger = AsyncMock()
        fake_killer.trigger_synchronous = MagicMock()

        shard_map = {"KXNBAGAME-A": 0, "KXNBAGAME-B": 3, "KXNBAGAME-C": 3, "KXNBAGAME-D": 3}
        with (
            patch("utils.market_discovery.discover_active_markets_async", AsyncMock(return_value=tickers)),
            patch("utils.market_discovery.get_market_exchange_index", side_effect=lambda t: shard_map[t]),
            patch.object(bot_main, "AvellanedaStoikovBot", FakeBot),
            patch.object(bot_main, "KillSwitch", return_value=fake_killer),
            patch.object(bot_main.signal, "signal"),
        ):
            await bot_main.main()

        assert len(created_bots) == 4
        # Budget split evenly across 4 markets, and Shard 0 automatically reserves 1/4 ($48.75)
        spool_paths = set()
        sweep_enabled_flags = []
        for b in created_bots:
            assert b.kwargs["order_dollars"] == 6.25
            assert b.kwargs["max_position_contracts"] == 12
            assert b.kwargs["max_hedge_inventory"] == 18
            assert b.kwargs["auto_rotate"] is False
            assert b.kwargs["auto_sweep_reverse_enabled"] is False
            assert b.kwargs["skip_startup_recovery"] is True
            assert b.shard0_reserve_dollars == 48.75
            spool_paths.add(b.kwargs["fill_spool_path"])
            sweep_enabled_flags.append(b.kwargs["auto_sweep_shard0_enabled"])
            b.stop.assert_awaited_once()

        # Distinct durable spool path per bot, shared rate limiter (om + inv_manager), and one Shard 0 sweep coordinator
        assert len(spool_paths) == 4
        assert sweep_enabled_flags == [False, True, False, False]
        for b in created_bots:
            assert b.om.rate_limiter is created_bots[0].om.rate_limiter
            assert b.inv_manager.rate_limiter is created_bots[0].om.rate_limiter

        # Global orphan recovery runs exactly once on bots[0]
        created_bots[0].om.sync_and_recover_state.assert_awaited_once()
        for b in created_bots[1:]:
            b.om.sync_and_recover_state.assert_not_awaited()

    asyncio.run(_run())


def test_main_multi_market_clamps_count_to_max_position_contracts(monkeypatch):
    async def _run():
        tickers = ["KXNBAGAME-A", "KXNBAGAME-B", "KXNBAGAME-C", "KXNBAGAME-D"]
        monkeypatch.setattr(config, "MAX_CONCURRENT_MARKETS", 4)
        monkeypatch.setattr(config, "ORDER_DOLLARS", 20.0)
        monkeypatch.setattr(config, "ORDER_SIZE", 4)
        monkeypatch.setattr(config, "MAX_POSITION_CONTRACTS", 2)
        monkeypatch.setattr(config, "MAX_HEDGE_INVENTORY", 10)

        created_bots = []

        class FakeBot:
            def __init__(self, **kwargs):
                self.kwargs = kwargs
                self.ticker = kwargs["ticker"]
                self.shard0_reserve_dollars = kwargs.get("shard0_reserve_dollars", 1.0)
                self.om = MagicMock()
                self.om.sync_and_recover_state = AsyncMock()
                self.inv_manager = MagicMock()
                self.inv_manager.reconcile_dirty_spool = AsyncMock(return_value=True)
                self.request_stop = MagicMock()
                self.stop = AsyncMock(return_value=True)
                created_bots.append(self)

            async def start(self):
                return None

        with (
            patch("utils.market_discovery.discover_active_markets_async", AsyncMock(return_value=tickers)),
            patch("utils.market_discovery.get_market_exchange_index", return_value=3),
            patch.object(bot_main, "AvellanedaStoikovBot", FakeBot),
            patch.object(bot_main, "KillSwitch", return_value=MagicMock(trigger=AsyncMock(), trigger_synchronous=MagicMock())),
            patch.object(bot_main.signal, "signal"),
        ):
            await bot_main.main()

        # Clamped from 4 to 2 markets so sum(per_market_max_pos) == 2 <= MAX_POSITION_CONTRACTS
        assert len(created_bots) == 2
        assert sum(b.kwargs["max_position_contracts"] for b in created_bots) == 2

    asyncio.run(_run())


def test_main_multi_market_startup_abort_escalates_on_unconfirmed_stop(monkeypatch):
    async def _run():
        tickers = ["KXNBAGAME-A", "KXNBAGAME-B"]
        monkeypatch.setattr(config, "MAX_CONCURRENT_MARKETS", 2)
        monkeypatch.setattr(config, "MAX_POSITION_CONTRACTS", 10)
        monkeypatch.setattr(config, "MAX_HEDGE_INVENTORY", 20)

        created_bots = []

        class FakeBot:
            def __init__(self, **kwargs):
                self.kwargs = kwargs
                self.ticker = kwargs["ticker"]
                self.shard0_reserve_dollars = kwargs.get("shard0_reserve_dollars", 1.0)
                self.om = MagicMock()
                self.inv_manager = MagicMock()
                self.inv_manager.reconcile_dirty_spool = AsyncMock(return_value=True)
                self.request_stop = MagicMock()
                self.stop = AsyncMock(return_value=(kwargs["ticker"] != "KXNBAGAME-B"))
                created_bots.append(self)

            async def start(self):
                return None

        captured_handler = {}
        fake_killer = MagicMock()
        fake_killer.trigger = AsyncMock()
        fake_killer.trigger_synchronous = MagicMock()

        async def _abort_on_recover():
            captured_handler["fn"](15)

        def _register_signal(sig, fn):
            captured_handler["fn"] = fn

        with (
            patch("utils.market_discovery.discover_active_markets_async", AsyncMock(return_value=tickers)),
            patch("utils.market_discovery.get_market_exchange_index", return_value=3),
            patch.object(bot_main, "AvellanedaStoikovBot", FakeBot),
            patch.object(bot_main, "KillSwitch", return_value=fake_killer),
            patch.object(bot_main.signal, "signal", side_effect=_register_signal),
        ):
            # Trigger shutdown signal during sync_and_recover_state
            original_init = FakeBot.__init__

            def _init_with_abort(self, **kwargs):
                original_init(self, **kwargs)
                self.om.sync_and_recover_state = AsyncMock(side_effect=_abort_on_recover)

            FakeBot.__init__ = _init_with_abort
            try:
                raised = False
                try:
                    await bot_main.main()
                except RuntimeError:
                    raised = True
                assert raised is True
            finally:
                FakeBot.__init__ = original_init

        fake_killer.trigger_synchronous.assert_called_once()
        for b in created_bots:
            b.stop.assert_awaited_once()

    asyncio.run(_run())


def test_discover_and_reconcile_all_existing_spools_on_market_count_changes(tmp_path, monkeypatch):
    async def _run():
        base = tmp_path / "fills.sqlite3"
        slot0 = tmp_path / "fills_slot0.sqlite3"
        slot1 = tmp_path / "fills_slot1.sqlite3"
        slot2 = tmp_path / "fills_slot2.sqlite3"
        for p in (base, slot0, slot1, slot2):
            p.write_text("stub")
        # Unrelated file should be ignored
        (tmp_path / "other.sqlite3").write_text("ignore")

        found = bot_main._discover_existing_spool_paths(str(base))
        assert found == [str(base), str(slot0), str(slot1), str(slot2)]

        # Reconciling all spools recovers base + active + inactive slots
        inv = MagicMock()
        inv.reconcile_dirty_spool = AsyncMock(return_value=True)
        await bot_main._reconcile_all_existing_spools(inv, str(base))
        called_paths = [call.kwargs["spool_path"] for call in inv.reconcile_dirty_spool.call_args_list]
        assert called_paths == [str(base), str(slot0), str(slot1), str(slot2)]

        # If any inactive slot fails reconciliation, startup fails closed
        async def _fail_slot2(spool_path=None):
            return spool_path != str(slot2)

        inv_fail = MagicMock()
        inv_fail.reconcile_dirty_spool = AsyncMock(side_effect=_fail_slot2)
        raised = False
        try:
            await bot_main._reconcile_all_existing_spools(inv_fail, str(base))
        except RuntimeError:
            raised = True
        assert raised is True

    asyncio.run(_run())


def test_main_single_market_restart_reconciles_inactive_slot_spools(tmp_path, monkeypatch):
    async def _run():
        base = tmp_path / "fills.sqlite3"
        slot0 = tmp_path / "fills_slot0.sqlite3"
        slot1 = tmp_path / "fills_slot1.sqlite3"
        for p in (base, slot0, slot1):
            p.write_text("stub")

        monkeypatch.setenv("FILL_SPOOL_PATH", str(base))
        monkeypatch.setattr(config, "MAX_CONCURRENT_MARKETS", 1)

        created = []

        class FakeSingleBot:
            def __init__(self, **kwargs):
                self.ticker = kwargs["ticker"]
                self.om = MagicMock()
                self.inv_manager = MagicMock()
                self.inv_manager.reconcile_dirty_spool = AsyncMock(return_value=True)
                self.request_stop = MagicMock()
                self.stop = AsyncMock(return_value=True)
                created.append(self)

            async def start(self):
                return None

        with (
            patch("utils.market_discovery.discover_active_market_async", AsyncMock(return_value="KXNBAGAME-ONLY")),
            patch.object(bot_main, "AvellanedaStoikovBot", FakeSingleBot),
            patch.object(bot_main, "KillSwitch", return_value=MagicMock(trigger=AsyncMock(), trigger_synchronous=MagicMock())),
            patch.object(bot_main.signal, "signal"),
        ):
            await bot_main.main()

        assert len(created) == 1
        called_paths = [call.kwargs["spool_path"] for call in created[0].inv_manager.reconcile_dirty_spool.call_args_list]
        assert called_paths == [str(base), str(slot0), str(slot1)]

    asyncio.run(_run())


def test_inventory_manager_acquires_shared_rate_limiter():
    from data.inventory_manager import InventoryManager

    ws_client = MagicMock()
    limiter = MagicMock()
    inv = InventoryManager(ws_client, rate_limiter=limiter)

    mock_balance_resp = MagicMock(status_code=200)
    mock_balance_resp.json.return_value = {"balance": 19535, "portfolio_value": 0}

    mock_positions_resp = MagicMock(status_code=200)
    mock_positions_resp.json.return_value = {"market_positions": [], "cursor": ""}

    with (
        patch("data.inventory_manager.get_auth_headers", return_value={}),
        patch(
            "data.inventory_manager.requests.get",
            side_effect=[mock_balance_resp, mock_positions_resp, mock_positions_resp],
        ),
    ):
        assert inv._fetch_balance() == 19535
        assert inv._fetch_positions() == []
        assert inv._fetch_ticker_positions("KXNBAGAME-TEST") == {}

    assert limiter.acquire_sync.call_count == 3


def test_inventory_manager_retries_on_http_429_and_honors_retry_after():
    from data.inventory_manager import InventoryManager

    ws_client = MagicMock()
    limiter = MagicMock()
    inv = InventoryManager(ws_client, rate_limiter=limiter)

    resp_429 = MagicMock(status_code=429, headers={"Retry-After": "0.25"}, text="too_many_requests")
    resp_ok_balance = MagicMock(status_code=200)
    resp_ok_balance.json.return_value = {"balance": 19535, "portfolio_value": 0}

    resp_ok_positions = MagicMock(status_code=200)
    resp_ok_positions.json.return_value = {"market_positions": [], "cursor": ""}

    with (
        patch("data.inventory_manager.get_auth_headers", return_value={}),
        patch("data.inventory_manager.time.sleep") as mock_sleep,
        patch(
            "data.inventory_manager.requests.get",
            side_effect=[resp_429, resp_ok_balance, resp_429, resp_ok_positions],
        ),
    ):
        assert inv._fetch_balance() == 19535
        assert inv._fetch_positions() == []

    assert limiter.acquire_sync.call_count == 4
    assert mock_sleep.call_count == 2
    mock_sleep.assert_any_call(0.25)


def test_inventory_manager_429_exhausted_returns_none():
    from data.inventory_manager import InventoryManager

    ws_client = MagicMock()
    inv = InventoryManager(ws_client)
    resp_429 = MagicMock(status_code=429, headers={}, text="too_many_requests")

    with (
        patch("data.inventory_manager.get_auth_headers", return_value={}),
        patch("data.inventory_manager.time.sleep") as mock_sleep,
        patch("data.inventory_manager.requests.get", return_value=resp_429) as mock_get,
    ):
        assert inv._fetch_balance() is None

    # 1 initial attempt + 3 retries
    assert mock_get.call_count == 4
    assert mock_sleep.call_count == 3


def test_reconcile_dirty_spool_paces_fill_reconciler(tmp_path):
    from data.fill_spool import FillSpool
    from data.inventory_manager import InventoryManager

    spool_path = tmp_path / "dirty_spool.sqlite3"
    spool = FillSpool(str(spool_path))
    spool.set_dirty()
    spool.close()

    fill_store = MagicMock()
    fill_store.initialize.return_value = True
    inv = InventoryManager(MagicMock(), fill_store=fill_store, fill_spool_path=str(spool_path))

    captured_kwargs = {}

    class FakeReconciler:
        def __init__(self, *args, **kwargs):
            captured_kwargs.update(kwargs)

        async def reconcile(self):
            return MagicMock(pages=1, persisted=0)

    async def _run():
        with (
            patch("data.fill_reconciliation.FillReconciler", FakeReconciler),
            patch("data.inventory_manager.asyncio.sleep", new_callable=AsyncMock) as mock_async_sleep,
        ):
            assert await inv.reconcile_dirty_spool() is True
            assert captured_kwargs["min_interval"] >= 0.25
            mock_async_sleep.assert_awaited_once_with(1.5)

    asyncio.run(_run())


def test_never_started_bot_stop_checks_orders_without_requiring_ws_feed():
    from strategy.market_maker import AvellanedaStoikovBot

    def _make_stub_bot(generation=None, cancel_ok=True, ws_connected=False):
        bot = object.__new__(AvellanedaStoikovBot)
        bot.ticker = "KXNBAGAME-STAGGER"
        bot._stopping = False
        bot.running = False
        bot._ingestion_failed = False
        bot._fill_connection_generation = generation
        bot._ws_task = None
        bot._strategy_task = None
        bot._sync_task = None
        bot._snapshot_task = None
        bot._background_tasks = set()
        bot.current_bid_id = None
        bot.current_ask_id = None
        bot.auto_sweep_reverse_enabled = False
        bot.polymarket_anchor_enabled = False

        bot.ws_client = MagicMock()
        bot.ws_client.is_connected = ws_connected
        bot.ws_client.connection_generation = generation
        bot.ws_client.__dict__["_ingestion_failure"] = None

        bot.om = MagicMock()
        bot.om.active_orders = {}
        bot.om.record_pnl_snapshot_async = AsyncMock()
        bot.om.close = MagicMock()

        bot.inv_manager = MagicMock()
        bot.inv_manager._fill_failure = None
        bot.inv_manager._fill_count = 0
        bot.inv_manager._fill_worker = None
        bot.inv_manager.get_pnl_summary.return_value = {}
        bot.inv_manager.get_position.return_value = 0
        bot.inv_manager.close_fill_ingestion = AsyncMock(return_value=True)
        bot.inv_manager.close_spool_deferred = AsyncMock()

        bot._cancel_all_quotes = AsyncMock(return_value=cancel_ok)
        bot._escalate_to_kill_switch = AsyncMock(return_value=cancel_ok)
        bot._verified_ticker_positions = AsyncMock(return_value={})
        bot._is_inventory_flat = MagicMock(return_value=True)
        bot._stop_polymarket_anchor = AsyncMock()
        return bot

    async def _run():
        # 1. Never-started bot with clean cancel + flat exchange position succeeds
        clean_bot = _make_stub_bot(generation=None, cancel_ok=True)
        assert await clean_bot.stop() is True
        clean_bot._cancel_all_quotes.assert_awaited_once()
        clean_bot.om.close.assert_called_once()

        # 2. Never-started bot with failed order cancellation still fails closed
        failed_cancel_bot = _make_stub_bot(generation=None, cancel_ok=False)
        assert await failed_cancel_bot.stop() is False
        failed_cancel_bot._escalate_to_kill_switch.assert_awaited_once()

        # 3. Started bot with disconnected WS feed still fails closed
        started_bot = _make_stub_bot(generation=1, cancel_ok=True, ws_connected=False)
        assert await started_bot.stop() is False

    asyncio.run(_run())
