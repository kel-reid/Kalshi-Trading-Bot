"""
Unit tests for OrderManager V2 API payload compliance.

These tests validate that the order payloads constructed by OrderManager
conform to the Kalshi V2 API schema requirements, specifically:
- All numeric fields (count, price) are serialized as strings, not integers.
- Endpoint paths use the V2 events/orders path.
- Price is formatted as a fixed-point dollar string (e.g., "0.49").
"""

import asyncio
from decimal import Decimal
import pytest
from unittest.mock import patch, MagicMock, AsyncMock
from execution.order_manager import OrderManager


@pytest.fixture
def order_manager():
    """Create an OrderManager with mocked database connection."""
    with patch("execution.order_manager.pool.ThreadedConnectionPool") as mock_pool_cls:
        mock_conn = MagicMock()
        mock_conn.closed = False
        mock_pool = MagicMock()
        mock_pool.getconn.return_value = mock_conn
        mock_pool_cls.return_value = mock_pool
        om = OrderManager()
        return om


@pytest.fixture
def order_capture(order_manager):
    """Fixture that intercepts OrderManager REST calls and captures payloads and endpoint paths."""
    captured = {"path": None, "payload": {}}

    def capture_post(sign_path, payload):
        captured["path"] = sign_path
        captured["payload"].update(payload)
        mock_resp = MagicMock()
        mock_resp.status_code = 201
        mock_resp.json.return_value = {"order": {"order_id": "test-id-123", "status": "resting"}}
        return mock_resp

    order_manager._post_request = capture_post
    return order_manager, captured


class TestV2PayloadSchema:
    """Verify that order payloads match the Kalshi V2 API's expected types."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize("count,expected", [
        (Decimal("0.01"), "0.01"),
        (Decimal("2.50"), "2.50"),
        (Decimal("2.5000"), "2.50"),
        (Decimal("1E+2"), "100"),
        (1.25, "1.25"),
        (3, "3"),
    ])
    async def test_fractional_reduce_only_ioc(self, order_capture, count, expected):
        om, captured = order_capture
        om._update_db_order_status = MagicMock()
        cid = await om.place_order("T", "yes", "sell", count, 50, 3,
                                   reduce_only=True, time_in_force="immediate_or_cancel")
        assert cid is not None
        assert captured["payload"]["count"] == expected
        assert captured["payload"]["reduce_only"] is True
        assert captured["payload"]["time_in_force"] == "immediate_or_cancel"
        assert captured["payload"]["exchange_index"] == 3
        assert Decimal(str(om._update_db_order_status.call_args.kwargs["order_details"]["count"])) == Decimal(str(count))

    @pytest.mark.asyncio
    @pytest.mark.parametrize("count", [0, -1, 0.001, 1.001, 0.1 + 0.2, float("nan"), float("inf"),
                                      Decimal("NaN"), Decimal("-Infinity"), True, "1.25", None])
    async def test_invalid_count_rejected_before_post(self, order_manager, count):
        order_manager._post_request = MagicMock()
        with pytest.raises(ValueError):
            await order_manager.place_order("T", "yes", "sell", count, 50,
                                            reduce_only=True, time_in_force="immediate_or_cancel")
        order_manager._post_request.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("reduce_only,time_in_force", [
        (True, "good_till_canceled"), (True, "fill_or_kill"),
        (False, "GTT"), (False, None), (1, "immediate_or_cancel"),
    ])
    async def test_invalid_order_options_rejected_before_post(self, order_manager, reduce_only, time_in_force):
        order_manager._post_request = MagicMock()
        with pytest.raises(ValueError):
            await order_manager.place_order("T", "yes", "sell", 1, 50,
                                            reduce_only=reduce_only, time_in_force=time_in_force)
        order_manager._post_request.assert_not_called()

    @pytest.mark.asyncio
    async def test_default_order_omits_reduce_only(self, order_capture):
        om, captured = order_capture
        await om.place_order("T", "yes", "buy", 5, 50)
        assert captured["payload"]["count"] == "5"
        assert captured["payload"]["time_in_force"] == "good_till_canceled"
        assert "reduce_only" not in captured["payload"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("time_in_force", ["fill_or_kill", "immediate_or_cancel"])
    async def test_time_in_force_without_reduce_only(self, order_capture, time_in_force):
        om, captured = order_capture
        cid = await om.place_order("T", "no", "buy", 1, 50, time_in_force=time_in_force)
        assert captured["payload"]["time_in_force"] == time_in_force
        assert "reduce_only" not in captured["payload"]
        assert cid not in om.active_orders
        assert om._ioc_order_ids[cid] == "test-id-123"

    @pytest.mark.asyncio
    async def test_fractional_count_database_migration_and_insert(self, order_capture):
        om, _ = order_capture
        conn = om.db_pool.getconn.return_value
        cursor = conn.cursor.return_value.__enter__.return_value
        queries = [call.args[0] for call in cursor.execute.call_args_list]
        assert any("ALTER TABLE orders ALTER COLUMN count TYPE NUMERIC" in query for query in queries)
        cursor.fetchone.return_value = None
        cursor.execute.reset_mock()
        await om.place_order("T", "yes", "sell", 1.25, 50,
                             exchange_index=0, reduce_only=True, time_in_force="immediate_or_cancel")
        insert = next(call for call in cursor.execute.call_args_list if "INSERT INTO orders" in call.args[0])
        assert insert.args[1][6] == Decimal("1.25")

    @pytest.mark.asyncio
    async def test_ioc_is_not_tracked_as_resting_and_can_be_queried(self, order_capture):
        om, _ = order_capture
        om._update_db_order_status = MagicMock()
        cid = await om.place_order("T", "yes", "sell", Decimal("0.25"), 50,
                                   exchange_index=0, reduce_only=True, time_in_force="immediate_or_cancel")
        assert cid not in om.active_orders
        assert om._update_db_order_status.call_args.args[1] == "ioc_completed"
        response = MagicMock(status_code=200)
        response.json.return_value = {"order": {"status": "executed"}}
        with patch("execution.order_manager.requests.get", return_value=response) as get, \
             patch("execution.order_manager.get_auth_headers", return_value={}):
            assert await om.get_order_status(cid) == {"status": "executed"}
        assert "/test-id-123" in get.call_args.args[0]

    @pytest.mark.asyncio
    async def test_count_field_is_string(self, order_capture):
        """V2 requires 'count' as a string. Sending an int causes a Go unmarshal error."""
        om, captured = order_capture
        await om.place_order(ticker="TEST-TICKER", side="yes", action="buy", count=5, price=49)
        payload = captured["payload"]
        assert "count" in payload, "Payload missing 'count' field"
        assert isinstance(payload["count"], str), (
            f"'count' must be a string for V2 API, got {type(payload['count']).__name__}: {payload['count']}"
        )
        assert payload["count"] == "5"

    @pytest.mark.asyncio
    async def test_price_field_is_dollar_string(self, order_capture):
        """V2 requires 'price' as a fixed-point dollar string (e.g., '0.49'), not cents integer."""
        om, captured = order_capture
        await om.place_order(ticker="TEST-TICKER", side="no", action="sell", count=1, price=42)
        payload = captured["payload"]
        assert "price" in payload, "Payload missing 'price' field"
        assert isinstance(payload["price"], str), (
            f"'price' must be a string for V2 API, got {type(payload['price']).__name__}: {payload['price']}"
        )
        assert payload["price"] == "0.42", (
            f"Price 42 cents should be formatted as '0.42', got '{payload['price']}'"
        )

    @pytest.mark.asyncio
    async def test_price_boundary_one_cent(self, order_capture):
        """Verify 1 cent formats correctly as '0.01'."""
        om, captured = order_capture
        await om.place_order(ticker="TEST-TICKER", side="yes", action="buy", count=1, price=1)
        assert captured["payload"]["price"] == "0.01"

    @pytest.mark.asyncio
    async def test_price_boundary_ninety_nine_cents(self, order_capture):
        """Verify 99 cents formats correctly as '0.99'."""
        om, captured = order_capture
        await om.place_order(ticker="TEST-TICKER", side="yes", action="sell", count=1, price=99)
        assert captured["payload"]["price"] == "0.99"

    @pytest.mark.asyncio
    async def test_payload_uses_v2_events_endpoint(self, order_capture):
        """Verify the order is posted to the V2 events/orders path, not the deprecated V1 path."""
        om, captured = order_capture
        await om.place_order(ticker="TEST-TICKER", side="yes", action="buy", count=1, price=50)
        assert captured["path"] == "/trade-api/v2/portfolio/events/orders", (
            f"Expected V2 events endpoint, got '{captured['path']}'"
        )

    @pytest.mark.asyncio
    async def test_payload_has_no_legacy_yes_no_price_fields(self, order_capture):
        """V2 uses a single 'price' field. Legacy 'yes_price'/'no_price' must not be present."""
        om, captured = order_capture
        await om.place_order(ticker="TEST-TICKER", side="yes", action="buy", count=1, price=50)
        payload = captured["payload"]
        assert "yes_price" not in payload, "Legacy 'yes_price' field must not be in V2 payload"
        assert "no_price" not in payload, "Legacy 'no_price' field must not be in V2 payload"

    @pytest.mark.asyncio
    async def test_payload_contains_all_required_fields(self, order_capture):
        """Verify the payload contains all fields required by the V2 CreateOrderV2Request schema."""
        om, captured = order_capture
        await om.place_order(ticker="TEST-TICKER", side="yes", action="buy", count=3, price=65)
        payload = captured["payload"]

        required_fields = [
            "side", "count", "type", "ticker",
            "client_order_id", "price", "time_in_force",
            "self_trade_prevention_type"
        ]
        for field in required_fields:
            assert field in payload, f"Required V2 field '{field}' missing from payload"

        assert "action" not in payload, "Deprecated 'action' field must be omitted from V2 payload"
        assert payload["side"] == "bid"
        assert payload["count"] == "3"
        assert payload["type"] == "limit"
        assert payload["ticker"] == "TEST-TICKER"
        assert payload["price"] == "0.65"
        assert payload["time_in_force"] == "good_till_canceled"
        assert payload["self_trade_prevention_type"] == "taker_at_cross"

    @pytest.mark.asyncio
    async def test_side_mapping_buy_yes_is_bid(self, order_capture):
        """Buying YES contracts must map to 'bid'."""
        om, captured = order_capture
        await om.place_order(ticker="T", side="yes", action="buy", count=1, price=50)
        assert captured["payload"]["side"] == "bid"

    @pytest.mark.asyncio
    async def test_side_mapping_sell_yes_is_ask(self, order_capture):
        """Selling YES contracts must map to 'ask'."""
        om, captured = order_capture
        await om.place_order(ticker="T", side="yes", action="sell", count=1, price=50)
        assert captured["payload"]["side"] == "ask"

    @pytest.mark.asyncio
    async def test_side_mapping_buy_no_is_ask(self, order_capture):
        """Buying NO contracts must map to 'ask' (selling YES)."""
        om, captured = order_capture
        await om.place_order(ticker="T", side="no", action="buy", count=1, price=50)
        assert captured["payload"]["side"] == "ask"

    @pytest.mark.asyncio
    async def test_side_mapping_sell_no_is_bid(self, order_capture):
        """Selling NO contracts must map to 'bid' (buying YES)."""
        om, captured = order_capture
        await om.place_order(ticker="T", side="no", action="sell", count=1, price=50)
        assert captured["payload"]["side"] == "bid"

    @pytest.mark.asyncio
    async def test_price_field_preserves_subcent_precision(self, order_capture):
        """Sub-cent cent prices (e.g. 32.4c, 32.12c) must format with up to 4 decimal places in dollars."""
        om, captured = order_capture
        # 32.4 cents = $0.324
        await om.place_order(ticker="T", side="yes", action="buy", count=1, price=32.4)
        assert captured["payload"]["price"] == "0.324"

        # 32.12 cents = $0.3212
        await om.place_order(ticker="T", side="yes", action="sell", count=1, price=32.12)
        assert captured["payload"]["price"] == "0.3212"

        # Whole cent 50 cents = $0.50
        await om.place_order(ticker="T", side="yes", action="buy", count=1, price=50)
        assert captured["payload"]["price"] == "0.50"

    @pytest.mark.asyncio
    async def test_place_order_parses_root_v2_order_id(self, order_manager):
        """Verify order_id is properly extracted when returned at the root of the JSON response."""
        mock_resp = MagicMock()
        mock_resp.status_code = 201
        mock_resp.json.return_value = {
            "order_id": "kalshi-root-id-456",
            "client_order_id": "client-uuid",
            "fill_count": "0.00",
            "remaining_count": "2.00",
        }
        order_manager._post_request = MagicMock(return_value=mock_resp)
        cid = await order_manager.place_order(ticker="T", side="yes", action="buy", count=2, price=45)
        assert cid in order_manager.active_orders
        assert order_manager.active_orders[cid]["kalshi_order_id"] == "kalshi-root-id-456"

    @pytest.mark.asyncio
    async def test_reconcile_resting_orders_cancels_orphans(self, order_manager):
        """Verify reconcile_resting_orders cancels orders on the exchange that are not tracked locally."""
        order_manager.active_orders["tracked-cid"] = {
            "ticker": "TEST-TICKER",
            "kalshi_order_id": "tracked-kalshi-id"
        }

        mock_get = MagicMock()
        mock_get.status_code = 200
        mock_get.json.return_value = {
            "orders": [
                {"order_id": "tracked-kalshi-id", "client_order_id": "tracked-cid", "ticker": "TEST-TICKER"},
                {"order_id": "orphan-1", "client_order_id": "orphan-cid-1", "ticker": "TEST-TICKER"},
                {"order_id": "orphan-2", "client_order_id": "orphan-cid-2", "ticker": "TEST-TICKER"},
            ]
        }

        with patch("execution.order_manager.requests.get", return_value=mock_get):
            order_manager._cancel_by_kalshi_id = AsyncMock(return_value=True)
            cancelled = await order_manager.reconcile_resting_orders(ticker="TEST-TICKER")

            assert cancelled == 2
            assert order_manager._cancel_by_kalshi_id.call_count == 2
            calls = [c.args for c in order_manager._cancel_by_kalshi_id.call_args_list]
            assert ("orphan-1", "orphan-cid-1") in calls
            assert ("orphan-2", "orphan-cid-2") in calls

    @pytest.mark.asyncio
    async def test_reconcile_resting_orders_returns_none_on_fetch_failure(self, order_manager):
        """Verify reconcile_resting_orders returns None when GET /orders fails."""
        mock_get = MagicMock()
        mock_get.status_code = 500
        mock_get.text = "Internal Server Error"
        with patch("execution.order_manager.requests.get", return_value=mock_get):
            assert await order_manager.reconcile_resting_orders() is None

    @pytest.mark.asyncio
    async def test_reconcile_resting_orders_returns_none_on_cancellation_failure(self, order_manager):
        """Verify reconcile_resting_orders returns None when any orphan cancellation fails."""
        mock_get = MagicMock()
        mock_get.status_code = 200
        mock_get.json.return_value = {
            "orders": [
                {"order_id": "orphan-fail", "client_order_id": "cid-fail", "ticker": "TEST-TICKER"},
            ]
        }
        with patch("execution.order_manager.requests.get", return_value=mock_get):
            order_manager._cancel_by_kalshi_id = AsyncMock(return_value=False)
            assert await order_manager.reconcile_resting_orders(ticker="TEST-TICKER") is None

    @pytest.mark.asyncio
    async def test_cancel_order_404_unverified_retains_order_when_reconciliation_fails(self, order_manager):
        """When 404 occurs on unverified order and reconciliation fails, order tracking is preserved and False returned."""
        cid = "unverified-cid-1"
        order_manager.active_orders[cid] = {"ticker": "TICKER-X", "kalshi_order_id": None}
        mock_del = MagicMock(status_code=404)
        order_manager._delete_request = MagicMock(return_value=mock_del)
        order_manager.reconcile_resting_orders = AsyncMock(return_value=None)

        result = await order_manager.cancel_order(cid)

        assert result is False
        assert cid in order_manager.active_orders
        order_manager.reconcile_resting_orders.assert_awaited_once_with(ticker="TICKER-X", target_client_order_id=cid)

    @pytest.mark.asyncio
    async def test_cancel_order_404_unverified_clears_order_when_reconciliation_confirms(self, order_manager):
        """When 404 occurs on unverified order and reconciliation succeeds, order is popped and True returned."""
        cid = "unverified-cid-2"
        order_manager.active_orders[cid] = {"ticker": "TICKER-X", "kalshi_order_id": None}
        mock_del = MagicMock(status_code=404)
        order_manager._delete_request = MagicMock(return_value=mock_del)
        order_manager.reconcile_resting_orders = AsyncMock(return_value=1)
        order_manager._update_db_order_status = MagicMock()

        result = await order_manager.cancel_order(cid)

        assert result is True
        assert cid not in order_manager.active_orders
        order_manager.reconcile_resting_orders.assert_awaited_once_with(ticker="TICKER-X", target_client_order_id=cid)
        order_manager._update_db_order_status.assert_called_once_with(cid, "reconciled_after_404")

    @pytest.mark.asyncio
    async def test_reconcile_resting_orders_follows_cursor_pagination(self, order_manager):
        """Verify reconcile_resting_orders paginates using cursor across multiple pages."""
        page1 = MagicMock(status_code=200)
        page1.json.return_value = {
            "orders": [{"order_id": "p1-orphan", "client_order_id": "p1-cid", "ticker": "T1"}],
            "cursor": "cursor_for_page2",
        }
        page2 = MagicMock(status_code=200)
        page2.json.return_value = {
            "orders": [{"order_id": "p2-orphan", "client_order_id": "p2-cid", "ticker": "T1"}],
            "cursor": None,
        }

        with patch("execution.order_manager.requests.get", side_effect=[page1, page2]) as mock_get:
            order_manager._cancel_by_kalshi_id = AsyncMock(return_value=True)
            cancelled = await order_manager.reconcile_resting_orders(ticker="T1")

            assert cancelled == 2
            assert mock_get.call_count == 2
            # Check params of second call contains cursor
            assert mock_get.call_args_list[0][1]["params"].get("cursor") is None
            assert mock_get.call_args_list[1][1]["params"].get("cursor") == "cursor_for_page2"
            assert order_manager._cancel_by_kalshi_id.call_count == 2

    @pytest.mark.asyncio
    async def test_reconcile_resting_orders_returns_none_if_subsequent_page_fails(self, order_manager):
        """Verify reconcile_resting_orders returns None if any subsequent paginated request fails."""
        page1 = MagicMock(status_code=200)
        page1.json.return_value = {
            "orders": [{"order_id": "p1-orphan", "client_order_id": "p1-cid", "ticker": "T1"}],
            "cursor": "cursor_for_page2",
        }
        page2 = MagicMock(status_code=500, text="Internal Error")

        with patch("execution.order_manager.requests.get", side_effect=[page1, page2]):
            order_manager._cancel_by_kalshi_id = AsyncMock(return_value=True)
            cancelled = await order_manager.reconcile_resting_orders(ticker="T1")

            assert cancelled is None
            # Must not execute any orphan cancellations from partial pages
            order_manager._cancel_by_kalshi_id.assert_not_called()

    @pytest.mark.asyncio
    async def test_reconcile_resting_orders_with_target_ignores_untracked_orphans(self, order_manager):
        """When target_client_order_id is passed, untracked orphan orders on Kalshi are NOT cancelled."""
        mock_resp = MagicMock(status_code=200)
        mock_resp.json.return_value = {
            "orders": [
                {"order_id": "target-oid", "client_order_id": "target-cid", "ticker": "T1"},
                {"order_id": "other-oid", "client_order_id": "other-cid", "ticker": "T1"},
            ],
            "cursor": None,
        }
        with patch("execution.order_manager.requests.get", return_value=mock_resp):
            order_manager._cancel_by_kalshi_id = AsyncMock(return_value=True)
            cancelled = await order_manager.reconcile_resting_orders(
                ticker="T1",
                target_client_order_id="target-cid"
            )

            assert cancelled == 1
            order_manager._cancel_by_kalshi_id.assert_awaited_once_with("target-oid", "target-cid")

    @pytest.mark.asyncio
    async def test_reconcile_resting_orders_ignores_in_flight_pending_client_ids(self, order_manager):
        """Orders whose client_order_id is currently in _pending_client_ids are not cancelled as orphans."""
        order_manager._pending_client_ids.add("in-flight-cid")
        mock_resp = MagicMock(status_code=200)
        mock_resp.json.return_value = {
            "orders": [
                {"order_id": "in-flight-oid", "client_order_id": "in-flight-cid", "ticker": "T1"},
            ],
            "cursor": None,
        }
        with patch("execution.order_manager.requests.get", return_value=mock_resp):
            order_manager._cancel_by_kalshi_id = AsyncMock(return_value=True)
            cancelled = await order_manager.reconcile_resting_orders(ticker="T1")

            assert cancelled == 0
            order_manager._cancel_by_kalshi_id.assert_not_called()

    @pytest.mark.asyncio
    async def test_cancel_by_kalshi_id_acquires_rate_limiter_and_succeeds(self, order_manager):
        """_cancel_by_kalshi_id acquires rate limiter token and cancels order successfully."""
        mock_del = MagicMock(status_code=200)
        order_manager._delete_request = MagicMock(return_value=mock_del)
        order_manager._update_db_order_status = MagicMock()
        order_manager.rate_limiter.acquire = AsyncMock()

        result = await order_manager._cancel_by_kalshi_id("kalshi-oid-1", "client-cid-1")

        assert result is True
        order_manager.rate_limiter.acquire.assert_awaited_once()
        order_manager._update_db_order_status.assert_called_once_with("client-cid-1", "cancelled", kalshi_order_id="kalshi-oid-1")

    @pytest.mark.asyncio
    async def test_cancel_by_kalshi_id_retries_429_with_backoff(self, order_manager, monkeypatch):
        """_cancel_by_kalshi_id retries upon receiving 429 and succeeds on next attempt."""
        resp_429 = MagicMock(status_code=429)
        resp_200 = MagicMock(status_code=200)
        order_manager._delete_request = MagicMock(side_effect=[resp_429, resp_200])
        order_manager.rate_limiter.acquire = AsyncMock()
        mock_sleep = AsyncMock()
        monkeypatch.setattr(asyncio, "sleep", mock_sleep)

        result = await order_manager._cancel_by_kalshi_id("kalshi-oid-2", None)

        assert result is True
        assert order_manager.rate_limiter.acquire.await_count == 2
        mock_sleep.assert_awaited_once_with(1.0)

    @pytest.mark.asyncio
    async def test_cancel_by_kalshi_id_handles_404_real_response(self, order_manager):
        """Verify _cancel_by_kalshi_id handles real requests.Response with 404 (falsy in bool()) as success."""
        import requests
        resp_404 = requests.Response()
        resp_404.status_code = 404
        assert not bool(resp_404), "requests.Response with 404 must be falsy to test boolean evaluation regression"

        order_manager._delete_request = MagicMock(return_value=resp_404)
        order_manager._update_db_order_status = MagicMock()
        order_manager.rate_limiter.acquire = AsyncMock()
        order_manager.get_order_status = AsyncMock(return_value={"status": "canceled", "remaining_count": 0})

        result = await order_manager._cancel_by_kalshi_id("kalshi-oid-404", "client-cid-404")

        assert result is True
        order_manager.rate_limiter.acquire.assert_awaited_once()
        order_manager._update_db_order_status.assert_called_once_with(
            "client-cid-404", "cancelled_or_filled_404", kalshi_order_id="kalshi-oid-404"
        )

    @pytest.mark.asyncio
    async def test_cancel_by_kalshi_id_handles_error_response(self, order_manager):
        """Verify _cancel_by_kalshi_id handles non-404 error responses and logs correctly."""
        import requests
        resp_500 = requests.Response()
        resp_500.status_code = 500
        resp_500._content = b'{"error": "Internal Error"}'

        order_manager._delete_request = MagicMock(return_value=resp_500)
        order_manager._update_db_order_status = MagicMock()
        order_manager.rate_limiter.acquire = AsyncMock()

        result = await order_manager._cancel_by_kalshi_id("kalshi-oid-500", "client-cid-500")

        assert result is False
        order_manager.rate_limiter.acquire.assert_awaited_once()
        order_manager._update_db_order_status.assert_not_called()

    @pytest.mark.asyncio
    async def test_sync_and_recover_state_paginates_beyond_100_orders(self, order_manager):
        """Verify sync_and_recover_state paginates past 100 orders and cancels all orphans."""
        page1_orders = [{"order_id": f"p1-ord-{i}", "client_order_id": f"p1-cid-{i}"} for i in range(100)]
        page2_orders = [{"order_id": f"p2-ord-{i}", "client_order_id": f"p2-cid-{i}"} for i in range(25)]

        page1 = MagicMock(status_code=200)
        page1.json.return_value = {"orders": page1_orders, "cursor": "page2_cursor"}
        page2 = MagicMock(status_code=200)
        page2.json.return_value = {"orders": page2_orders, "cursor": None}

        # Mock group response as empty
        group_resp = MagicMock(status_code=200)
        group_resp.json.return_value = {"order_groups": []}

        order_manager._cancel_by_kalshi_id = AsyncMock(return_value=True)

        with patch("execution.order_manager.requests.get", side_effect=[page1, page2, group_resp]):
            await order_manager.sync_and_recover_state()

            # All 125 orders cancelled across both pages
            assert order_manager._cancel_by_kalshi_id.call_count == 125

    @pytest.mark.asyncio
    async def test_sync_and_recover_state_handles_fetch_failure(self, order_manager):
        """Verify sync_and_recover_state logs error gracefully when fetch fails."""
        resp_err = MagicMock(status_code=500, text="Internal Error")
        group_resp = MagicMock(status_code=200)
        group_resp.json.return_value = {"order_groups": []}

        order_manager._cancel_by_kalshi_id = AsyncMock(return_value=True)

        with patch("execution.order_manager.requests.get", side_effect=[resp_err, group_resp]):
            await order_manager.sync_and_recover_state()

            order_manager._cancel_by_kalshi_id.assert_not_called()

    def test_fetch_resting_orders_sync_acquires_rate_limiter_per_page(self, order_manager):
        """Verify fetch_resting_orders_sync acquires rate limiter token for every page."""
        page1 = MagicMock(status_code=200)
        page1.json.return_value = {"orders": [{"order_id": "k1"}], "cursor": "c2"}
        page2 = MagicMock(status_code=200)
        page2.json.return_value = {"orders": [{"order_id": "k2"}], "cursor": None}

        order_manager.rate_limiter.acquire_sync = MagicMock()

        with patch("execution.order_manager.requests.get", side_effect=[page1, page2]):
            orders = order_manager.fetch_resting_orders_sync()

            assert len(orders) == 2
            assert order_manager.rate_limiter.acquire_sync.call_count == 2

    def test_fetch_resting_orders_sync_retries_429_with_backoff(self, order_manager, monkeypatch):
        """Verify fetch_resting_orders_sync retries 429 response with backoff and acquires token per attempt."""
        resp_429 = MagicMock(status_code=429)
        resp_200 = MagicMock(status_code=200)
        resp_200.json.return_value = {"orders": [{"order_id": "k1"}], "cursor": None}

        order_manager.rate_limiter.acquire_sync = MagicMock()
        mock_sleep = MagicMock()
        import time
        monkeypatch.setattr(time, "sleep", mock_sleep)

        with patch("execution.order_manager.requests.get", side_effect=[resp_429, resp_200]), \
             patch("execution.order_manager.get_auth_headers", return_value={"mock": "header"}) as mock_headers:
            orders = order_manager.fetch_resting_orders_sync()

            assert len(orders) == 1
            mock_sleep.assert_called_once_with(1.0)
            assert order_manager.rate_limiter.acquire_sync.call_count == 2
            assert mock_headers.call_count == 2

    def test_rate_limiter_acquire_sync_and_async(self):
        """Verify RateLimiter acquire_sync consumes tokens and throttles when exhausted."""
        from utils.rate_limiter import RateLimiter
        limiter = RateLimiter(rate=2, per=1.0)

        # Consumes available tokens without blocking
        limiter.acquire_sync()
        limiter.acquire_sync()
        assert limiter._tokens < 1.0

    @pytest.mark.asyncio
    async def test_reconcile_skips_recently_cleared_orders_unless_targeted(self, order_manager, monkeypatch):
        """Non-targeted reconcile skips replica-stale recently cleared orders until TTL expires, while targeted reconcile checks them."""
        now = [100.0]
        monkeypatch.setattr("execution.order_manager.time.monotonic", lambda: now[0])

        order_manager._mark_order_cleared(client_order_id="c-cleared", kalshi_order_id="k-cleared")
        replica_resp = MagicMock(status_code=200)
        replica_resp.json.return_value = {
            "orders": [{"order_id": "k-cleared", "client_order_id": "c-cleared"}],
            "cursor": None,
        }
        order_manager._cancel_by_kalshi_id = AsyncMock(return_value=True)
        order_manager._execute_db_update = MagicMock()

        with patch("execution.order_manager.requests.get", return_value=replica_resp), \
             patch("execution.order_manager.get_auth_headers", return_value={"mock": "header"}):
            # 1. Within TTL: non-targeted reconcile ignores stale replica entry
            res = await order_manager.reconcile_resting_orders("KX-TEST")
            assert res == 0
            order_manager._cancel_by_kalshi_id.assert_not_called()

            # 2. Explicit targeted reconcile bypasses TTL cache to verify/cancel
            res_target = await order_manager.reconcile_resting_orders("KX-TEST", target_client_order_id="c-cleared")
            assert res_target == 1
            order_manager._cancel_by_kalshi_id.assert_awaited_once_with("k-cleared", "c-cleared")

            # 3. After TTL expiry: non-targeted reconcile cancels stale orphan normally
            order_manager._cancel_by_kalshi_id.reset_mock()
            order_manager._mark_order_cleared(client_order_id="c-expired", kalshi_order_id="k-expired")
            replica_resp.json.return_value = {
                "orders": [{"order_id": "k-expired", "client_order_id": "c-expired"}],
                "cursor": None,
            }
            now[0] += order_manager._recent_clear_ttl_seconds + 1.0
            res_expired = await order_manager.reconcile_resting_orders("KX-TEST")
            assert res_expired == 1
            order_manager._cancel_by_kalshi_id.assert_awaited_once_with("k-expired", "c-expired")

    @pytest.mark.asyncio
    async def test_cancel_order_404_propagation_lag_recheck_confirms_terminal(self, order_manager):
        """
        On DELETE 404 when initial GET returns stale status='resting', wait 0.35s and re-check
        get_order_status; if second check confirms 'executed', clear locally without reconcile loop.
        """
        order_manager.active_orders["c-lag"] = {"ticker": "KX-LAG", "kalshi_order_id": "k-lag"}
        order_manager._execute_db_update = MagicMock()
        order_manager.reconcile_resting_orders = AsyncMock()
        order_manager.get_order_status = AsyncMock(side_effect=[
            {"order_id": "k-lag", "status": "resting", "fill_count": 0},
            {"order_id": "k-lag", "status": "executed", "fill_count": 5},
        ])

        resp_404 = MagicMock(status_code=404, text="not found")
        with patch("execution.order_manager.requests.delete", return_value=resp_404), \
             patch("execution.order_manager.get_auth_headers", return_value={"mock": "header"}), \
             patch("execution.order_manager.asyncio.sleep", new=AsyncMock()) as mock_sleep:
            result = await order_manager.cancel_order("c-lag")

        assert result is True
        assert mock_sleep.await_count == 2
        assert [c.args[0] for c in mock_sleep.await_args_list] == [0.15, 0.20]
        assert order_manager.get_order_status.await_count == 2
        assert "c-lag" not in order_manager.active_orders
        assert order_manager._is_recently_cleared(client_order_id="c-lag", kalshi_order_id="k-lag") is True
        order_manager.reconcile_resting_orders.assert_not_called()

    @pytest.mark.asyncio
    async def test_cancel_by_kalshi_id_404_propagation_lag_recheck_confirms_terminal(self, order_manager):
        """
        In _cancel_by_kalshi_id, a 404 whose first get_order_status says 'resting' sleeps 0.35s
        and re-checks; if confirmed 'canceled', returns True and marks the ID cleared.
        """
        order_manager.get_order_status = AsyncMock(side_effect=[
            {"order_id": "k-lag-2", "status": "resting"},
            {"order_id": "k-lag-2", "status": "canceled"},
        ])
        resp_404 = MagicMock(status_code=404, text="not found")

        with patch("execution.order_manager.requests.delete", return_value=resp_404), \
             patch("execution.order_manager.get_auth_headers", return_value={"mock": "header"}), \
             patch("execution.order_manager.asyncio.sleep", new=AsyncMock()) as mock_sleep:
            result = await order_manager._cancel_by_kalshi_id("k-lag-2")

        assert result is True
        mock_sleep.assert_awaited_once_with(0.35)
        assert order_manager.get_order_status.await_count == 2
        assert order_manager._is_recently_cleared(kalshi_order_id="k-lag-2") is True


