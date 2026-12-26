"""
Unit tests for Polymarket US (api.polymarket.us) Phase 2 foundation:
- Ed25519 request signing (PEM, 32-byte/64-byte base64, hex) and cryptographic verification
- ExchangeGateway protocol conformance and normalized order/book/position/balance models
- PolymarketUSClient REST lifecycle, intent mapping, ingress validation, and error handling
- PolymarketUSWebSocketClient public/private handshakes, subscription replay, and malformed frame resilience
"""

from __future__ import annotations

import asyncio
import base64
from decimal import Decimal
import json
from unittest.mock import MagicMock

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
import pytest

from auth.polymarket_us_auth import (
    PolymarketUSAuth,
    get_polymarket_us_auth_headers,
    load_ed25519_private_key,
)
from data.polymarket_us_ws import (
    DEFAULT_PRIVATE_WS_URL,
    PolymarketUSWebSocketClient,
    parse_polymarket_us_ws_message,
)
from execution.exchange_gateway import (
    ExchangeGateway,
    NormalizedOrderRequest,
)
from execution.polymarket_us_client import (
    PolymarketUSClient,
    map_intent,
    parse_intent,
)


def _generate_test_ed25519_material():
    priv = Ed25519PrivateKey.generate()
    pub = priv.public_key()
    raw_seed = priv.private_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PrivateFormat.Raw,
        encryption_algorithm=serialization.NoEncryption(),
    )
    raw_pub = pub.public_bytes(
        encoding=serialization.Encoding.Raw,
        format=serialization.PublicFormat.Raw,
    )
    pem = priv.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("utf-8")
    b64_32 = base64.b64encode(raw_seed).decode("ascii")
    b64_64 = base64.b64encode(raw_seed + raw_pub).decode("ascii")
    hex_32 = raw_seed.hex()
    return priv, pub, pem, b64_32, b64_64, hex_32


class TestPolymarketUSAuth:
    def test_loads_all_ed25519_key_formats_and_verifies_signature(self):
        _, pub, pem, b64_32, b64_64, hex_32 = _generate_test_ed25519_material()

        for secret in (pem, b64_32, b64_64, hex_32):
            auth = PolymarketUSAuth(key_id="pm-key-123", secret_key=secret)
            headers = auth.build_headers("post", "/v1/orders?foo=bar", timestamp_ms=1700000000000)

            assert headers["X-PM-Access-Key"] == "pm-key-123"
            assert headers["X-PM-Timestamp"] == "1700000000000"
            sig = base64.b64decode(headers["X-PM-Signature"])
            # Signature must verify over timestamp + UPPER_METHOD + clean_path (query stripped)
            pub.verify(sig, b"1700000000000POST/v1/orders")

    def test_convenience_helper_and_validation_errors(self):
        _, pub, _, b64_32, _, _ = _generate_test_ed25519_material()
        headers = get_polymarket_us_auth_headers(
            "GET", "/v1/ws/private", key_id="k1", secret_key=b64_32, timestamp_ms=1700000000123
        )
        pub.verify(base64.b64decode(headers["X-PM-Signature"]), b"1700000000123GET/v1/ws/private")

        with pytest.raises(ValueError, match="POLYMARKET_KEY_ID"):
            PolymarketUSAuth(key_id="", secret_key=b64_32)
        with pytest.raises(ValueError, match="non-empty"):
            load_ed25519_private_key("")
        with pytest.raises(ValueError, match="Invalid Ed25519"):
            load_ed25519_private_key("not-a-valid-key")

        auth = PolymarketUSAuth(key_id="k1", secret_key=b64_32)
        with pytest.raises(ValueError, match="must start with '/'"):
            auth.build_headers("GET", "v1/orders")
        with pytest.raises(ValueError, match="timestamp_ms"):
            auth.build_headers("GET", "/v1/orders", timestamp_ms=0)


class TestPolymarketUSClient:
    def test_protocol_conformance_and_intent_mapping(self):
        client = PolymarketUSClient()
        assert isinstance(client, ExchangeGateway)

        pairs = [
            ("buy", "yes", "ORDER_INTENT_BUY_LONG"),
            ("sell", "yes", "ORDER_INTENT_SELL_LONG"),
            ("buy", "no", "ORDER_INTENT_BUY_SHORT"),
            ("sell", "no", "ORDER_INTENT_SELL_SHORT"),
        ]
        for action, side, expected in pairs:
            assert map_intent(action, side) == expected
            assert parse_intent(expected) == (action, side)

        with pytest.raises(ValueError):
            map_intent("hold", "yes")
        with pytest.raises(ValueError):
            parse_intent("ORDER_INTENT_UNKNOWN")

    def test_place_order_validates_ingress_and_submits_signed_payload(self):
        _, pub, _, b64_32, _, _ = _generate_test_ed25519_material()
        auth = PolymarketUSAuth(key_id="k-test", secret_key=b64_32, clock_ms=lambda: 1700000000555)
        mock_session = MagicMock()
        mock_resp = MagicMock()
        mock_resp.status_code = 201
        mock_resp.content = b'{"id": "ord-99", "cumQuantity": "0", "leavesQuantity": "5"}'
        mock_resp.json.return_value = {"id": "ord-99", "cumQuantity": "0", "leavesQuantity": "5"}
        mock_session.request.return_value = mock_resp

        client = PolymarketUSClient(auth=auth, session=mock_session)

        # Boundary validation: must reject BEFORE calling session.request
        for bad_req in (
            NormalizedOrderRequest("", "buy", "yes", Decimal("0.55"), Decimal("5")),
            NormalizedOrderRequest("nba-lal-bos", "buy", "yes", Decimal("0.55"), Decimal("0")),
            NormalizedOrderRequest("nba-lal-bos", "buy", "yes", Decimal("0.00"), Decimal("5")),
            NormalizedOrderRequest("nba-lal-bos", "buy", "yes", Decimal("1.00"), Decimal("5")),
            NormalizedOrderRequest("nba-lal-bos", "buy", "yes", Decimal("0.55"), Decimal("5"), time_in_force="day"),
        ):
            with pytest.raises(ValueError):
                client.place_order(bad_req)
        mock_session.request.assert_not_called()

        # Valid submission
        req = NormalizedOrderRequest(
            market_id="nba-lal-bos-2026-12-23",
            action="buy",
            side="yes",
            price_dollars=Decimal("0.55"),
            quantity=Decimal("5"),
            post_only=True,
            client_order_id="cid-1",
        )
        res = client.place_order(req)
        assert res.order_id == "ord-99"
        assert res.client_order_id == "cid-1"
        assert res.status == "resting"
        assert res.remaining_quantity == Decimal("5")

        call_kwargs = mock_session.request.call_args.kwargs
        assert call_kwargs["method"] == "POST"
        assert call_kwargs["url"] == "https://api.polymarket.us/v1/orders"
        assert call_kwargs["json"]["marketSlug"] == "nba-lal-bos-2026-12-23"
        assert call_kwargs["json"]["intent"] == "ORDER_INTENT_BUY_LONG"
        assert call_kwargs["json"]["price"] == {"value": "0.55", "currency": "USD"}
        assert call_kwargs["json"]["postOnly"] is True
        pub.verify(
            base64.b64decode(call_kwargs["headers"]["X-PM-Signature"]),
            b"1700000000555POST/v1/orders",
        )

    def test_place_order_rejected_and_unauthenticated_guard(self):
        unauth_client = PolymarketUSClient(session=MagicMock())
        with pytest.raises(RuntimeError, match="PolymarketUSAuth"):
            unauth_client.get_balance()

        _, _, _, b64_32, _, _ = _generate_test_ed25519_material()
        auth = PolymarketUSAuth(key_id="k-test", secret_key=b64_32)
        mock_session = MagicMock()
        mock_resp = MagicMock()
        mock_resp.status_code = 400
        mock_resp.content = b'{"error": "post_only_would_cross"}'
        mock_resp.json.return_value = {"error": "post_only_would_cross"}
        mock_session.request.return_value = mock_resp

        client = PolymarketUSClient(auth=auth, session=mock_session)
        res = client.place_order(
            NormalizedOrderRequest("nba-lal-bos", "sell", "yes", Decimal("0.51"), Decimal("5"))
        )
        assert res.status == "rejected"
        assert res.order_id is None

    def test_orderbook_bbo_open_orders_cancel_positions_and_balance(self):
        _, _, _, b64_32, _, _ = _generate_test_ed25519_material()
        auth = PolymarketUSAuth(key_id="k-test", secret_key=b64_32)
        mock_session = MagicMock()
        client = PolymarketUSClient(auth=auth, session=mock_session)

        # 1. Public orderbook (drops malformed/out-of-range levels)
        book_resp = MagicMock(status_code=200, content=b"{}")
        book_resp.json.return_value = {
            "marketData": {
                "bids": [
                    {"px": {"value": "0.48"}, "qty": "10"},
                    {"px": {"value": "0.00"}, "qty": "5"},  # invalid
                ],
                "offers": [
                    {"px": {"value": "0.52"}, "qty": "8"},
                    {"px": {"value": "1.00"}, "qty": "3"},  # invalid
                ],
                "timestampMs": 1700000001000,
            }
        }
        mock_session.request.return_value = book_resp
        ob = client.get_orderbook("nba-lal-bos")
        assert ob.best_bid == Decimal("0.48")
        assert ob.best_ask == Decimal("0.52")
        assert len(ob.bids) == 1 and len(ob.asks) == 1
        assert mock_session.request.call_args.kwargs["url"].startswith("https://gateway.polymarket.us/")

        # 2. Open orders + cancel_all_orders (one 200, one 404)
        open_resp = MagicMock(status_code=200, content=b"{}")
        open_resp.json.return_value = {
            "orders": [
                {
                    "id": "o1",
                    "marketSlug": "nba-lal-bos",
                    "intent": "ORDER_INTENT_BUY_LONG",
                    "price": {"value": "0.48"},
                    "quantity": "5",
                    "leavesQuantity": "5",
                },
                {
                    "id": "o2",
                    "marketSlug": "nba-lal-bos",
                    "intent": "ORDER_INTENT_SELL_LONG",
                    "price": {"value": "0.54"},
                    "quantity": "5",
                    "leavesQuantity": "5",
                },
            ]
        }
        cancel_ok = MagicMock(status_code=200, content=b"{}")
        cancel_404 = MagicMock(status_code=404, content=b"{}")
        mock_session.request.side_effect = [open_resp, cancel_ok, cancel_404]
        assert client.cancel_all_orders("nba-lal-bos") == 1

        # 3. Positions + Balance
        pos_resp = MagicMock(status_code=200, content=b"{}")
        pos_resp.json.return_value = {
            "positions": {
                "nba-lal-bos": {"netPosition": "5", "cost": {"value": "0.48"}, "cashValue": {"value": "2.60"}}
            }
        }
        bal_resp = MagicMock(status_code=200, content=b"{}")
        bal_resp.json.return_value = {
            "balances": [{"buyingPower": "250.50", "currentBalance": "253.10"}]
        }
        mock_session.request.side_effect = [pos_resp, bal_resp]

        positions = client.get_positions()
        assert len(positions) == 1
        assert positions[0].market_id == "nba-lal-bos"
        assert positions[0].net_quantity == Decimal("5")
        # Aggregate `cost` must not be returned as per-contract avg_entry_price_dollars
        assert positions[0].avg_entry_price_dollars is None

        balance = client.get_balance()
        assert balance.available_dollars == Decimal("250.50")
        assert balance.total_equity_dollars == Decimal("253.10")

    def test_no_side_price_conversion_and_ambiguous_order_outcomes(self):
        _, _, _, b64_32, _, _ = _generate_test_ed25519_material()
        auth = PolymarketUSAuth(key_id="k-test", secret_key=b64_32)
        mock_session = MagicMock()
        client = PolymarketUSClient(auth=auth, session=mock_session)

        # #7: side="no" @ $0.40 must submit YES wire price "0.60"
        ok_resp = MagicMock(status_code=201, content=b'{"id": "o-no", "cumQuantity": "0", "leavesQuantity": "5"}')
        ok_resp.json.return_value = {"id": "o-no", "cumQuantity": "0", "leavesQuantity": "5"}
        mock_session.request.return_value = ok_resp
        res_no = client.place_order(
            NormalizedOrderRequest("nba-lal-bos", "buy", "no", Decimal("0.40"), Decimal("5"), client_order_id="cid-no")
        )
        assert res_no.status == "resting"
        assert mock_session.request.call_args.kwargs["json"]["intent"] == "ORDER_INTENT_BUY_SHORT"
        assert mock_session.request.call_args.kwargs["json"]["price"] == {"value": "0.6", "currency": "USD"}

        # get_open_orders converts BUY_SHORT wire YES price 0.60 back to NO price 0.40
        # and filters client-side by market_id when the API returns sibling-market orders
        open_no_resp = MagicMock(status_code=200, content=b"{}")
        open_no_resp.json.return_value = {
            "orders": [
                {
                    "id": "o-no",
                    "marketSlug": "nba-lal-bos",
                    "intent": "ORDER_INTENT_BUY_SHORT",
                    "price": {"value": "0.60"},
                    "quantity": "5",
                    "leavesQuantity": "5",
                },
                {
                    "id": "o-sibling",
                    "marketSlug": "nba-det-chi",
                    "intent": "ORDER_INTENT_BUY_LONG",
                    "price": {"value": "0.45"},
                    "quantity": "5",
                    "leavesQuantity": "5",
                },
            ]
        }
        mock_session.request.return_value = open_no_resp
        open_orders = client.get_open_orders("nba-lal-bos")
        assert len(open_orders) == 1
        assert open_orders[0].order_id == "o-no"
        assert open_orders[0].side == "no"
        assert open_orders[0].price_dollars == Decimal("0.40")
        # Unfiltered call (market_id=None) returns both markets
        assert len(client.get_open_orders(None)) == 2

        # #8 & #9: HTML 502 and JSON 502 return status="unknown" and preserve client_order_id
        html_502 = MagicMock(status_code=502, content=b"<html>Bad Gateway</html>", text="<html>Bad Gateway</html>")
        html_502.json.side_effect = ValueError("not json")
        mock_session.request.return_value = html_502
        res_html = client.place_order(
            NormalizedOrderRequest("nba-lal-bos", "buy", "yes", Decimal("0.50"), Decimal("5"), client_order_id="cid-502h")
        )
        assert res_html.status == "unknown"
        assert res_html.client_order_id == "cid-502h"

        json_502 = MagicMock(status_code=502, content=b'{"error": "upstream"}')
        json_502.json.return_value = {"error": "upstream"}
        mock_session.request.return_value = json_502
        res_j502 = client.place_order(
            NormalizedOrderRequest("nba-lal-bos", "buy", "yes", Decimal("0.50"), Decimal("5"), client_order_id="cid-502j")
        )
        assert res_j502.status == "unknown"
        assert res_j502.client_order_id == "cid-502j"

        # Follow-up 1: HTTP 409 Conflict (e.g. duplicate ClOrdID) must return unknown, NOT rejected
        conflict_409 = MagicMock(status_code=409, content=b'{"error": "duplicate_client_order_id"}')
        conflict_409.json.return_value = {"error": "duplicate_client_order_id"}
        mock_session.request.return_value = conflict_409
        res_409 = client.place_order(
            NormalizedOrderRequest("nba-lal-bos", "buy", "yes", Decimal("0.50"), Decimal("5"), client_order_id="cid-409")
        )
        assert res_409.status == "unknown"
        assert res_409.client_order_id == "cid-409"

        # #10 & Follow-up 2: Minimal ack {"id": "o1"}, partial ack {"id": "o1", "cumQuantity": "0"},
        # and empty 200 {} must return unknown, NOT resting
        for ack_payload, expected_oid in (
            ({"id": "o1"}, "o1"),
            ({"id": "o1", "cumQuantity": "0"}, "o1"),
            ({}, None),
        ):
            ack_resp = MagicMock(status_code=201, content=json.dumps(ack_payload).encode("utf-8"))
            ack_resp.json.return_value = ack_payload
            mock_session.request.return_value = ack_resp
            res_ack = client.place_order(
                NormalizedOrderRequest("nba-lal-bos", "buy", "yes", Decimal("0.50"), Decimal("5"), time_in_force="ioc", post_only=False)
            )
            assert res_ack.status == "unknown"
            assert res_ack.order_id == expected_oid
            assert res_ack.remaining_quantity == Decimal("0")

        # PR #114: Live Polymarket US async ack {"id": "...", "executions": []} on resting GTC postOnly
        # limit orders returns status="resting" (not unknown) and does NOT set synchronousExecution
        async_ack = {"id": "EJMWNXX057S6", "executions": []}
        async_resp = MagicMock(status_code=200, content=json.dumps(async_ack).encode("utf-8"))
        async_resp.json.return_value = async_ack
        mock_session.request.return_value = async_resp
        res_gtc = client.place_order(
            NormalizedOrderRequest(
                "aec-nba-cha-atl-2026-12-26-v2",
                "sell",
                "yes",
                Decimal("0.422"),
                Decimal("5"),
                order_type="limit",
                time_in_force="gtc",
                post_only=True,
                client_order_id="cid-gtc",
            )
        )
        assert res_gtc.status == "resting"
        assert res_gtc.order_id == "EJMWNXX057S6"
        assert res_gtc.remaining_quantity == Decimal("5")
        assert "synchronousExecution" not in mock_session.request.call_args.kwargs["json"]

        # Execution entry without nested "order" dict must NOT overwrite top-level order ID with execution ID
        exec_no_order = {"id": "order-top-1", "executions": [{"id": "exec-only-1"}]}
        exec_no_order_resp = MagicMock(status_code=200, content=json.dumps(exec_no_order).encode("utf-8"))
        exec_no_order_resp.json.return_value = exec_no_order
        mock_session.request.return_value = exec_no_order_resp
        res_top = client.place_order(
            NormalizedOrderRequest(
                "aec-nba-cha-atl-2026-12-26-v2",
                "buy",
                "yes",
                Decimal("0.420"),
                Decimal("5"),
                order_type="limit",
                time_in_force="gtc",
                post_only=True,
            )
        )
        assert res_top.status == "resting"
        assert res_top.order_id == "order-top-1"
        assert res_top.remaining_quantity == Decimal("5")

        # IOC order sets synchronousExecution=True and parses nested executions[-1].order
        sync_exec_payload = {
            "id": "o-ioc-1",
            "executions": [
                {
                    "id": "exec-1",
                    "order": {
                        "id": "o-ioc-1",
                        "cumQuantity": "5",
                        "leavesQuantity": "0",
                        "state": "ORDER_STATE_FILLED",
                    },
                }
            ],
        }
        sync_resp = MagicMock(status_code=200, content=json.dumps(sync_exec_payload).encode("utf-8"))
        sync_resp.json.return_value = sync_exec_payload
        mock_session.request.return_value = sync_resp
        res_ioc = client.place_order(
            NormalizedOrderRequest(
                "aec-nba-cha-atl-2026-12-26-v2",
                "buy",
                "yes",
                Decimal("0.472"),
                Decimal("5"),
                order_type="limit",
                time_in_force="ioc",
                post_only=False,
                reduce_only=True,
            )
        )
        assert res_ioc.status == "filled"
        assert res_ioc.order_id == "o-ioc-1"
        assert res_ioc.filled_quantity == Decimal("5")
        assert res_ioc.remaining_quantity == Decimal("0")
        assert mock_session.request.call_args.kwargs["json"]["synchronousExecution"] is True

    def test_balance_preserves_numeric_zero_and_rejects_unusable_payloads(self):
        _, _, _, b64_32, _, _ = _generate_test_ed25519_material()
        auth = PolymarketUSAuth(key_id="k-test", secret_key=b64_32)
        mock_session = MagicMock()
        client = PolymarketUSClient(auth=auth, session=mock_session)

        # #13: numeric 0 buyingPower must NOT fall through to currentBalance=100
        zero_bp = MagicMock(status_code=200, content=b"{}")
        zero_bp.json.return_value = {"balances": [{"buyingPower": 0, "currentBalance": 100}]}
        mock_session.request.return_value = zero_bp
        bal = client.get_balance()
        assert bal.available_dollars == Decimal("0")
        assert bal.total_equity_dollars == Decimal("100")

        # Invalid truthy string "n/a" skips to next valid candidate; genuine zero total preserved
        fallback_bp = MagicMock(status_code=200, content=b"{}")
        fallback_bp.json.return_value = {"balances": [{"buyingPower": "n/a", "availableBalance": "12.50", "currentBalance": 0}]}
        mock_session.request.return_value = fallback_bp
        bal2 = client.get_balance()
        assert bal2.available_dollars == Decimal("12.50")
        assert bal2.total_equity_dollars == Decimal("0")

        # #12 & Follow-up 3: Empty, error-shaped, or partial (missing available or total) balance payloads
        # must raise ValueError instead of fabricating $0 or cross-copying totalEquity <-> availableBalance
        for bad_payload in (
            {},
            {"balances": []},
            {"error": "unavailable"},
            {"balances": [{"totalEquity": "100.00"}]},
            {"balances": [{"availableBalance": "50.00"}]},
        ):
            bad_resp = MagicMock(status_code=200, content=b"{}")
            bad_resp.json.return_value = bad_payload
            mock_session.request.return_value = bad_resp
            with pytest.raises(ValueError, match="no usable"):
                client.get_balance()


class TestPolymarketUSWebSocketClient:
    def test_parse_ws_message_drops_malformed_frames(self):
        assert parse_polymarket_us_ws_message("") is None
        assert parse_polymarket_us_ws_message("not-json") is None
        assert parse_polymarket_us_ws_message("[1, 2, 3]") is None
        assert parse_polymarket_us_ws_message(b"\xff\xfe") is None
        assert parse_polymarket_us_ws_message('{"type": "MARKET_DATA"}') == {"type": "MARKET_DATA"}

    def test_private_ws_requires_auth_and_replays_subscriptions(self):
        with pytest.raises(ValueError, match="PolymarketUSAuth is required"):
            PolymarketUSWebSocketClient(url=DEFAULT_PRIVATE_WS_URL, is_private=True)

        _, pub, _, b64_32, _, _ = _generate_test_ed25519_material()
        auth = PolymarketUSAuth(key_id="ws-key", secret_key=b64_32, clock_ms=lambda: 1700000002000)

        sent_frames = []
        received = []
        captured_connect_kwargs = {}

        class _FakeWS:
            def __init__(self, frames):
                self._frames = list(frames)

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def send(self, data):
                sent_frames.append(json.loads(data))

            async def close(self):
                pass

            def __aiter__(self):
                return self

            async def __anext__(self):
                if not self._frames:
                    raise StopAsyncIteration
                return self._frames.pop(0)

        def _fake_connect(url, **kwargs):
            captured_connect_kwargs.update(kwargs)
            return _FakeWS(["malformed-json", json.dumps({"type": "ORDER", "orderId": "o-1"})])

        ws_client = PolymarketUSWebSocketClient(
            url=DEFAULT_PRIVATE_WS_URL,
            auth=auth,
            is_private=True,
            connect_fn=_fake_connect,
        )
        ws_client.register_subscription("ORDER")
        ws_client.add_message_handler(lambda msg: received.append(msg))

        # #4: Standalone connect_once() works without setting private _running
        asyncio.run(ws_client.connect_once())

        headers = captured_connect_kwargs["additional_headers"]
        assert headers["X-PM-Access-Key"] == "ws-key"
        pub.verify(
            base64.b64decode(headers["X-PM-Signature"]),
            b"1700000002000GET/v1/ws/private",
        )
        assert sent_frames == [{"subscribe": {"requestId": "sub-order", "subscriptionType": "ORDER"}}]
        assert received == [{"type": "ORDER", "orderId": "o-1"}]

    def test_ws_replay_snapshot_awaitable_handler_shutdown_race_and_backoff(self):
        # #1 & #2: Concurrent subscribe during replay + custom __await__ Awaitable handler
        custom_awaited = []

        class _CustomAwaitable:
            def __init__(self, msg):
                self.msg = msg

            def __await__(self):
                async def _work():
                    custom_awaited.append(self.msg)
                return _work().__await__()

        ws_client = PolymarketUSWebSocketClient(url="wss://example.test/ws", reconnect_base_seconds=0.1, reconnect_max_seconds=0.5)

        class _MutatingReplayWS:
            def __init__(self):
                self.sent = []
                self.closed = False
                self._frames = [json.dumps({"type": "TRADE", "id": "t1"})]

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def send(self, data):
                self.sent.append(json.loads(data))
                # Mutate _subscriptions while replay is suspended
                if len(self.sent) == 1:
                    ws_client.register_subscription("POSITION")
                    await asyncio.sleep(0)

            async def close(self):
                self.closed = True

            def __aiter__(self):
                return self

            async def __anext__(self):
                if not self._frames:
                    raise StopAsyncIteration
                return self._frames.pop(0)

        fake_ws = _MutatingReplayWS()
        ws_client._connect_fn = lambda url, **kwargs: fake_ws
        ws_client.register_subscription("ORDER")
        ws_client.add_message_handler(lambda msg: _CustomAwaitable(msg))

        asyncio.run(ws_client.connect_once())
        assert len(fake_ws.sent) == 1
        assert custom_awaited == [{"type": "TRADE", "id": "t1"}]

        # #3: stop() during handshake rejects connection completion and closes socket
        async def _test_shutdown_race():
            handshake_entered = asyncio.Event()
            release_handshake = asyncio.Event()
            closed_flag = {"closed": False}

            class _SlowWS:
                async def __aenter__(self):
                    handshake_entered.set()
                    await release_handshake.wait()
                    return self

                async def __aexit__(self, *args):
                    return False

                async def close(self):
                    closed_flag["closed"] = True

                async def send(self, data):
                    raise AssertionError("Should not replay subscriptions after stop()")

            c = PolymarketUSWebSocketClient(url="wss://example.test/ws", connect_fn=lambda url, **kw: _SlowWS())
            task = asyncio.create_task(c.connect_once())
            await handshake_entered.wait()
            await c.stop()
            release_handshake.set()
            await task
            assert not c.is_connected
            assert closed_flag["closed"] is True

        asyncio.run(_test_shutdown_race())

        # #6: High attempt count must never raise OverflowError
        delay = ws_client._compute_backoff_delay(2000)
        assert 0.5 <= delay <= 0.625

        # #5: Clean server close in run() applies backoff before reconnecting
        async def _test_clean_close_backoff():
            connect_calls = 0
            sleep_calls = []

            class _CleanCloseWS:
                async def __aenter__(self):
                    nonlocal connect_calls
                    connect_calls += 1
                    return self

                async def __aexit__(self, *args):
                    return False

                async def send(self, data):
                    pass

                async def close(self):
                    pass

                def __aiter__(self):
                    return self

                async def __anext__(self):
                    raise StopAsyncIteration

            c = PolymarketUSWebSocketClient(
                url="wss://example.test/ws",
                reconnect_base_seconds=0.1,
                reconnect_max_seconds=0.5,
                connect_fn=lambda url, **kw: _CleanCloseWS(),
            )
            orig_sleep = asyncio.sleep

            async def _fake_sleep(secs):
                sleep_calls.append(secs)
                if len(sleep_calls) >= 2:
                    await c.stop()
                await orig_sleep(0)

            with pytest.MonkeyPatch.context() as mp:
                mp.setattr(asyncio, "sleep", _fake_sleep)
                await c.run()

            assert connect_calls == 2
            assert len(sleep_calls) == 2
            assert sleep_calls[0] >= 0.1
            assert sleep_calls[1] >= 0.2

        asyncio.run(_test_clean_close_backoff())
