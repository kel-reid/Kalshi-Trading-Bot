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

        balance = client.get_balance()
        assert balance.available_dollars == Decimal("250.50")
        assert balance.total_equity_dollars == Decimal("253.10")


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
        ws_client._running = True

        asyncio.run(ws_client.connect_once())

        headers = captured_connect_kwargs["additional_headers"]
        assert headers["X-PM-Access-Key"] == "ws-key"
        pub.verify(
            base64.b64decode(headers["X-PM-Signature"]),
            b"1700000002000GET/v1/ws/private",
        )
        assert sent_frames == [{"subscribe": {"requestId": "sub-order", "subscriptionType": "ORDER"}}]
        assert received == [{"type": "ORDER", "orderId": "o-1"}]
