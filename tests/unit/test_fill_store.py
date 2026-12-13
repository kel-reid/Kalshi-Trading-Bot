import json
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from data.fill_store import FillStore, _COLUMNS, _normalize


class MemoryCursor:
    """Small DB-API double; PostgreSQL SQL syntax still needs integration testing."""

    def __init__(self):
        self.rows = []
        self.matches = []
        self.statements = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def _parse_conditions(self, sql, params):
        if not params:
            return []
        where_part = sql.split("WHERE (", 1)[1].rsplit(") FOR UPDATE", 1)[0]
        cond_strings = [c.strip() for c in where_part.split(" OR ")]
        return list(zip(cond_strings, params))

    def execute(self, sql, params=None):
        self.statements.append(sql)
        if sql.startswith("SELECT id, "):
            self.matches = []
            for row in self.rows:
                r_fill = row[1]["fill_id"]
                r_trade = row[1]["trade_id"]
                matched = False
                # Replicate the WHERE conditions precisely
                for cond, p in self._parse_conditions(sql, params):
                    if cond == "fill_id = %s" and r_fill == p:
                        matched = True
                    elif cond == "trade_id = %s" and r_trade == p:
                        matched = True
                    elif cond == "(trade_id = %s AND fill_id IS NULL)" and r_trade == p and r_fill is None:
                        matched = True
                if matched:
                    self.matches.append(row)
        elif sql.startswith("INSERT INTO"):
            values = dict(zip(_COLUMNS, params))
            self.rows.append((len(self.rows) + 1, values, json.loads(params[-1].dumps(params[-1].adapted))))
        elif sql.startswith("UPDATE"):
            assert "COALESCE(" in sql and "jsonb_array_elements(raw_events)" in sql
            row_id = params[-1]
            row = next(row for row in self.rows if row[0] == row_id)
            for name, value in zip(_COLUMNS, params):
                if (
                    row[1][name] is None
                    or (name == "trade_id" and "trade_id = %s" in sql)
                    or (name == "side" and "side = %s" in sql)
                ):
                    row[1][name] = value
            event = json.loads(params[-2].dumps(params[-2].adapted))[0]
            if event not in row[2]:
                row[2].append(event)

    def fetchall(self):
        return [(row[0], *(row[1][name] for name in _COLUMNS)) for row in self.matches]


@pytest.fixture
def store():
    cursor = MemoryCursor()
    conn = MagicMock()
    conn.autocommit = False
    conn.cursor.return_value = cursor
    pool = MagicMock()
    pool.getconn.return_value = conn
    return FillStore(pool), cursor, conn, pool


def test_fractional_no_fill_precision_and_legacy_cents():
    fill = {"fill_id": "f", "side": "no", "action": "buy", "count_fp": "0.12345678901234567890123456789",
            "yes_price_dollars": "0.71234567890123456789012345678", "fee_cost": "0.000000123456789",
            "is_taker": False, "subaccount": 0, "exchange_index": 0, "ts_ms": 1671899397123}
    values = _normalize(fill)
    assert values["quantity"] == Decimal(fill["count_fp"])
    assert values["yes_price_dollars"] == Decimal(fill["yes_price_dollars"])
    assert values["no_price_dollars"] is None
    assert values["fee_dollars"] == Decimal(fill["fee_cost"])
    assert values["is_taker"] is False
    assert values["subaccount"] == values["exchange_index"] == 0
    assert values["ts_ms"] == Decimal("1671899397123")
    assert _normalize({"fill_id": "f", "no_price": "12.12345678901234567890123456789"})["no_price_dollars"] == Decimal("0.1212345678901234567890123456789")


@pytest.mark.parametrize("reverse", [False, True])
def test_idempotency_and_rest_enrichment(store, reverse):
    db, cursor, conn, pool = store
    ws = {"trade_id": "trade", "order_id": "order", "count_fp": "0.25", "side": "no", "ts": 123}
    rest = {"fill_id": "fill", "trade_id": "trade", "order_id": "order", "fee_cost": "0.0025",
            "no_price_dollars": "0.6400", "created_time": "2026-01-01T00:00:00.123456Z"}
    assert db.initialize() and db.initialize()
    events = [(ws, "websocket"), (rest, "rest")]
    if reverse:
        events.reverse()
    for fill, source in events + events:
        assert db.record(fill, source)
    assert len(cursor.rows) == 1
    row = cursor.rows[0]
    assert row[1]["fill_id"] == "fill"
    assert row[1]["quantity"] == Decimal("0.25")
    assert row[1]["fee_dollars"] == Decimal("0.0025")
    assert row[1]["no_price_dollars"] == Decimal("0.6400")
    assert row[1]["created_time"] == rest["created_time"]
    assert len(row[2]) == 2
    assert conn.commit.call_count == 6
    assert pool.putconn.call_count == 6


@pytest.mark.parametrize("reverse", [False, True])
def test_websocket_trade_id_joins_rest_fill_id_without_order_id(store, reverse):
    db, cursor, _, _ = store
    ws = {"trade_id": "same-fill", "ts_ms": 1671899397123, "subaccount": 2,
          "outcome_side": "no", "book_side": "bid", "count_fp": "0.125"}
    rest = {"fill_id": "same-fill", "subaccount_number": 2,
            "created_time": "2026-01-01T00:00:00.123456Z",
            "yes_price_dollars": "0.7123", "no_price_dollars": "0.2877", "fee_cost": "0.0001"}
    events = [(ws, "websocket"), (rest, "rest")]
    if reverse:
        events.reverse()
    for fill, source in events + events:
        assert db.record(fill, source)
    assert len(cursor.rows) == 1
    row = cursor.rows[0][1]
    assert row["fill_id"] == row["trade_id"] == "same-fill"
    assert row["ts_ms"] == Decimal("1671899397123")
    assert row["created_time"] == rest["created_time"]
    assert row["subaccount"] == 2
    assert row["outcome_side"] == "no" and row["book_side"] == "bid"
    assert row["quantity"] == Decimal("0.125")
    assert row["yes_price_dollars"] == Decimal("0.7123")
    assert row["no_price_dollars"] == Decimal("0.2877")
    assert row["fee_dollars"] == Decimal("0.0001")
    assert len(cursor.rows[0][2]) == 2


@pytest.mark.parametrize("reverse", [False, True])
def test_rest_trade_id_distinct_from_websocket_identifier(store, reverse):
    db, cursor, _, _ = store
    ws = {"trade_id": "fill-id"}
    rest = {"fill_id": "fill-id", "trade_id": "rest-trade-id"}
    events = [(ws, "websocket"), (rest, "rest")]
    if reverse:
        events.reverse()
    for fill, source in events + events:
        assert db.record(fill, source)
    assert len(cursor.rows) == 1
    assert cursor.rows[0][1]["fill_id"] == "fill-id"
    assert cursor.rows[0][1]["trade_id"] == "rest-trade-id"


def test_conflicting_identity_is_rejected(store):
    db, cursor, conn, _ = store
    assert db.record({"fill_id": "f", "trade_id": "t", "order_id": "o"}, "rest")
    assert not db.record({"fill_id": "f", "trade_id": "different", "order_id": "o"}, "rest")
    assert len(cursor.rows) == 1
    conn.rollback.assert_called_once()


def test_conflicting_orders_for_same_trade_are_rejected(store):
    db, cursor, _, _ = store
    assert db.record({"trade_id": "t", "order_id": "o1"}, "websocket")
    assert not db.record({"trade_id": "t", "order_id": "o2"}, "websocket")
    assert len(cursor.rows) == 1


def test_conflicting_values_are_logged_and_audited_without_overwriting(store, caplog):
    db, cursor, _, _ = store
    assert db.record({"fill_id": "f", "count_fp": "1.25"}, "rest")
    assert db.record({"fill_id": "f", "count_fp": "1.50"}, "websocket")
    assert cursor.rows[0][1]["quantity"] == Decimal("1.25")
    assert len(cursor.rows[0][2]) == 2
    assert "Conflicting quantity" in caplog.text


def test_autocommit_connection_is_rejected(store):
    db, _, conn, pool = store
    conn.autocommit = True
    assert not db.record({"fill_id": "f"}, "rest")
    conn.cursor.assert_not_called()
    pool.putconn.assert_called_once_with(conn)


@pytest.mark.parametrize("fill", [{}, {"order_id": "o"}, {"fill_id": "f", "count_fp": "NaN"},
                                  {"fill_id": "f", "fee_cost": True}, {"fill_id": "f", "count_fp": "-1"}])
def test_bad_data_does_not_reach_database(store, fill):
    db, _, _, pool = store
    assert not db.record(fill, "rest")
    pool.getconn.assert_not_called()


def test_no_pool_and_database_errors_are_reported(store, caplog):
    assert not FillStore(None).initialize()
    assert not FillStore(None).record({"fill_id": "f"}, "rest")
    db, _, conn, pool = store
    conn.commit.side_effect = RuntimeError("commit failed")
    assert not db.record({"fill_id": "f"}, "rest")
    conn.rollback.assert_called_once()
    pool.putconn.assert_called_once_with(conn)
    assert "Fill persistence failed" in caplog.text


def test_identity_namespaces_and_cross_field_distinct_fills(store):
    db, cursor, _, _ = store
    fill1 = {"trade_id": "same", "fill_id": "different", "market_ticker": "T", "count_fp": "1.0"}
    fill2 = {"trade_id": "second", "fill_id": "same", "market_ticker": "T", "count_fp": "1.0"}
    assert db.record(fill1, "rest")
    assert db.record(fill2, "rest")
    assert len(cursor.rows) == 2
    assert cursor.rows[0][1]["trade_id"] == "same"
    assert cursor.rows[0][1]["fill_id"] == "different"
    assert cursor.rows[1][1]["trade_id"] == "second"
    assert cursor.rows[1][1]["fill_id"] == "same"


def test_trade_only_replay_matches_same_field_precedence(store):
    db, cursor, _, _ = store
    fill1 = {"trade_id": "same", "fill_id": "different", "market_ticker": "T", "count_fp": "1.0"}
    fill2 = {"trade_id": "second", "fill_id": "same", "market_ticker": "T", "count_fp": "1.0"}
    assert db.record(fill1, "rest")
    assert db.record(fill2, "rest")
    assert len(cursor.rows) == 2

    # Replay with trade_id="same" and no fill_id should match fill1 on same-field precedence
    # rather than failing with multiple matches against fill2's fill_id alias.
    replay = {"trade_id": "same", "market_ticker": "T", "count_fp": "1.0"}
    assert db.record(replay, "websocket")
    assert len(cursor.rows) == 2
    row1 = cursor.rows[0]
    row2 = cursor.rows[1]
    assert row1[1]["trade_id"] == "same"
    assert row1[1]["fill_id"] == "different"
    assert len(row1[2]) == 2
    assert row2[1]["trade_id"] == "second"
    assert row2[1]["fill_id"] == "same"
    assert len(row2[2]) == 1


def test_transaction_sets_statement_and_lock_timeout(store):
    db, cursor, conn, pool = store
    assert db.initialize()
    assert any("SET LOCAL statement_timeout = 5000" in s for s in cursor.statements)
    assert any("SET LOCAL lock_timeout = 5000" in s for s in cursor.statements)


def test_cancel_in_flight_invokes_conn_cancel(store):
    db, cursor, conn, pool = store
    with db._connections_lock:
        db._active_connections.add(conn)
    db.cancel_in_flight()
    conn.cancel.assert_called_once()
    conn.close.assert_not_called()
    with db._connections_lock:
        db._active_connections.clear()


def test_cancel_in_flight_force_shuts_down_socket(store):
    import socket
    s1, s2 = socket.socketpair()
    try:
        db, cursor, conn, pool = store
        conn.fileno = MagicMock(return_value=s1.fileno())
        with db._connections_lock:
            db._active_connections.add(conn)
        db.cancel_in_flight(force=True)
        conn.cancel.assert_not_called()
        conn.close.assert_not_called()
        # Socket shutdown causes s2.recv to immediately return EOF
        assert s2.recv(1024) == b""
        with db._connections_lock:
            db._active_connections.clear()
    finally:
        s1.close()
        s2.close()


def test_cancel_in_flight_force_fallback_to_close_when_no_fileno(store):
    db, cursor, conn, pool = store
    conn.fileno = MagicMock(return_value=None)
    with db._connections_lock:
        db._active_connections.add(conn)
    db.cancel_in_flight(force=True)
    conn.cancel.assert_not_called()
    conn.close.assert_called_once()
    with db._connections_lock:
        db._active_connections.clear()


@pytest.mark.parametrize("reverse", [False, True])
def test_kalshi_v2_rest_ask_sell_canonicalizes_side_without_conflict_warning(store, reverse, caplog):
    """
    Live Kalshi v2 API sends side='yes' on WS and side='no' on REST for the exact same
    SELL YES (book_side='ask', outcome_side='no') fill. Both must persist canonical side='yes'
    with zero 'Conflicting side' warnings while retaining untouched raw_events.
    """
    import logging

    db, cursor, _, _ = store
    ws = {
        "trade_id": "v2-ask-sell-1",
        "order_id": "ord-1",
        "market_ticker": "KXNFLGAME-26DEC13KCCIN-KC",
        "side": "yes",
        "action": "sell",
        "book_side": "ask",
        "outcome_side": "no",
        "purchased_side": "no",
        "count_fp": "10.00",
        "yes_price_dollars": "0.4800",
        "fee_cost": "0.043700",
        "ts_ms": 1797191782877,
    }
    rest = {
        "fill_id": "v2-ask-sell-1",
        "trade_id": "v2-ask-sell-1",
        "order_id": "ord-1",
        "market_ticker": "KXNFLGAME-26DEC13KCCIN-KC",
        "side": "no",
        "action": "sell",
        "book_side": "ask",
        "outcome_side": "no",
        "count_fp": "10.00",
        "yes_price_dollars": "0.4800",
        "no_price_dollars": "0.5200",
        "fee_cost": "0.043700",
        "created_time": "2026-12-13T19:56:22.877459Z",
    }
    events = [(ws, "websocket"), (rest, "rest")]
    if reverse:
        events.reverse()
    with caplog.at_level(logging.WARNING, logger="FillStore"):
        for fill, source in events:
            assert db.record(fill, source)

    assert len(cursor.rows) == 1
    row = cursor.rows[0][1]
    assert row["side"] == "yes"
    assert row["action"] == "sell"
    assert row["book_side"] == "ask"
    assert row["outcome_side"] == "no"
    assert len(cursor.rows[0][2]) == 2
    assert not any("Conflicting side" in r.getMessage() for r in caplog.records)


def test_kalshi_v2_legacy_db_row_self_heals_side_without_warning(store, caplog):
    """Existing historical DB rows stored with side='no' for ask-sells upgrade cleanly to 'yes'."""
    import logging

    db, cursor, _, _ = store
    legacy_row = {col: None for col in _COLUMNS}
    legacy_row.update(
        {
            "fill_id": "legacy-ask-1",
            "trade_id": "legacy-ask-1",
            "order_id": "ord-legacy",
            "market_ticker": "KXNFLGAME-26DEC13DENNYJ-DEN",
            "side": "no",
            "action": "sell",
            "book_side": "ask",
            "outcome_side": "no",
            "quantity": Decimal("8.00"),
            "yes_price_dollars": Decimal("0.6700"),
            "no_price_dollars": Decimal("0.3300"),
        }
    )
    cursor.rows.append((1, legacy_row, []))

    rest = {
        "fill_id": "legacy-ask-1",
        "trade_id": "legacy-ask-1",
        "order_id": "ord-legacy",
        "market_ticker": "KXNFLGAME-26DEC13DENNYJ-DEN",
        "side": "no",
        "action": "sell",
        "book_side": "ask",
        "outcome_side": "no",
        "count_fp": "8.00",
        "yes_price_dollars": "0.6700",
        "no_price_dollars": "0.3300",
        "fee_cost": "0.031000",
        "created_time": "2026-12-13T19:56:42.392724Z",
    }
    with caplog.at_level(logging.WARNING, logger="FillStore"):
        assert db.record(rest, "rest")

    assert cursor.rows[0][1]["side"] == "yes"
    assert not any("Conflicting side" in r.getMessage() for r in caplog.records)


def test_kalshi_v2_partial_row_enrichment_upgrades_side_in_one_pass_and_protects_conflicts(store, caplog):
    """
    A partial existing row (side='no', action='sell', missing book_side/outcome_side)
    enriched with a complete Kalshi v2 REST ask-sell payload MUST upgrade to side='yes'
    in one pass without warning. Genuine metadata conflicts (e.g. book_side='bid' vs 'ask')
    MUST NOT upgrade and MUST remain protected with warnings.
    """
    import logging

    db, cursor, _, _ = store

    # 1. Partial existing row missing book_side & outcome_side
    partial = {
        "trade_id": "partial-ask-1",
        "order_id": "ord-p1",
        "market_ticker": "KXNFLGAME-26DEC13DENNYJ-DEN",
        "side": "no",
        "action": "sell",
        "count_fp": "5.00",
    }
    assert db.record(partial, "websocket")
    assert cursor.rows[0][1]["side"] == "no"
    assert cursor.rows[0][1]["book_side"] is None

    complete_rest = {
        "fill_id": "partial-ask-1",
        "trade_id": "partial-ask-1",
        "order_id": "ord-p1",
        "market_ticker": "KXNFLGAME-26DEC13DENNYJ-DEN",
        "side": "no",
        "action": "sell",
        "book_side": "ask",
        "outcome_side": "no",
        "count_fp": "5.00",
        "yes_price_dollars": "0.6100",
        "no_price_dollars": "0.3900",
    }
    with caplog.at_level(logging.WARNING, logger="FillStore"):
        assert db.record(complete_rest, "rest")

    row = cursor.rows[0][1]
    assert row["side"] == "yes"
    assert row["book_side"] == "ask"
    assert row["outcome_side"] == "no"
    assert not any("Conflicting side" in r.getMessage() for r in caplog.records)

    # 2. Genuine metadata conflict (existing book_side='bid' vs incoming book_side='ask') stays protected
    caplog.clear()
    conflicting_existing = {
        "trade_id": "conflict-meta-1",
        "order_id": "ord-c1",
        "market_ticker": "KXNFLGAME-26DEC13DENNYJ-DEN",
        "side": "no",
        "action": "sell",
        "book_side": "bid",
        "outcome_side": "no",
        "count_fp": "5.00",
    }
    assert db.record(conflicting_existing, "websocket")
    assert cursor.rows[1][1]["side"] == "no"

    incoming_ask = {
        "fill_id": "conflict-meta-1",
        "trade_id": "conflict-meta-1",
        "order_id": "ord-c1",
        "market_ticker": "KXNFLGAME-26DEC13DENNYJ-DEN",
        "side": "no",
        "action": "sell",
        "book_side": "ask",
        "outcome_side": "no",
        "count_fp": "5.00",
    }
    with caplog.at_level(logging.WARNING, logger="FillStore"):
        assert db.record(incoming_ask, "rest")

    row_conflict = cursor.rows[1][1]
    assert row_conflict["side"] == "no"
    assert row_conflict["book_side"] == "bid"
    assert any("Conflicting book_side" in r.getMessage() for r in caplog.records)
    assert any("Conflicting side" in r.getMessage() for r in caplog.records)





