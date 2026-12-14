"""
Unit & invariant tests for Issue #86 Phase 1: Passive Read-Only Market Data Recorder.
"""

import ast
import asyncio
import json
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from backtest.recorder import (
    BOOK_FIELDS,
    POLYMARKET_FIELDS,
    TRADE_FIELDS,
    MarketDataRecorder,
    PartitionedStreamWriter,
    parse_kalshi_public_trade,
)
from data.polymarket_feed import PolymarketTopOfBook
from scripts.record_market_data import parse_args, resolve_tickers


# ---------------------------------------------------------------------------
# 1. Strict Read-Only Isolation Audit
# ---------------------------------------------------------------------------


def test_recorder_modules_never_import_order_execution_or_inventory():
    """
    Invariant: Passive recorder modules must never import OrderManager,
    InventoryManager, AvellanedaStoikovBot, or KillSwitch.
    """
    repo_root = Path(__file__).resolve().parents[2]
    targets = [
        repo_root / "backtest" / "__init__.py",
        repo_root / "backtest" / "recorder.py",
        repo_root / "scripts" / "record_market_data.py",
    ]
    forbidden_modules = {
        "execution",
        "execution.order_manager",
        "execution.kill_switch",
        "data.inventory_manager",
        "strategy.market_maker",
    }
    forbidden_names = {
        "OrderManager",
        "InventoryManager",
        "AvellanedaStoikovBot",
        "KillSwitch",
    }

    for path in targets:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name not in forbidden_modules, f"Forbidden import {alias.name} in {path}"
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert mod not in forbidden_modules, f"Forbidden import from {mod} in {path}"
                for alias in node.names:
                    assert alias.name not in forbidden_names, f"Forbidden symbol {alias.name} in {path}"


# ---------------------------------------------------------------------------
# 2. Public Trade Normalization & Boundary Validation
# ---------------------------------------------------------------------------


def test_parse_kalshi_public_trade_v2_and_legacy_and_malformed():
    # Kalshi v2 fixed-point dollar & count_fp payload (Unix seconds ts)
    v2_row = parse_kalshi_public_trade(
        {
            "market_ticker": "KXNFLGAME-26DEC14PITJAC-PIT",
            "trade_id": "trd-123",
            "yes_price_dollars": "0.5200",
            "count_fp": "5.00",
            "taker_side": "YES",
            "ts": 1_765_700_000,
        },
        received_ts_ms=1_765_700_000_250,
    )
    assert v2_row is not None
    assert set(v2_row.keys()) == set(TRADE_FIELDS)
    assert v2_row["ticker"] == "KXNFLGAME-26DEC14PITJAC-PIT"
    assert v2_row["trade_id"] == "trd-123"
    assert v2_row["yes_price_cents"] == pytest.approx(52.0)
    assert v2_row["no_price_cents"] == pytest.approx(48.0)
    assert v2_row["count"] == pytest.approx(5.0)
    assert v2_row["taker_side"] == "yes"
    assert v2_row["ts_ms"] == 1_765_700_000_250
    assert v2_row["exchange_ts_ms"] == 1_765_700_000_000

    # Legacy cent payload with ISO timestamp and only no_price provided
    legacy_row = parse_kalshi_public_trade(
        {
            "market_ticker": "KXNBAGAME-TEST",
            "no_price": 37,
            "count": 12,
            "taker_side": "no",
            "created_time": "2026-12-14T04:00:00Z",
        },
        received_ts_ms=1_797_220_800_100,
    )
    assert legacy_row is not None
    assert legacy_row["yes_price_cents"] == pytest.approx(63.0)
    assert legacy_row["no_price_cents"] == pytest.approx(37.0)
    assert legacy_row["count"] == pytest.approx(12.0)
    assert legacy_row["taker_side"] == "no"
    assert legacy_row["exchange_ts_ms"] is not None

    # Adversarial malformed payloads must be dropped cleanly
    for bad in [
        {},
        {"market_ticker": "", "yes_price": 50, "count": 5},
        {"market_ticker": "KX-1", "yes_price": 50, "count": 0},
        {"market_ticker": "KX-1", "yes_price": 50, "count": -3},
        {"market_ticker": "KX-1", "yes_price_dollars": "0.0000", "count_fp": "1.00"},
        {"market_ticker": "KX-1", "yes_price_dollars": "1.0000", "count_fp": "1.00"},
        {"market_ticker": "KX-1", "yes_price": float("nan"), "count": 2},
    ]:
        assert parse_kalshi_public_trade(bad, received_ts_ms=1_700_000_000_000) is None


# ---------------------------------------------------------------------------
# 3. Ordered Kalshi Book Snapshot/Delta, Trades & Polymarket Recording
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_recorder_captures_ordered_book_deltas_trades_and_polymarket(tmp_path: Path):
    ticks = iter(
        [
            1_765_700_001_000,
            1_765_700_002_000,
            1_765_700_003_000,
            1_765_700_004_000,
        ]
    )
    ticker = "KXNFLGAME-26DEC14PITJAC-PIT"
    recorder = MarketDataRecorder(
        tickers=[ticker],
        output_dir=tmp_path,
        output_format="jsonl",
        flush_rows=100,
        include_polymarket=True,
        clock_ms=lambda: next(ticks),
    )
    recorder.attach_polymarket_token(ticker, "poly-tok-1")

    # 1. Kalshi v2 orderbook snapshot (YES bids @ 48c/47c/46c/45c, NO bids @ 49c/48c -> YES asks @ 51c/52c)
    await recorder.handle_kalshi_message(
        {
            "type": "orderbook_snapshot",
            "msg": {
                "market_ticker": ticker,
                "yes_dollars_fp": [
                    ["0.4800", "10.00"],
                    ["0.4700", "20.00"],
                    ["0.4600", "30.00"],
                    ["0.4500", "40.00"],
                ],
                "no_dollars_fp": [
                    ["0.4900", "15.00"],
                    ["0.4800", "25.00"],
                ],
            },
        }
    )

    # 2. Kalshi v2 orderbook delta improving best bid to 49c (qty 5)
    await recorder.handle_kalshi_message(
        {
            "type": "orderbook_delta",
            "msg": {
                "market_ticker": ticker,
                "side": "yes",
                "price_dollars": "0.4900",
                "delta_fp": "5.00",
            },
        }
    )

    # 3. Unsubscribed ticker & malformed trade dropped cleanly
    await recorder.handle_kalshi_message(
        {"type": "orderbook_delta", "msg": {"market_ticker": "KXOTHER", "side": "yes", "price": 50, "delta": 1}}
    )
    await recorder.handle_kalshi_message(
        {"type": "trade", "msg": {"market_ticker": ticker, "yes_price": 50, "count": 0}}
    )

    # 4. Valid public trade
    await recorder.handle_kalshi_message(
        {
            "type": "trade",
            "msg": {
                "market_ticker": ticker,
                "trade_id": "t-1",
                "yes_price_dollars": "0.5100",
                "count_fp": "4.00",
                "taker_side": "yes",
                "ts": 1_765_700_003,
            },
        }
    )

    # 5. Polymarket top-of-book update
    recorder.handle_polymarket_update(
        "poly-tok-1",
        top=PolymarketTopOfBook(
            token_id="poly-tok-1",
            best_bid_cents=49.5,
            best_bid_size=120.0,
            best_ask_cents=50.5,
            best_ask_size=80.0,
            last_trade_cents=50.0,
            updated_at=100.0,
        ),
    )

    written = recorder.writer.flush_all()
    assert len(written) == 3
    assert recorder.stats.dropped_malformed["book"] == 1
    assert recorder.stats.dropped_malformed["trades"] == 1
    assert recorder.stats.rows_flushed == {"book": 2, "trades": 1, "polymarket": 1}

    by_stream = {p.parent.name.split("=", 1)[1]: p for p in written}

    book_rows = [json.loads(line) for line in by_stream["book"].read_text(encoding="utf-8").splitlines()]
    assert len(book_rows) == 2
    assert set(book_rows[0].keys()) == set(BOOK_FIELDS)
    # Row 0: snapshot -> best_bid=48, best_ask=51, mid=49.5, spread=3.0, bid_top3=60, total_bid=100
    assert book_rows[0]["event_type"] == "orderbook_snapshot"
    assert book_rows[0]["best_bid"] == pytest.approx(48.0)
    assert book_rows[0]["best_ask"] == pytest.approx(51.0)
    assert book_rows[0]["mid"] == pytest.approx(49.5)
    assert book_rows[0]["spread"] == pytest.approx(3.0)
    assert book_rows[0]["bid_depth_top3"] == pytest.approx(60.0)
    assert book_rows[0]["total_bid_depth"] == pytest.approx(100.0)
    assert book_rows[0]["total_ask_depth"] == pytest.approx(40.0)
    # Row 1: delta applied BEFORE snapshot -> best_bid is now 49.0, spread=2.0, bid_top3=5+10+20=35
    assert book_rows[1]["event_type"] == "orderbook_delta"
    assert book_rows[1]["best_bid"] == pytest.approx(49.0)
    assert book_rows[1]["best_bid_size"] == pytest.approx(5.0)
    assert book_rows[1]["spread"] == pytest.approx(2.0)
    assert book_rows[1]["bid_depth_top3"] == pytest.approx(35.0)
    assert book_rows[1]["total_bid_depth"] == pytest.approx(105.0)

    trade_rows = [json.loads(line) for line in by_stream["trades"].read_text(encoding="utf-8").splitlines()]
    assert len(trade_rows) == 1
    assert trade_rows[0]["yes_price_cents"] == pytest.approx(51.0)
    assert trade_rows[0]["count"] == pytest.approx(4.0)

    poly_rows = [json.loads(line) for line in by_stream["polymarket"].read_text(encoding="utf-8").splitlines()]
    assert len(poly_rows) == 1
    assert set(poly_rows[0].keys()) == set(POLYMARKET_FIELDS)
    assert poly_rows[0]["kalshi_ticker"] == ticker
    assert poly_rows[0]["mid_cents"] == pytest.approx(50.0)
    assert poly_rows[0]["spread_cents"] == pytest.approx(1.0)


# ---------------------------------------------------------------------------
# 4. Partitioned Writer Auto-Flush, Parquet Round-Trip & Missing-Extra Error
# ---------------------------------------------------------------------------


def test_partitioned_writer_auto_flush_and_atomic_cleanup(tmp_path: Path):
    writer = PartitionedStreamWriter(tmp_path, output_format="jsonl", flush_rows=2)
    row_a = {
        "ts_ms": 1_765_700_001_000,
        "exchange_ts_ms": 1_765_700_001_000,
        "ticker": "KX-1",
        "trade_id": "t1",
        "yes_price_cents": 50.0,
        "no_price_cents": 50.0,
        "count": 1.0,
        "taker_side": "yes",
    }
    assert writer.append("trades", row_a) is None
    assert writer.pending_rows("trades") == 1

    flushed_path = writer.append("trades", {**row_a, "trade_id": "t2"})
    assert flushed_path is not None
    assert flushed_path.exists()
    assert writer.pending_rows("trades") == 0
    assert writer.stats.files_written["trades"] == 1
    # No leftover temporary files
    assert list(tmp_path.rglob(".tmp-*")) == []


def test_parquet_writer_round_trip_if_pyarrow_available(tmp_path: Path):
    pa_pq = pytest.importorskip("pyarrow.parquet")
    writer = PartitionedStreamWriter(tmp_path, output_format="parquet", flush_rows=10)
    writer.append(
        "trades",
        {
            "ts_ms": 1_765_700_001_000,
            "exchange_ts_ms": 1_765_700_001_000,
            "ticker": "KX-PARQUET",
            "trade_id": "pq-1",
            "yes_price_cents": 54.0,
            "no_price_cents": 46.0,
            "count": 7.0,
            "taker_side": "yes",
        },
    )
    paths = writer.flush_all()
    assert len(paths) == 1
    assert paths[0].suffix == ".parquet"
    table = pa_pq.read_table(paths[0])
    assert table.num_rows == 1
    assert table.column("ticker").to_pylist() == ["KX-PARQUET"]
    assert table.column("yes_price_cents").to_pylist() == [54.0]
    assert table.column("count").to_pylist() == [7.0]


def test_parquet_writer_gives_actionable_error_when_pyarrow_missing(tmp_path: Path):
    with patch("backtest.recorder._build_pyarrow_schemas", side_effect=ImportError("No module named 'pyarrow'")):
        with pytest.raises(ImportError, match=r"\.\[backtest\]"):
            PartitionedStreamWriter(tmp_path, output_format="parquet")


# ---------------------------------------------------------------------------
# 5. End-to-End Lifecycle & CLI Parsing
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_recorder_run_subscribes_read_only_and_flushes_on_duration_exit(tmp_path: Path):
    ticker = "KXNFLGAME-26DEC14PITJAC-PIT"

    class _FakeWsClient:
        def __init__(self):
            self.handlers = []
            self.subscribed = []

        def add_message_handler(self, handler):
            self.handlers.append(handler)

        async def subscribe(self, channels, market_tickers=None):
            self.subscribed.append((list(channels), list(market_tickers or [])))

        async def connect(self):
            for h in self.handlers:
                await h(
                    {
                        "type": "trade",
                        "msg": {
                            "market_ticker": ticker,
                            "trade_id": "live-1",
                            "yes_price_dollars": "0.5500",
                            "count_fp": "3.00",
                            "taker_side": "yes",
                            "ts": 1_765_700_010,
                        },
                    }
                )
            await asyncio.sleep(5.0)

    ws = _FakeWsClient()
    recorder = MarketDataRecorder(
        tickers=[ticker],
        output_dir=tmp_path,
        output_format="jsonl",
        flush_rows=100,
        flush_interval_seconds=10.0,
        include_polymarket=False,
        ws_client=ws,
    )
    stats = await recorder.run(duration_seconds=0.05)

    assert ws.subscribed == [(["orderbook_delta", "trade"], [ticker])]
    assert stats.rows_flushed["trades"] == 1
    assert stats.files_written["trades"] == 1
    assert recorder.writer.pending_rows() == 0


@pytest.mark.asyncio
async def test_cli_parse_args_and_ticker_resolution():
    args_explicit = parse_args(
        ["--tickers", "KX-A, KX-B, KX-A", "--format", "jsonl", "--include-polymarket", "--duration-seconds", "30"]
    )
    assert args_explicit.output_format == "jsonl"
    assert args_explicit.include_polymarket is True
    assert args_explicit.duration_seconds == 30.0
    assert await resolve_tickers(args_explicit) == ["KX-A", "KX-B"]

    args_auto = parse_args(["--max-markets", "2", "--target", "NBA"])
    with patch(
        "utils.market_discovery.discover_active_markets_async",
        new=AsyncMock(return_value=["KXNBAGAME-1", "KXNBAGAME-2"]),
    ) as mock_disc:
        resolved = await resolve_tickers(args_auto)
    assert resolved == ["KXNBAGAME-1", "KXNBAGAME-2"]
    mock_disc.assert_awaited_once_with(max_markets=2, target_preference="NBA")
