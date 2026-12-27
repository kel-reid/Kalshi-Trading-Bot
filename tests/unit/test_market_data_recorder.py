"""
Unit & invariant tests for Issue #86 Phase 1: Passive Read-Only Market Data Recorder.
"""

import ast
import asyncio
import json
import time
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
from data.polymarket_feed import PolymarketFeed, PolymarketTopOfBook
from scripts.record_market_data import parse_args, resolve_tickers
from utils.polymarket_discovery import PolymarketMatch


# ---------------------------------------------------------------------------
# 1. Strict Read-Only Isolation Audit
# ---------------------------------------------------------------------------


_FORBIDDEN_MODULES = {
    "execution",
    "execution.order_manager",
    "execution.kill_switch",
    "data.inventory_manager",
    "strategy.market_maker",
}
_FORBIDDEN_NAMES = {
    "OrderManager",
    "InventoryManager",
    "AvellanedaStoikovBot",
    "KillSwitch",
}


def _find_forbidden_imports(source: str, filename: str = "<memory>") -> list[str]:
    violations: list[str] = []
    tree = ast.parse(source, filename=filename)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name in _FORBIDDEN_MODULES or any(
                    alias.name.startswith(f"{mod}.") for mod in _FORBIDDEN_MODULES
                ):
                    violations.append(f"import {alias.name}")
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod in _FORBIDDEN_MODULES or any(mod.startswith(f"{m}.") for m in _FORBIDDEN_MODULES):
                violations.append(f"from {mod} import ...")
            for alias in node.names:
                qualified = f"{mod}.{alias.name}" if mod else alias.name
                if (
                    alias.name in _FORBIDDEN_NAMES
                    or qualified in _FORBIDDEN_MODULES
                    or any(qualified.startswith(f"{m}.") for m in _FORBIDDEN_MODULES)
                ):
                    violations.append(f"from {mod} import {alias.name}")
    return violations


def test_recorder_modules_never_import_order_execution_or_inventory():
    """
    Invariant: Passive recorder modules must never import OrderManager,
    InventoryManager, AvellanedaStoikovBot, or KillSwitch in any import form.
    """
    repo_root = Path(__file__).resolve().parents[2]
    targets = [
        repo_root / "backtest" / "__init__.py",
        repo_root / "backtest" / "recorder.py",
        repo_root / "scripts" / "record_market_data.py",
    ]
    for path in targets:
        assert _find_forbidden_imports(path.read_text(encoding="utf-8"), str(path)) == []

    # Negative audit tests: both `import pkg.mod` and `from pkg import mod` are caught
    assert _find_forbidden_imports("import data.inventory_manager") != []
    assert _find_forbidden_imports("from data import inventory_manager") != []
    assert _find_forbidden_imports("from execution import order_manager") != []
    assert _find_forbidden_imports("from strategy.market_maker import AvellanedaStoikovBot") != []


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
    assert recorder.stats.rows_flushed == {"book": 2, "trades": 1, "polymarket": 1, "cross_venue": 0}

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
    assert writer.append("trades", row_a) == []
    assert writer.pending_rows("trades") == 1

    flushed_paths = writer.append("trades", {**row_a, "trade_id": "t2"})
    assert len(flushed_paths) == 1
    assert flushed_paths[0].exists()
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

    # When --target is omitted, resolve_tickers falls back to TARGET_PREFERENCE env var (or "" if unset)
    args_env = parse_args(["--max-markets", "3"])
    with (
        patch.dict("os.environ", {"TARGET_PREFERENCE": "NFL"}, clear=False),
        patch(
            "utils.market_discovery.discover_active_markets_async",
            new=AsyncMock(return_value=["KXNFLGAME-1"]),
        ) as mock_env_disc,
    ):
        assert await resolve_tickers(args_env) == ["KXNFLGAME-1"]
    mock_env_disc.assert_awaited_once_with(max_markets=3, target_preference="NFL")

    with (
        patch.dict("os.environ", {"TARGET_PREFERENCE": ""}, clear=False),
        patch(
            "utils.market_discovery.discover_active_markets_async",
            new=AsyncMock(return_value=["KX-SEASONAL"]),
        ) as mock_empty_disc,
    ):
        assert await resolve_tickers(args_env) == ["KX-SEASONAL"]
    mock_empty_disc.assert_awaited_once_with(max_markets=3, target_preference="")


# ---------------------------------------------------------------------------
# 6. PR #101 CodeRabbit Review Regression Tests
# ---------------------------------------------------------------------------


def test_out_of_range_exchange_ts_becomes_none_and_non_finite_count_rejected():
    # Finding #1: Huge ts exceeding int64 max (including > float max 10**309) stores exchange_ts_ms=None
    for huge_ts in (100_000_000_000_000_000_000, 10**309, "1" + "0" * 309):
        huge_ts_row = parse_kalshi_public_trade(
            {
                "market_ticker": "KX-TS",
                "yes_price_dollars": "0.5000",
                "count_fp": "2.00",
                "taker_side": "yes",
                "ts": huge_ts,
            },
            received_ts_ms=1_765_700_000_000,
        )
        assert huge_ts_row is not None
        assert huge_ts_row["exchange_ts_ms"] is None
        assert huge_ts_row["count"] == pytest.approx(2.0)

    # Finding #2: Non-finite counts ("Infinity", "NaN") must be rejected
    for bad_count in ("Infinity", "-Infinity", "NaN", float("inf"), True):
        assert (
            parse_kalshi_public_trade(
                {
                    "market_ticker": "KX-INF",
                    "yes_price_dollars": "0.5000",
                    "count_fp": bad_count,
                },
                received_ts_ms=1_765_700_000_000,
            )
            is None
        )


def test_writer_splits_utc_midnight_partitions_and_avoids_multi_writer_collisions_and_isolates_errors(tmp_path: Path):
    # Finding #3: Buffer straddling UTC midnight writes into two separate date= partitions
    writer_a = PartitionedStreamWriter(tmp_path, output_format="jsonl", flush_rows=10)
    ts_before_midnight = 1_765_756_799_000  # 2025-12-14T23:59:59Z
    ts_after_midnight = 1_765_756_801_000   # 2025-12-15T00:00:01Z
    base_trade = {
        "exchange_ts_ms": None,
        "ticker": "KX-MID",
        "trade_id": "t1",
        "yes_price_cents": 50.0,
        "no_price_cents": 50.0,
        "count": 1.0,
        "taker_side": "yes",
    }
    writer_a.append("trades", {**base_trade, "ts_ms": ts_before_midnight, "trade_id": "before"})
    writer_a.append("trades", {**base_trade, "ts_ms": ts_after_midnight, "trade_id": "after"})
    written_a = writer_a.flush_stream("trades")
    assert len(written_a) == 2
    dates = sorted(p.parent.parent.name for p in written_a)
    assert dates == ["date=2025-12-14", "date=2025-12-15"]

    # Finding #4: Second writer forced to share IDENTICAL _writer_id & first-row ts_ms
    # must NOT overwrite first file (atomic no-clobber os.link retry advances sequence)
    writer_b = PartitionedStreamWriter(tmp_path, output_format="jsonl", flush_rows=10)
    writer_b._writer_id = writer_a._writer_id
    writer_b.append("trades", {**base_trade, "ts_ms": ts_before_midnight, "trade_id": "writer-b"})
    written_b = writer_b.flush_stream("trades")
    assert len(written_b) == 1
    assert written_b[0] != written_a[0]
    assert written_a[0].exists() and written_b[0].exists()
    assert json.loads(written_a[0].read_text(encoding="utf-8").strip())["trade_id"] == "before"
    assert json.loads(written_b[0].read_text(encoding="utf-8").strip())["trade_id"] == "writer-b"

    # Follow-up #3: Multi-date flush where date 1 succeeds and date 2 fails at mkdir()
    # must strip date 1 from the buffer so retry only writes date 2 (no duplicate date 1 rows)
    partial_dir = tmp_path / "partial_mkdir"
    blocked_day2 = partial_dir / "date=2025-12-15" / "stream=trades"
    blocked_day2.parent.mkdir(parents=True, exist_ok=True)
    blocked_day2.write_text("blocking file on day 2", encoding="utf-8")

    writer_partial = PartitionedStreamWriter(partial_dir, output_format="jsonl", flush_rows=10)
    writer_partial.append("trades", {**base_trade, "ts_ms": ts_before_midnight, "trade_id": "day1"})
    writer_partial.append("trades", {**base_trade, "ts_ms": ts_after_midnight, "trade_id": "day2"})
    with pytest.raises(OSError):
        writer_partial.flush_stream("trades")
    # Day 1 is already flushed on disk and removed from buffer; only day 2 remains buffered
    assert writer_partial.stats.rows_flushed["trades"] == 1
    assert writer_partial.pending_rows("trades") == 1
    assert writer_partial._buffers["trades"][0]["trade_id"] == "day2"
    # Unblock day 2 and retry -> writes only day 2 without duplicating day 1
    blocked_day2.unlink()
    retried = writer_partial.flush_stream("trades")
    assert len(retried) == 1
    assert "date=2025-12-15" in str(retried[0])
    assert writer_partial.stats.rows_flushed["trades"] == 2
    assert len(list((partial_dir / "date=2025-12-14" / "stream=trades").glob("*.jsonl"))) == 1

    # Finding #5: Blocked stream=book path does not prevent healthy stream=trades from flushing
    blocked_dir = tmp_path / "isolated"
    blocked_book_path = blocked_dir / "date=2025-12-14" / "stream=book"
    blocked_book_path.parent.mkdir(parents=True, exist_ok=True)
    blocked_book_path.write_text("regular file blocking directory creation", encoding="utf-8")

    writer_c = PartitionedStreamWriter(blocked_dir, output_format="jsonl", flush_rows=10)
    writer_c.append(
        "book",
        {
            "ts_ms": ts_before_midnight,
            "ticker": "KX-1",
            "event_type": "orderbook_snapshot",
            "best_bid": 49.0,
            "best_bid_size": 5.0,
            "best_ask": 51.0,
            "best_ask_size": 5.0,
            "mid": 50.0,
            "microprice": 50.0,
            "spread": 2.0,
            "bid_depth_top3": 5.0,
            "ask_depth_top3": 5.0,
            "total_bid_depth": 5.0,
            "total_ask_depth": 5.0,
        },
    )
    writer_c.append("trades", {**base_trade, "ts_ms": ts_before_midnight, "trade_id": "healthy-trade"})
    flushed = writer_c.flush_all()
    assert len(flushed) == 1
    assert "stream=trades" in str(flushed[0])
    assert writer_c.pending_rows("trades") == 0
    assert writer_c.pending_rows("book") == 1
    assert "book" in writer_c.last_flush_errors


@pytest.mark.asyncio
async def test_malformed_delta_rejected_and_empty_polymarket_book_recorded_as_withdrawal(tmp_path: Path):
    ticker = "KXNFLGAME-26DEC14PITJAC-PIT"
    recorder = MarketDataRecorder(
        tickers=[ticker],
        output_dir=tmp_path,
        output_format="jsonl",
        flush_rows=100,
        include_polymarket=True,
        clock_ms=lambda: 1_765_700_000_000,
    )
    recorder.attach_polymarket_token(ticker, "tok-empty")

    # Finding #6: Malformed delta_fp="bad" must be dropped and NOT recorded as an orderbook_delta
    await recorder.handle_kalshi_message(
        {
            "type": "orderbook_delta",
            "msg": {
                "market_ticker": ticker,
                "side": "yes",
                "price_dollars": "0.5000",
                "delta_fp": "bad",
            },
        }
    )
    assert recorder.writer.pending_rows("book") == 0
    assert recorder.stats.dropped_malformed["book"] == 1

    # Finding #7: Empty PolymarketTopOfBook (quote withdrawal) IS recorded with null prices
    recorder.handle_polymarket_update(
        "tok-empty",
        top=PolymarketTopOfBook(
            token_id="tok-empty",
            best_bid_cents=None,
            best_bid_size=0.0,
            best_ask_cents=None,
            best_ask_size=0.0,
            updated_at=100.0,
        ),
    )
    assert recorder.writer.pending_rows("polymarket") == 1
    # Missing book state (None) is still dropped as malformed
    recorder.handle_polymarket_update("tok-empty", top=None)
    assert recorder.stats.dropped_malformed["polymarket"] == 1


@pytest.mark.asyncio
async def test_polymarket_setup_uses_target_fields_chains_injected_callback_and_respects_duration(tmp_path: Path):
    # Findings #8, #9, #10, #11: Real PolymarketMatch (target_token_id, target_outcome) +
    # injected PolymarketFeed without on_update + duration enforcement during slow discovery
    ticker = "KXNFLGAME-26DEC14PITJAC-PIT"
    caller_seen: list[str] = []
    injected_feed = PolymarketFeed(on_update=lambda tok: caller_seen.append(tok))

    async def _fake_poly_connect():
        # Emit a book update on the subscribed token through the feed's callback chain
        injected_feed.books["poly-real-tok"] = PolymarketTopOfBook(
            token_id="poly-real-tok",
            best_bid_cents=48.0,
            best_bid_size=10.0,
            best_ask_cents=52.0,
            best_ask_size=10.0,
            updated_at=50.0,
        )
        injected_feed._bump_generation("poly-real-tok")
        await asyncio.sleep(5.0)

    injected_feed.connect = _fake_poly_connect  # type: ignore[method-assign]

    class _FakeWs:
        def add_message_handler(self, _h):
            pass

        async def subscribe(self, _c, _t=None):
            pass

        async def connect(self):
            await asyncio.sleep(5.0)

    real_match = PolymarketMatch(
        kalshi_ticker=ticker,
        condition_id="cond-1",
        question="Steelers vs Jaguars",
        slug="steelers-vs-jaguars",
        target_outcome="Steelers",
        opposing_outcome="Jaguars",
        target_token_id="poly-real-tok",
        opposing_token_id="poly-opp-tok",
        game_start_time=None,
        end_date=None,
        sports_market_type="moneyline",
    )

    recorder = MarketDataRecorder(
        tickers=[ticker],
        output_dir=tmp_path,
        output_format="jsonl",
        flush_rows=100,
        include_polymarket=True,
        ws_client=_FakeWs(),
        polymarket_feed=injected_feed,
    )

    with patch(
        "utils.polymarket_discovery.discover_polymarket_match_async",
        new=AsyncMock(return_value=real_match),
    ):
        stats = await recorder.run(duration_seconds=0.1)

    assert caller_seen == ["poly-real-tok"]
    assert stats.rows_flushed["polymarket"] == 1

    # Follow-up #4: Newly created PolymarketFeed (polymarket_feed=None) must NOT double-record updates
    new_feed_dir = tmp_path / "new_feed"
    new_feed_recorder = MarketDataRecorder(
        tickers=[ticker],
        output_dir=new_feed_dir,
        output_format="jsonl",
        flush_rows=100,
        include_polymarket=True,
        ws_client=_FakeWs(),
    )

    async def _fake_new_feed_connect(self_feed):
        self_feed.books["poly-real-tok"] = PolymarketTopOfBook(
            token_id="poly-real-tok",
            best_bid_cents=49.0,
            best_bid_size=10.0,
            best_ask_cents=51.0,
            best_ask_size=10.0,
            updated_at=50.0,
        )
        self_feed._bump_generation("poly-real-tok")
        await asyncio.sleep(5.0)

    with (
        patch("utils.polymarket_discovery.discover_polymarket_match_async", new=AsyncMock(return_value=real_match)),
        patch.object(PolymarketFeed, "connect", _fake_new_feed_connect),
    ):
        new_feed_stats = await new_feed_recorder.run(duration_seconds=0.1)
    assert new_feed_stats.rows_flushed["polymarket"] == 1

    # Slow discovery (> duration_seconds) must NOT extend capture window and MUST still flush Kalshi trades
    slow_dir = tmp_path / "slow_disc"

    class _TradeThenSleepWs:
        def __init__(self):
            self.handlers = []

        def add_message_handler(self, h):
            self.handlers.append(h)

        async def subscribe(self, _c, _t=None):
            pass

        async def connect(self):
            for h in self.handlers:
                await h(
                    {
                        "type": "trade",
                        "msg": {
                            "market_ticker": ticker,
                            "yes_price_dollars": "0.5000",
                            "count_fp": "1.00",
                            "taker_side": "yes",
                        },
                    }
                )
            await asyncio.sleep(5.0)

    async def _slow_discovery(_ticker):
        await asyncio.sleep(2.0)
        return None

    slow_recorder = MarketDataRecorder(
        tickers=[ticker],
        output_dir=slow_dir,
        output_format="jsonl",
        flush_rows=100,
        include_polymarket=True,
        ws_client=_TradeThenSleepWs(),
    )
    t0 = time.monotonic()
    with patch("utils.polymarket_discovery.discover_polymarket_match_async", side_effect=_slow_discovery):
        slow_stats = await slow_recorder.run(duration_seconds=0.08)
    elapsed_dur = time.monotonic() - t0
    assert elapsed_dur < 0.5
    assert slow_stats.rows_flushed["trades"] == 1

    # Follow-up #5: Calling stop() while discovery is pending exits promptly and flushes buffered trades
    stop_dir = tmp_path / "stop_disc"
    stop_recorder = MarketDataRecorder(
        tickers=[ticker],
        output_dir=stop_dir,
        output_format="jsonl",
        flush_rows=100,
        include_polymarket=True,
        ws_client=_TradeThenSleepWs(),
    )

    async def _stop_soon():
        await asyncio.sleep(0.05)
        stop_recorder.stop()

    t1 = time.monotonic()
    with patch("utils.polymarket_discovery.discover_polymarket_match_async", side_effect=_slow_discovery):
        stopper = asyncio.create_task(_stop_soon())
        stop_stats = await stop_recorder.run(duration_seconds=None)
        await stopper
    elapsed_stop = time.monotonic() - t1
    assert elapsed_stop < 0.5
    assert stop_stats.rows_flushed["trades"] == 1


@pytest.mark.asyncio
async def test_periodic_flush_recovers_after_transient_error_and_cli_rejects_invalid_duration(tmp_path: Path):
    # Finding #12: Periodic flush survives transient write error and succeeds on retry
    ticker = "KX-RETRY"
    recorder = MarketDataRecorder(
        tickers=[ticker],
        output_dir=tmp_path,
        output_format="jsonl",
        flush_rows=100,
        flush_interval_seconds=1.0,
    )
    recorder.flush_interval_seconds = 0.02  # speed up test cycle
    calls = {"n": 0}
    orig_flush_all = recorder.writer.flush_all

    def _flaky_flush_all(raise_on_error: bool = False):
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("transient disk error")
        return orig_flush_all(raise_on_error=raise_on_error)

    recorder.writer.flush_all = _flaky_flush_all  # type: ignore[method-assign]
    recorder.writer.append(
        "trades",
        {
            "ts_ms": 1_765_700_000_000,
            "exchange_ts_ms": None,
            "ticker": ticker,
            "trade_id": "t-retry",
            "yes_price_cents": 50.0,
            "no_price_cents": 50.0,
            "count": 1.0,
            "taker_side": "yes",
        },
    )
    loop_task = asyncio.create_task(recorder._periodic_flush_loop())
    await asyncio.sleep(0.08)
    recorder.stop()
    await loop_task
    assert calls["n"] >= 2
    assert recorder.stats.rows_flushed["trades"] == 1

    # Finding #13: CLI and run() reject non-positive / non-finite durations
    for bad_dur in ("-1", "0", "nan", "inf"):
        with pytest.raises(SystemExit):
            parse_args(["--duration-seconds", bad_dur])
    with pytest.raises(ValueError, match="duration_seconds"):
        await recorder.run(duration_seconds=-1.0)
    with pytest.raises(ValueError, match="duration_seconds"):
        await recorder.run(duration_seconds=float("nan"))
