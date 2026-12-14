"""
Cross-language parity & replay engine tests for Issue #86 Phase 2:
Rust (PyO3 + Rayon) Replay Kernel + Python/Pandas Sweep Runner.
"""

from pathlib import Path

import pandas as pd
import pytest

from backtest.recorder import MarketDataRecorder
from backtest.sweep import (
    build_dataset_from_frames,
    expand_parameter_grid,
    load_recorded_dataset,
    run_backtest,
    run_parameter_sweep,
)
from data.pnl_tracker import PnLTracker
from data.polymarket_feed import PolymarketTopOfBook
from strategy.dynamic_spread import (
    DEFAULT_KALSHI_FEE_RATE,
    DEFAULT_KALSHI_MAKER_FEE_RATE,
    calculate_fee_cents as py_calculate_fee_cents,
    calculate_optimal_spread as py_calculate_optimal_spread,
    calculate_spread_floor_cents as py_calculate_spread_floor_cents,
)

kalshi_backtest_rs = pytest.importorskip("kalshi_backtest_rs")


# ---------------------------------------------------------------------------
# 1. Cross-Language Pricing & Fee-Floor Parity (Rust == Python)
# ---------------------------------------------------------------------------


def test_rust_python_fee_and_spread_floor_exact_parity():
    prices = [0.0, 1.0, 2.0, 15.0, 20.0, 50.0, 50.5, 80.0, 99.0, 100.0]
    fee_rates = [DEFAULT_KALSHI_FEE_RATE, DEFAULT_KALSHI_MAKER_FEE_RATE, 0.00125, 0.001249, 0.001251, 0.00127]

    for px in prices:
        for rate in fee_rates:
            py_fee = py_calculate_fee_cents(px, fee_rate=rate)
            rs_fee = kalshi_backtest_rs.calculate_fee_cents(px, rate)
            assert rs_fee == pytest.approx(py_fee, abs=1e-9), f"Fee mismatch at px={px}, rate={rate}"

    # Explicit round-half-to-even tie check: 50c @ 0.00125 -> 0.03125 -> 0.0312 (not 0.0313)
    assert kalshi_backtest_rs.calculate_fee_cents(50.0, 0.00125) == pytest.approx(0.0312, abs=1e-9)
    assert py_calculate_fee_cents(50.0, fee_rate=0.00125) == pytest.approx(0.0312, abs=1e-9)

    # Verify per-leg sawtooth rounding parity (including 2 vs 3 at 50.5c with 1.9c edge)
    leg_pairs = [(1, None), (1, 1), (2, 2), (2, 3), (3, 2), (5, 5), (10, 10)]
    for px in [20.0, 50.0, 50.5, 75.0]:
        for edge in [0.0, 1.5, 1.9, 2.0]:
            for rate in fee_rates:
                for q1, q2 in leg_pairs:
                    py_floor = py_calculate_spread_floor_cents(
                        px,
                        target_edge_cents=edge,
                        fee_rate=rate,
                        min_floor_cents=2,
                        order_size=q1,
                        opposing_order_size=q2,
                    )
                    rs_floor = kalshi_backtest_rs.calculate_spread_floor_cents(
                        px, edge, rate, 2, q1, q2
                    )
                    assert rs_floor == py_floor, (
                        f"Floor mismatch px={px} edge={edge} rate={rate} q=({q1},{q2}): "
                        f"rs={rs_floor} != py={py_floor}"
                    )


def test_rust_python_optimal_spread_exact_parity():
    for mid in [20.0, 50.0, 50.5, 80.0]:
        for vol in [0.1, 1.0, 3.5, 15.0]:
            for gamma in [0.5, 1.2, 1.5]:
                for depth in [1, 10, 50, 500]:
                    for pad in [0, 2]:
                        py_s = py_calculate_optimal_spread(
                            mid_price_cents=mid,
                            realized_volatility_cents=vol,
                            gamma=gamma,
                            book_depth=depth,
                            target_edge_cents=1.9,
                            fee_rate=DEFAULT_KALSHI_MAKER_FEE_RATE,
                            min_spread_cents=2,
                            max_spread_cents=15,
                            order_size=2,
                            markout_padding_cents=pad,
                            opposing_order_size=3,
                        )
                        rs_s = kalshi_backtest_rs.calculate_optimal_spread(
                            mid,
                            vol,
                            gamma,
                            depth,
                            1.9,
                            DEFAULT_KALSHI_MAKER_FEE_RATE,
                            2,
                            15,
                            2,
                            pad,
                            3,
                        )
                        assert rs_s == py_s


# ---------------------------------------------------------------------------
# 2. Cross-Language FIFO Accounting Parity (Rust vs. Python PnLTracker)
# ---------------------------------------------------------------------------


def test_rust_python_fifo_accounting_parity_and_invariants():
    """
    Replay open -> partial close -> reversal -> partial close -> mark-to-market
    through both Rust `FifoAccounting` and Python `PnLTracker`, asserting exact
    agreement and strict `Total PnL == Realized + Unrealized == Gross - Fees`.
    """
    fills = [
        ("buy", 10, 48.0, 5.0, True),
        ("sell", 4, 52.0, 2.0, True),
        ("sell", 10, 50.0, 5.0, False),  # closes 6 long + opens 4 short
        ("buy", 2, 46.0, 1.0, True),     # closes 2 short, leaves -2 short open
    ]
    mark = 47.0

    rs_res = kalshi_backtest_rs.simulate_fifo_fills(fills, mark)

    py_tracker = PnLTracker()
    ticker = "KX-PARITY"
    for action, qty, px, fee, _is_maker in fills:
        py_tracker.record_fill(
            ticker=ticker,
            action=action,
            side="yes",
            count=qty,
            price_cents=px,
            fee_cents=fee,
        )

    py_tracker.update_mid_price(ticker, mark)
    py_realized = float(py_tracker.get_realized_pnl(ticker))
    py_unrealized = float(py_tracker.get_unrealized_pnl(ticker))
    py_total = py_realized + py_unrealized

    assert rs_res["net_position"] == -2
    assert rs_res["realized_pnl_cents"] == pytest.approx(py_realized, abs=1e-4)
    assert rs_res["unrealized_pnl_cents"] == pytest.approx(py_unrealized, abs=1e-4)
    assert rs_res["total_pnl_cents"] == pytest.approx(py_total, abs=1e-4)
    assert rs_res["total_pnl_cents"] == pytest.approx(
        rs_res["realized_pnl_cents"] + rs_res["unrealized_pnl_cents"], abs=1e-6
    )
    assert rs_res["total_pnl_cents"] == pytest.approx(
        rs_res["gross_total_pnl_cents"] - rs_res["total_fees_cents"], abs=1e-6
    )


# ---------------------------------------------------------------------------
# 3. Adverse-Selection Realism: Trade-Through & Cancel Latency
# ---------------------------------------------------------------------------


def test_replay_trade_through_and_cancel_latency_realism():
    """
    With min_dynamic_spread_cents=12 on a 50c mid, resting bid is 44c (active at t=1200ms).
    At t=2000ms, the book drops 4c to 45c/47c (mid 46c): trips price_velocity WITHOUT crossing
    the 44c resting bid, scheduling cancel for t=2200ms.
    - A 43c trade at t=2100ms (BEFORE cancel deadline) MUST fill.
    - The same 43c trade at t=2200ms (AT cancel deadline) MUST NOT fill.
    """
    book_df = pd.DataFrame(
        [
            {"ts_ms": 1000, "ticker": "KX-SIM", "best_bid": 49.0, "best_bid_size": 50.0, "best_ask": 51.0, "best_ask_size": 50.0},
            {"ts_ms": 1300, "ticker": "KX-SIM", "best_bid": 49.0, "best_bid_size": 50.0, "best_ask": 51.0, "best_ask_size": 50.0},
            # Fast 4c drop trips price_velocity at t=2000ms WITHOUT crossing resting 44c bid
            {"ts_ms": 2000, "ticker": "KX-SIM", "best_bid": 45.0, "best_bid_size": 50.0, "best_ask": 47.0, "best_ask_size": 50.0},
            {"ts_ms": 2500, "ticker": "KX-SIM", "best_bid": 45.0, "best_bid_size": 50.0, "best_ask": 47.0, "best_ask_size": 50.0},
        ]
    )
    cfg = {
        "min_dynamic_spread_cents": 12,
        "order_size": 5,
        "cancel_latency_ms": 200,
        "require_trade_through": True,
        "price_velocity_threshold_cents": 4.0,
    }

    trades_before = pd.DataFrame(
        [
            {"ts_ms": 1500, "ticker": "KX-SIM", "yes_price_cents": 50.0, "count": 10.0, "taker_side": "yes"},
            {"ts_ms": 2100, "ticker": "KX-SIM", "yes_price_cents": 43.0, "count": 5.0, "taker_side": "no"},
        ]
    )
    res_before = run_backtest(build_dataset_from_frames(book_df, trades_before, ticker="KX-SIM"), cfg)
    assert res_before["maker_fills"] == 1
    assert res_before["safeguard_counts"].get("price_velocity", 0) >= 1
    assert res_before["net_pnl_cents"] == pytest.approx(
        res_before["realized_pnl_cents"] + res_before["unrealized_pnl_cents"], abs=1e-6
    )
    assert res_before["net_pnl_cents"] == pytest.approx(
        res_before["gross_pnl_cents"] - res_before["total_fees_cents"], abs=1e-6
    )

    trades_at_deadline = pd.DataFrame(
        [
            {"ts_ms": 1500, "ticker": "KX-SIM", "yes_price_cents": 50.0, "count": 10.0, "taker_side": "yes"},
            {"ts_ms": 2200, "ticker": "KX-SIM", "yes_price_cents": 43.0, "count": 5.0, "taker_side": "no"},
        ]
    )
    res_after = run_backtest(build_dataset_from_frames(book_df, trades_at_deadline, ticker="KX-SIM"), cfg)
    assert res_after["maker_fills"] == 0


# ---------------------------------------------------------------------------
# 4. End-to-End Phase 1 Parquet -> Phase 2 Rayon Parallel Parameter Sweep
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_end_to_end_parquet_recorder_to_rayon_parameter_sweep(tmp_path: Path):
    """
    Record live-shaped Kalshi book + public trades + Polymarket anchor ticks to real
    partitioned Parquet via Phase 1 `MarketDataRecorder`, load via `load_recorded_dataset`,
    and run a multi-core Rayon parameter sweep returning a comparative Pandas DataFrame.
    """
    ticker = "KXNFLGAME-26DEC14PITJAC-PIT"
    ts_counter = {"t": 1_765_700_000_000}

    def _clock() -> int:
        ts_counter["t"] += 500
        return ts_counter["t"]

    recorder = MarketDataRecorder(
        tickers=[ticker],
        output_dir=tmp_path,
        output_format="parquet",
        flush_rows=100,
        include_polymarket=True,
        clock_ms=_clock,
    )
    recorder.attach_polymarket_token(ticker, "poly-tok-sweep")

    # Initial calm book around 50c -> Bid ~47/48, Ask ~52/53
    await recorder.handle_kalshi_message(
        {
            "type": "orderbook_snapshot",
            "msg": {
                "market_ticker": ticker,
                "yes_dollars_fp": [["0.4900", "50.00"], ["0.4800", "50.00"]],
                "no_dollars_fp": [["0.4900", "50.00"], ["0.4800", "50.00"]],
            },
        }
    )
    # Second book tick activates pending quotes after cancel_latency_ms
    await recorder.handle_kalshi_message(
        {
            "type": "orderbook_delta",
            "msg": {"market_ticker": ticker, "side": "yes", "price_dollars": "0.4900", "delta_fp": "10.00"},
        }
    )
    # Trade-through down to 46c fills resting BID, then trade-through up to 55c fills resting ASK!
    await recorder.handle_kalshi_message(
        {
            "type": "trade",
            "msg": {
                "market_ticker": ticker,
                "trade_id": "tr-1",
                "yes_price_dollars": "0.4600",
                "count_fp": "5.00",
                "taker_side": "no",
            },
        }
    )
    await recorder.handle_kalshi_message(
        {
            "type": "orderbook_delta",
            "msg": {"market_ticker": ticker, "side": "no", "price_dollars": "0.4900", "delta_fp": "5.00"},
        }
    )
    # Divergent Polymarket tick (+4c above Kalshi) triggers polymarket_shield
    recorder.handle_polymarket_update(
        "poly-tok-sweep",
        top=PolymarketTopOfBook(
            token_id="poly-tok-sweep",
            best_bid_cents=53.5,
            best_bid_size=100.0,
            best_ask_cents=54.5,
            best_ask_size=100.0,
            updated_at=100.0,
        ),
    )
    await recorder.handle_kalshi_message(
        {
            "type": "trade",
            "msg": {
                "market_ticker": ticker,
                "trade_id": "tr-2",
                "yes_price_dollars": "0.5500",
                "count_fp": "5.00",
                "taker_side": "yes",
            },
        }
    )
    recorder.writer.flush_all()

    dataset = load_recorded_dataset(tmp_path, ticker)
    assert len(dataset) == 6

    grid = {
        "gamma": [1.0, 1.5],
        "min_dynamic_spread_cents": [4, 5, 6],
        "cancel_latency_ms": [0, 150],
    }
    assert len(expand_parameter_grid(grid)) == 12

    df = run_parameter_sweep(
        dataset,
        param_grid=grid,
        base_config={
            "order_size": 5,
            "post_fill_pause_seconds": 0.0,
            "polymarket_shield_enabled": True,
        },
    )
    assert isinstance(df, pd.DataFrame)
    assert len(df) == 12
    # Sorted descending by net_pnl_cents
    assert df["net_pnl_cents"].is_monotonic_decreasing
    # Financial accounting invariants hold on EVERY swept configuration
    for row in df.itertuples(index=False):
        assert row.net_pnl_cents == pytest.approx(row.realized_pnl_cents + row.unrealized_pnl_cents, abs=1e-6)
        assert row.net_pnl_cents == pytest.approx(row.gross_pnl_cents - row.total_fees_cents, abs=1e-6)
        assert row.total_fees_cents == pytest.approx(row.maker_fees_cents + row.taker_fees_cents, abs=1e-6)


# ---------------------------------------------------------------------------
# 5. PR #102 CodeRabbit Review Regression Tests
# ---------------------------------------------------------------------------


def test_loader_ignores_tmp_files_and_rejects_mixed_markets_when_ticker_omitted(tmp_path: Path):
    # Finding #1: .tmp-*.jsonl / .tmp-*.parquet files must be ignored by load_recorded_dataset
    part_dir = tmp_path / "date=2025-12-14" / "stream=trades"
    part_dir.mkdir(parents=True, exist_ok=True)
    (part_dir / ".tmp-uncommitted.jsonl").write_text("not valid json {{{", encoding="utf-8")
    (part_dir / "part-1765700000000-abc-00001.jsonl").write_text(
        '{"ts_ms":1765700000000,"ticker":"KX-ONLY","yes_price_cents":50.0,"count":2.0,"taker_side":"yes"}\n',
        encoding="utf-8",
    )
    ds = load_recorded_dataset(tmp_path, "KX-ONLY")
    assert len(ds) == 1

    # Finding #2: Mixed-market DataFrames with ticker=None must raise ValueError
    mixed_book = pd.DataFrame(
        [
            {"ts_ms": 1000, "ticker": "KX-A", "best_bid": 49.0, "best_bid_size": 10.0, "best_ask": 51.0, "best_ask_size": 10.0},
            {"ts_ms": 1100, "ticker": "KX-B", "best_bid": 30.0, "best_bid_size": 10.0, "best_ask": 32.0, "best_ask_size": 10.0},
        ]
    )
    with pytest.raises(ValueError, match="Mixed-market"):
        build_dataset_from_frames(mixed_book, None, ticker=None)

    # Single-market frame with ticker=None infers ticker cleanly
    single_book = mixed_book[mixed_book["ticker"] == "KX-A"]
    inferred = build_dataset_from_frames(single_book, None, ticker=None)
    assert inferred.ticker == "KX-A"
    assert len(inferred) == 1


def test_fractional_sub_unit_fills_skipped_and_ioc_hedge_capped_by_depth_with_drawdown():
    # Finding #3: 0.5-contract trade print must NOT be inflated to 1 contract
    book_df = pd.DataFrame(
        [
            {"ts_ms": 1000, "ticker": "KX-FRAC", "best_bid": 49.0, "best_bid_size": 50.0, "best_ask": 51.0, "best_ask_size": 50.0},
            {"ts_ms": 1100, "ticker": "KX-FRAC", "best_bid": 49.0, "best_bid_size": 50.0, "best_ask": 51.0, "best_ask_size": 50.0},
        ]
    )
    frac_trade = pd.DataFrame(
        [{"ts_ms": 1200, "ticker": "KX-FRAC", "yes_price_cents": 40.0, "count": 0.5, "taker_side": "no"}]
    )
    res_frac = run_backtest(
        build_dataset_from_frames(book_df, frac_trade, ticker="KX-FRAC"),
        {"cancel_latency_ms": 0, "min_dynamic_spread_cents": 4, "order_size": 5},
    )
    assert res_frac["total_fills"] == 0

    # Findings #4 & #5: IOC hedge capped at visible L1 depth (1 contract) + final-event drawdown recorded
    hedge_book = pd.DataFrame(
        [
            {"ts_ms": 1000, "ticker": "KX-HEDGE", "best_bid": 49.0, "best_bid_size": 50.0, "best_ask": 51.0, "best_ask_size": 50.0},
            # Thin best_bid (size 1.0) is live when the final trade triggers the IOC hedge at t=1200ms
            {"ts_ms": 1100, "ticker": "KX-HEDGE", "best_bid": 49.0, "best_bid_size": 1.0, "best_ask": 51.0, "best_ask_size": 50.0},
        ]
    )
    hedge_trade = pd.DataFrame(
        [{"ts_ms": 1200, "ticker": "KX-HEDGE", "yes_price_cents": 45.0, "count": 5.0, "taker_side": "no"}]
    )
    res_hedge = run_backtest(
        build_dataset_from_frames(hedge_book, hedge_trade, ticker="KX-HEDGE"),
        {
            "cancel_latency_ms": 0,
            "min_dynamic_spread_cents": 6,  # Bid=47c
            "order_size": 5,
            "max_hedge_inventory": 5,
            "post_fill_pause_seconds": 0.0,
        },
    )
    assert res_hedge["maker_fills"] == 1
    assert res_hedge["taker_fills"] == 1
    assert res_hedge["final_inventory"] == 4  # 5 bought - 1 sold (capped by best_bid_size=1.0)
    # Taker sell at 49c on 50c mid incurs spread + taker fee -> drawdown > 0 on final event
    assert res_hedge["max_drawdown_cents"] > 0.0


def test_pending_quote_reconciliation_and_activation_preservation():
    # Finding #6: Pending 49c replacement must be reconciled back to 47c when Polymarket anchor withdraws
    book_df = pd.DataFrame(
        [
            {"ts_ms": 1000, "ticker": "KX-PEND", "best_bid": 49.0, "best_bid_size": 50.0, "best_ask": 51.0, "best_ask_size": 50.0},
            {"ts_ms": 1150, "ticker": "KX-PEND", "best_bid": 49.0, "best_bid_size": 50.0, "best_ask": 51.0, "best_ask_size": 50.0},
            {"ts_ms": 1360, "ticker": "KX-PEND", "best_bid": 49.0, "best_bid_size": 50.0, "best_ask": 51.0, "best_ask_size": 50.0},
        ]
    )
    poly_df = pd.DataFrame(
        [
            # At 1200ms: high Polymarket shifts desired bid up to 49c (cancel & replace scheduled for 1350ms)
            {"ts_ms": 1200, "kalshi_ticker": "KX-PEND", "best_bid_cents": 59.5, "best_bid_size": 50.0, "best_ask_cents": 60.5, "best_ask_size": 50.0},
            # At 1250ms: Polymarket withdraws -> desired bid returns to 47c
            {"ts_ms": 1250, "kalshi_ticker": "KX-PEND", "best_bid_cents": None, "best_bid_size": 0.0, "best_ask_cents": None, "best_ask_size": 0.0},
        ]
    )
    # At 1355ms: trade prints at 48c (would fill stale 49c bid, must NOT fill reconciled 47c bid)
    trades_df = pd.DataFrame(
        [{"ts_ms": 1355, "ticker": "KX-PEND", "yes_price_cents": 48.0, "count": 5.0, "taker_side": "no"}]
    )
    res_reconcile = run_backtest(
        build_dataset_from_frames(book_df, trades_df, poly_df, ticker="KX-PEND"),
        {"cancel_latency_ms": 150, "min_dynamic_spread_cents": 5, "order_size": 5},
    )
    assert res_reconcile["total_fills"] == 0

    # Finding #7: Re-evaluating unchanged pending replacement at 1250ms must NOT defer 1350ms activation
    poly_steady = pd.DataFrame(
        [
            {"ts_ms": 1200, "kalshi_ticker": "KX-PEND", "best_bid_cents": 59.5, "best_bid_size": 50.0, "best_ask_cents": 60.5, "best_ask_size": 50.0},
            {"ts_ms": 1250, "kalshi_ticker": "KX-PEND", "best_bid_cents": 59.5, "best_bid_size": 50.0, "best_ask_cents": 60.5, "best_ask_size": 50.0},
        ]
    )
    # At 1355ms (after original 1350ms activation, before deferred 1400ms): 48c trade fills the 49c bid!
    res_preserved = run_backtest(
        build_dataset_from_frames(book_df, trades_df, poly_steady, ticker="KX-PEND"),
        {"cancel_latency_ms": 150, "min_dynamic_spread_cents": 5, "order_size": 5},
    )
    assert res_preserved["maker_fills"] == 1


def test_pyo3_boundary_rejects_unknown_config_keys_decreasing_ts_and_invalid_fifo_inputs():
    # Finding #9: Unknown strategy config key raises ValueError naming the typo
    book_df = pd.DataFrame(
        [{"ts_ms": 1000, "ticker": "KX-VAL", "best_bid": 49.0, "best_bid_size": 10.0, "best_ask": 51.0, "best_ask_size": 10.0}]
    )
    ds = build_dataset_from_frames(book_df, None, ticker="KX-VAL")
    with pytest.raises(ValueError, match="gamam"):
        run_backtest(ds, {"gamam": 1.5})
    with pytest.raises(ValueError, match="gamam"):
        run_parameter_sweep(ds, {"gamam": [1.0, 2.0]})

    # Finding #10: Decreasing timestamps rejected; equal timestamps accepted
    with pytest.raises(ValueError, match="non-decreasing"):
        kalshi_backtest_rs.run_replay_py(
            {},
            [1200, 1175],
            [0, 1],
            [49.0, float("nan")],
            [10.0, 0.0],
            [51.0, float("nan")],
            [10.0, 0.0],
            [float("nan"), 50.0],
            [0.0, 1.0],
            [0, 1],
        )

    # Finding #11: Non-finite mark price rejected
    with pytest.raises(ValueError, match="mark_price_cents"):
        kalshi_backtest_rs.simulate_fifo_fills([("buy", 1, 50.0, 1.0, True)], float("nan"))

    # Finding #12: Invalid FIFO fills rejected; valid 0-fee fill accepted
    with pytest.raises(ValueError, match="fee_cents"):
        kalshi_backtest_rs.simulate_fifo_fills([("buy", 1, 50.0, -1.0, True)], 50.0)
    with pytest.raises(ValueError, match="qty"):
        kalshi_backtest_rs.simulate_fifo_fills([("buy", 0, 50.0, 0.0, True)], 50.0)
    with pytest.raises(ValueError, match="price_cents"):
        kalshi_backtest_rs.simulate_fifo_fills([("buy", 1, float("nan"), 0.0, True)], 50.0)

    zero_fee = kalshi_backtest_rs.simulate_fifo_fills([("buy", 2, 50.0, 0.0, True)], 50.0)
    assert zero_fee["net_position"] == 2
    assert zero_fee["total_pnl_cents"] == pytest.approx(0.0)


# ---------------------------------------------------------------------------
# 6. Droplet Recorder Sidecar Config & Sweep CLI Tests
# ---------------------------------------------------------------------------


def test_docker_compose_and_dockerfile_configure_read_only_recorder_sidecar():
    repo_root = Path(__file__).resolve().parents[2]
    compose_text = (repo_root / "docker-compose.yml").read_text(encoding="utf-8")
    dockerfile_text = (repo_root / "Dockerfile").read_text(encoding="utf-8")

    # Dockerfile must prepare /var/lib/kalshi-recorded-data owned by non-root trader user
    assert "mkdir -p /var/lib/kalshi-recorded-data && chown trader:trader /var/lib/kalshi-recorded-data" in dockerfile_text

    # docker-compose.yml must configure read-only kalshi-recorder with JSONL output & disabled healthcheck
    assert "container_name: kalshi-recorder" in compose_text
    assert "scripts/record_market_data.py" in compose_text
    assert '"jsonl"' in compose_text
    assert "disable: true" in compose_text
    assert "recorded_data:/var/lib/kalshi-recorded-data" in compose_text


def test_run_backtest_sweep_cli_lists_tickers_runs_sweep_and_exports_csv(tmp_path: Path):
    from scripts.run_backtest_sweep import discover_recorded_tickers, main as sweep_main

    book_dir = tmp_path / "date=2026-12-14" / "stream=book"
    trade_dir = tmp_path / "date=2026-12-14" / "stream=trades"
    book_dir.mkdir(parents=True, exist_ok=True)
    trade_dir.mkdir(parents=True, exist_ok=True)

    (book_dir / "part-1765700000000-abc-00001.jsonl").write_text(
        '{"ts_ms":1765700000000,"ticker":"KX-CLI","best_bid":49.0,"best_bid_size":50.0,"best_ask":51.0,"best_ask_size":50.0}\n'
        '{"ts_ms":1765700000500,"ticker":"KX-CLI","best_bid":49.0,"best_bid_size":50.0,"best_ask":51.0,"best_ask_size":50.0}\n',
        encoding="utf-8",
    )
    (trade_dir / "part-1765700001000-abc-00001.jsonl").write_text(
        '{"ts_ms":1765700001000,"ticker":"KX-CLI","yes_price_cents":45.0,"count":5.0,"taker_side":"no"}\n',
        encoding="utf-8",
    )

    assert discover_recorded_tickers(tmp_path) == ["KX-CLI"]
    assert sweep_main(["--data-dir", str(tmp_path), "--list-tickers"]) == 0

    csv_out = tmp_path / "out" / "sweep.csv"
    rc = sweep_main(
        [
            "--data-dir",
            str(tmp_path),
            "--gamma",
            "1.0,1.5",
            "--min-spread",
            "4,5",
            "--cancel-latency-ms",
            "0",
            "--csv-out",
            str(csv_out),
        ]
    )
    assert rc == 0
    assert csv_out.exists()
    df = pd.read_csv(csv_out)
    assert len(df) == 4
    assert "net_pnl_cents" in df.columns
