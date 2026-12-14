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
    fee_rates = [DEFAULT_KALSHI_FEE_RATE, DEFAULT_KALSHI_MAKER_FEE_RATE]

    for px in prices:
        for rate in fee_rates:
            py_fee = py_calculate_fee_cents(px, fee_rate=rate)
            rs_fee = kalshi_backtest_rs.calculate_fee_cents(px, rate)
            assert rs_fee == pytest.approx(py_fee, abs=1e-9), f"Fee mismatch at px={px}, rate={rate}"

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
    book_df = pd.DataFrame(
        [
            {"ts_ms": 1000, "ticker": "KX-SIM", "best_bid": 49.0, "best_bid_size": 50.0, "best_ask": 51.0, "best_ask_size": 50.0},
            {"ts_ms": 1300, "ticker": "KX-SIM", "best_bid": 49.0, "best_bid_size": 50.0, "best_ask": 51.0, "best_ask_size": 50.0},
            # Fast 5c crash triggers price_velocity safeguard at t=2000ms
            {"ts_ms": 2000, "ticker": "KX-SIM", "best_bid": 44.0, "best_bid_size": 50.0, "best_ask": 46.0, "best_ask_size": 50.0},
            {"ts_ms": 2500, "ticker": "KX-SIM", "best_bid": 44.0, "best_bid_size": 50.0, "best_ask": 46.0, "best_ask_size": 50.0},
        ]
    )
    trades_df = pd.DataFrame(
        [
            # Midpoint trade at t=1500ms must NOT fill under strict trade-through
            {"ts_ms": 1500, "ticker": "KX-SIM", "yes_price_cents": 50.0, "count": 10.0, "taker_side": "yes"},
            # Adverse trade at t=2100ms (100ms after velocity crash)
            {"ts_ms": 2100, "ticker": "KX-SIM", "yes_price_cents": 45.0, "count": 5.0, "taker_side": "no"},
        ]
    )
    ds = build_dataset_from_frames(book_df, trades_df, ticker="KX-SIM")

    res_latency = run_backtest(
        ds,
        {
            "min_dynamic_spread_cents": 4,
            "order_size": 5,
            "cancel_latency_ms": 200,
            "require_trade_through": True,
            "price_velocity_threshold_cents": 4.0,
        },
    )
    assert res_latency["maker_fills"] >= 1
    assert res_latency["net_pnl_cents"] == pytest.approx(
        res_latency["realized_pnl_cents"] + res_latency["unrealized_pnl_cents"], abs=1e-6
    )
    assert res_latency["net_pnl_cents"] == pytest.approx(
        res_latency["gross_pnl_cents"] - res_latency["total_fees_cents"], abs=1e-6
    )
    assert res_latency["safeguard_counts"].get("price_velocity", 0) >= 1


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
