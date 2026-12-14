#!/usr/bin/env python3
"""
Rust (PyO3 + Rayon) Backtest Parameter Sweep CLI (Issue #86).

Loads recorded partitioned Parquet or JSONL market data (captured locally or copied
from the droplet's `kalshi-recorder` sidecar), runs a multi-core parameter grid
sweep via `kalshi_backtest_rs`, prints the top configurations, and optionally
exports the full comparative Pandas DataFrame to CSV.

Examples:
    # List recorded tickers in ./recorded_data
    .venv/bin/python scripts/run_backtest_sweep.py --data-dir recorded_data --list-tickers

    # Run a multi-core Rust sweep on a recorded game
    .venv/bin/python scripts/run_backtest_sweep.py \\
        --data-dir recorded_data \\
        --ticker KXNFLGAME-26DEC14PITJAC-PIT \\
        --gamma 1.0,1.5,2.0 \\
        --min-spread 4,5,6 \\
        --cancel-latency-ms 0,150,300 \\
        --csv-out sweep_results.csv
"""

import argparse
import math
import sys
from pathlib import Path
from typing import Dict, List, Optional, Sequence

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from backtest.sweep import _read_stream_frames, load_recorded_dataset, run_parameter_sweep


def _parse_float_list(raw: str, *, allow_zero: bool = False) -> List[float]:
    vals: List[float] = []
    for part in raw.split(","):
        text = part.strip()
        if not text:
            continue
        try:
            v = float(text)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(f"Expected comma-separated floats, got {raw!r}") from exc
        if not math.isfinite(v) or (v < 0.0 if allow_zero else v <= 0.0):
            raise argparse.ArgumentTypeError(f"Invalid numeric value {v!r} in {raw!r}")
        vals.append(v)
    if not vals:
        raise argparse.ArgumentTypeError(f"At least one value is required, got {raw!r}")
    return vals


def _parse_int_list(raw: str, *, allow_zero: bool = False) -> List[int]:
    vals: List[int] = []
    for part in raw.split(","):
        text = part.strip()
        if not text:
            continue
        try:
            v = int(text)
        except ValueError as exc:
            raise argparse.ArgumentTypeError(f"Expected comma-separated integers, got {raw!r}") from exc
        if v < 0 if allow_zero else v <= 0:
            raise argparse.ArgumentTypeError(f"Invalid integer value {v!r} in {raw!r}")
        vals.append(v)
    if not vals:
        raise argparse.ArgumentTypeError(f"At least one integer is required, got {raw!r}")
    return vals


def _positive_int(raw: str) -> int:
    try:
        v = int(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected positive integer, got {raw!r}") from exc
    if v <= 0:
        raise argparse.ArgumentTypeError(f"Expected positive integer, got {raw!r}")
    return v


def _nonneg_float(raw: str) -> float:
    try:
        v = float(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected non-negative float, got {raw!r}") from exc
    if not math.isfinite(v) or v < 0.0:
        raise argparse.ArgumentTypeError(f"Expected non-negative finite float, got {raw!r}")
    return v


def discover_recorded_tickers(data_dir: Path) -> List[str]:
    """Return sorted unique Kalshi tickers found across recorded book/trades streams."""
    tickers: set[str] = set()
    for stream in ("book", "trades"):
        df = _read_stream_frames(data_dir, stream)
        if not df.empty and "ticker" in df.columns:
            tickers.update(str(v).strip() for v in df["ticker"].dropna().unique() if str(v).strip())
    return sorted(tickers)


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run a multi-core Rust (PyO3 + Rayon) parameter sweep over recorded Kalshi market data."
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("recorded_data"),
        help="Root directory of partitioned Parquet/JSONL market data (default: recorded_data).",
    )
    parser.add_argument(
        "--ticker",
        type=str,
        default="",
        help="Kalshi market ticker to replay. If omitted and only one ticker exists in --data-dir, selects it automatically.",
    )
    parser.add_argument(
        "--list-tickers",
        action="store_true",
        help="List all Kalshi tickers found in --data-dir and exit.",
    )
    parser.add_argument(
        "--gamma",
        type=lambda s: _parse_float_list(s, allow_zero=False),
        default=[1.0, 1.5, 2.0],
        help="Comma-separated RISK_GAMMA values (default: 1.0,1.5,2.0).",
    )
    parser.add_argument(
        "--min-spread",
        type=lambda s: _parse_int_list(s, allow_zero=False),
        default=[4, 5, 6],
        help="Comma-separated MIN_DYNAMIC_SPREAD_CENTS values (default: 4,5,6).",
    )
    parser.add_argument(
        "--cancel-latency-ms",
        type=lambda s: _parse_int_list(s, allow_zero=True),
        default=[0, 150, 300],
        help="Comma-separated simulated cancel/replace latency values in ms (default: 0,150,300).",
    )
    parser.add_argument(
        "--max-pos",
        type=lambda s: _parse_int_list(s, allow_zero=True),
        default=[10],
        help="Comma-separated MAX_POSITION_CONTRACTS values (default: 10).",
    )
    parser.add_argument(
        "--shield-pull",
        type=lambda s: _parse_float_list(s, allow_zero=False),
        default=[3.0],
        help="Comma-separated POLYMARKET_SHIELD_PULL_CENTS values (default: 3.0).",
    )
    parser.add_argument(
        "--order-size",
        type=_positive_int,
        default=5,
        help="Base contract order size (default: 5).",
    )
    parser.add_argument(
        "--post-fill-pause",
        type=_nonneg_float,
        default=12.0,
        help="Post-fill adverse-selection pause in seconds (default: 12.0).",
    )
    parser.add_argument(
        "--top",
        type=_positive_int,
        default=15,
        help="Number of top configurations to print (default: 15).",
    )
    parser.add_argument(
        "--csv-out",
        type=Path,
        default=None,
        help="Optional CSV path to write full sweep results.",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    available = discover_recorded_tickers(args.data_dir)

    if args.list_tickers:
        if not available:
            print(f"No recorded tickers found in {args.data_dir}")
            return 1
        for t in available:
            print(t)
        return 0

    ticker = args.ticker.strip()
    if not ticker:
        if len(available) == 1:
            ticker = available[0]
        elif not available:
            print(f"Error: no recorded market data found in {args.data_dir}", file=sys.stderr)
            return 1
        else:
            print(
                f"Error: multiple tickers found in {args.data_dir}; pass --ticker from: {', '.join(available)}",
                file=sys.stderr,
            )
            return 1

    dataset = load_recorded_dataset(args.data_dir, ticker)
    if len(dataset) == 0:
        print(f"Error: 0 events found for ticker {ticker} in {args.data_dir}", file=sys.stderr)
        return 1

    param_grid: Dict[str, Sequence[object]] = {
        "gamma": args.gamma,
        "min_dynamic_spread_cents": args.min_spread,
        "cancel_latency_ms": args.cancel_latency_ms,
        "max_position_contracts": args.max_pos,
        "polymarket_shield_pull_cents": args.shield_pull,
    }
    base_config = {
        "order_size": args.order_size,
        "post_fill_pause_seconds": args.post_fill_pause,
    }

    df = run_parameter_sweep(dataset, param_grid=param_grid, base_config=base_config)
    display_cols = [
        c
        for c in (
            "gamma",
            "min_dynamic_spread_cents",
            "cancel_latency_ms",
            "max_position_contracts",
            "polymarket_shield_pull_cents",
            "net_pnl_cents",
            "gross_pnl_cents",
            "total_fees_cents",
            "total_fills",
            "win_rate",
            "max_abs_inventory",
            "max_drawdown_cents",
            "total_safeguard_triggers",
        )
        if c in df.columns
    ]
    print(f"Ticker: {ticker} | Events: {len(dataset)} | Configs Swept: {len(df)}")
    print(df[display_cols].head(args.top).to_string(index=False))

    if args.csv_out is not None:
        args.csv_out.parent.mkdir(parents=True, exist_ok=True)
        df.to_csv(args.csv_out, index=False)
        print(f"Saved full sweep results ({len(df)} rows) -> {args.csv_out}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
