#!/usr/bin/env python3
"""
Passive Read-Only Market Data Recorder CLI (Issue #86 — Phase 1).

Captures live Kalshi L2 orderbook updates, public trades, and optional Polymarket
anchor ticks into partitioned Parquet (or JSONL) datasets for offline replay
backtesting. Never initializes OrderManager or places exchange orders.

Examples:
    # Auto-discover top 5 active sports markets and record with Polymarket anchors
    python scripts/record_market_data.py --max-markets 5 --include-polymarket

    # Record specific tickers for 1 hour to ./recorded_data
    python scripts/record_market_data.py \\
        --tickers KXNFLGAME-26DEC14PITJAC-PIT,KXNBAGAME-26DEC14LALBOS-LAL \\
        --duration-seconds 3600 \\
        --output-dir recorded_data
"""

import argparse
import asyncio
import logging
import math
import os
import signal
import sys
from pathlib import Path
from typing import List, Optional, Sequence

# Ensure repository root is importable when invoked as `python scripts/record_market_data.py`
_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

from backtest.recorder import MarketDataRecorder

logger = logging.getLogger("RecordMarketDataCLI")


def _positive_finite_float(raw: str) -> float:
    try:
        val = float(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected a finite positive number, got {raw!r}") from exc
    if not math.isfinite(val) or val <= 0.0:
        raise argparse.ArgumentTypeError(f"Expected a finite positive number, got {raw!r}")
    return val


def _positive_int(raw: str) -> int:
    try:
        val = int(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected a positive integer, got {raw!r}") from exc
    if val <= 0:
        raise argparse.ArgumentTypeError(f"Expected a positive integer, got {raw!r}")
    return val


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Read-only Kalshi (+ optional Polymarket) market data recorder for offline backtesting."
    )
    parser.add_argument(
        "--tickers",
        type=str,
        default="",
        help="Comma-separated Kalshi market tickers to record. If omitted, auto-discovers active sports markets.",
    )
    parser.add_argument(
        "--max-markets",
        type=_positive_int,
        default=5,
        help="Number of top active markets to discover when --tickers is not provided (default: 5).",
    )
    parser.add_argument(
        "--target",
        type=str,
        default="",
        help="Optional target preference for market discovery (e.g. NBA, NFL, MLB).",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("recorded_data"),
        help="Root output directory for partitioned dataset files (default: recorded_data).",
    )
    parser.add_argument(
        "--format",
        dest="output_format",
        choices=("parquet", "jsonl"),
        default="parquet",
        help="Output file format (default: parquet; requires pyarrow via `pip install -e '.[backtest]'`).",
    )
    parser.add_argument(
        "--flush-rows",
        type=_positive_int,
        default=2000,
        help="Flush a stream buffer to disk after this many rows (default: 2000).",
    )
    parser.add_argument(
        "--flush-interval",
        type=_positive_finite_float,
        default=60.0,
        help="Periodic flush interval in seconds (default: 60.0).",
    )
    parser.add_argument(
        "--duration-seconds",
        type=_positive_finite_float,
        default=None,
        help="Optional maximum recording duration in seconds (finite > 0). Omit to record until SIGINT/SIGTERM.",
    )
    parser.add_argument(
        "--include-polymarket",
        action="store_true",
        help="Also discover and record synchronized Polymarket CLOB top-of-book ticks.",
    )
    parser.add_argument(
        "--include-polymarket-us",
        action="store_true",
        help="Also pair Kalshi markets with Polymarket US and shadow-log cross-venue spreads/arb edges.",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        default="INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR"),
        help="Logging verbosity (default: INFO).",
    )
    return parser.parse_args(argv)


async def resolve_tickers(args: argparse.Namespace) -> List[str]:
    explicit = [t.strip() for t in (args.tickers or "").split(",") if t.strip()]
    if explicit:
        return list(dict.fromkeys(explicit))

    from utils.market_discovery import discover_active_markets_async

    target_pref = (args.target or "").strip() or os.environ.get("TARGET_PREFERENCE", "").strip()
    discovered = await discover_active_markets_async(
        max_markets=max(1, int(args.max_markets)),
        target_preference=target_pref,
    )
    return list(dict.fromkeys(discovered))


async def run_cli(args: argparse.Namespace) -> int:
    tickers = await resolve_tickers(args)
    if not tickers:
        logger.error("No active Kalshi tickers resolved for recording. Exiting.")
        return 1

    recorder = MarketDataRecorder(
        tickers=tickers,
        output_dir=args.output_dir,
        output_format=args.output_format,
        flush_rows=args.flush_rows,
        flush_interval_seconds=args.flush_interval,
        include_polymarket=args.include_polymarket,
        include_polymarket_us=args.include_polymarket_us,
    )

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, recorder.stop)
        except NotImplementedError:
            # Fallback for platforms/event loops without signal handler support
            pass

    await recorder.run(duration_seconds=args.duration_seconds)
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level, logging.INFO),
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    )
    try:
        return asyncio.run(run_cli(args))
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
