"""
Python / Pandas Orchestration & Parameter Sweep Runner (Issue #86 — Phase 2).

Loads partitioned Parquet (or JSONL) market-data datasets produced by Phase 1
(`backtest/recorder.py`), merges Kalshi book, Kalshi public trade, and optional
Polymarket anchor streams chronologically, and invokes the compiled Rust
(`kalshi_backtest_rs`, PyO3 + Rayon) replay kernel across parameter grids.
"""

import itertools
import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

import numpy as np
import pandas as pd

EVENT_BOOK = 0
EVENT_TRADE = 1
EVENT_POLYMARKET = 2


@dataclass
class ReplayDataset:
    """Chronologically merged typed event columns ready for zero-overhead Rust replay."""

    ticker: str
    ts_ms: List[int]
    kind: List[int]
    bid_px: List[float]
    bid_sz: List[float]
    ask_px: List[float]
    ask_sz: List[float]
    trade_px: List[float]
    trade_qty: List[float]
    taker_side: List[int]

    def __len__(self) -> int:
        return len(self.ts_ms)


def _import_rust_engine() -> Any:
    try:
        import kalshi_backtest_rs  # type: ignore[import-not-found]

        return kalshi_backtest_rs
    except ImportError as exc:
        raise ImportError(
            "Rust backtest extension 'kalshi_backtest_rs' is not installed. "
            "Build it with: maturin develop --release --manifest-path rust/kalshi_backtest/Cargo.toml"
        ) from exc


def _read_stream_frames(data_dir: Path, stream: str) -> pd.DataFrame:
    root = Path(data_dir)
    parquet_files = sorted(root.glob(f"date=*/stream={stream}/part-*.parquet"))
    jsonl_files = sorted(root.glob(f"date=*/stream={stream}/part-*.jsonl"))

    frames: List[pd.DataFrame] = []
    for path in parquet_files:
        frames.append(pd.read_parquet(path))
    for path in jsonl_files:
        rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
        if rows:
            frames.append(pd.DataFrame(rows))

    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def _to_float_or_nan(val: Any) -> float:
    if val is None or (isinstance(val, float) and math.isnan(val)):
        return float("nan")
    try:
        f = float(val)
        return f if math.isfinite(f) else float("nan")
    except (TypeError, ValueError):
        return float("nan")


def _to_nonneg_float(val: Any) -> float:
    f = _to_float_or_nan(val)
    return f if math.isfinite(f) and f >= 0.0 else 0.0


def build_dataset_from_frames(
    book_df: Optional[pd.DataFrame],
    trades_df: Optional[pd.DataFrame],
    polymarket_df: Optional[pd.DataFrame] = None,
    ticker: Optional[str] = None,
) -> ReplayDataset:
    """
    Merge book, trades, and optional Polymarket DataFrames into a chronologically
    ordered `ReplayDataset` for a single Kalshi ticker.

    When ``ticker`` is omitted, infers the single unique ticker across all non-empty
    frames and raises ``ValueError`` if multiple distinct tickers are present.
    """
    resolved_ticker = ticker.strip() if isinstance(ticker, str) and ticker.strip() else None
    if resolved_ticker is None:
        observed_tickers: set[str] = set()
        for frame, col in ((book_df, "ticker"), (trades_df, "ticker"), (polymarket_df, "kalshi_ticker")):
            if frame is not None and not frame.empty and col in frame.columns:
                vals = {str(v).strip() for v in frame[col].dropna().unique() if str(v).strip()}
                observed_tickers.update(vals)
        if len(observed_tickers) > 1:
            raise ValueError(
                f"Mixed-market frames detected ({sorted(observed_tickers)}); "
                "pass an explicit `ticker` to build_dataset_from_frames()."
            )
        if len(observed_tickers) == 1:
            resolved_ticker = next(iter(observed_tickers))

    records: List[tuple] = []

    if book_df is not None and not book_df.empty:
        df = book_df if resolved_ticker is None else book_df[book_df["ticker"] == resolved_ticker]
        for row in df.itertuples(index=False):
            ts_ms = int(getattr(row, "ts_ms"))
            records.append(
                (
                    ts_ms,
                    0,  # book priority before trade at identical ts_ms
                    EVENT_BOOK,
                    _to_float_or_nan(getattr(row, "best_bid", None)),
                    _to_nonneg_float(getattr(row, "best_bid_size", 0.0)),
                    _to_float_or_nan(getattr(row, "best_ask", None)),
                    _to_nonneg_float(getattr(row, "best_ask_size", 0.0)),
                    float("nan"),
                    0.0,
                    0,
                )
            )

    if polymarket_df is not None and not polymarket_df.empty:
        df = polymarket_df if resolved_ticker is None else polymarket_df[polymarket_df["kalshi_ticker"] == resolved_ticker]
        for row in df.itertuples(index=False):
            ts_ms = int(getattr(row, "ts_ms"))
            records.append(
                (
                    ts_ms,
                    1,
                    EVENT_POLYMARKET,
                    _to_float_or_nan(getattr(row, "best_bid_cents", None)),
                    _to_nonneg_float(getattr(row, "best_bid_size", 0.0)),
                    _to_float_or_nan(getattr(row, "best_ask_cents", None)),
                    _to_nonneg_float(getattr(row, "best_ask_size", 0.0)),
                    float("nan"),
                    0.0,
                    0,
                )
            )

    if trades_df is not None and not trades_df.empty:
        df = trades_df if resolved_ticker is None else trades_df[trades_df["ticker"] == resolved_ticker]
        for row in df.itertuples(index=False):
            ts_ms = int(getattr(row, "ts_ms"))
            raw_side = str(getattr(row, "taker_side", "") or "").strip().lower()
            side_code = 1 if raw_side == "yes" else (-1 if raw_side == "no" else 0)
            records.append(
                (
                    ts_ms,
                    2,  # trades evaluated after book/anchor updates at same ts_ms
                    EVENT_TRADE,
                    float("nan"),
                    0.0,
                    float("nan"),
                    0.0,
                    _to_float_or_nan(getattr(row, "yes_price_cents", None)),
                    _to_nonneg_float(getattr(row, "count", 0.0)),
                    side_code,
                )
            )

    # Stable chronological sort by (ts_ms, stream_priority)
    records.sort(key=lambda r: (r[0], r[1]))

    return ReplayDataset(
        ticker=resolved_ticker or "",
        ts_ms=[r[0] for r in records],
        kind=[r[2] for r in records],
        bid_px=[r[3] for r in records],
        bid_sz=[r[4] for r in records],
        ask_px=[r[5] for r in records],
        ask_sz=[r[6] for r in records],
        trade_px=[r[7] for r in records],
        trade_qty=[r[8] for r in records],
        taker_side=[r[9] for r in records],
    )


def load_recorded_dataset(data_dir: Path, ticker: str) -> ReplayDataset:
    """Load partitioned Parquet/JSONL streams from `data_dir` for `ticker`."""
    book_df = _read_stream_frames(data_dir, "book")
    trades_df = _read_stream_frames(data_dir, "trades")
    poly_df = _read_stream_frames(data_dir, "polymarket")
    return build_dataset_from_frames(book_df, trades_df, poly_df, ticker=ticker)


def expand_parameter_grid(
    param_grid: Dict[str, Sequence[Any]],
    base_config: Optional[Dict[str, Any]] = None,
) -> List[Dict[str, Any]]:
    """Expand a parameter grid dictionary into a list of full strategy config dicts."""
    base = dict(base_config or {})
    if not param_grid:
        return [base]

    keys = list(param_grid.keys())
    value_lists: List[List[Any]] = []
    for k in keys:
        vals = list(param_grid[k])
        if not vals:
            raise ValueError(f"Parameter grid entry {k!r} must contain at least one value.")
        value_lists.append(vals)

    configs: List[Dict[str, Any]] = []
    for combo in itertools.product(*value_lists):
        cfg = dict(base)
        for k, v in zip(keys, combo):
            cfg[k] = v
        configs.append(cfg)
    return configs


def run_backtest(
    dataset: ReplayDataset,
    config: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Run a single event-driven replay in Rust and return the metrics dictionary."""
    rs = _import_rust_engine()
    return rs.run_replay_py(
        dict(config or {}),
        dataset.ts_ms,
        dataset.kind,
        dataset.bid_px,
        dataset.bid_sz,
        dataset.ask_px,
        dataset.ask_sz,
        dataset.trade_px,
        dataset.trade_qty,
        dataset.taker_side,
    )


def run_parameter_sweep(
    dataset: ReplayDataset,
    param_grid: Dict[str, Sequence[Any]],
    base_config: Optional[Dict[str, Any]] = None,
) -> pd.DataFrame:
    """
    Execute a multi-core parameter grid sweep in Rust (via Rayon outside the GIL)
    and return a comparative Pandas DataFrame sorted by `net_pnl_cents` descending.
    """
    rs = _import_rust_engine()
    configs = expand_parameter_grid(param_grid, base_config=base_config)
    raw_results = rs.run_parameter_sweep(
        configs,
        dataset.ts_ms,
        dataset.kind,
        dataset.bid_px,
        dataset.bid_sz,
        dataset.ask_px,
        dataset.ask_sz,
        dataset.trade_px,
        dataset.trade_qty,
        dataset.taker_side,
    )

    rows: List[Dict[str, Any]] = []
    for cfg, res in zip(configs, raw_results):
        row: Dict[str, Any] = {}
        for k in param_grid.keys():
            row[k] = cfg[k]
        sg_counts = res.get("safeguard_counts") or {}
        for mk, mv in res.items():
            if mk == "safeguard_counts":
                continue
            row[mk] = mv
        row["total_safeguard_triggers"] = int(sum(sg_counts.values()))
        for sg_name, sg_val in sg_counts.items():
            row[f"sg_{sg_name}"] = int(sg_val)
        rows.append(row)

    df = pd.DataFrame(rows)
    if not df.empty:
        # Fill missing safeguard columns with 0 for clean numeric comparisons
        for col in df.columns:
            if col.startswith("sg_"):
                df[col] = df[col].fillna(0).astype(np.int64)
        df = df.sort_values(by="net_pnl_cents", ascending=False, kind="mergesort").reset_index(drop=True)
    return df
