#!/usr/bin/env python3
"""
Cross-Venue Spread & Arbitrage Shadow Analyzer (Kalshi <-> Polymarket US).

Reads partitioned `stream=cross_venue` JSONL (or Parquet) files produced by
`kalshi-recorder --include-polymarket-us` and reports empirical statistics for:
  1. Pure Cross-Venue Arbitrage (Taker-Taker net of fees)
  2. Hedged Market Making: Make Kalshi / Hedge Taker Polymarket US
  3. Hedged Market Making: Make Polymarket US (0c maker fee) / Hedge Taker Kalshi
  4. Midpoint basis divergence |PM_mid - K_mid|

Examples:
    python scripts/analyze_cross_venue_spreads.py --data-dir /var/lib/kalshi-recorded-data
    python scripts/analyze_cross_venue_spreads.py --data-dir recorded_data --date 2026-12-27 --json
"""

from __future__ import annotations

import argparse
import json
import math
from pathlib import Path
import sys
from typing import Any, Dict, Iterable, List, Optional, Sequence

_REPO_ROOT = Path(__file__).resolve().parents[1]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


def _percentile(sorted_vals: Sequence[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    if len(sorted_vals) == 1:
        return float(sorted_vals[0])
    rank = (pct / 100.0) * (len(sorted_vals) - 1)
    lo = math.floor(rank)
    hi = min(len(sorted_vals) - 1, lo + 1)
    frac = rank - lo
    return round(sorted_vals[lo] + frac * (sorted_vals[hi] - sorted_vals[lo]), 4)


def load_cross_venue_rows(
    data_dir: Path,
    *,
    date_filter: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Loads all `stream=cross_venue` rows from JSONL (and Parquet if present) partitions."""
    root = Path(data_dir)
    if not root.exists():
        return []

    date_glob = f"date={date_filter}" if date_filter else "date=*"
    rows: List[Dict[str, Any]] = []
    for stream_dir in sorted(root.glob(f"{date_glob}/stream=cross_venue")):
        for path in sorted(stream_dir.iterdir()):
            if not path.is_file() or path.name.startswith("."):
                continue
            if path.suffix == ".jsonl":
                try:
                    with path.open("r", encoding="utf-8") as fh:
                        for line_no, line in enumerate(fh, start=1):
                            text = line.strip()
                            if not text:
                                continue
                            try:
                                rec = json.loads(text)
                            except json.JSONDecodeError as exc:
                                raise RuntimeError(
                                    f"Corrupt JSONL in {path} at line {line_no}: {exc}"
                                ) from exc
                            if isinstance(rec, dict):
                                rows.append(rec)
                except OSError as exc:
                    raise RuntimeError(f"Failed to read JSONL partition {path}: {exc}") from exc
            elif path.suffix == ".parquet":
                try:
                    import pyarrow.parquet as pq  # type: ignore[import-untyped]
                except ImportError as exc:
                    raise RuntimeError(
                        f"Cannot read Parquet partition {path}: pyarrow is not installed. "
                        "Install backtest extras with `pip install -e '.[backtest]'`."
                    ) from exc
                try:
                    table = pq.read_table(path)
                    rows.extend(table.to_pylist())
                except Exception as exc:
                    raise RuntimeError(f"Failed to read Parquet partition {path}: {exc}") from exc
    rows.sort(key=lambda r: int(r.get("ts_ms") or 0))
    return rows


def summarize_rows(rows: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    """Computes aggregate and per-market cross-venue spread and net-edge statistics."""
    row_list = list(rows)
    if not row_list:
        return {
            "total_snapshots": 0,
            "markets": {},
            "overall": None,
        }

    def _agg(group: List[Dict[str, Any]]) -> Dict[str, Any]:
        n = len(group)
        ts_vals = [int(r.get("ts_ms") or 0) for r in group]
        span_min = round(max(0, max(ts_vals) - min(ts_vals)) / 60000.0, 2) if n >= 2 else 0.0

        abs_diffs = sorted(abs(float(r.get("mid_diff_cents") or 0.0)) for r in group)
        k_spreads = sorted(float(r.get("k_spread") or 0.0) for r in group)
        pm_spreads = sorted(float(r.get("pm_spread") or 0.0) for r in group)

        taker_arb = [float(r.get("best_taker_arb_net") or 0.0) for r in group]
        make_k = [float(r.get("best_make_k_hedge_pm_net") or 0.0) for r in group]
        make_pm = [float(r.get("best_make_pm_hedge_k_net") or 0.0) for r in group]

        def _edge_stats(vals: List[float]) -> Dict[str, Any]:
            pos = sum(1 for v in vals if v > 0.0)
            ge_1c = sum(1 for v in vals if v >= 1.0)
            return {
                "pos_count": pos,
                "pos_pct": round(100.0 * pos / n, 2),
                "ge_1c_count": ge_1c,
                "ge_1c_pct": round(100.0 * ge_1c / n, 2),
                "max_cents": round(max(vals), 4),
                "p95_cents": _percentile(sorted(vals), 95.0),
            }

        return {
            "snapshots": n,
            "span_minutes": span_min,
            "k_spread_median_cents": _percentile(k_spreads, 50.0),
            "pm_spread_median_cents": _percentile(pm_spreads, 50.0),
            "abs_mid_diff_mean_cents": round(sum(abs_diffs) / n, 4),
            "abs_mid_diff_median_cents": _percentile(abs_diffs, 50.0),
            "abs_mid_diff_p90_cents": _percentile(abs_diffs, 90.0),
            "abs_mid_diff_p99_cents": _percentile(abs_diffs, 99.0),
            "pure_taker_arb": _edge_stats(taker_arb),
            "make_kalshi_hedge_pm": _edge_stats(make_k),
            "make_pm_hedge_kalshi": _edge_stats(make_pm),
        }

    by_market: Dict[str, List[Dict[str, Any]]] = {}
    for r in row_list:
        key = f"{r.get('kalshi_ticker', '?')} <-> {r.get('pm_slug', '?')}"
        by_market.setdefault(key, []).append(r)

    return {
        "total_snapshots": len(row_list),
        "overall": _agg(row_list),
        "markets": {k: _agg(v) for k, v in sorted(by_market.items())},
    }


def format_report(summary: Dict[str, Any]) -> str:
    if summary["total_snapshots"] == 0 or summary["overall"] is None:
        return "No cross-venue shadow snapshots found."

    ov = summary["overall"]
    lines = [
        "=== Kalshi <-> Polymarket US Cross-Venue Shadow Report ===",
        f"Total Fresh Paired Snapshots: {ov['snapshots']} ({ov['span_minutes']} min span across {len(summary['markets'])} pair(s))",
        f"Median Spreads: Kalshi={ov['k_spread_median_cents']:.2f}c | Polymarket US={ov['pm_spread_median_cents']:.2f}c",
        (
            f"Basis |PM_mid - K_mid|: mean={ov['abs_mid_diff_mean_cents']:.2f}c | "
            f"median={ov['abs_mid_diff_median_cents']:.2f}c | "
            f"p90={ov['abs_mid_diff_p90_cents']:.2f}c | p99={ov['abs_mid_diff_p99_cents']:.2f}c"
        ),
        "",
        "Net-of-Fee Edge Opportunities (Kalshi taker=0.07/maker=0.0175, PM-US API taker=0.0695/maker=0):",
        (
            f"  1. Pure Taker-Taker Arb:       >0c: {ov['pure_taker_arb']['pos_count']} ({ov['pure_taker_arb']['pos_pct']}%) | "
            f">=1c: {ov['pure_taker_arb']['ge_1c_count']} ({ov['pure_taker_arb']['ge_1c_pct']}%) | "
            f"max={ov['pure_taker_arb']['max_cents']:+.2f}c"
        ),
        (
            f"  2. Make Kalshi / Hedge PM-US:  >0c: {ov['make_kalshi_hedge_pm']['pos_count']} ({ov['make_kalshi_hedge_pm']['pos_pct']}%) | "
            f">=1c: {ov['make_kalshi_hedge_pm']['ge_1c_count']} ({ov['make_kalshi_hedge_pm']['ge_1c_pct']}%) | "
            f"max={ov['make_kalshi_hedge_pm']['max_cents']:+.2f}c"
        ),
        (
            f"  3. Make PM-US / Hedge Kalshi:  >0c: {ov['make_pm_hedge_kalshi']['pos_count']} ({ov['make_pm_hedge_kalshi']['pos_pct']}%) | "
            f">=1c: {ov['make_pm_hedge_kalshi']['ge_1c_count']} ({ov['make_pm_hedge_kalshi']['ge_1c_pct']}%) | "
            f"max={ov['make_pm_hedge_kalshi']['max_cents']:+.2f}c"
        ),
        "",
        "Per-Pair Breakdown:",
    ]
    for pair_key, st in summary["markets"].items():
        lines.append(
            f"  - {pair_key}: n={st['snapshots']} ({st['span_minutes']}m) | "
            f"|diff| med={st['abs_mid_diff_median_cents']:.2f}c p90={st['abs_mid_diff_p90_cents']:.2f}c | "
            f"arb>0={st['pure_taker_arb']['pos_pct']}% (max {st['pure_taker_arb']['max_cents']:+.2f}c) | "
            f"mkK>0={st['make_kalshi_hedge_pm']['pos_pct']}% | mkPM>0={st['make_pm_hedge_kalshi']['pos_pct']}%"
        )
    return "\n".join(lines)


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Analyze recorded Kalshi <-> Polymarket US cross-venue spreads.")
    parser.add_argument("--data-dir", type=Path, default=Path("/var/lib/kalshi-recorded-data"))
    parser.add_argument("--date", type=str, default=None, help="Optional UTC date filter (YYYY-MM-DD).")
    parser.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON summary instead of text.")
    args = parser.parse_args(argv)

    try:
        rows = load_cross_venue_rows(args.data_dir, date_filter=args.date)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    summary = summarize_rows(rows)
    if args.as_json:
        print(json.dumps(summary, indent=2))
    else:
        print(format_report(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
