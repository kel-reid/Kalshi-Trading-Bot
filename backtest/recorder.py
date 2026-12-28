"""
Passive Read-Only Market Data Recorder (Issue #86 — Phase 1).

Subscribes read-only to Kalshi WebSocket ``orderbook_delta`` (snapshots + deltas)
and public ``trade`` prints — plus optional Polymarket CLOB top-of-book anchor
updates — and persists timestamped rows to partitioned Parquet (or JSONL) files
for offline replay backtesting.

Strict Isolation Guarantee:
    This module NEVER imports ``execution.order_manager``, ``data.inventory_manager``,
    or any order-placement endpoint. It is safe to run alongside or while
    ``kalshi-bot`` is stopped with zero capital risk.
"""

import asyncio
import json
import logging
import math
import os
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple

from data.cross_venue_shadow import (
    CROSS_VENUE_FIELDS,
    DEFAULT_PM_US_API_TAKER_FEE_RATE,
    PolymarketUSMatch,
    VenueTopOfBook,
    align_polymarket_us_book,
    compute_cross_venue_snapshot,
    parse_polymarket_us_ws_bbo,
)
from data.orderbook_manager import (
    OrderbookManager,
    _normalize_price_to_cents,
    _normalize_qty,
)
from data.polymarket_feed import PolymarketFeed, PolymarketTopOfBook

logger = logging.getLogger("MarketDataRecorder")

BOOK_FIELDS: Tuple[str, ...] = (
    "ts_ms",
    "ticker",
    "event_type",
    "best_bid",
    "best_bid_size",
    "best_ask",
    "best_ask_size",
    "mid",
    "microprice",
    "spread",
    "bid_depth_top3",
    "ask_depth_top3",
    "total_bid_depth",
    "total_ask_depth",
)

TRADE_FIELDS: Tuple[str, ...] = (
    "ts_ms",
    "exchange_ts_ms",
    "ticker",
    "trade_id",
    "yes_price_cents",
    "no_price_cents",
    "count",
    "taker_side",
)

POLYMARKET_FIELDS: Tuple[str, ...] = (
    "ts_ms",
    "kalshi_ticker",
    "poly_token_id",
    "best_bid_cents",
    "best_bid_size",
    "best_ask_cents",
    "best_ask_size",
    "mid_cents",
    "microprice_cents",
    "spread_cents",
    "last_trade_cents",
)

_VALID_STREAMS = ("book", "trades", "polymarket", "cross_venue")
_VALID_FORMATS = ("parquet", "jsonl")
_MAX_INT64 = (1 << 63) - 1


class _NullWsClient:
    """No-op WS client so OrderbookManager updates strictly inside our ordered handler."""

    def add_message_handler(self, _handler: Any) -> None:
        return None

    async def subscribe(self, _channels: List[str], _tickers: Optional[List[str]] = None) -> None:
        return None

    async def unsubscribe(self, _channels: List[str], _tickers: Optional[List[str]] = None) -> None:
        return None


def _utc_now_ms() -> int:
    return int(time.time() * 1000.0)


def _bound_int64_ms(value: int) -> Optional[int]:
    """Return value if it fits in a positive signed 64-bit integer, else None."""
    if 1 <= value <= _MAX_INT64:
        return value
    return None


def _normalize_exchange_ts_ms(raw_ts: Any) -> Optional[int]:
    """
    Normalize Kalshi exchange timestamp (Unix seconds, ms, or ISO-8601 string) to UTC ms.
    Returns None if malformed or outside signed 64-bit integer bounds so valid trades
    with corrupt optional exchange timestamps never poison Parquet flushes.
    """
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    if isinstance(raw_ts, int):
        if raw_ts <= 0:
            return None
        # Unix seconds (~1.7e9) vs milliseconds (~1.7e12) — handle int directly without float conversion
        if raw_ts < 10_000_000_000:
            return _bound_int64_ms(raw_ts * 1000)
        return _bound_int64_ms(raw_ts)
    if isinstance(raw_ts, float):
        if not math.isfinite(raw_ts) or raw_ts <= 0:
            return None
        if raw_ts < 10_000_000_000:
            return _bound_int64_ms(int(round(raw_ts * 1000.0)))
        try:
            return _bound_int64_ms(int(round(raw_ts)))
        except (OverflowError, ValueError):
            return None
    if isinstance(raw_ts, str):
        text = raw_ts.strip()
        if not text:
            return None
        try:
            return _normalize_exchange_ts_ms(int(text))
        except ValueError:
            pass
        try:
            numeric = float(text)
            return _normalize_exchange_ts_ms(numeric)
        except ValueError:
            pass
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return _bound_int64_ms(int(round(dt.timestamp() * 1000.0)))
        except (ValueError, OverflowError):
            return None
    return None


def parse_kalshi_public_trade(
    msg: Dict[str, Any],
    received_ts_ms: Optional[int] = None,
) -> Optional[Dict[str, Any]]:
    """
    Validate and normalize a Kalshi WebSocket public ``trade`` message payload.

    Supports both Kalshi v2 fixed-point dollar/contract fields
    (``yes_price_dollars``, ``no_price_dollars``, ``count_fp``) and legacy cent/int
    fields (``yes_price``, ``no_price``, ``count``).
    Returns ``None`` for malformed payloads (missing ticker, invalid price,
    non-finite or non-positive count).
    """
    if not isinstance(msg, dict):
        return None

    ticker = msg.get("market_ticker") or msg.get("ticker")
    if not isinstance(ticker, str) or not ticker.strip():
        return None
    ticker = ticker.strip()

    raw_count = msg.get("count_fp") if msg.get("count_fp") is not None else msg.get("count")
    if isinstance(raw_count, bool):
        return None
    count = _normalize_qty(raw_count)
    if not math.isfinite(count) or count <= 0.0:
        return None

    if "yes_price_dollars" in msg and msg.get("yes_price_dollars") is not None:
        yes_cents = _normalize_price_to_cents(msg.get("yes_price_dollars"), is_dollars=True)
    elif "yes_price" in msg and msg.get("yes_price") is not None:
        yes_cents = _normalize_price_to_cents(msg.get("yes_price"), is_dollars=False)
    else:
        yes_cents = None

    if "no_price_dollars" in msg and msg.get("no_price_dollars") is not None:
        no_cents = _normalize_price_to_cents(msg.get("no_price_dollars"), is_dollars=True)
    elif "no_price" in msg and msg.get("no_price") is not None:
        no_cents = _normalize_price_to_cents(msg.get("no_price"), is_dollars=False)
    else:
        no_cents = None

    if yes_cents is None and no_cents is not None:
        yes_cents = round(100.0 - no_cents, 4)
    elif no_cents is None and yes_cents is not None:
        no_cents = round(100.0 - yes_cents, 4)

    if yes_cents is None or not math.isfinite(yes_cents) or not (0.0 < yes_cents < 100.0):
        return None
    if no_cents is not None and (not math.isfinite(no_cents) or not (0.0 < no_cents < 100.0)):
        no_cents = round(100.0 - yes_cents, 4)

    raw_side = msg.get("taker_side")
    taker_side = raw_side.strip().lower() if isinstance(raw_side, str) else ""
    if taker_side not in ("yes", "no"):
        taker_side = ""

    raw_trade_id = msg.get("trade_id")
    trade_id = str(raw_trade_id).strip() if raw_trade_id is not None and str(raw_trade_id).strip() else None

    ts_ms = received_ts_ms if received_ts_ms is not None else _utc_now_ms()
    exchange_ts_ms = _normalize_exchange_ts_ms(msg.get("ts") if msg.get("ts") is not None else msg.get("created_time"))

    return {
        "ts_ms": int(ts_ms),
        "exchange_ts_ms": exchange_ts_ms,
        "ticker": ticker,
        "trade_id": trade_id,
        "yes_price_cents": float(yes_cents),
        "no_price_cents": float(no_cents) if no_cents is not None else None,
        "count": float(count),
        "taker_side": taker_side,
    }


def _is_valid_kalshi_delta(msg: Dict[str, Any]) -> bool:
    """Validate whether an orderbook_delta payload will be accepted by OrderbookManager."""
    side = msg.get("side")
    if side not in ("yes", "no"):
        return False

    is_dollars = "price_dollars" in msg
    raw_price = msg.get("price_dollars") if is_dollars else msg.get("price")
    raw_delta = msg.get("delta_fp") if msg.get("delta_fp") is not None else msg.get("delta")
    if raw_price is None or raw_delta is None or isinstance(raw_price, bool) or isinstance(raw_delta, bool):
        return False

    price_cents = _normalize_price_to_cents(raw_price, is_dollars=is_dollars)
    if price_cents is None or not math.isfinite(price_cents) or not (0.0 < price_cents <= 100.0):
        return False

    try:
        delta = float(raw_delta)
    except (ValueError, TypeError):
        return False
    return math.isfinite(delta)


def _is_valid_kalshi_snapshot(msg: Dict[str, Any]) -> bool:
    """Validate that an orderbook_snapshot contains at least one valid level list."""
    for key in ("yes_dollars_fp", "yes_dollars", "yes", "no_dollars_fp", "no_dollars", "no"):
        if isinstance(msg.get(key), list):
            return True
    return False


def _compute_book_depth_summary(
    book: Dict[str, Dict[float, float]],
    top_n: int = 3,
) -> Tuple[float, float, float, float]:
    """Return (bid_depth_top3, ask_depth_top3, total_bid_depth, total_ask_depth)."""
    yes_levels = book.get("yes") or {}
    no_levels = book.get("no") or {}

    sorted_yes = sorted(yes_levels.items(), key=lambda kv: kv[0], reverse=True)
    sorted_no = sorted(no_levels.items(), key=lambda kv: kv[0], reverse=True)

    bid_top3 = round(sum(qty for _, qty in sorted_yes[:top_n]), 6)
    ask_top3 = round(sum(qty for _, qty in sorted_no[:top_n]), 6)
    total_bid = round(sum(yes_levels.values()), 6)
    total_ask = round(sum(no_levels.values()), 6)
    return bid_top3, ask_top3, total_bid, total_ask


def _build_pyarrow_schemas() -> Dict[str, Any]:
    """Lazily construct explicit PyArrow schemas for all 3 recorded streams."""
    import pyarrow as pa  # type: ignore[import-untyped]

    return {
        "book": pa.schema(
            [
                ("ts_ms", pa.int64()),
                ("ticker", pa.string()),
                ("event_type", pa.string()),
                ("best_bid", pa.float64()),
                ("best_bid_size", pa.float64()),
                ("best_ask", pa.float64()),
                ("best_ask_size", pa.float64()),
                ("mid", pa.float64()),
                ("microprice", pa.float64()),
                ("spread", pa.float64()),
                ("bid_depth_top3", pa.float64()),
                ("ask_depth_top3", pa.float64()),
                ("total_bid_depth", pa.float64()),
                ("total_ask_depth", pa.float64()),
            ]
        ),
        "trades": pa.schema(
            [
                ("ts_ms", pa.int64()),
                ("exchange_ts_ms", pa.int64()),
                ("ticker", pa.string()),
                ("trade_id", pa.string()),
                ("yes_price_cents", pa.float64()),
                ("no_price_cents", pa.float64()),
                ("count", pa.float64()),
                ("taker_side", pa.string()),
            ]
        ),
        "polymarket": pa.schema(
            [
                ("ts_ms", pa.int64()),
                ("kalshi_ticker", pa.string()),
                ("poly_token_id", pa.string()),
                ("best_bid_cents", pa.float64()),
                ("best_bid_size", pa.float64()),
                ("best_ask_cents", pa.float64()),
                ("best_ask_size", pa.float64()),
                ("mid_cents", pa.float64()),
                ("microprice_cents", pa.float64()),
                ("spread_cents", pa.float64()),
                ("last_trade_cents", pa.float64()),
            ]
        ),
        "cross_venue": pa.schema(
            [
                ("ts_ms", pa.int64()),
                ("kalshi_ticker", pa.string()),
                ("pm_slug", pa.string()),
                ("league", pa.string()),
                ("target_is_long", pa.bool_()),
                ("trigger_venue", pa.string()),
                ("k_bid", pa.float64()),
                ("k_bid_size", pa.float64()),
                ("k_ask", pa.float64()),
                ("k_ask_size", pa.float64()),
                ("k_mid", pa.float64()),
                ("k_spread", pa.float64()),
                ("k_age_ms", pa.int64()),
                ("pm_bid", pa.float64()),
                ("pm_bid_size", pa.float64()),
                ("pm_ask", pa.float64()),
                ("pm_ask_size", pa.float64()),
                ("pm_mid", pa.float64()),
                ("pm_spread", pa.float64()),
                ("pm_age_ms", pa.int64()),
                ("mid_diff_cents", pa.float64()),
                ("arb_buy_k_sell_pm_gross", pa.float64()),
                ("arb_buy_k_sell_pm_net", pa.float64()),
                ("arb_buy_pm_sell_k_gross", pa.float64()),
                ("arb_buy_pm_sell_k_net", pa.float64()),
                ("best_taker_arb_net", pa.float64()),
                ("mm_k_buy_hedge_pm_net", pa.float64()),
                ("mm_k_sell_hedge_pm_net", pa.float64()),
                ("best_make_k_hedge_pm_net", pa.float64()),
                ("mm_pm_buy_hedge_k_net", pa.float64()),
                ("mm_pm_sell_hedge_k_net", pa.float64()),
                ("best_make_pm_hedge_k_net", pa.float64()),
            ]
        ),
    }


@dataclass
class RecorderStats:
    """Runtime counters for recorded, flushed, and dropped events."""

    rows_recorded: Dict[str, int] = field(default_factory=lambda: {s: 0 for s in _VALID_STREAMS})
    rows_flushed: Dict[str, int] = field(default_factory=lambda: {s: 0 for s in _VALID_STREAMS})
    files_written: Dict[str, int] = field(default_factory=lambda: {s: 0 for s in _VALID_STREAMS})
    dropped_malformed: Dict[str, int] = field(default_factory=lambda: {s: 0 for s in _VALID_STREAMS})


class PartitionedStreamWriter:
    """
    Buffered, crash-safe writer for partitioned Parquet (or JSONL) market-data files.

    Directory layout:
        <output_dir>/date=YYYY-MM-DD/stream=<book|trades|polymarket>/part-<ts_ms>-<writer_id>-<seq>.<ext>

    Each row is grouped into its own UTC date partition, written atomically via an
    exclusively-created temporary sibling file followed by ``os.replace``, and
    assigned a per-writer unique suffix so concurrent recorders sharing an output
    directory never overwrite one another.
    """

    def __init__(
        self,
        output_dir: Path,
        output_format: str = "parquet",
        flush_rows: int = 2000,
    ):
        fmt = output_format.strip().lower()
        if fmt not in _VALID_FORMATS:
            raise ValueError(f"Unsupported output_format {output_format!r}; expected one of {_VALID_FORMATS}")

        self.output_dir = Path(output_dir)
        self.output_format = fmt
        self.flush_rows = max(1, int(flush_rows))
        self._writer_id = uuid.uuid4().hex[:8]
        self._buffers: Dict[str, List[Dict[str, Any]]] = {s: [] for s in _VALID_STREAMS}
        self._part_seq: Dict[str, int] = {s: 0 for s in _VALID_STREAMS}
        self._pa_schemas: Optional[Dict[str, Any]] = None
        self.last_flush_errors: Dict[str, str] = {}
        self.stats = RecorderStats()

        if self.output_format == "parquet":
            try:
                self._pa_schemas = _build_pyarrow_schemas()
            except ImportError as exc:
                raise ImportError(
                    "pyarrow is required for Parquet output. Install backtest extras with: "
                    "pip install -e '.[backtest]' (or pass --format jsonl)."
                ) from exc

    def append(self, stream: str, row: Dict[str, Any]) -> List[Path]:
        """Buffer a row for ``stream`` and flush automatically if ``flush_rows`` is reached."""
        if stream not in self._buffers:
            raise ValueError(f"Unknown stream {stream!r}; expected one of {_VALID_STREAMS}")
        self._buffers[stream].append(row)
        self.stats.rows_recorded[stream] += 1
        if len(self._buffers[stream]) >= self.flush_rows:
            return self.flush_stream(stream)
        return []

    def pending_rows(self, stream: Optional[str] = None) -> int:
        if stream is not None:
            return len(self._buffers[stream])
        return sum(len(buf) for buf in self._buffers.values())

    def flush_stream(self, stream: str) -> List[Path]:
        """
        Atomically flush buffered rows for ``stream``, grouping rows into their
        own UTC date partitions. Returns all written partition file paths.
        """
        rows = self._buffers[stream]
        if not rows:
            return []

        # Group rows by their own UTC date partition while preserving order
        grouped: Dict[str, List[Dict[str, Any]]] = {}
        for row in rows:
            ts_ms = int(row.get("ts_ms") or _utc_now_ms())
            date_str = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
            grouped.setdefault(date_str, []).append(row)

        written: List[Path] = []
        remaining_dates = list(grouped.keys())
        ext = "parquet" if self.output_format == "parquet" else "jsonl"

        try:
            for idx, date_str in enumerate(remaining_dates):
                date_rows = grouped[date_str]
                first_ts_ms = int(date_rows[0].get("ts_ms") or _utc_now_ms())
                part_dir = self.output_dir / f"date={date_str}" / f"stream={stream}"
                tmp_path: Optional[Path] = None
                try:
                    part_dir.mkdir(parents=True, exist_ok=True)
                    with tempfile.NamedTemporaryFile(
                        mode="w" if self.output_format == "jsonl" else "wb",
                        encoding="utf-8" if self.output_format == "jsonl" else None,
                        dir=part_dir,
                        prefix=f".tmp-{self._writer_id}-",
                        suffix=f".{ext}",
                        delete=False,
                    ) as tmp_fh:
                        tmp_path = Path(tmp_fh.name)
                        if self.output_format == "jsonl":
                            for row in date_rows:
                                tmp_fh.write(json.dumps(row, separators=(",", ":"), allow_nan=False) + "\n")

                    if self.output_format == "parquet":
                        import pyarrow as pa  # type: ignore[import-untyped]
                        import pyarrow.parquet as pq  # type: ignore[import-untyped]

                        assert self._pa_schemas is not None
                        table = pa.Table.from_pylist(date_rows, schema=self._pa_schemas[stream])
                        pq.write_table(table, tmp_path, compression="snappy")

                    # Atomic no-clobber publication: os.link fails with FileExistsError if
                    # final_path already exists, preventing overwrites even on writer_id collision.
                    while True:
                        self._part_seq[stream] += 1
                        seq = self._part_seq[stream]
                        final_path = part_dir / f"part-{first_ts_ms}-{self._writer_id}-{seq:05d}.{ext}"
                        try:
                            os.link(tmp_path, final_path)
                            break
                        except FileExistsError:
                            continue
                    tmp_path.unlink()
                    tmp_path = None
                except Exception:
                    if tmp_path is not None and tmp_path.exists():
                        try:
                            tmp_path.unlink()
                        except OSError:
                            pass
                    # Preserve only unwritten date groups in the buffer (including mkdir failures)
                    unwritten_rows: List[Dict[str, Any]] = []
                    for rem_date in remaining_dates[idx:]:
                        unwritten_rows.extend(grouped[rem_date])
                    self._buffers[stream] = unwritten_rows
                    raise

                flushed_count = len(date_rows)
                self.stats.rows_flushed[stream] += flushed_count
                self.stats.files_written[stream] += 1
                written.append(final_path)
                logger.info(f"[RECORDER] Flushed {flushed_count} {stream} rows -> {final_path}")

            self._buffers[stream] = []
            self.last_flush_errors.pop(stream, None)
        except Exception:
            raise

        return written

    def flush_all(self, raise_on_error: bool = False) -> List[Path]:
        """
        Attempt to flush every non-empty stream independently so a failure in one
        stream never blocks healthy streams from persisting. Retains failed stream
        buffers in memory for later retry.
        """
        written: List[Path] = []
        errors: List[Tuple[str, Exception]] = []
        for stream in _VALID_STREAMS:
            try:
                paths = self.flush_stream(stream)
                written.extend(paths)
            except Exception as exc:
                self.last_flush_errors[stream] = str(exc)
                errors.append((stream, exc))
                logger.error(f"[RECORDER] Failed to flush stream '{stream}': {exc}")

        if raise_on_error and errors:
            summary = "; ".join(f"{s}: {e}" for s, e in errors)
            raise RuntimeError(f"Failed to flush stream(s): {summary}") from errors[0][1]
        return written


class MarketDataRecorder:
    """
    Passive read-only recorder for Kalshi L2 orderbook updates, Kalshi public trades,
    and optional Polymarket CLOB anchor top-of-book ticks.
    """

    def __init__(
        self,
        tickers: Sequence[str],
        output_dir: Path,
        output_format: str = "parquet",
        flush_rows: int = 2000,
        flush_interval_seconds: float = 60.0,
        include_polymarket: bool = False,
        include_polymarket_us: bool = False,
        ws_client: Optional[Any] = None,
        polymarket_feed: Optional[PolymarketFeed] = None,
        pm_us_client: Optional[Any] = None,
        pm_us_ws: Optional[Any] = None,
        pm_us_taker_fee_rate: float = DEFAULT_PM_US_API_TAKER_FEE_RATE,
        cross_venue_max_age_seconds: float = 10.0,
        cross_venue_heartbeat_seconds: float = 1.0,
        clock_ms: Optional[Callable[[], int]] = None,
        mono_clock: Optional[Callable[[], float]] = None,
    ):
        clean_tickers = [t.strip() for t in tickers if isinstance(t, str) and t.strip()]
        if not clean_tickers:
            raise ValueError("MarketDataRecorder requires at least one non-empty Kalshi ticker.")

        self.tickers: List[str] = list(dict.fromkeys(clean_tickers))
        self.ticker_set = set(self.tickers)
        self.include_polymarket = bool(include_polymarket)
        self.include_polymarket_us = bool(include_polymarket_us)
        self.flush_interval_seconds = max(1.0, float(flush_interval_seconds))
        self._clock_ms = clock_ms or _utc_now_ms
        self._mono_clock = mono_clock or time.monotonic
        self.pm_us_taker_fee_rate = max(0.0, float(pm_us_taker_fee_rate))
        self.cross_venue_max_age_seconds = max(0.1, float(cross_venue_max_age_seconds))
        self.cross_venue_heartbeat_seconds = max(0.0, float(cross_venue_heartbeat_seconds))

        self.writer = PartitionedStreamWriter(
            output_dir=output_dir,
            output_format=output_format,
            flush_rows=flush_rows,
        )
        # Own an isolated OrderbookManager driven strictly in order by our single WS handler
        self.ob_manager = OrderbookManager(_NullWsClient())
        for ticker in self.tickers:
            self.ob_manager.books[ticker] = {"yes": {}, "no": {}}

        self._ws_client = ws_client
        self._polymarket_feed = polymarket_feed
        self._poly_token_to_tickers: Dict[str, List[str]] = {}

        # Polymarket US cross-venue shadow logger state
        self._pm_us_client = pm_us_client
        self._pm_us_ws = pm_us_ws
        self._pm_us_matches_by_ticker: Dict[str, PolymarketUSMatch] = {}
        self._pm_us_matches_by_slug: Dict[str, List[PolymarketUSMatch]] = {}
        self._kalshi_top_books: Dict[str, VenueTopOfBook] = {}
        self._pm_us_raw_books: Dict[str, Dict[str, Any]] = {}
        self._last_cv_log_mono: Dict[str, float] = {}
        self._last_cv_opp_log_mono: Dict[str, float] = {}
        self._last_cv_bbo: Dict[str, Tuple[float, float, float, float]] = {}
        self._last_cv_write_mono: Dict[str, float] = {}

        self._stop_event = asyncio.Event()

    @property
    def stats(self) -> RecorderStats:
        return self.writer.stats

    def attach_polymarket_token(self, kalshi_ticker: str, poly_token_id: str) -> None:
        """Map a Polymarket outcome token ID back to its corresponding Kalshi ticker."""
        if not kalshi_ticker or not poly_token_id:
            return
        mapped = self._poly_token_to_tickers.setdefault(poly_token_id, [])
        if kalshi_ticker not in mapped:
            mapped.append(kalshi_ticker)

    def attach_polymarket_us_match(self, match: PolymarketUSMatch) -> None:
        """Register a paired Kalshi <-> Polymarket US market for shadow spread logging."""
        if not match or not match.kalshi_ticker or not match.pm_slug:
            return
        self._pm_us_matches_by_ticker[match.kalshi_ticker] = match
        slug_matches = self._pm_us_matches_by_slug.setdefault(match.pm_slug, [])
        if all(m.kalshi_ticker != match.kalshi_ticker for m in slug_matches):
            slug_matches.append(match)

    def _get_aligned_pm_us_book(self, match: PolymarketUSMatch) -> Optional[VenueTopOfBook]:
        raw = self._pm_us_raw_books.get(match.pm_slug)
        if not raw:
            return None
        bid_c = raw.get("bid_cents")
        ask_c = raw.get("ask_cents")
        bid_mono = raw.get("bid_mono")
        ask_mono = raw.get("ask_mono")
        if bid_c is None or ask_c is None or bid_mono is None or ask_mono is None:
            return None
        return align_polymarket_us_book(
            bid_c,
            ask_c,
            float(raw.get("bid_size", 0.0)),
            float(raw.get("ask_size", 0.0)),
            target_is_long=match.target_is_long,
            updated_mono=min(float(bid_mono), float(ask_mono)),
        )

    def _maybe_record_cross_venue(
        self,
        kalshi_ticker: str,
        *,
        trigger_venue: str,
        now_mono: float,
    ) -> Optional[Dict[str, Any]]:
        match = self._pm_us_matches_by_ticker.get(kalshi_ticker)
        if match is None:
            return None
        k_book = self._kalshi_top_books.get(kalshi_ticker)
        pm_book = self._get_aligned_pm_us_book(match)
        row = compute_cross_venue_snapshot(
            ts_ms=int(self._clock_ms()),
            match=match,
            kalshi_book=k_book,
            pm_book=pm_book,
            trigger_venue=trigger_venue,
            now_mono=now_mono,
            max_age_seconds=self.cross_venue_max_age_seconds,
            pm_taker_fee_rate=self.pm_us_taker_fee_rate,
        )
        if row is None:
            return None

        # Deduplicate unchanged BBO size-only ticks within the heartbeat interval to keep disk
        # usage bounded (~95% reduction) while capturing every BBO price change at full tick fidelity.
        bbo_key = (
            float(row["k_bid"]),
            float(row["k_ask"]),
            float(row["pm_bid"]),
            float(row["pm_ask"]),
        )
        last_bbo = self._last_cv_bbo.get(kalshi_ticker)
        last_write = self._last_cv_write_mono.get(kalshi_ticker, -1e9)
        if (
            self.cross_venue_heartbeat_seconds > 0.0
            and last_bbo == bbo_key
            and (now_mono - last_write) < self.cross_venue_heartbeat_seconds
        ):
            return None
        self._last_cv_bbo[kalshi_ticker] = bbo_key
        self._last_cv_write_mono[kalshi_ticker] = now_mono

        self.writer.append("cross_venue", row)

        has_edge = (
            row["best_taker_arb_net"] > 0.0
            or row["best_make_k_hedge_pm_net"] > 0.0
            or row["best_make_pm_hedge_k_net"] > 0.0
        )
        last_opp = self._last_cv_opp_log_mono.get(kalshi_ticker, -1e9)
        last_hb = self._last_cv_log_mono.get(kalshi_ticker, -1e9)
        if has_edge and (now_mono - last_opp) >= 5.0:
            self._last_cv_opp_log_mono[kalshi_ticker] = now_mono
            self._last_cv_log_mono[kalshi_ticker] = now_mono
            logger.info(
                "[CROSS-VENUE EDGE] %s <-> %s (long=%s) | K=%.1f/%.1f PM=%.2f/%.2f "
                "| diff=%+.2fc | taker_arb=%+.2fc | makeK_hedgePM=%+.2fc | makePM_hedgeK=%+.2fc",
                kalshi_ticker,
                match.pm_slug,
                match.target_is_long,
                row["k_bid"],
                row["k_ask"],
                row["pm_bid"],
                row["pm_ask"],
                row["mid_diff_cents"],
                row["best_taker_arb_net"],
                row["best_make_k_hedge_pm_net"],
                row["best_make_pm_hedge_k_net"],
            )
        elif (now_mono - last_hb) >= 60.0:
            self._last_cv_log_mono[kalshi_ticker] = now_mono
            logger.info(
                "[CROSS-VENUE] %s <-> %s (long=%s) | K=%.1f/%.1f PM=%.2f/%.2f "
                "| diff=%+.2fc | taker_arb=%+.2fc | makeK_hedgePM=%+.2fc | makePM_hedgeK=%+.2fc",
                kalshi_ticker,
                match.pm_slug,
                match.target_is_long,
                row["k_bid"],
                row["k_ask"],
                row["pm_bid"],
                row["pm_ask"],
                row["mid_diff_cents"],
                row["best_taker_arb_net"],
                row["best_make_k_hedge_pm_net"],
                row["best_make_pm_hedge_k_net"],
            )
        return row

    def handle_polymarket_us_ws_message(self, msg: Dict[str, Any]) -> None:
        """Process a Polymarket US public WS marketData/marketDataLite frame for cross-venue shadow logging."""
        parsed = parse_polymarket_us_ws_bbo(msg)
        if parsed is None:
            return
        slug, bid_c, ask_c, bid_sz, ask_sz, has_bid, has_ask = parsed
        matches = self._pm_us_matches_by_slug.get(slug)
        if not matches:
            return

        now_mono = float(self._mono_clock())
        state = self._pm_us_raw_books.setdefault(
            slug,
            {
                "bid_cents": None,
                "bid_size": 0.0,
                "bid_mono": None,
                "ask_cents": None,
                "ask_size": 0.0,
                "ask_mono": None,
            },
        )
        if has_bid:
            state["bid_cents"] = bid_c
            state["bid_size"] = bid_sz if bid_c is not None else 0.0
            state["bid_mono"] = now_mono if bid_c is not None else None
        if has_ask:
            state["ask_cents"] = ask_c
            state["ask_size"] = ask_sz if ask_c is not None else 0.0
            state["ask_mono"] = now_mono if ask_c is not None else None

        for match in matches:
            self._maybe_record_cross_venue(
                match.kalshi_ticker,
                trigger_venue="polymarket_us",
                now_mono=now_mono,
            )

    def _register_polymarket_callback(self, feed: PolymarketFeed) -> None:
        """
        Ensure ``self.handle_polymarket_update`` is registered on ``feed`` without
        discarding any existing caller-supplied ``on_update`` callback.
        """
        registered = getattr(feed, "_recorder_callbacks", None)
        if registered is None:
            registered = set()
            setattr(feed, "_recorder_callbacks", registered)
        if id(self) in registered:
            return

        existing_cb = getattr(feed, "_on_update", None)
        if existing_cb is None:
            feed._on_update = self.handle_polymarket_update
        elif existing_cb != self.handle_polymarket_update:
            def _chained(token_id: str) -> None:
                try:
                    existing_cb(token_id)
                finally:
                    self.handle_polymarket_update(token_id)

            feed._on_update = _chained

        registered.add(id(self))

    async def handle_kalshi_message(self, message: Dict[str, Any]) -> None:
        """
        Process a single incoming Kalshi WebSocket message deterministically:
        - ``orderbook_snapshot`` / ``orderbook_delta``: validate payload, apply to
          OrderbookManager first, then snapshot L1/L2 summary into the ``book`` stream.
        - ``trade``: validate & normalize public trade print into the ``trades`` stream.
        """
        if not isinstance(message, dict):
            return
        msg_type = message.get("type")
        payload = message.get("msg")
        if not isinstance(payload, dict):
            return

        if msg_type in ("orderbook_snapshot", "orderbook_delta"):
            ticker = payload.get("market_ticker")
            if not isinstance(ticker, str) or ticker not in self.ticker_set:
                self.stats.dropped_malformed["book"] += 1
                return

            if msg_type == "orderbook_delta" and not _is_valid_kalshi_delta(payload):
                self.stats.dropped_malformed["book"] += 1
                return
            if msg_type == "orderbook_snapshot" and not _is_valid_kalshi_snapshot(payload):
                self.stats.dropped_malformed["book"] += 1
                return

            # Apply update synchronously before reading top-of-book to guarantee exact ordering
            await self.ob_manager._handle_message(message)

            best_bid = self.ob_manager.get_best_bid(ticker)
            best_ask = self.ob_manager.get_best_ask(ticker)
            bid_px = float(best_bid[0]) if best_bid is not None else None
            bid_sz = float(best_bid[1]) if best_bid is not None else 0.0
            ask_px = float(best_ask[0]) if best_ask is not None else None
            ask_sz = float(best_ask[1]) if best_ask is not None else 0.0

            if bid_px is not None and ask_px is not None:
                mid: Optional[float] = round((bid_px + ask_px) / 2.0, 4)
                spread: Optional[float] = round(ask_px - bid_px, 4)
                micro: Optional[float] = self.ob_manager.get_microprice(ticker)
            else:
                mid = None
                spread = None
                micro = None

            bid_top3, ask_top3, total_bid, total_ask = _compute_book_depth_summary(
                self.ob_manager.books.get(ticker, {"yes": {}, "no": {}})
            )
            self.writer.append(
                "book",
                {
                    "ts_ms": int(self._clock_ms()),
                    "ticker": ticker,
                    "event_type": msg_type,
                    "best_bid": bid_px,
                    "best_bid_size": bid_sz,
                    "best_ask": ask_px,
                    "best_ask_size": ask_sz,
                    "mid": mid,
                    "microprice": micro,
                    "spread": spread,
                    "bid_depth_top3": bid_top3,
                    "ask_depth_top3": ask_top3,
                    "total_bid_depth": total_bid,
                    "total_ask_depth": total_ask,
                },
            )

            now_mono = float(self._mono_clock())
            if bid_px is not None and ask_px is not None and 0.0 < bid_px < ask_px < 100.0:
                self._kalshi_top_books[ticker] = VenueTopOfBook(
                    bid_cents=bid_px,
                    ask_cents=ask_px,
                    bid_size=bid_sz,
                    ask_size=ask_sz,
                    updated_mono=now_mono,
                )
                self._maybe_record_cross_venue(
                    ticker,
                    trigger_venue="kalshi",
                    now_mono=now_mono,
                )
            else:
                self._kalshi_top_books.pop(ticker, None)

        elif msg_type == "trade":
            ticker = payload.get("market_ticker") or payload.get("ticker")
            if not isinstance(ticker, str) or ticker.strip() not in self.ticker_set:
                self.stats.dropped_malformed["trades"] += 1
                return
            row = parse_kalshi_public_trade(payload, received_ts_ms=0)
            if row is None:
                self.stats.dropped_malformed["trades"] += 1
                return
            row["ts_ms"] = int(self._clock_ms())
            self.writer.append("trades", row)

    def handle_polymarket_update(
        self,
        token_id: str,
        top: Optional[PolymarketTopOfBook] = None,
    ) -> None:
        """
        Record a synchronized Polymarket CLOB top-of-book update for mapped Kalshi tickers.
        Empty books (best_bid_cents=None, best_ask_cents=None) are recorded as quote
        withdrawals; only missing book state (``book is None``) is dropped as malformed.
        """
        if not token_id or token_id not in self._poly_token_to_tickers:
            return
        book = top if top is not None else (
            self._polymarket_feed.get_top_of_book(token_id) if self._polymarket_feed is not None else None
        )
        if book is None:
            self.stats.dropped_malformed["polymarket"] += 1
            return

        ts_ms = int(self._clock_ms())
        for kalshi_ticker in self._poly_token_to_tickers[token_id]:
            self.writer.append(
                "polymarket",
                {
                    "ts_ms": ts_ms,
                    "kalshi_ticker": kalshi_ticker,
                    "poly_token_id": token_id,
                    "best_bid_cents": book.best_bid_cents,
                    "best_bid_size": float(book.best_bid_size),
                    "best_ask_cents": book.best_ask_cents,
                    "best_ask_size": float(book.best_ask_size),
                    "mid_cents": book.mid_cents,
                    "microprice_cents": book.microprice_cents,
                    "spread_cents": book.spread_cents,
                    "last_trade_cents": book.last_trade_cents,
                },
            )

    def stop(self) -> None:
        """Signal the recorder loop to stop and flush remaining buffered rows."""
        self._stop_event.set()
        if self._polymarket_feed is not None:
            try:
                self._polymarket_feed.stop()
            except Exception:
                pass
        if self._pm_us_ws is not None:
            try:
                if hasattr(self._pm_us_ws, "_stop_requested"):
                    self._pm_us_ws._stop_requested = True
                if hasattr(self._pm_us_ws, "_running"):
                    self._pm_us_ws._running = False
            except Exception:
                pass

    async def _periodic_flush_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.flush_interval_seconds)
            except asyncio.TimeoutError:
                try:
                    self.writer.flush_all(raise_on_error=False)
                except Exception as exc:
                    logger.error(f"[RECORDER] Periodic flush failed (will retry): {exc}")

    async def _run_polymarket_lifecycle(self) -> None:
        """Discover Polymarket matches and stream CLOB updates until stopped/cancelled."""
        from utils.polymarket_discovery import discover_polymarket_match_async

        if self._polymarket_feed is None:
            self._polymarket_feed = PolymarketFeed(on_update=self.handle_polymarket_update)
        self._register_polymarket_callback(self._polymarket_feed)

        matched_tokens: List[str] = []
        for ticker in self.tickers:
            if self._stop_event.is_set():
                return
            try:
                match = await discover_polymarket_match_async(ticker)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"[RECORDER] Polymarket discovery failed for {ticker}: {exc}")
                continue

            if self._stop_event.is_set():
                return

            if match is not None and match.target_token_id:
                self.attach_polymarket_token(ticker, match.target_token_id)
                self._polymarket_feed.subscribe_token(match.target_token_id)
                matched_tokens.append(match.target_token_id)
                logger.info(
                    f"[RECORDER] Mapped {ticker} -> Polymarket token "
                    f"{match.target_token_id} ({match.target_outcome})"
                )
            else:
                logger.info(f"[RECORDER] No Polymarket match found for {ticker}; recording Kalshi streams only.")

        if not matched_tokens or self._stop_event.is_set():
            return

        await self._polymarket_feed.connect()

    async def _run_polymarket_us_lifecycle(self) -> None:
        """
        Discover paired Polymarket US moneyline markets for recorded Kalshi tickers,
        hydrate initial BBO, and stream public WS updates for shadow cross-venue logging.
        Strictly isolated: errors never interrupt Kalshi recording.
        """
        from auth.polymarket_us_auth import PolymarketUSAuth
        from config import (
            POLYMARKET_KEY_ID,
            POLYMARKET_SECRET_KEY,
            POLYMARKET_US_GATEWAY_BASE_URL,
        )
        from data.polymarket_us_ws import DEFAULT_MARKETS_WS_URL, PolymarketUSWebSocketClient
        from utils.polymarket_us_discovery import (
            discover_polymarket_us_matches_async,
            fetch_polymarket_us_top_of_book_async,
        )

        try:
            auth = (
                PolymarketUSAuth(key_id=POLYMARKET_KEY_ID, secret_key=POLYMARKET_SECRET_KEY)
                if POLYMARKET_KEY_ID and POLYMARKET_SECRET_KEY
                else None
            )

            discovery_now = datetime.fromtimestamp(float(self._clock_ms()) / 1000.0, tz=timezone.utc)
            matches = await discover_polymarket_us_matches_async(
                self._pm_us_client,
                self.tickers,
                gateway_base_url=POLYMARKET_US_GATEWAY_BASE_URL,
                now=discovery_now,
            )
            if self._stop_event.is_set():
                return

            if not matches:
                logger.info(
                    "[RECORDER] No Polymarket US matches found for %d ticker(s); skipping cross-venue stream.",
                    len(self.tickers),
                )
                return

            unique_slugs: List[str] = []
            for ticker, match in matches.items():
                self.attach_polymarket_us_match(match)
                if match.pm_slug not in unique_slugs:
                    unique_slugs.append(match.pm_slug)
                logger.info(
                    "[RECORDER] Cross-venue paired %s <-> %s (target_is_long=%s | long=%s vs short=%s)",
                    ticker,
                    match.pm_slug,
                    match.target_is_long,
                    match.long_team,
                    match.short_team,
                )

            # Seed initial L2 top-of-book via read-only public gateway before WS deltas arrive
            for slug in unique_slugs:
                if self._stop_event.is_set():
                    return
                try:
                    top = await fetch_polymarket_us_top_of_book_async(
                        slug,
                        client=self._pm_us_client,
                        gateway_base_url=POLYMARKET_US_GATEWAY_BASE_URL,
                    )
                    now_mono = float(self._mono_clock())
                    if top is not None:
                        bid_c, ask_c, bid_sz, ask_sz = top
                        self._pm_us_raw_books[slug] = {
                            "bid_cents": bid_c,
                            "bid_size": bid_sz,
                            "bid_mono": now_mono,
                            "ask_cents": ask_c,
                            "ask_size": ask_sz,
                            "ask_mono": now_mono,
                        }
                        for match in self._pm_us_matches_by_slug.get(slug, []):
                            self._maybe_record_cross_venue(
                                match.kalshi_ticker,
                                trigger_venue="polymarket_us",
                                now_mono=now_mono,
                            )
                except Exception as exc:
                    logger.warning("[RECORDER] Initial Polymarket US book fetch failed for %s: %s", slug, exc)

            if self._pm_us_ws is None:
                self._pm_us_ws = PolymarketUSWebSocketClient(
                    url=DEFAULT_MARKETS_WS_URL,
                    auth=auth,
                    is_private=False,
                )
            self._pm_us_ws.add_message_handler(self.handle_polymarket_us_ws_message)
            self._pm_us_ws.register_subscription("SUBSCRIPTION_TYPE_MARKET_DATA", unique_slugs)
            await self._pm_us_ws.run()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning("[RECORDER] Polymarket US cross-venue lifecycle stopped due to error: %s", exc)

    async def run(self, duration_seconds: Optional[float] = None) -> RecorderStats:
        """
        Connect read-only to Kalshi WS (and optional Polymarket CLOB WS), record
        until ``duration_seconds`` elapses or ``stop()`` is called, and guarantee
        task cleanup and a final atomic flush before returning.
        """
        if duration_seconds is not None:
            if (
                isinstance(duration_seconds, bool)
                or not isinstance(duration_seconds, (int, float))
                or not math.isfinite(duration_seconds)
                or duration_seconds <= 0.0
            ):
                raise ValueError(
                    f"duration_seconds must be a finite positive number (or None), got {duration_seconds!r}"
                )

        if self._ws_client is None:
            from data.websocket_client import KalshiWebsocketClient

            self._ws_client = KalshiWebsocketClient()

        self._ws_client.add_message_handler(self.handle_kalshi_message)
        await self._ws_client.subscribe(["orderbook_delta", "trade"], self.tickers)

        tasks: List[asyncio.Task] = []
        logger.info(
            f"[RECORDER] Recording {len(self.tickers)} market(s): {', '.join(self.tickers)} "
            f"-> {self.writer.output_dir} (format={self.writer.output_format}, "
            f"polymarket={self.include_polymarket}, polymarket_us={self.include_polymarket_us})"
        )

        try:
            ws_task = asyncio.create_task(self._ws_client.connect())
            tasks.append(ws_task)

            flush_task = asyncio.create_task(self._periodic_flush_loop())
            tasks.append(flush_task)

            if self.include_polymarket:
                poly_task = asyncio.create_task(self._run_polymarket_lifecycle())
                tasks.append(poly_task)

            if self.include_polymarket_us:
                pm_us_task = asyncio.create_task(self._run_polymarket_us_lifecycle())
                tasks.append(pm_us_task)

            stop_wait_task = asyncio.create_task(self._stop_event.wait())
            tasks.append(stop_wait_task)

            # Supervise critical tasks alongside stop signal and duration deadline
            watched = {stop_wait_task, ws_task, flush_task}
            done, _ = await asyncio.wait(
                watched,
                timeout=duration_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )

            if not done:
                logger.info(f"[RECORDER] Duration {duration_seconds:.1f}s reached; stopping cleanly.")
                self.stop()
            elif ws_task in done and not self._stop_event.is_set():
                exc = ws_task.exception() if not ws_task.cancelled() else None
                if exc is not None:
                    logger.error(f"[RECORDER] Kalshi WebSocket task exited unexpectedly: {exc}")
                    raise exc
                logger.warning("[RECORDER] Kalshi WebSocket task ended; stopping recorder.")
                self.stop()
            elif flush_task in done and not self._stop_event.is_set():
                exc = flush_task.exception() if not flush_task.cancelled() else None
                if exc is not None:
                    logger.error(f"[RECORDER] Periodic flush task exited unexpectedly: {exc}")
                    raise exc
        finally:
            self.stop()
            if self._pm_us_ws is not None:
                try:
                    stop_fn = getattr(self._pm_us_ws, "stop", None)
                    if callable(stop_fn):
                        res = stop_fn()
                        if asyncio.iscoroutine(res):
                            await res
                except Exception:
                    pass
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.writer.flush_all(raise_on_error=False)
            logger.info(
                f"[RECORDER] Stopped cleanly. Flushed rows={self.stats.rows_flushed}, "
                f"files={self.stats.files_written}, dropped={self.stats.dropped_malformed}"
            )

        return self.stats
