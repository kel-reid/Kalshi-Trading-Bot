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
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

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

_VALID_STREAMS = ("book", "trades", "polymarket")
_VALID_FORMATS = ("parquet", "jsonl")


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


def _normalize_exchange_ts_ms(raw_ts: Any) -> Optional[int]:
    """Normalize Kalshi exchange timestamp (Unix seconds, ms, or ISO-8601 string) to UTC ms."""
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    if isinstance(raw_ts, (int, float)):
        if not math.isfinite(raw_ts) or raw_ts <= 0:
            return None
        # Unix seconds (~1.7e9) vs milliseconds (~1.7e12)
        if raw_ts < 10_000_000_000:
            return int(round(raw_ts * 1000.0))
        return int(round(raw_ts))
    if isinstance(raw_ts, str):
        text = raw_ts.strip()
        if not text:
            return None
        try:
            numeric = float(text)
            return _normalize_exchange_ts_ms(numeric)
        except ValueError:
            pass
        try:
            dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(round(dt.timestamp() * 1000.0))
        except ValueError:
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
    Returns ``None`` for malformed payloads (missing ticker, invalid price, count <= 0).
    """
    if not isinstance(msg, dict):
        return None

    ticker = msg.get("market_ticker") or msg.get("ticker")
    if not isinstance(ticker, str) or not ticker.strip():
        return None
    ticker = ticker.strip()

    raw_count = msg.get("count_fp") if msg.get("count_fp") is not None else msg.get("count")
    count = _normalize_qty(raw_count)
    if count <= 0.0:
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
        <output_dir>/date=YYYY-MM-DD/stream=<book|trades|polymarket>/part-<ts_ms>-<seq>.<ext>

    Writes atomically via a temporary sibling file followed by ``os.replace`` so
    interrupted processes never leave partial/corrupt Parquet files on disk.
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
        self._buffers: Dict[str, List[Dict[str, Any]]] = {s: [] for s in _VALID_STREAMS}
        self._part_seq: Dict[str, int] = {s: 0 for s in _VALID_STREAMS}
        self._pa_schemas: Optional[Dict[str, Any]] = None
        self.stats = RecorderStats()

        if self.output_format == "parquet":
            try:
                self._pa_schemas = _build_pyarrow_schemas()
            except ImportError as exc:
                raise ImportError(
                    "pyarrow is required for Parquet output. Install backtest extras with: "
                    "pip install -e '.[backtest]' (or pass --format jsonl)."
                ) from exc

    def append(self, stream: str, row: Dict[str, Any]) -> Optional[Path]:
        """Buffer a row for ``stream`` and flush automatically if ``flush_rows`` is reached."""
        if stream not in self._buffers:
            raise ValueError(f"Unknown stream {stream!r}; expected one of {_VALID_STREAMS}")
        self._buffers[stream].append(row)
        self.stats.rows_recorded[stream] += 1
        if len(self._buffers[stream]) >= self.flush_rows:
            return self.flush_stream(stream)
        return None

    def pending_rows(self, stream: Optional[str] = None) -> int:
        if stream is not None:
            return len(self._buffers[stream])
        return sum(len(buf) for buf in self._buffers.values())

    def flush_stream(self, stream: str) -> Optional[Path]:
        """Atomically flush all buffered rows for ``stream`` to a new partition file."""
        rows = self._buffers[stream]
        if not rows:
            return None

        # Partition by UTC date of the first row in the batch
        first_ts_ms = int(rows[0].get("ts_ms") or _utc_now_ms())
        date_str = datetime.fromtimestamp(first_ts_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
        part_dir = self.output_dir / f"date={date_str}" / f"stream={stream}"
        part_dir.mkdir(parents=True, exist_ok=True)

        self._part_seq[stream] += 1
        seq = self._part_seq[stream]
        ext = "parquet" if self.output_format == "parquet" else "jsonl"
        final_path = part_dir / f"part-{first_ts_ms}-{seq:05d}.{ext}"
        tmp_path = part_dir / f".tmp-{first_ts_ms}-{seq:05d}.{ext}"

        try:
            if self.output_format == "parquet":
                import pyarrow as pa  # type: ignore[import-untyped]
                import pyarrow.parquet as pq  # type: ignore[import-untyped]

                assert self._pa_schemas is not None
                table = pa.Table.from_pylist(rows, schema=self._pa_schemas[stream])
                pq.write_table(table, tmp_path, compression="snappy")
            else:
                with tmp_path.open("w", encoding="utf-8") as fh:
                    for row in rows:
                        fh.write(json.dumps(row, separators=(",", ":")) + "\n")

            os.replace(tmp_path, final_path)
        except Exception:
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
            raise

        flushed_count = len(rows)
        self._buffers[stream] = []
        self.stats.rows_flushed[stream] += flushed_count
        self.stats.files_written[stream] += 1
        logger.info(f"[RECORDER] Flushed {flushed_count} {stream} rows -> {final_path}")
        return final_path

    def flush_all(self) -> List[Path]:
        """Flush all non-empty stream buffers and return the written file paths."""
        written: List[Path] = []
        for stream in _VALID_STREAMS:
            path = self.flush_stream(stream)
            if path is not None:
                written.append(path)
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
        ws_client: Optional[Any] = None,
        polymarket_feed: Optional[PolymarketFeed] = None,
        clock_ms: Optional[Callable[[], int]] = None,
    ):
        clean_tickers = [t.strip() for t in tickers if isinstance(t, str) and t.strip()]
        if not clean_tickers:
            raise ValueError("MarketDataRecorder requires at least one non-empty Kalshi ticker.")

        self.tickers: List[str] = list(dict.fromkeys(clean_tickers))
        self.ticker_set = set(self.tickers)
        self.include_polymarket = bool(include_polymarket)
        self.flush_interval_seconds = max(1.0, float(flush_interval_seconds))
        self._clock_ms = clock_ms or _utc_now_ms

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

    async def handle_kalshi_message(self, message: Dict[str, Any]) -> None:
        """
        Process a single incoming Kalshi WebSocket message deterministically:
        - ``orderbook_snapshot`` / ``orderbook_delta``: apply to OrderbookManager first,
          then snapshot L1/L2 summary into the ``book`` stream.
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
        """Record a synchronized Polymarket CLOB top-of-book update for mapped Kalshi tickers."""
        if not token_id or token_id not in self._poly_token_to_tickers:
            return
        book = top if top is not None else (
            self._polymarket_feed.get_top_of_book(token_id) if self._polymarket_feed is not None else None
        )
        if book is None or (book.best_bid_cents is None and book.best_ask_cents is None):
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

    async def _periodic_flush_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=self.flush_interval_seconds)
            except asyncio.TimeoutError:
                self.writer.flush_all()

    async def _setup_polymarket(self) -> Optional[asyncio.Task]:
        if not self.include_polymarket:
            return None

        from utils.polymarket_discovery import discover_polymarket_match_async

        if self._polymarket_feed is None:
            self._polymarket_feed = PolymarketFeed(on_update=self.handle_polymarket_update)

        matched_tokens: List[str] = []
        for ticker in self.tickers:
            match = await discover_polymarket_match_async(ticker)
            if match is not None and match.token_id:
                self.attach_polymarket_token(ticker, match.token_id)
                self._polymarket_feed.subscribe_token(match.token_id)
                matched_tokens.append(match.token_id)
                logger.info(
                    f"[RECORDER] Mapped {ticker} -> Polymarket token {match.token_id} ({match.outcome_name})"
                )
            else:
                logger.info(f"[RECORDER] No Polymarket match found for {ticker}; recording Kalshi streams only.")

        if not matched_tokens:
            return None

        return asyncio.create_task(self._polymarket_feed.connect())

    async def run(self, duration_seconds: Optional[float] = None) -> RecorderStats:
        """
        Connect read-only to Kalshi WS (and optional Polymarket CLOB WS), record
        until ``duration_seconds`` elapses or ``stop()`` is called, and guarantee
        a final atomic flush before returning.
        """
        if self._ws_client is None:
            from data.websocket_client import KalshiWebsocketClient

            self._ws_client = KalshiWebsocketClient()

        self._ws_client.add_message_handler(self.handle_kalshi_message)
        await self._ws_client.subscribe(["orderbook_delta", "trade"], self.tickers)

        ws_task = asyncio.create_task(self._ws_client.connect())
        flush_task = asyncio.create_task(self._periodic_flush_loop())
        poly_task = await self._setup_polymarket()

        tasks = [ws_task, flush_task] + ([poly_task] if poly_task is not None else [])
        logger.info(
            f"[RECORDER] Recording {len(self.tickers)} market(s): {', '.join(self.tickers)} "
            f"-> {self.writer.output_dir} (format={self.writer.output_format}, "
            f"polymarket={self.include_polymarket})"
        )

        try:
            if duration_seconds is not None and duration_seconds > 0:
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=duration_seconds)
                except asyncio.TimeoutError:
                    logger.info(f"[RECORDER] Duration {duration_seconds:.1f}s reached; stopping cleanly.")
                    self.stop()
            else:
                await self._stop_event.wait()
        finally:
            self.stop()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.writer.flush_all()
            logger.info(
                f"[RECORDER] Stopped cleanly. Flushed rows={self.stats.rows_flushed}, "
                f"files={self.stats.files_written}, dropped={self.stats.dropped_malformed}"
            )

        return self.stats
