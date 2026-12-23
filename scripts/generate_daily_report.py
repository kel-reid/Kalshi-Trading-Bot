#!/usr/bin/env python3
"""
Automated Daily Trading Performance Analysis & Reporting Tool.

Queries PostgreSQL for order lifecycle and PnL attribution snapshots
over a 24-hour trading session (in local/EDT or UTC time) and generates
a structured, quantitative post-session analysis report in GitHub-flavored Markdown.
All monetary performance metrics and trading outcomes are reported in USD ($).
"""

import argparse
import datetime
import logging
import math
import os
import sys
import zoneinfo
from typing import Any, Dict, List, Optional, Tuple

import psycopg2
from psycopg2.extras import RealDictCursor
import requests

# Add repository root to path for config imports
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

try:
    import config
    DEFAULT_DB_HOST = getattr(config, "DB_HOST", "localhost")
    DEFAULT_DB_PORT = getattr(config, "DB_PORT", 5432)
    DEFAULT_DB_NAME = getattr(config, "DB_NAME", "kalshi_bot")
    DEFAULT_DB_USER = getattr(config, "DB_USER", "postgres")
    DEFAULT_DB_PASSWORD = getattr(config, "DB_PASSWORD", "postgres")
    DEFAULT_ALERT_WEBHOOK_URL = getattr(config, "ALERT_WEBHOOK_URL", os.getenv("ALERT_WEBHOOK_URL"))
    DEFAULT_REPORTS_WEBHOOK_URL = getattr(config, "REPORTS_WEBHOOK_URL", os.getenv("REPORTS_WEBHOOK_URL")) or DEFAULT_ALERT_WEBHOOK_URL
    DEFAULT_REPORTS_CHANNEL = getattr(config, "REPORTS_SLACK_CHANNEL", os.getenv("REPORTS_SLACK_CHANNEL", "#reports"))
except ImportError:
    DEFAULT_DB_HOST = os.getenv("DB_HOST", "localhost")
    DEFAULT_DB_PORT = int(os.getenv("DB_PORT", "5432"))
    DEFAULT_DB_NAME = os.getenv("DB_NAME", "kalshi_bot")
    DEFAULT_DB_USER = os.getenv("DB_USER", "postgres")
    DEFAULT_DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")
    DEFAULT_ALERT_WEBHOOK_URL = os.getenv("ALERT_WEBHOOK_URL")
    DEFAULT_REPORTS_WEBHOOK_URL = os.getenv("REPORTS_WEBHOOK_URL") or DEFAULT_ALERT_WEBHOOK_URL
    DEFAULT_REPORTS_CHANNEL = os.getenv("REPORTS_SLACK_CHANNEL", "#reports")

logger = logging.getLogger("DailyReportGenerator")


def _parse_iso_timestamp_seconds(raw_value: Any) -> Optional[float]:
    """Parses an ISO-8601 timestamp string into UTC epoch seconds, or None if invalid."""
    if not raw_value or not isinstance(raw_value, str):
        return None
    text = raw_value.strip()
    if not text:
        return None
    if text.endswith("Z") or text.endswith("z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return parsed.timestamp()


def _detect_table_columns(cur, table_name: str) -> set:
    """Returns lowercase column names for table_name using a portable zero-row query."""
    try:
        cur.execute(f"SELECT * FROM {table_name} WHERE 1=0")
        desc = getattr(cur, "description", None)
        if not desc:
            return set()
        return {str(col[0]).lower() for col in desc if col and col[0]}
    except Exception:
        return set()


def _resolve_snapshot_epoch_seconds(raw_ts: Any) -> Optional[float]:
    """Resolves a snapshot timestamp (datetime or ISO string) into UTC epoch seconds."""
    if isinstance(raw_ts, datetime.datetime):
        dt = raw_ts if raw_ts.tzinfo is not None else raw_ts.replace(tzinfo=datetime.timezone.utc)
        return dt.timestamp()
    return _parse_iso_timestamp_seconds(raw_ts)


def _resolve_fill_epoch_seconds(row: Dict[str, Any]) -> Optional[float]:
    """Resolves a kalshi_fills row timestamp in strict priority: ts -> ts_ms/1000 -> created_time."""
    for field, divisor in (("ts", 1.0), ("ts_ms", 1000.0)):
        raw = row.get(field)
        if raw is not None and not isinstance(raw, bool):
            try:
                val = float(raw) / divisor
                if math.isfinite(val):
                    return val
            except (ValueError, TypeError):
                pass
    return _parse_iso_timestamp_seconds(row.get("raw_created_time") or row.get("created_time"))


def _format_fill_conversion_summary(
    orders_total: int,
    fills_total: int,
    filled_orders_total: int,
) -> Tuple[str, str]:
    """Returns (rate_label, observation_phrase) separating distinct order conversion from executions per order."""
    if orders_total <= 0:
        return "0.0% executions per quoted order", f"{fills_total} fills"
    if 0 < filled_orders_total <= orders_total:
        order_conv = filled_orders_total / orders_total * 100.0
        exec_per_order = fills_total / orders_total * 100.0
        order_word = "order" if orders_total == 1 else "orders"
        return (
            f"{order_conv:.1f}% order conversion ({filled_orders_total:,}/{orders_total:,} {order_word}), "
            f"{exec_per_order:.1f}% executions per quoted order",
            f"{fills_total} fills ({order_conv:.1f}% session order conversion across "
            f"{filled_orders_total:,}/{orders_total:,} quoted {order_word}, "
            f"{exec_per_order:.1f}% executions per quoted order)",
        )
    exec_per_order = fills_total / orders_total * 100.0
    return (
        f"{exec_per_order:.1f}% executions per quoted order",
        f"{fills_total} fills ({exec_per_order:.1f}% executions per quoted order)",
    )


def get_db_connection(
    host: str = DEFAULT_DB_HOST,
    port: int = DEFAULT_DB_PORT,
    dbname: str = DEFAULT_DB_NAME,
    user: str = DEFAULT_DB_USER,
    password: str = DEFAULT_DB_PASSWORD,
):
    """Establishes a connection to the PostgreSQL database."""
    return psycopg2.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        connect_timeout=10,
    )


def compute_fifo_round_trips(fills: List[Dict[str, Any]]) -> Dict[str, Any]:
    """
    Reconstructs FIFO round-trip trades from executed fill records.
    Normalizes YES and NO side contracts and computes win rate, profit factor,
    gross wins/losses, and average trade metrics.
    """
    lots: List[Tuple[float, float, int]] = []  # (entry_price_cents, count, direction: 1 for long YES, -1 for short YES)
    round_trips: List[Dict[str, Any]] = []

    for f in fills:
        act = str(f.get("action") or "").lower()
        side_val = str(f.get("side") or "").lower()
        p = float(f.get("price") or 0)
        cnt = float(f.get("count") or 0)
        if cnt <= 0:
            continue

        # Direction convention: +1 = Long YES, -1 = Short YES
        if side_val == "no":
            norm_side = -1 if act == "buy" else 1
            norm_price = 100.0 - p
        else:
            norm_side = 1 if act == "buy" else -1
            norm_price = p

        rem = cnt
        while lots and rem > 0:
            lot_p, lot_cnt, lot_side = lots[0]
            if lot_side != norm_side:
                match_cnt = min(rem, lot_cnt)
                gross_pnl = (norm_price - lot_p) * match_cnt if lot_side == 1 else (lot_p - norm_price) * match_cnt
                round_trips.append({
                    "entry_price": lot_p,
                    "exit_price": norm_price,
                    "count": match_cnt,
                    "gross_pnl": gross_pnl,
                    "gross_pnl_cents": gross_pnl,
                    "direction": "long" if lot_side == 1 else "short",
                    "timestamp": f.get("created_at"),
                })
                rem -= match_cnt
                if match_cnt == lot_cnt:
                    lots.pop(0)
                else:
                    lots[0] = (lot_p, lot_cnt - match_cnt, lot_side)
            else:
                break

        if rem > 0:
            lots.append((norm_price, rem, norm_side))

    total_rt = len(round_trips)
    wins = [rt for rt in round_trips if rt["gross_pnl"] > 0]
    losses = [rt for rt in round_trips if rt["gross_pnl"] < 0]
    scratches = [rt for rt in round_trips if rt["gross_pnl"] == 0]

    win_count = len(wins)
    loss_count = len(losses)
    scratch_count = len(scratches)

    win_rate = (win_count / total_rt * 100.0) if total_rt > 0 else 0.0
    win_rate_ex = (win_count / (win_count + loss_count) * 100.0) if (win_count + loss_count) > 0 else 0.0

    gross_wins = sum(rt["gross_pnl"] for rt in wins)
    gross_losses = sum(rt["gross_pnl"] for rt in losses)
    avg_win = (gross_wins / win_count) if win_count > 0 else 0.0
    avg_loss = (gross_losses / loss_count) if loss_count > 0 else 0.0
    profit_factor = abs(gross_wins / gross_losses) if gross_losses != 0 else (float("inf") if gross_wins > 0 else 0.0)

    return {
        "round_trips": round_trips,
        "total_round_trips": total_rt,
        "winning_trades": win_count,
        "losing_trades": loss_count,
        "scratch_trades": scratch_count,
        "win_rate_pct": win_rate,
        "win_rate_ex_scratches_pct": win_rate_ex,
        "gross_wins_cents": gross_wins,
        "gross_losses_cents": gross_losses,
        "net_gross_realized_cents": gross_wins + gross_losses,
        "avg_win_cents": avg_win,
        "avg_loss_cents": avg_loss,
        "profit_factor": profit_factor,
        "open_unmatched_contracts": sum(l[1] for l in lots),
    }


def fetch_daily_metrics(
    conn,
    target_date: datetime.date,
    tz_name: str = "America/New_York",
) -> Dict[str, Any]:
    """
    Extracts orders and PnL attribution snapshots for target_date in the specified timezone
    (00:00:00 to 23:59:59.999999 local time, converted to UTC for DB query).
    Computes performance attribution, inventory dynamics, fee drag, order velocity,
    and reconstructed FIFO round-trip trade statistics.
    """
    tz = zoneinfo.ZoneInfo(tz_name)
    start_local = datetime.datetime.combine(target_date, datetime.time.min, tzinfo=tz)
    end_local = datetime.datetime.combine(target_date, datetime.time.max, tzinfo=tz)

    start_utc = start_local.astimezone(datetime.timezone.utc)
    end_utc = end_local.astimezone(datetime.timezone.utc)

    metrics: Dict[str, Any] = {
        "date": target_date.isoformat(),
        "timezone": tz_name,
        "start_local": start_local.isoformat(),
        "end_local": end_local.isoformat(),
        "start_utc": start_utc.isoformat(),
        "end_utc": end_utc.isoformat(),
        "tickers": {},
        "totals": {
            "total_realized_delta_cents": 0.0,
            "total_unrealized_delta_cents": 0.0,
            "total_ending_unrealized_cents": 0.0,
            "total_fees_delta_cents": 0.0,
            "net_strategy_pnl_cents": 0.0,
            "total_orders": 0,
            "total_buy_orders": 0,
            "total_sell_orders": 0,
            "total_fills": 0,
            "total_filled_orders": 0,
            "total_maker_fills": 0,
            "total_taker_fills": 0,
            "total_maker_fees_cents": 0.0,
            "total_taker_fees_cents": 0.0,
            "total_cancels": 0,
            "total_contracts_quoted": 0,
            "active_market_count": 0,
            "snapshot_count": 0,
            "total_round_trips": 0,
            "winning_trades": 0,
            "losing_trades": 0,
            "scratch_trades": 0,
            "win_rate_pct": 0.0,
            "win_rate_ex_scratches_pct": 0.0,
            "gross_wins_cents": 0.0,
            "gross_losses_cents": 0.0,
            "net_gross_realized_cents": 0.0,
            "avg_win_cents": 0.0,
            "avg_loss_cents": 0.0,
            "profit_factor": 0.0,
        },
    }

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        # 1. Fetch distinct active tickers in pnl_attribution, orders, and kalshi_fills
        start_ts = start_utc.timestamp()
        end_ts = end_utc.timestamp()

        cur.execute(
            """
            SELECT DISTINCT ticker 
            FROM pnl_attribution 
            WHERE timestamp >= %s AND timestamp <= %s
            ORDER BY ticker
            """,
            (start_utc, end_utc),
        )
        pnl_tickers = [row["ticker"] for row in cur.fetchall()]

        cur.execute(
            """
            SELECT DISTINCT ticker 
            FROM orders 
            WHERE created_at >= %s AND created_at <= %s
            ORDER BY ticker
            """,
            (start_utc, end_utc),
        )
        order_tickers = [row["ticker"] for row in cur.fetchall()]

        cur.execute(
            """
            SELECT DISTINCT market_ticker AS ticker, ts, ts_ms, created_time
            FROM kalshi_fills
            WHERE market_ticker IS NOT NULL
              AND (
                    (COALESCE(ts, ts_ms / 1000.0) >= %s AND COALESCE(ts, ts_ms / 1000.0) <= %s)
                    OR (ts IS NULL AND ts_ms IS NULL AND created_time IS NOT NULL)
              )
            ORDER BY market_ticker
            """,
            (start_ts, end_ts),
        )
        fill_tickers = []
        for row in cur.fetchall():
            ticker_val = row.get("ticker")
            if not ticker_val:
                continue
            if row.get("ts") is None and row.get("ts_ms") is None and row.get("created_time") is not None:
                parsed_ts = _parse_iso_timestamp_seconds(row.get("created_time"))
                if parsed_ts is None or not (start_ts <= parsed_ts <= end_ts):
                    continue
            fill_tickers.append(ticker_val)

        all_tickers = sorted(list(set(pnl_tickers + order_tickers + fill_tickers)))
        metrics["totals"]["active_market_count"] = len(all_tickers)

        if not all_tickers:
            return metrics

        # 3. Aggregate per-ticker PnL attribution
        all_day_fills: List[Dict[str, Any]] = []
        pnl_cols = _detect_table_columns(cur, "pnl_attribution")
        fill_cols = _detect_table_columns(cur, "kalshi_fills")
        has_session_baselines = {
            "session_start_realized_cents",
            "session_start_fees_cents",
        }.issubset(pnl_cols)
        has_post_position = "post_position" in fill_cols

        for ticker in all_tickers:
            cur.execute(
                """
                SELECT 
                    COUNT(*) as snapshot_count,
                    MIN(inventory_at_snapshot) as min_inventory,
                    MAX(inventory_at_snapshot) as max_inventory,
                    AVG(inventory_at_snapshot) as avg_inventory,
                    COUNT(DISTINCT rotation_session_id) as session_count
                FROM pnl_attribution
                WHERE ticker = %s AND timestamp >= %s AND timestamp <= %s
                """,
                (ticker, start_utc, end_utc),
            )
            agg = cur.fetchone() or {}

            snap_count = agg.get("snapshot_count") or 0
            metrics["totals"]["snapshot_count"] += snap_count

            starting_inventory = 0.0
            starting_unrealized = 0.0
            snap_realized_delta = 0.0
            snap_fees_delta = 0.0
            ending_unrealized = 0.0
            ending_inventory = 0
            has_inventory_snapshot = False
            prior_snap = None
            prior_same_session = False
            earliest_sess_id = None
            earliest_sess_first = None
            sessions: Dict[str, Dict[str, Any]] = {}

            if snap_count > 0:
                baseline_select = (
                    ",\n                        session_start_realized_cents,\n                        session_start_fees_cents"
                    if has_session_baselines
                    else ""
                )
                cur.execute(
                    f"""
                    SELECT
                        rotation_session_id,
                        realized_pnl_cents,
                        unrealized_pnl_cents,
                        total_fees_cents,
                        inventory_at_snapshot,
                        timestamp,
                        rn_asc,
                        rn_desc{baseline_select}
                    FROM (
                        SELECT
                            rotation_session_id,
                            realized_pnl_cents,
                            unrealized_pnl_cents,
                            total_fees_cents,
                            inventory_at_snapshot,
                            timestamp,
                            ROW_NUMBER() OVER (PARTITION BY rotation_session_id ORDER BY timestamp ASC, id ASC) AS rn_asc,
                            ROW_NUMBER() OVER (PARTITION BY rotation_session_id ORDER BY timestamp DESC, id DESC) AS rn_desc{baseline_select}
                        FROM pnl_attribution
                        WHERE ticker = %s AND timestamp >= %s AND timestamp <= %s
                    ) sub
                    WHERE rn_asc = 1 OR rn_desc = 1
                    ORDER BY timestamp ASC
                    """,
                    (ticker, start_utc, end_utc),
                )
                session_rows = cur.fetchall() or []
                if session_rows:
                    has_inventory_snapshot = True
                    for row in session_rows:
                        sess_id = str(row["rotation_session_id"])
                        entry = sessions.setdefault(sess_id, {"first": None, "last": None})
                        if row.get("rn_asc") == 1 or entry["first"] is None:
                            entry["first"] = row
                        if row.get("rn_desc") == 1 or entry["last"] is None:
                            entry["last"] = row

                    earliest_sess_id = min(
                        sessions.keys(),
                        key=lambda sid: sessions[sid]["first"]["timestamp"],
                    )
                    latest_sess_id = max(
                        sessions.keys(),
                        key=lambda sid: sessions[sid]["last"]["timestamp"],
                    )
                    earliest_sess_first = sessions[earliest_sess_id]["first"]

                    cur.execute(
                        """
                        SELECT rotation_session_id, realized_pnl_cents, unrealized_pnl_cents, total_fees_cents, inventory_at_snapshot, timestamp
                        FROM pnl_attribution
                        WHERE ticker = %s AND timestamp < %s
                        ORDER BY timestamp DESC, id DESC
                        LIMIT 1
                        """,
                        (ticker, start_utc),
                    )
                    prior_snap = cur.fetchone()

                    prior_same_session = (
                        prior_snap is not None
                        and str(prior_snap["rotation_session_id"]) == earliest_sess_id
                    )

                    overall_last = sessions[latest_sess_id]["last"]
                    ending_unrealized = float(overall_last["unrealized_pnl_cents"])
                    ending_inventory = int(overall_last["inventory_at_snapshot"])

            # 4. Aggregate quoting velocity & orders per ticker (do not treat 404 cancel races as fills)
            cur.execute(
                """
                SELECT 
                    COUNT(*) as total_orders,
                    COUNT(*) FILTER (WHERE action = 'buy') as buy_orders,
                    COUNT(*) FILTER (WHERE action = 'sell') as sell_orders,
                    COUNT(*) FILTER (WHERE status = 'resting') as resting_orders,
                    COUNT(*) FILTER (WHERE status = 'cancelled') as cancelled_orders,
                    COALESCE(SUM(count), 0) as total_contracts_quoted,
                    AVG(price) as avg_price_cents
                FROM orders
                WHERE ticker = %s AND created_at >= %s AND created_at <= %s
                """,
                (ticker, start_utc, end_utc),
            )
            ord_agg = cur.fetchone() or {}

            # 5. Fetch ground-truth executed fills from kalshi_fills for FIFO round-trip reconstruction
            post_pos_select = ",\n                    post_position" if has_post_position else ""
            cur.execute(
                f"""
                SELECT
                    COALESCE(client_order_id, order_id, fill_id) AS client_order_id,
                    (
                        SELECT o.client_order_id
                        FROM orders o
                        WHERE o.ticker = %s
                          AND o.created_at >= %s
                          AND o.created_at <= %s
                          AND (
                                (NULLIF(kalshi_fills.order_id, '') IS NOT NULL AND o.kalshi_order_id = kalshi_fills.order_id)
                                OR (NULLIF(kalshi_fills.client_order_id, '') IS NOT NULL AND o.client_order_id = kalshi_fills.client_order_id)
                          )
                        ORDER BY o.created_at ASC
                        LIMIT 1
                    ) AS session_order_id,
                    LOWER(action) AS action,
                    LOWER(side) AS side,
                    CASE
                        WHEN LOWER(side) = 'no' THEN COALESCE(no_price_dollars * 100.0, price_dollars * 100.0, 100.0 - yes_price_dollars * 100.0)
                        ELSE COALESCE(yes_price_dollars * 100.0, price_dollars * 100.0, 100.0 - no_price_dollars * 100.0)
                    END AS price,
                    quantity AS count,
                    COALESCE(fee_dollars * 100.0, 0.0) AS fee_cents,
                    COALESCE(is_taker, FALSE) AS is_taker,
                    ts,
                    ts_ms,
                    created_time AS raw_created_time,
                    id AS fill_row_id{post_pos_select}
                FROM kalshi_fills
                WHERE market_ticker = %s
                  AND (
                        (COALESCE(ts, ts_ms / 1000.0) >= %s AND COALESCE(ts, ts_ms / 1000.0) <= %s)
                        OR (ts IS NULL AND ts_ms IS NULL AND created_time IS NOT NULL)
                  )
                ORDER BY COALESCE(ts, ts_ms / 1000.0) ASC NULLS LAST, id ASC
                """,
                (ticker, start_utc, end_utc, ticker, start_ts, end_ts),
            )
            raw_ticker_fills = cur.fetchall() or []
            ticker_fills_with_sort: List[Tuple[float, int, Dict[str, Any]]] = []
            for idx, raw_fill in enumerate(raw_ticker_fills):
                has_raw_ts_fields = (
                    raw_fill.get("ts") is not None
                    or raw_fill.get("ts_ms") is not None
                    or raw_fill.get("raw_created_time") is not None
                    or isinstance(raw_fill.get("created_time"), str)
                )
                epoch_s = _resolve_fill_epoch_seconds(raw_fill)
                if raw_fill.get("ts") is None and raw_fill.get("ts_ms") is None and (
                    raw_fill.get("raw_created_time") is not None or isinstance(raw_fill.get("created_time"), str)
                ):
                    if epoch_s is None or not (start_ts <= epoch_s <= end_ts):
                        continue
                fill_copy = dict(raw_fill)
                if epoch_s is not None:
                    fill_copy["created_at"] = datetime.datetime.fromtimestamp(epoch_s, tz=datetime.timezone.utc)
                    sort_epoch = epoch_s
                else:
                    if has_raw_ts_fields:
                        continue
                    existing_dt = fill_copy.get("created_at")
                    sort_epoch = existing_dt.timestamp() if isinstance(existing_dt, datetime.datetime) else float(idx)
                row_id = fill_copy.get("fill_row_id")
                sort_id = int(row_id) if isinstance(row_id, int) else idx
                ticker_fills_with_sort.append((sort_epoch, sort_id, fill_copy))

            ticker_fills_with_sort.sort(key=lambda item: (item[0], item[1]))
            ticker_fills = [item[2] for item in ticker_fills_with_sort]
            all_day_fills.extend(ticker_fills)
            ticker_rt = compute_fifo_round_trips(ticker_fills)

            # Query latest pre-window fill when needed to validate pre-window boundary state
            # (stale unrealized marks across restarts and exact fractional flatness).
            pre_window_fill = None
            pre_window_fill_epoch = None
            if prior_snap is not None or (has_post_position and ticker_fills):
                cur.execute(
                    f"""
                    SELECT
                        ts,
                        ts_ms,
                        created_time AS raw_created_time,
                        id AS fill_row_id{post_pos_select}
                    FROM kalshi_fills
                    WHERE market_ticker = %s
                      AND (
                            COALESCE(ts, ts_ms / 1000.0) < %s
                            OR (ts IS NULL AND ts_ms IS NULL AND created_time IS NOT NULL)
                      )
                    ORDER BY COALESCE(ts, ts_ms / 1000.0) DESC NULLS LAST, id DESC
                    """,
                    (ticker, start_ts),
                )
                pre_rows = cur.fetchall() or []
                best_pre_key = None
                for idx_pre, prow in enumerate(pre_rows):
                    pepoch = _resolve_fill_epoch_seconds(prow)
                    if pepoch is None or pepoch >= start_ts:
                        continue
                    prow_id = prow.get("fill_row_id")
                    pkey = (pepoch, int(prow_id) if isinstance(prow_id, int) else idx_pre)
                    if best_pre_key is None or pkey > best_pre_key:
                        best_pre_key = pkey
                        pre_window_fill = prow
                        pre_window_fill_epoch = pepoch

            # Compute per-session realized PnL and fees deltas using persisted session-start
            # baselines when present, or pre-snapshot fill checks for legacy NULL rows.
            if sessions:
                ordered_session_ids = sorted(
                    sessions.keys(),
                    key=lambda sid: sessions[sid]["first"]["timestamp"],
                )
                prev_sess_last_epoch = start_ts
                for sess_id in ordered_session_ids:
                    bounds = sessions[sess_id]
                    sess_first = bounds["first"]
                    sess_last = bounds["last"]
                    sess_first_epoch = _resolve_snapshot_epoch_seconds(sess_first.get("timestamp"))
                    sess_last_epoch = _resolve_snapshot_epoch_seconds(sess_last.get("timestamp"))
                    if sess_id == earliest_sess_id and prior_same_session:
                        base_real = float(prior_snap["realized_pnl_cents"])
                        base_fees = float(prior_snap["total_fees_cents"])
                    elif (
                        sess_last.get("session_start_realized_cents") is not None
                        and sess_last.get("session_start_fees_cents") is not None
                    ):
                        # Post-migration snapshot with explicit session-start baseline (0.0 on restart,
                        # retained cumulative value on in-process reset_market_session).
                        base_real = float(sess_last["session_start_realized_cents"])
                        base_fees = float(sess_last["session_start_fees_cents"])
                    else:
                        # Legacy pre-migration row (NULL baseline): if a fill occurred in this session
                        # before sess_first, sess_first already reflects that fill (baseline=0.0);
                        # otherwise sess_first carries retained historical totals (baseline=sess_first).
                        has_pre_first_snap_fill = (
                            sess_first_epoch is not None
                            and any(
                                prev_sess_last_epoch <= item[0] <= sess_first_epoch
                                for item in ticker_fills_with_sort
                            )
                        )
                        if has_pre_first_snap_fill:
                            base_real = 0.0
                            base_fees = 0.0
                        else:
                            base_real = float(sess_first["realized_pnl_cents"])
                            base_fees = float(sess_first["total_fees_cents"])
                    snap_realized_delta += float(sess_last["realized_pnl_cents"]) - base_real
                    snap_fees_delta += float(sess_last["total_fees_cents"]) - base_fees
                    if sess_last_epoch is not None:
                        prev_sess_last_epoch = sess_last_epoch

            # Reconcile opening unrealized / inventory baseline across session boundaries
            # (applies uniformly to both same-session and restarted-session boundaries).
            if prior_snap is not None:
                prior_snap_epoch = _resolve_snapshot_epoch_seconds(prior_snap.get("timestamp"))
                pre_fill_after_prior = (
                    pre_window_fill is not None
                    and pre_window_fill_epoch is not None
                    and prior_snap_epoch is not None
                    and pre_window_fill_epoch > prior_snap_epoch
                )
                if pre_fill_after_prior and pre_window_fill.get("post_position") is not None:
                    pre_post_pos = float(pre_window_fill["post_position"])
                    if abs(pre_post_pos) < 1e-9:
                        # Position was flattened before midnight after prior_snap; do not fabricate
                        # opening unrealized PnL on today's session.
                        starting_inventory = 0.0
                        starting_unrealized = 0.0
                    else:
                        starting_inventory = pre_post_pos
                        starting_unrealized = float(prior_snap["unrealized_pnl_cents"])
                elif prior_same_session:
                    starting_inventory = float(prior_snap["inventory_at_snapshot"])
                    starting_unrealized = float(prior_snap["unrealized_pnl_cents"])
                else:
                    first_snap_epoch = (
                        _resolve_snapshot_epoch_seconds(earliest_sess_first.get("timestamp"))
                        if earliest_sess_first is not None
                        else None
                    )
                    fill_before_first_snap = (
                        first_snap_epoch is not None
                        and any(item[0] <= first_snap_epoch for item in ticker_fills_with_sort)
                    )
                    first_snap_flat = (
                        earliest_sess_first is not None
                        and int(earliest_sess_first.get("inventory_at_snapshot") or 0) == 0
                        and abs(float(earliest_sess_first.get("unrealized_pnl_cents") or 0.0)) < 1e-9
                    )
                    if first_snap_flat and not fill_before_first_snap:
                        starting_inventory = 0.0
                        starting_unrealized = 0.0
                    else:
                        starting_inventory = float(prior_snap["inventory_at_snapshot"])
                        starting_unrealized = float(prior_snap["unrealized_pnl_cents"])

            realized_delta = snap_realized_delta
            fees_delta = snap_fees_delta
            unrealized_delta = ending_unrealized - starting_unrealized

            total_orders = ord_agg.get("total_orders") or 0
            buy_orders = ord_agg.get("buy_orders") or 0
            sell_orders = ord_agg.get("sell_orders") or 0
            fills = len(ticker_fills)
            filled_orders = len({
                f.get("session_order_id")
                for f in ticker_fills
                if f.get("session_order_id")
            })
            maker_fills = sum(1 for f in ticker_fills if not f.get("is_taker"))
            taker_fills = sum(1 for f in ticker_fills if f.get("is_taker"))
            maker_fees_cents = sum(float(f.get("fee_cents") or 0.0) for f in ticker_fills if not f.get("is_taker"))
            taker_fees_cents = sum(float(f.get("fee_cents") or 0.0) for f in ticker_fills if f.get("is_taker"))
            if ticker_fills:
                # kalshi_fills is the exchange ground truth for fees paid during the session window.
                fees_delta = maker_fees_cents + taker_fees_cents
                # Require reliable, non-truncated boundary flatness evidence before overriding
                # snapshot realized PnL with day-only FIFO net realized PnL.
                starting_is_flat = abs(starting_inventory) < 1e-9
                if pre_window_fill is not None:
                    if pre_window_fill.get("post_position") is None:
                        starting_is_flat = False
                    else:
                        starting_is_flat = starting_is_flat and abs(float(pre_window_fill["post_position"])) < 1e-9

                ending_is_flat = abs(float(ending_inventory)) < 1e-9
                last_fill_post_pos = ticker_fills[-1].get("post_position")
                if has_inventory_snapshot:
                    ending_is_flat = (
                        ending_is_flat
                        and last_fill_post_pos is not None
                        and abs(float(last_fill_post_pos)) < 1e-9
                    )
                elif last_fill_post_pos is not None:
                    ending_is_flat = ending_is_flat and abs(float(last_fill_post_pos)) < 1e-9

                if (
                    starting_is_flat
                    and ending_is_flat
                    and abs(float(ticker_rt.get("open_unmatched_contracts", 0.0) or 0.0)) < 1e-9
                ):
                    realized_delta = float(ticker_rt.get("net_gross_realized_cents", 0.0)) - fees_delta
            cancels = ord_agg.get("cancelled_orders") or 0
            total_contracts = ord_agg.get("total_contracts_quoted") or 0

            ticker_metrics = {
                "snapshot_count": snap_count,
                "session_count": agg.get("session_count") or 0,
                "realized_delta_cents": realized_delta,
                "fees_delta_cents": fees_delta,
                "maker_fills": maker_fills,
                "taker_fills": taker_fills,
                "maker_fees_cents": maker_fees_cents,
                "taker_fees_cents": taker_fees_cents,
                "unrealized_delta_cents": unrealized_delta,
                "ending_unrealized_cents": ending_unrealized,
                "net_pnl_cents": realized_delta + unrealized_delta,
                "min_inventory": agg.get("min_inventory") if agg.get("min_inventory") is not None else 0,
                "max_inventory": agg.get("max_inventory") if agg.get("max_inventory") is not None else 0,
                "avg_inventory": float(agg.get("avg_inventory") or 0.0),
                "ending_inventory": ending_inventory,
                "has_inventory_snapshot": has_inventory_snapshot,
                "total_orders": total_orders,
                "buy_orders": buy_orders,
                "sell_orders": sell_orders,
                "fills": fills,
                "filled_orders": filled_orders,
                "cancelled_orders": cancels,
                "resting_orders": ord_agg.get("resting_orders") or 0,
                "total_contracts_quoted": total_contracts,
                "avg_price_cents": float(ord_agg.get("avg_price_cents") or 0.0),
                "trade_outcomes": ticker_rt,
            }

            metrics["tickers"][ticker] = ticker_metrics

            metrics["totals"]["total_realized_delta_cents"] += realized_delta
            metrics["totals"]["total_unrealized_delta_cents"] += unrealized_delta
            metrics["totals"]["total_fees_delta_cents"] += fees_delta
            metrics["totals"]["total_ending_unrealized_cents"] += ending_unrealized
            metrics["totals"]["net_strategy_pnl_cents"] += (realized_delta + unrealized_delta)
            metrics["totals"]["total_orders"] += total_orders
            metrics["totals"]["total_buy_orders"] += buy_orders
            metrics["totals"]["total_sell_orders"] += sell_orders
            metrics["totals"]["total_fills"] += fills
            metrics["totals"]["total_filled_orders"] += filled_orders
            metrics["totals"]["total_maker_fills"] += maker_fills
            metrics["totals"]["total_taker_fills"] += taker_fills
            metrics["totals"]["total_maker_fees_cents"] += maker_fees_cents
            metrics["totals"]["total_taker_fees_cents"] += taker_fees_cents
            metrics["totals"]["total_cancels"] += cancels
            metrics["totals"]["total_contracts_quoted"] += total_contracts

        # Overall FIFO round-trip trade totals aggregated per-ticker to avoid cross-ticker lot matching
        all_round_trips = []
        for t_data in metrics["tickers"].values():
            all_round_trips.extend(t_data.get("trade_outcomes", {}).get("round_trips", []))

        total_rts = len(all_round_trips)
        wins = sum(1 for rt in all_round_trips if rt.get("gross_pnl_cents", rt.get("gross_pnl", 0.0)) > 0)
        losses = sum(1 for rt in all_round_trips if rt.get("gross_pnl_cents", rt.get("gross_pnl", 0.0)) < 0)
        scratches = sum(1 for rt in all_round_trips if rt.get("gross_pnl_cents", rt.get("gross_pnl", 0.0)) == 0)
        gross_wins = sum(rt.get("gross_pnl_cents", rt.get("gross_pnl", 0.0)) for rt in all_round_trips if rt.get("gross_pnl_cents", rt.get("gross_pnl", 0.0)) > 0)
        gross_losses = sum(rt.get("gross_pnl_cents", rt.get("gross_pnl", 0.0)) for rt in all_round_trips if rt.get("gross_pnl_cents", rt.get("gross_pnl", 0.0)) < 0)
        net_gross = gross_wins + gross_losses

        metrics["totals"]["total_round_trips"] = total_rts
        metrics["totals"]["winning_trades"] = wins
        metrics["totals"]["losing_trades"] = losses
        metrics["totals"]["scratch_trades"] = scratches
        metrics["totals"]["win_rate_pct"] = (wins / total_rts * 100.0) if total_rts > 0 else 0.0
        decisive = wins + losses
        metrics["totals"]["win_rate_ex_scratches_pct"] = (wins / decisive * 100.0) if decisive > 0 else 0.0
        metrics["totals"]["gross_wins_cents"] = gross_wins
        metrics["totals"]["gross_losses_cents"] = gross_losses
        metrics["totals"]["net_gross_realized_cents"] = net_gross
        metrics["totals"]["avg_win_cents"] = (gross_wins / wins) if wins > 0 else 0.0
        metrics["totals"]["avg_loss_cents"] = (gross_losses / losses) if losses > 0 else 0.0
        metrics["totals"]["profit_factor"] = (gross_wins / abs(gross_losses)) if gross_losses != 0 else (999.0 if gross_wins > 0 else 0.0)

    return metrics


def generate_observations(metrics: Dict[str, Any]) -> List[str]:
    """Generates factual diagnostic observations based on session statistics."""
    observations: List[str] = []
    totals = metrics.get("totals", {})
    tickers = metrics.get("tickers", {})

    realized_cents = totals.get("total_realized_delta_cents", 0.0)
    fees_cents = totals.get("total_fees_delta_cents", 0.0)
    orders_total = totals.get("total_orders", 0)
    fills_total = totals.get("total_fills", 0)
    snapshots_total = totals.get("snapshot_count", 0)

    realized_dlr = realized_cents / 100.0
    fees_dlr = fees_cents / 100.0

    # 1. Order execution & velocity observation
    if orders_total == 0 and snapshots_total > 0:
        observations.append(
            "The bot completed quoting snapshots across active markets but recorded zero placed orders, "
            "indicating restrictive market discovery criteria or collar boundary gating."
        )
    elif orders_total > 0:
        _, fill_phrase = _format_fill_conversion_summary(
            orders_total,
            fills_total,
            totals.get("total_filled_orders", 0),
        )
        observations.append(
            f"The bot quoted {orders_total:,} orders ({totals.get('total_buy_orders', 0):,} BIDs, "
            f"{totals.get('total_sell_orders', 0):,} ASKs), yielding {fill_phrase} "
            f"and {totals.get('total_cancels', 0):,} cancellations or quote replacements."
        )

    # 2. Drawdown & inventory concentration observation
    concentrated_drawdowns = []
    # Sum of negative per-ticker realized deltas to avoid distortion from offsetting profits in other markets
    total_ticker_losses_cents = sum(
        abs(t_data.get("realized_delta_cents", 0.0))
        for t_data in tickers.values()
        if t_data.get("realized_delta_cents", 0.0) < 0
    )
    for ticker, t_data in tickers.items():
        t_real = t_data.get("realized_delta_cents", 0.0)
        min_inv = t_data.get("min_inventory", 0)
        max_inv = t_data.get("max_inventory", 0)
        if t_real < -50.0 and (abs(min_inv) >= 4 or abs(max_inv) >= 4):
            concentrated_drawdowns.append((ticker, t_real / 100.0, min_inv, max_inv, abs(t_real)))

    if concentrated_drawdowns:
        details = ", ".join([f"`{t}` (${loss:+.2f}, inv [{min_i}, {max_i:+}])" for t, loss, min_i, max_i, _ in concentrated_drawdowns])
        qualifying_loss_sum = sum(raw_cents for _, _, _, _, raw_cents in concentrated_drawdowns)
        if total_ticker_losses_cents > 0 and (qualifying_loss_sum / total_ticker_losses_cents) >= 0.50:
            pct = (qualifying_loss_sum / total_ticker_losses_cents * 100.0)
            observations.append(
                f"Session drawdown was concentrated in {details}, accounting for {pct:.1f}% of total ticker realized losses."
            )
        else:
            observations.append(
                f"Significant drawdown and inventory excursions occurred in {details}."
            )

    # 3. Inventory skew observation
    extreme_skew_tickers = []
    for ticker, t_data in tickers.items():
        min_inv = t_data.get("min_inventory", 0)
        max_inv = t_data.get("max_inventory", 0)
        if abs(min_inv) >= 10 or abs(max_inv) >= 10:
            extreme_skew_tickers.append((ticker, min_inv, max_inv))

    if extreme_skew_tickers:
        details = ", ".join([f"`{t}` [{low}, {high:+}]" for t, low, high in extreme_skew_tickers])
        observations.append(
            f"Substantial inventory accumulation occurred in {details}, indicating persistent one-sided flow "
            "during directional trending phases."
        )

    # 4. Fee drag observation
    if fees_cents > 0:
        if realized_cents > 0 and (fees_cents / realized_cents) > 0.40:
            observations.append(
                f"Exchange fees totaled ${fees_dlr:.2f}, consuming {(fees_cents / realized_cents * 100):.1f}% "
                f"of gross realized profits (${realized_dlr:.2f})."
            )
        elif realized_cents < 0 and fees_cents > abs(realized_cents) * 0.25:
            observations.append(
                f"Exchange fees of ${fees_dlr:.2f} represented {(fees_cents / abs(realized_cents) * 100):.1f}% "
                f"of the total realized drawdown."
            )
        else:
            observations.append(f"Kalshi transaction fees totaled ${fees_dlr:.2f} across executed trades.")

    # 5. Overnight risk & inventory resolution
    has_snaps = totals.get("snapshot_count", 0) > 0 or any(
        t_data.get("has_inventory_snapshot") or t_data.get("snapshot_count", 0) > 0 for t_data in tickers.values()
    )
    if not has_snaps:
        observations.append(
            "Inventory snapshot telemetry was unavailable for this session; overnight position resolution could not be verified."
        )
    else:
        ending_inv_total = sum(abs(t_data.get("ending_inventory") or 0) for t_data in tickers.values() if t_data.get("ending_inventory") is not None)
        untracked = [t for t, d in tickers.items() if not d.get("has_inventory_snapshot") and d.get("snapshot_count", 0) == 0]
        if ending_inv_total == 0:
            if untracked:
                observations.append(
                    f"Measured markets resolved or liquidated to 0 open contracts before session close ({len(untracked)} market(s) lacked snapshot telemetry)."
                )
            else:
                observations.append(
                    "All event markets resolved or liquidated to exactly 0 open contracts before session close, "
                    "eliminating overnight directional exposure."
                )
        else:
            if untracked:
                observations.append(
                    f"Carried {ending_inv_total} open contracts into session close across measured markets ({len(untracked)} market(s) lacked snapshot telemetry)."
                )
            else:
                observations.append(
                    f"Carried {ending_inv_total} open contracts into session close with active mark-to-market exposure."
                )

    if not observations:
        observations.append("Session execution proceeded within nominal operating tolerances.")

    return observations


def generate_recommendations(metrics: Dict[str, Any]) -> List[str]:
    """Generates actionable algorithmic tuning recommendations based on session statistics."""
    recommendations: List[str] = []
    totals = metrics.get("totals", {})
    tickers = metrics.get("tickers", {})

    realized_cents = totals.get("total_realized_delta_cents", 0.0)
    fees_cents = totals.get("total_fees_delta_cents", 0.0)
    orders_total = totals.get("total_orders", 0)
    fills_total = totals.get("total_fills", 0)
    snapshots_total = totals.get("snapshot_count", 0)

    min_recommendation_fills = 20

    # 1. Zero orders check
    if orders_total == 0 and snapshots_total > 0:
        recommendations.append(
            "Primary Consensus: Verify market discovery filters, event status (open vs closed), and collar boundaries "
            "to ensure the quoting engine enters active order placement."
        )

    # 2. Concentrated per-market drawdown mitigation (require meaningful sample size)
    liquidated_tickers = [
        t for t, d in tickers.items()
        if d.get("realized_delta_cents", 0.0) < -50.0 and (abs(d.get("min_inventory", 0)) >= 4 or abs(d.get("max_inventory", 0)) >= 4)
    ]
    if liquidated_tickers and fills_total >= min_recommendation_fills:
        recommendations.append(
            "Primary Consensus: Review per-market drawdown concentration and adverse-selection exit thresholds "
            "(POSITION_TIGHTEN_CENTS_PER_CONTRACT, POSITION_STOP_LOSS_CENTS_PER_CONTRACT) to bound single-market "
            "loss excursions during directional runs."
        )

    # 3. Fee drag reduction (require meaningful sample size so single-night variance does not trigger retuning)
    if fees_cents > 0 and fills_total >= min_recommendation_fills:
        configured_spread = None
        if "config" in globals():
            configured_spread = getattr(config, "MIN_DYNAMIC_SPREAD_CENTS", None)
            if configured_spread is None:
                configured_spread = getattr(config, "MIN_SPREAD", None)
        spread_context = (
            f"currently configured at {configured_spread}¢"
            if configured_spread is not None
            else "configured in MIN_DYNAMIC_SPREAD_CENTS"
        )
        if (realized_cents > 0 and (fees_cents / realized_cents) > 0.40) or (realized_cents < 0 and fees_cents > abs(realized_cents) * 0.25):
            recommendations.append(
                f"Secondary Consensus: Review the minimum dynamic spread floor (MIN_DYNAMIC_SPREAD_CENTS, {spread_context}) "
                f"and maker-vs-taker execution mix to verify half-spreads absorb Kalshi exchange transaction costs, "
                f"directly addressing the ${fees_cents/100.0:.2f} fee drag that represented "
                f"{(fees_cents / abs(realized_cents) * 100):.1f}% of the session drawdown."
                if realized_cents < 0 else
                f"Secondary Consensus: Review the minimum dynamic spread floor (MIN_DYNAMIC_SPREAD_CENTS, {spread_context}) "
                f"and maker-vs-taker execution mix to verify half-spreads absorb Kalshi exchange transaction costs, "
                f"preserving gross trading profits against fee erosion."
            )

    # 4. Inventory skew mitigation
    extreme_skew = any(abs(d.get("min_inventory", 0)) >= 10 or abs(d.get("max_inventory", 0)) >= 10 for d in tickers.values())
    if extreme_skew:
        recommendations.append(
            "Inventory Risk Consensus: Increase risk aversion parameter RISK_GAMMA (e.g. scale up by 25%–50%) to aggressively "
            "shade reservation prices away from directional momentum and prevent one-sided inventory accumulation during trending market runs."
        )

    # 5. Quoting velocity tolerance (only flag extreme API churn; passive sports MM normally runs <2% fill-to-order)
    if orders_total > 10000:
        recommendations.append(
            "API Efficiency Consensus: Review requote hysteresis and midpoint deadband thresholds "
            "(REQUOTE_THRESHOLD_CENTS) to reduce redundant quote replacement cycles."
        )

    if not recommendations:
        if 0 < fills_total < min_recommendation_fills:
            recommendations.append(
                f"Sample Size Consensus: Executed volume ({fills_total} fills) is below the statistical threshold "
                f"({min_recommendation_fills} fills) for parameter tuning; maintain current configuration and collect "
                "additional live sessions before adjusting spread and risk parameters."
            )
        else:
            recommendations.append(
                "Consensus Recommendation: Operational metrics, quoting velocity, and inventory distribution remained within "
                "target parameters; maintain current algorithmic configuration."
            )

    return recommendations


def format_markdown_report(metrics: Dict[str, Any]) -> str:
    """Formats the session metrics into a polished GitHub-flavored Markdown report in USD ($)."""
    target_date = metrics.get("date", "Unknown Date")
    tz_name = metrics.get("timezone", "America/New_York")
    totals = metrics.get("totals", {})
    tickers = metrics.get("tickers", {})
    observations = generate_observations(metrics)
    recommendations = generate_recommendations(metrics)

    realized_cents = totals.get("total_realized_delta_cents", 0.0)
    unrealized_delta_cents = totals.get("total_unrealized_delta_cents", 0.0)
    ending_unrealized_cents = totals.get("total_ending_unrealized_cents", 0.0)
    fees_cents = totals.get("total_fees_delta_cents", 0.0)
    net_pnl_cents = totals.get("net_strategy_pnl_cents", 0.0)

    # Dollar conversions
    realized_dlr = realized_cents / 100.0
    unrealized_delta_dlr = unrealized_delta_cents / 100.0
    ending_unrealized_dlr = ending_unrealized_cents / 100.0
    fees_dlr = fees_cents / 100.0
    net_pnl_dlr = net_pnl_cents / 100.0

    fills = totals.get("total_fills", 0)
    filled_orders = totals.get("total_filled_orders", 0)
    maker_fills = totals.get("total_maker_fills", 0)
    taker_fills = totals.get("total_taker_fills", 0)
    maker_fees_dlr = totals.get("total_maker_fees_cents", 0.0) / 100.0
    taker_fees_dlr = totals.get("total_taker_fees_cents", 0.0) / 100.0
    orders = totals.get("total_orders", 0)
    fill_rate_label, fill_rate_phrase = _format_fill_conversion_summary(orders, fills, filled_orders)

    total_rts = totals.get("total_round_trips", 0)
    wins = totals.get("winning_trades", 0)
    losses = totals.get("losing_trades", 0)
    scratches = totals.get("scratch_trades", 0)
    win_rate = totals.get("win_rate_pct", 0.0)
    win_rate_ex = totals.get("win_rate_ex_scratches_pct", 0.0)

    gross_wins_dlr = totals.get("gross_wins_cents", 0.0) / 100.0
    gross_losses_dlr = totals.get("gross_losses_cents", 0.0) / 100.0
    net_gross_realized_dlr = totals.get("net_gross_realized_cents", 0.0) / 100.0
    avg_win_dlr = totals.get("avg_win_cents", 0.0) / 100.0
    avg_loss_dlr = totals.get("avg_loss_cents", 0.0) / 100.0
    profit_factor = totals.get("profit_factor", 0.0)

    lines: List[str] = [
        f"# 📊 Daily Trading Performance Report: {target_date}",
        f"**Session Timezone**: `{tz_name}` ({metrics.get('start_local')} to {metrics.get('end_local')})",
        f"**UTC Window**: `{metrics.get('start_utc')}` to `{metrics.get('end_utc')}`",
        f"**Active Markets**: {totals.get('active_market_count', 0)} | **Total Quoting Snapshots**: {totals.get('snapshot_count', 0):,}",
        "",
        "---",
        "",
        "## 1. Executive Summary & Financial Accounting",
        "",
        "| Metric | Value ($) | Accounting Status |",
        "| :--- | :---: | :--- |",
        f"| **Session Realized PnL** | `${realized_dlr:+.2f}` | Locked-in round-trip cash delta ($\\Delta \\text{{Realized}}$) |",
        f"| **Session Unrealized PnL** | `${unrealized_delta_dlr:+.2f}` | Mark-to-Market delta ($\\Delta \\text{{Unrealized}}$) |",
        f"| **Ending Unrealized Value** | `${ending_unrealized_dlr:+.2f}` | Open inventory value at close |",
        f"| **Total Session Fees Paid** | `${fees_dlr:.2f}` | Kalshi exchange transaction costs |",
        f"| **Net Strategy PnL** | `${net_pnl_dlr:+.2f}` | $\\Delta \\text{{Realized}} + \\Delta \\text{{Unrealized}}$ |",
        "",
        "> [!NOTE]",
        f"> **Financial Invariant Check**: Total Strategy PnL reconciles strictly: "
        f"$\\Delta \\text{{Realized}} (${realized_dlr:+.2f}) + \\Delta \\text{{Unrealized}} (${unrealized_delta_dlr:+.2f}) = ${net_pnl_dlr:+.2f}$.",
        "",
        "### Why Realized PnL Ended Where It Did",
        "",
    ]

    # Explain Realized PnL
    if realized_cents > 0:
        lines.append(
            f"- **Net Profit Driver**: Realized PnL finished positive at **`${realized_dlr:+.2f}`**. "
            f"Gross spread capture from completed two-sided round trips exceeded exchange fees and inventory exit friction."
        )
    elif realized_cents < 0:
        residual_recon_dlr = (realized_cents - totals.get("net_gross_realized_cents", 0.0) + fees_cents) / 100.0
        lines.append(
            f"- **Net Drawdown Driver**: Realized PnL finished negative at **`${realized_dlr:+.2f}`**. "
            f"The session was impacted by three distinct factors: gross adverse selection on directional market moves "
            f"(**`${net_gross_realized_dlr:+.2f}`**), mandatory exchange transaction fees (**`${fees_dlr:.2f}`**), and residual "
            f"mark-to-market reconciliation adjustments (**`${residual_recon_dlr:+.2f}`**)."
        )
    else:
        lines.append(
            "- **Flat Session**: Realized PnL finished unchanged at **`$0.00`** (no completed round trips or balanced liquidity)."
        )

    if fees_cents > 0:
        pct_of_realized = (fees_cents / abs(realized_cents) * 100.0) if realized_cents != 0 else 0.0
        lines.append(
            f"- **Exchange Fee Impact**: Kalshi transaction fees totaled **`${fees_dlr:.2f}`**, "
            f"representing `{pct_of_realized:.1f}%` of the absolute realized PnL."
        )
    else:
        lines.append("- **Exchange Fee Impact**: $0.00 fees incurred during this session.")

    lines.extend([
        "",
        "---",
        "",
        "## 2. Win Rate Breakdown",
        "",
        "| Performance Metric | Session Value | Description |",
        "| :--- | :---: | :--- |",
        f"| **Total Completed Round Trips** | `{total_rts}` | Fully matched FIFO entry and exit executions |",
        f"| **Winning Trades (Profit)** | `{wins}` ({win_rate:.1f}%) | Exits executed at favorable half-spread or better |",
        f"| **Losing Trades (Loss)** | `{losses}` ({(losses/total_rts*100.0) if total_rts else 0.0:.1f}%) | Exits executed following adverse price moves or liquidation |",
        f"| **Scratch Trades (Break-even)** | `{scratches}` ({(scratches/total_rts*100.0) if total_rts else 0.0:.1f}%) | Flat round trips at identical entry and exit prices |",
        f"| **Win Rate (Excluding Scratches)** | `{win_rate_ex:.1f}%` | $\\text{{Wins}} / (\\text{{Wins}} + \\text{{Losses}})$ |",
        "",
        "### Why the Win Rate Ended Where It Did",
        "",
    ])

    if total_rts > 0:
        if win_rate >= 50.0:
            lines.append(
                f"- **Spread Capture Dominance**: The win rate finished strong at **`{win_rate:.1f}%`** "
                f"({wins} wins, {losses} losses, {scratches} scratch), indicating effective two-sided inventory turnover "
                "where quotes were regularly matched at favorable spreads."
            )
        else:
            lines.append(
                f"- **Directional Drift & Adverse Selection**: The win rate finished at **`{win_rate:.1f}%`** "
                f"({wins} wins, {losses} losses, {scratches} scratch). During periods of strong directional momentum, "
                "resting quotes on the contra-trend side are filled before orderbook repricing can occur, "
                "forcing round trips to be closed at less favorable levels."
            )
        lines.append(
            f"- **Payoff Ratio Dynamics**: Winning trades averaged **`${avg_win_dlr:+.2f}`**, "
            f"whereas losing trades averaged **`${avg_loss_dlr:+.2f}`**."
        )
    else:
        lines.append("- **No Round Trips**: Quoting was purely passive without executed fills.")

    lines.extend([
        "",
        "---",
        "",
        "## 3. Trade Outcomes Breakdown",
        "",
        "| Trade Outcome Metric | Session Value | Description |",
        "| :--- | :---: | :--- |",
        f"| **Total Quoting Orders Placed** | `{orders:,}` | {totals.get('total_buy_orders', 0):,} BIDs, {totals.get('total_sell_orders', 0):,} ASKs |",
        f"| **Executed Fills** | `{fills}` ({fill_rate_label}) | {maker_fills} Maker (`${maker_fees_dlr:.2f}` fees) / {taker_fills} Taker (`${taker_fees_dlr:.2f}` fees) |",
        f"| **Total Cancellations / Replacements** | `{totals.get('total_cancels', 0):,}` | Cancelled resting orders during price updates |",
        f"| **Profit Factor** | `{profit_factor:.2f}` | $\\text{{Gross Wins}} / |\\text{{Gross Losses}}|$ |",
        f"| **Gross Trading Profit (Wins)** | `${gross_wins_dlr:+.2f}` | Cumulative gains across all winning round trips |",
        f"| **Gross Trading Loss (Losses)** | `${gross_losses_dlr:+.2f}` | Cumulative losses across all losing round trips |",
        f"| **Net Gross Realized (Pre-Fees)** | `${net_gross_realized_dlr:+.2f}` | Gross spread capture before exchange fees |",
        f"| **Average Winning Trade** | `${avg_win_dlr:+.2f}` | Typical half-spread capture per winning round trip |",
        f"| **Average Losing Trade** | `${avg_loss_dlr:+.2f}` | Average loss per adverse move or liquidation slice |",
        "",
        "### Why Trade Outcomes Ended Where They Did",
        "",
        f"- **Quoting Velocity vs Fill Ratio**: Quoted {orders:,} orders across the session "
        f"({totals.get('total_buy_orders', 0):,} BIDs, {totals.get('total_sell_orders', 0):,} ASKs), "
        f"yielding {fill_rate_phrase} and "
        f"{totals.get('total_cancels', 0):,} cancellations or quote replacements.",
    ])

    if profit_factor >= 1.0:
        lines.append(
            f"- **Positive Profit Factor ({profit_factor:.2f})**: Gross trading profits (${gross_wins_dlr:+.2f}) "
            f"exceeded gross losses (${gross_losses_dlr:+.2f}), indicating positive structural edge before fees."
        )
    elif profit_factor > 0:
        lines.append(
            f"- **Sub-Unit Profit Factor ({profit_factor:.2f})**: Cumulative gross losses (${gross_losses_dlr:+.2f}) "
            f"outweighed gross trading profits (${gross_wins_dlr:+.2f}), reflecting adverse moves or inventory offloading friction."
        )

    liquidated_tickers = [
        t for t, d in tickers.items()
        if d.get("realized_delta_cents", 0.0) < -50.0 and (abs(d.get("min_inventory", 0)) >= 4 or abs(d.get("max_inventory", 0)) >= 4)
    ]
    if liquidated_tickers:
        t_names = ", ".join([f"`{t}`" for t in liquidated_tickers])
        lines.append(
            f"- **Collar & De-risking Impact**: Significant inventory offloading occurred in {t_names}, "
            "where safety collars or stop-loss mechanisms intervened to protect against total settlement-at-zero wipeout."
        )

    lines.extend([
        "",
        "---",
        "",
        "## 4. Market-by-Market Performance Breakdown",
        "",
        "| Market Ticker | Realized PnL ($) | Fees Paid ($) | Net PnL ($) | Inv Range [Min, Max] | Orders Placed | Fills | Win Rate |",
        "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
    ])

    if tickers:
        for ticker, t in sorted(tickers.items()):
            t_real_dlr = t["realized_delta_cents"] / 100.0
            t_fees_dlr = t["fees_delta_cents"] / 100.0
            t_net_dlr = t["net_pnl_cents"] / 100.0
            t_outcomes = t.get("trade_outcomes", {})
            t_wr = f"{t_outcomes.get('win_rate_pct', 0.0):.1f}%" if t_outcomes.get("total_round_trips", 0) > 0 else "N/A"
            inv_str = f"[{t['min_inventory']}, {t['max_inventory']:+}]"
            lines.append(
                f"| `{ticker}` | `${t_real_dlr:+.2f}` | `${t_fees_dlr:.2f}` | `${t_net_dlr:+.2f}` | `{inv_str}` | {t['total_orders']:,} | {t.get('fills', 0)} | {t_wr} |"
            )
    else:
        lines.append("| *No active markets recorded during this period* | - | - | - | - | - | - | - |")

    lines.extend([
        "",
        "---",
        "",
        "## 5. Algorithmic Observations",
        "",
    ])

    for obs in observations:
        lines.append(obs)
        lines.append("")

    lines.extend([
        "---",
        "",
        "## 6. Actionable Algorithmic Recommendations",
        "",
    ])

    for rec in recommendations:
        lines.append(rec)
        lines.append("")

    lines.append("")
    return "\n".join(lines)


def format_slack_report(metrics: Dict[str, Any]) -> str:
    """Formats the session metrics into a clean, compact Slack mrkdwn message."""
    target_date = metrics.get("date", "Unknown Date")
    tz_name = metrics.get("timezone", "America/New_York")
    totals = metrics.get("totals", {})
    tickers = metrics.get("tickers", {})
    observations = generate_observations(metrics)
    recommendations = generate_recommendations(metrics)

    realized_dlr = totals.get("total_realized_delta_cents", 0.0) / 100.0
    unrealized_delta_dlr = totals.get("total_unrealized_delta_cents", 0.0) / 100.0
    fees_dlr = totals.get("total_fees_delta_cents", 0.0) / 100.0
    net_pnl_dlr = totals.get("net_strategy_pnl_cents", 0.0) / 100.0

    fills = totals.get("total_fills", 0)
    maker_fills = totals.get("total_maker_fills", 0)
    taker_fills = totals.get("total_taker_fills", 0)
    orders = totals.get("total_orders", 0)
    cancels = totals.get("total_cancels", 0)

    total_rts = totals.get("total_round_trips", 0)
    wins = totals.get("winning_trades", 0)
    losses = totals.get("losing_trades", 0)
    scratches = totals.get("scratch_trades", 0)
    win_rate = totals.get("win_rate_pct", 0.0)
    win_rate_ex = totals.get("win_rate_ex_scratches_pct", 0.0)

    gross_wins_dlr = totals.get("gross_wins_cents", 0.0) / 100.0
    gross_losses_dlr = totals.get("gross_losses_cents", 0.0) / 100.0
    avg_win_dlr = totals.get("avg_win_cents", 0.0) / 100.0
    avg_loss_dlr = totals.get("avg_loss_cents", 0.0) / 100.0
    profit_factor = totals.get("profit_factor", 0.0)

    has_snaps = totals.get("snapshot_count", 0) > 0 or any(
        t.get("has_inventory_snapshot") or t.get("snapshot_count", 0) > 0 for t in tickers.values()
    )
    untracked_tickers = [t for t, d in tickers.items() if not d.get("has_inventory_snapshot") and d.get("snapshot_count", 0) == 0]
    ending_inv_total = sum(abs(t.get("ending_inventory") or 0) for t in tickers.values() if t.get("ending_inventory") is not None)
    if not has_snaps:
        ending_inv_str = "`N/A` (no snapshot telemetry)"
    elif untracked_tickers:
        ending_inv_str = f"`{ending_inv_total}` contracts (partial: {len(untracked_tickers)} market(s) unrecorded)"
    else:
        ending_inv_str = f"`{ending_inv_total}` contracts"

    lines = [
        f"📊 *Kalshi Trading Bot — Daily Performance Report: {target_date}*",
        f"*Session Timezone*: `{tz_name}` | *Active Markets*: {totals.get('active_market_count', 0)}",
        "",
        "━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━",
        "*1. FINANCIAL ACCOUNTING SUMMARY*",
        f"    • *Session Realized PnL*: `${realized_dlr:+.2f}`",
        f"    • *Session Unrealized PnL*: `${unrealized_delta_dlr:+.2f}`",
        f"    • *Net Strategy PnL*: `${net_pnl_dlr:+.2f}` (ΔRealized + ΔUnrealized)",
        f"    • *Total Session Fees Paid*: `${fees_dlr:.2f}`",
        f"    • *Ending Open Inventory*: {ending_inv_str}",
        "",
        "*2. EXECUTION & ROUND-TRIP DYNAMICS*",
        f"    • *Total Orders Quoted*: {orders:,} ({totals.get('total_buy_orders', 0):,} BIDs, {totals.get('total_sell_orders', 0):,} ASKs)",
        f"    • *Executed Fills*: {fills} ({maker_fills} Maker / {taker_fills} Taker) | *Cancellations / Replacements*: {cancels:,}",
        f"    • *Completed FIFO Round Trips*: {total_rts}",
        f"    • *Win / Loss / Scratch*: {wins} Wins ({win_rate:.1f}%) | {losses} Losses ({(losses/total_rts*100.0) if total_rts else 0.0:.1f}%) | {scratches} Scratches",
        f"    • *Win Rate (ex-scratches)*: *{win_rate_ex:.1f}%*",
        f"    • *Profit Factor*: *{profit_factor:.2f}* (Gross Wins: `${gross_wins_dlr:+.2f}` | Gross Losses: `${gross_losses_dlr:+.2f}`)",
        f"    • *Average Win / Loss*: `${avg_win_dlr:+.2f}` / `${avg_loss_dlr:+.2f}`",
        "",
        "*3. MARKET-BY-MARKET BREAKDOWN*",
        "```",
        f"{'Market':<35} {'Net PnL':>9} {'Fees':>8} {'Fills':>6} {'Win%':>7}",
    ]

    def _fmt_net_pnl(val: float) -> str:
        sign = "-" if val < 0 else ("+" if val > 0 else " ")
        return f"{sign}${abs(val):.2f}"

    for ticker, t in sorted(tickers.items()):
        t_net = t["net_pnl_cents"] / 100.0
        t_fees = t["fees_delta_cents"] / 100.0
        t_fills = t.get("fills", 0)
        t_outcomes = t.get("trade_outcomes", {})
        t_wr = f"{t_outcomes.get('win_rate_pct', 0.0):.1f}%" if t_outcomes.get("total_round_trips", 0) > 0 else "N/A"
        lines.append(f"{ticker:<35} {_fmt_net_pnl(t_net):>9} {f'${t_fees:.2f}':>8} {t_fills:>6} {t_wr:>7}")

    lines.append(f"{'TOTAL':<35} {_fmt_net_pnl(net_pnl_dlr):>9} {f'${fees_dlr:.2f}':>8} {fills:>6} {win_rate_ex:>6.1f}%")
    lines.extend([
        "```",
        "",
        "*4. OBSERVATIONS*",
    ])
    for obs in observations:
        lines.append(obs)
        lines.append("")

    lines.extend([
        "*5. RECOMMENDATIONS*",
    ])
    for rec in recommendations:
        lines.append(rec)
        lines.append("")

    lines.append("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

    return "\n".join(lines)


def send_slack_report(
    webhook_url: Optional[str],
    message: str,
    channel: Optional[str] = None,
    timeout: int = 10,
) -> bool:
    """Delivers a formatted report message to a Slack incoming webhook."""
    if not webhook_url:
        logger.error("No Slack webhook URL configured.")
        return False

    payload = {"text": message}
    if channel:
        payload["channel"] = channel
    try:
        resp = requests.post(
            webhook_url,
            json=payload,
            headers={"Content-Type": "application/json"},
            timeout=timeout,
        )
        if resp.status_code < 400:
            logger.info("Daily performance report successfully delivered to Slack.")
            return True
        else:
            logger.error(f"Failed to post report to Slack (HTTP {resp.status_code}): {resp.text}")
            return False
    except Exception as e:
        logger.error(f"Error posting daily report to Slack: {e}")
        return False


def main():
    parser = argparse.ArgumentParser(description="Generate daily trading performance analysis report.")
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Target date in YYYY-MM-DD format (defaults to yesterday in target timezone).",
    )
    parser.add_argument(
        "--tz",
        type=str,
        default="America/New_York",
        help="Timezone for the 24-hour trading session (default: America/New_York).",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Optional file path to write Markdown report.",
    )
    parser.add_argument(
        "--slack",
        action="store_true",
        default=False,
        help="Post the generated performance report to Slack webhook.",
    )
    parser.add_argument(
        "--webhook-url",
        type=str,
        default=DEFAULT_REPORTS_WEBHOOK_URL,
        help="Webhook URL for Slack delivery (defaults to REPORTS_WEBHOOK_URL or ALERT_WEBHOOK_URL).",
    )
    parser.add_argument(
        "--channel",
        type=str,
        default=DEFAULT_REPORTS_CHANNEL,
        help="Target Slack channel (defaults to REPORTS_SLACK_CHANNEL or #reports).",
    )
    parser.add_argument("--db-host", type=str, default=DEFAULT_DB_HOST, help="PostgreSQL host.")
    parser.add_argument("--db-port", type=int, default=DEFAULT_DB_PORT, help="PostgreSQL port.")
    parser.add_argument("--db-name", type=str, default=DEFAULT_DB_NAME, help="PostgreSQL database name.")
    parser.add_argument("--db-user", type=str, default=DEFAULT_DB_USER, help="PostgreSQL user.")
    parser.add_argument("--db-password", type=str, default=DEFAULT_DB_PASSWORD, help="PostgreSQL password.")

    args = parser.parse_args()

    # Determine target date in local timezone
    tz = zoneinfo.ZoneInfo(args.tz)
    now_local = datetime.datetime.now(tz)
    if args.date:
        try:
            target_date = datetime.date.fromisoformat(args.date)
        except ValueError:
            print(f"Error: Invalid date format {args.date!r}. Expected YYYY-MM-DD.", file=sys.stderr)
            sys.exit(1)
    else:
        target_date = (now_local - datetime.timedelta(days=1)).date()

    try:
        conn = get_db_connection(
            host=args.db_host,
            port=args.db_port,
            dbname=args.db_name,
            user=args.db_user,
            password=args.db_password,
        )
    except Exception as e:
        print(f"Error connecting to PostgreSQL database at {args.db_host}:{args.db_port}/{args.db_name}: {e}", file=sys.stderr)
        sys.exit(1)

    try:
        metrics = fetch_daily_metrics(conn, target_date, tz_name=args.tz)
        report = format_markdown_report(metrics)

        if args.output:
            with open(args.output, "w", encoding="utf-8") as f:
                f.write(report)
            print(f"Daily performance report written to: {args.output}")
        else:
            print(report)

        if args.slack:
            slack_msg = format_slack_report(metrics)
            success = send_slack_report(args.webhook_url, slack_msg, channel=args.channel)
            if not success:
                sys.exit(1)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
