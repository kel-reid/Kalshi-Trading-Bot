"""
Unit Tests for Daily Report Generation
Validates:
1. compute_fifo_round_trips properly calculates FIFO round trips for YES and NO contracts.
2. fetch_daily_metrics includes both 'verified_executed' and 'cancelled_or_filled_404' orders.
"""

import datetime
from unittest.mock import MagicMock, patch
import pytest

from scripts.generate_daily_report import (
    compute_fifo_round_trips,
    fetch_daily_metrics,
    format_markdown_report,
    format_slack_report,
    send_slack_report,
    generate_observations,
    generate_recommendations,
)


def test_compute_fifo_round_trips_matched():
    fills = [
        {"action": "buy", "side": "yes", "price": 40.0, "count": 10, "created_at": datetime.datetime.now()},
        {"action": "sell", "side": "yes", "price": 45.0, "count": 10, "created_at": datetime.datetime.now()},
    ]
    res = compute_fifo_round_trips(fills)
    assert res["total_round_trips"] == 1
    assert res["winning_trades"] == 1
    assert res["losing_trades"] == 0
    assert res["gross_wins_cents"] == 50.0  # (45 - 40) * 10 = +50c
    assert res["open_unmatched_contracts"] == 0


def test_compute_fifo_round_trips_loss():
    fills = [
        {"action": "buy", "side": "yes", "price": 50.0, "count": 5, "created_at": datetime.datetime.now()},
        {"action": "sell", "side": "yes", "price": 42.0, "count": 5, "created_at": datetime.datetime.now()},
    ]
    res = compute_fifo_round_trips(fills)
    assert res["total_round_trips"] == 1
    assert res["winning_trades"] == 0
    assert res["losing_trades"] == 1
    assert res["gross_losses_cents"] == -40.0  # (42 - 50) * 5 = -40c
    assert res["open_unmatched_contracts"] == 0


def test_fetch_daily_metrics_uses_kalshi_fills_and_ignores_404_orders():
    """Verify fetch_daily_metrics reads fills/fees/maker-taker from kalshi_fills and does not count 404 cancel races."""
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    now = datetime.datetime(2026, 10, 27, 20, 0, 0, tzinfo=datetime.timezone.utc)
    mock_cur.fetchall.side_effect = [
        [{"ticker": "KXTEST-TICKER"}],  # 1. pnl_attribution distinct tickers
        [],                             # 2. orders distinct tickers
        [],                             # 3. kalshi_fills distinct tickers
        [                               # 4. kalshi_fills rows for KXTEST-TICKER
            {
                "client_order_id": "ord-buy-1",
                "action": "buy",
                "side": "yes",
                "price": 45.0,
                "count": 2,
                "fee_cents": 0.0,
                "is_taker": False,
                "created_at": now,
            },
            {
                "client_order_id": "ord-sell-1",
                "action": "sell",
                "side": "yes",
                "price": 50.0,
                "count": 2,
                "fee_cents": 2.0,
                "is_taker": True,
                "created_at": now + datetime.timedelta(seconds=5),
            },
        ],
    ]
    mock_cur.fetchone.side_effect = [
        {"snapshot_count": 0},
        {
            "total_orders": 10,
            "buy_orders": 5,
            "sell_orders": 5,
            "resting_orders": 0,
            "cancelled_orders": 8,
            "total_contracts_quoted": 50,
            "avg_price_cents": 50.0,
        },
    ]

    target_date = datetime.date(2026, 10, 27)
    metrics = fetch_daily_metrics(mock_conn, target_date=target_date)

    calls = mock_cur.execute.call_args_list
    sql_statements = [call[0][0] for call in calls]

    # orders aggregation must not treat cancelled_or_filled_404 as executed fills
    agg_query = next(q for q in sql_statements if "COUNT(*) as total_orders" in q)
    assert "cancelled_or_filled_404" not in agg_query

    # ground-truth fill reconstruction comes from kalshi_fills
    fill_query = next(q for q in sql_statements if "FROM kalshi_fills" in q and "COALESCE(is_taker, FALSE)" in q)
    assert "fee_dollars * 100.0" in fill_query

    t = metrics["tickers"]["KXTEST-TICKER"]
    assert t["fills"] == 2
    assert t["maker_fills"] == 1
    assert t["taker_fills"] == 1
    assert t["maker_fees_cents"] == 0.0
    assert t["taker_fees_cents"] == 2.0
    assert t["fees_delta_cents"] == 2.0
    assert metrics["totals"]["total_fills"] == 2
    assert metrics["totals"]["total_maker_fills"] == 1
    assert metrics["totals"]["total_taker_fills"] == 1

    md = format_markdown_report(metrics)
    assert "Maker" in md and "Taker" in md
    slack = format_slack_report(metrics)
    assert "1 Maker / 1 Taker" in slack


def test_format_slack_report():
    metrics = {
        "date": "2026-11-22",
        "timezone": "America/New_York",
        "totals": {
            "total_realized_delta_cents": -258.0,
            "total_unrealized_delta_cents": -15.0,
            "total_fees_delta_cents": 73.0,
            "net_strategy_pnl_cents": -273.0,
            "total_orders": 707,
            "total_buy_orders": 343,
            "total_sell_orders": 364,
            "total_fills": 55,
            "total_cancels": 642,
            "active_market_count": 2,
            "total_round_trips": 39,
            "winning_trades": 12,
            "losing_trades": 26,
            "scratch_trades": 1,
            "win_rate_pct": 30.8,
            "win_rate_ex_scratches_pct": 31.6,
            "gross_wins_cents": 388.0,
            "gross_losses_cents": -609.0,
            "avg_win_cents": 32.0,
            "avg_loss_cents": -23.0,
            "profit_factor": 0.64,
        },
        "tickers": {
            "KXTEST-1": {
                "net_pnl_cents": -175.0,
                "fees_delta_cents": 51.0,
                "fills": 15,
                "trade_outcomes": {"win_rate_pct": 10.0, "total_round_trips": 10},
            },
            "KXTEST-2": {
                "net_pnl_cents": 0.0,
                "fees_delta_cents": 69.0,
                "fills": 36,
                "trade_outcomes": {"win_rate_pct": 39.1, "total_round_trips": 20},
            },
        },
    }

    report = format_slack_report(metrics)
    assert "*Kalshi Trading Bot — Daily Performance Report: 2026-11-22*" in report
    assert "    • *Session Realized PnL*: `$-2.58`" in report
    assert "    • *Net Strategy PnL*: `$-2.73`" in report
    assert "    • *Total Session Fees Paid*: `$0.73`" in report
    assert "    • *Win Rate (ex-scratches)*: *31.6%*" in report
    assert "    • *Profit Factor*: *0.64*" in report
    assert "KXTEST-1" in report
    assert "KXTEST-2" in report

    # Verify Section 4 and Section 5 headers and absence of bullet points
    assert "*4. OBSERVATIONS*" in report
    assert "*5. RECOMMENDATIONS*" in report
    sec4_text = report.split("*4. OBSERVATIONS*")[1].split("*5. RECOMMENDATIONS*")[0]
    sec5_text = report.split("*5. RECOMMENDATIONS*")[1].split("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")[0]
    assert "•" not in sec4_text
    assert "•" not in sec5_text


def test_generate_observations_and_recommendations():
    metrics = {
        "date": "2026-11-22",
        "timezone": "America/New_York",
        "totals": {
            "total_realized_delta_cents": -258.0,
            "total_fees_delta_cents": 73.0,
            "total_orders": 707,
            "total_fills": 55,
            "total_buy_orders": 343,
            "total_sell_orders": 364,
            "total_cancels": 642,
            "snapshot_count": 100,
        },
        "tickers": {
            "KXTEST-1": {
                "realized_delta_cents": -175.0,
                "min_inventory": -8,
                "max_inventory": 6,
                "ending_inventory": 0,
                "has_inventory_snapshot": True,
            },
        },
    }
    obs = generate_observations(metrics)
    recs = generate_recommendations(metrics)
    assert len(obs) > 0
    assert len(recs) > 0
    # Check that neither obs nor recs start with bullet characters
    for o in obs:
        assert not o.strip().startswith("•")
        assert not o.strip().startswith("- ")
    for r in recs:
        assert not r.strip().startswith("•")
        assert not r.strip().startswith("- ")
        # Ensure recommendations formulate a clear consensus without ambiguous ' or ' options
        assert " or " not in r.lower()
        assert "consensus" in r.lower()


def test_drawdown_concentration_majority_vs_minority():
    # Majority case: qualifying loss is 175 of 200 (87.5% >= 50%)
    majority_metrics = {
        "totals": {"total_realized_delta_cents": -200.0, "snapshot_count": 50},
        "tickers": {
            "KXTEST-1": {"realized_delta_cents": -175.0, "min_inventory": -8, "max_inventory": 6, "has_inventory_snapshot": True},
            "KXTEST-2": {"realized_delta_cents": -25.0, "min_inventory": -1, "max_inventory": 1, "has_inventory_snapshot": True},
        },
    }
    obs_maj = generate_observations(majority_metrics)
    assert any("concentrated in `KXTEST-1`" in o and "87.5%" in o for o in obs_maj)
    # Ensure unmeasured causal claims are absent
    for o in obs_maj:
        assert "score momentum" not in o
        assert "collars" not in o

    # Minority case: qualifying loss is 60 of 1000 (6.0% < 50%)
    minority_metrics = {
        "totals": {"total_realized_delta_cents": -1000.0, "snapshot_count": 50},
        "tickers": {
            "KXTEST-A": {"realized_delta_cents": -60.0, "min_inventory": -4, "max_inventory": 4, "has_inventory_snapshot": True},
            "KXTEST-B": {"realized_delta_cents": -940.0, "min_inventory": -1, "max_inventory": 1, "has_inventory_snapshot": True},
        },
    }
    obs_min = generate_observations(minority_metrics)
    # Should NOT claim majority
    assert not any("accounting for" in o and "majority" in o for o in obs_min)
    assert any("Significant drawdown and inventory excursions occurred in `KXTEST-A`" in o for o in obs_min)

    # Offsetting profit case: A loses 60c (inv 4), B loses 940c (inv 1), C gains 900c.
    # Net session realized is -100c, but gross ticker losses are 1,000c.
    # A accounts for only 6% of gross ticker losses, so it must NOT be reported as a 60% majority.
    offsetting_profit_metrics = {
        "totals": {"total_realized_delta_cents": -100.0, "snapshot_count": 50},
        "tickers": {
            "KXTEST-A": {"realized_delta_cents": -60.0, "min_inventory": -4, "max_inventory": 4, "has_inventory_snapshot": True},
            "KXTEST-B": {"realized_delta_cents": -940.0, "min_inventory": -1, "max_inventory": 1, "has_inventory_snapshot": True},
            "KXTEST-C": {"realized_delta_cents": 900.0, "min_inventory": 0, "max_inventory": 0, "has_inventory_snapshot": True},
        },
    }
    obs_offset = generate_observations(offsetting_profit_metrics)
    assert not any("accounting for" in o for o in obs_offset)
    assert any("Significant drawdown and inventory excursions occurred in `KXTEST-A`" in o for o in obs_offset)

    # All-negative inventory range case: min -8, max -4
    # Must format as `[-8, -4]` and NOT `[-8, +-4]`
    all_neg_metrics = {
        "totals": {"total_realized_delta_cents": -200.0, "snapshot_count": 50},
        "tickers": {
            "KXTEST-NEG": {"realized_delta_cents": -175.0, "min_inventory": -8, "max_inventory": -4, "has_inventory_snapshot": True},
        },
    }
    obs_all_neg = generate_observations(all_neg_metrics)
    assert any("`KXTEST-NEG` ($-1.75, inv [-8, -4])" in o for o in obs_all_neg)
    assert not any("+-4" in o for o in obs_all_neg)


def test_ending_inventory_telemetry_availability():
    # Case 1: No snapshots recorded
    no_snap_metrics = {
        "totals": {"snapshot_count": 0, "total_orders": 10},
        "tickers": {"KXTEST-1": {"ending_inventory": 0, "has_inventory_snapshot": False, "snapshot_count": 0}},
    }
    obs_no_snap = generate_observations(no_snap_metrics)
    assert any("Inventory snapshot telemetry was unavailable" in o for o in obs_no_snap)
    assert not any("All event markets resolved or liquidated to exactly 0" in o for o in obs_no_snap)

    # Case 2: Complete snapshots recorded with 5 open contracts
    open_inv_metrics = {
        "totals": {"snapshot_count": 50, "total_orders": 10},
        "tickers": {"KXTEST-1": {"ending_inventory": 5, "has_inventory_snapshot": True, "snapshot_count": 50}},
    }
    obs_open = generate_observations(open_inv_metrics)
    assert any("Carried 5 open contracts into session close" in o for o in obs_open)


def test_ending_inventory_telemetry_partial_coverage():
    # Case 1: Partial coverage with 0 measured contracts
    partial_flat_metrics = {
        "totals": {"snapshot_count": 25, "total_orders": 20},
        "tickers": {
            "KXTEST-MEASURED": {"ending_inventory": 0, "has_inventory_snapshot": True, "snapshot_count": 25, "net_pnl_cents": 0, "fees_delta_cents": 0},
            "KXTEST-UNRECORDED": {"ending_inventory": 0, "has_inventory_snapshot": False, "snapshot_count": 0, "net_pnl_cents": 0, "fees_delta_cents": 0},
        },
    }
    obs_partial_flat = generate_observations(partial_flat_metrics)
    assert any("Measured markets resolved or liquidated to 0 open contracts before session close (1 market(s) lacked snapshot telemetry)." in o for o in obs_partial_flat)
    slack_partial_flat = format_slack_report(partial_flat_metrics)
    assert "• *Ending Open Inventory*: `0` contracts (partial: 1 market(s) unrecorded)" in slack_partial_flat

    # Case 2: Partial coverage with 5 measured open contracts
    partial_open_metrics = {
        "totals": {"snapshot_count": 25, "total_orders": 20},
        "tickers": {
            "KXTEST-MEASURED": {"ending_inventory": 5, "has_inventory_snapshot": True, "snapshot_count": 25, "net_pnl_cents": 0, "fees_delta_cents": 0},
            "KXTEST-UNRECORDED": {"ending_inventory": 0, "has_inventory_snapshot": False, "snapshot_count": 0, "net_pnl_cents": 0, "fees_delta_cents": 0},
        },
    }
    obs_partial_open = generate_observations(partial_open_metrics)
    assert any("Carried 5 open contracts into session close across measured markets (1 market(s) lacked snapshot telemetry)." in o for o in obs_partial_open)
    slack_partial_open = format_slack_report(partial_open_metrics)
    assert "• *Ending Open Inventory*: `5` contracts (partial: 1 market(s) unrecorded)" in slack_partial_open


def test_inventory_risk_consensus_no_incorrect_gamma_baseline():
    metrics = {
        "totals": {"total_realized_delta_cents": 0.0, "total_orders": 50, "snapshot_count": 10},
        "tickers": {"KXTEST-SKEW": {"min_inventory": -12, "max_inventory": 2}},
    }
    recs = generate_recommendations(metrics)
    assert any("Inventory Risk Consensus" in r for r in recs)
    for r in recs:
        # Assert no hardcoded obsolete baseline
        assert "from 0.7 to 1.0" not in r
        assert "0.7" not in r


def test_slack_summary_ending_inventory_consistency():
    # Case 1: Open contracts carried
    metrics_open = {
        "date": "2026-11-22",
        "timezone": "America/New_York",
        "totals": {
            "total_realized_delta_cents": 0.0,
            "total_unrealized_delta_cents": 0.0,
            "total_fees_delta_cents": 0.0,
            "net_strategy_pnl_cents": 0.0,
            "snapshot_count": 20,
            "total_orders": 10,
        },
        "tickers": {
            "KXTEST-1": {"ending_inventory": 5, "has_inventory_snapshot": True, "net_pnl_cents": 0, "fees_delta_cents": 0},
        },
    }
    report_open = format_slack_report(metrics_open)
    assert "• *Ending Open Inventory*: `5` contracts" in report_open

    # Case 2: No snapshot telemetry
    metrics_no_snap = {
        "date": "2026-11-22",
        "timezone": "America/New_York",
        "totals": {
            "total_realized_delta_cents": 0.0,
            "total_unrealized_delta_cents": 0.0,
            "total_fees_delta_cents": 0.0,
            "net_strategy_pnl_cents": 0.0,
            "snapshot_count": 0,
            "total_orders": 10,
        },
        "tickers": {
            "KXTEST-1": {"ending_inventory": 0, "has_inventory_snapshot": False, "net_pnl_cents": 0, "fees_delta_cents": 0},
        },
    }
    report_no_snap = format_slack_report(metrics_no_snap)
    assert "• *Ending Open Inventory*: `N/A` (no snapshot telemetry)" in report_no_snap


def test_send_slack_report_success():
    with patch("requests.post") as mock_post:
        mock_post.return_value.status_code = 200
        mock_post.return_value.text = "ok"

        success = send_slack_report("https://hooks.slack.com/services/TEST", "Test Report")
        assert success is True
        mock_post.assert_called_once_with(
            "https://hooks.slack.com/services/TEST",
            json={"text": "Test Report"},
            headers={"Content-Type": "application/json"},
            timeout=10,
        )


def test_send_slack_report_with_channel():
    with patch("requests.post") as mock_post:
        mock_post.return_value.status_code = 200
        mock_post.return_value.text = "ok"

        success = send_slack_report("https://hooks.slack.com/services/TEST", "Test Report", channel="#reports")
        assert success is True
        mock_post.assert_called_once_with(
            "https://hooks.slack.com/services/TEST",
            json={"text": "Test Report", "channel": "#reports"},
            headers={"Content-Type": "application/json"},
            timeout=10,
        )


def test_send_slack_report_failure_status():
    with patch("requests.post") as mock_post:
        mock_post.return_value.status_code = 404
        mock_post.return_value.text = "Not Found"

        success = send_slack_report("https://hooks.slack.com/services/TEST", "Test Report")
        assert success is False


def test_send_slack_report_no_url():
    success = send_slack_report(None, "Test Report")
    assert success is False


def test_fetch_daily_metrics_resolves_created_time_and_skips_unparseable():
    """
    Fills in kalshi_fills with ts=None and ts_ms=None must resolve created_time consistently
    in discovery, detail filtering, and ordering, without crashing on invalid created_time strings.
    """
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    # Target date: 2026-10-27 in America/New_York (EDT UTC-4 -> 2026-10-27T04:00:00Z .. 2026-10-28T03:59:59Z)
    target_date = datetime.date(2026, 10, 27)
    mock_cur.fetchall.side_effect = [
        [],  # 1. pnl_attribution tickers
        [],  # 2. orders tickers
        [    # 3. kalshi_fills candidate tickers (one valid created_time, one wrong day, one malformed)
            {"ticker": "KXVALID-CT", "ts": None, "ts_ms": None, "created_time": "2026-10-27T18:00:00Z"},
            {"ticker": "KXOLD-DAY", "ts": None, "ts_ms": None, "created_time": "2026-10-20T18:00:00Z"},
            {"ticker": "KXBAD-TS", "ts": None, "ts_ms": None, "created_time": "not-a-timestamp"},
        ],
        [    # 4. kalshi_fills rows for KXVALID-CT (created_time-only BUY before ts SELL, plus invalid & out-of-window rows)
            {
                "client_order_id": "c-sell",
                "session_order_id": "ord-sell-1",
                "action": "sell",
                "side": "yes",
                "price": 52.0,
                "count": 2,
                "fee_cents": 0.0,
                "is_taker": False,
                "ts": datetime.datetime(2026, 10, 27, 19, 0, 0, tzinfo=datetime.timezone.utc).timestamp(),
                "ts_ms": None,
                "raw_created_time": None,
                "fill_row_id": 2,
            },
            {
                "client_order_id": "c-buy",
                "session_order_id": "ord-buy-1",
                "action": "buy",
                "side": "yes",
                "price": 45.0,
                "count": 2,
                "fee_cents": 0.0,
                "is_taker": False,
                "ts": None,
                "ts_ms": None,
                "raw_created_time": "2026-10-27T18:00:00Z",
                "fill_row_id": 1,
            },
            {
                "client_order_id": "c-bad",
                "order_ref": "ord-bad",
                "action": "buy",
                "side": "yes",
                "price": 40.0,
                "count": 1,
                "fee_cents": 0.0,
                "is_taker": False,
                "ts": None,
                "ts_ms": None,
                "raw_created_time": "garbage-iso-string",
                "fill_row_id": 3,
            },
            {
                "client_order_id": "c-wrongday",
                "order_ref": "ord-wrongday",
                "action": "buy",
                "side": "yes",
                "price": 40.0,
                "count": 1,
                "fee_cents": 0.0,
                "is_taker": False,
                "ts": None,
                "ts_ms": None,
                "raw_created_time": "2026-10-20T18:00:00Z",
                "fill_row_id": 4,
            },
        ],
    ]
    mock_cur.fetchone.side_effect = [
        {"snapshot_count": 0},
        {
            "total_orders": 4,
            "buy_orders": 2,
            "sell_orders": 2,
            "resting_orders": 0,
            "cancelled_orders": 2,
            "total_contracts_quoted": 8,
            "avg_price_cents": 48.5,
        },
    ]

    metrics = fetch_daily_metrics(mock_conn, target_date=target_date)

    assert list(metrics["tickers"].keys()) == ["KXVALID-CT"]
    t = metrics["tickers"]["KXVALID-CT"]
    assert t["fills"] == 2
    assert t["filled_orders"] == 2
    assert t["trade_outcomes"]["total_round_trips"] == 1
    assert t["trade_outcomes"]["winning_trades"] == 1
    assert t["trade_outcomes"]["gross_wins_cents"] == 14.0


def test_daily_report_separates_partial_fill_executions_from_order_conversion():
    """
    When 1 quoted order generates 3 partial fills out of 2 quoted orders, execution count
    stays 3 while order conversion reports 50.0% (1/2) rather than 150% fill conversion.
    """
    metrics_with_distinct = {
        "date": "2026-10-27",
        "timezone": "America/New_York",
        "totals": {
            "total_realized_delta_cents": 10.0,
            "total_unrealized_delta_cents": 0.0,
            "total_ending_unrealized_cents": 0.0,
            "total_fees_delta_cents": 0.0,
            "net_strategy_pnl_cents": 10.0,
            "total_orders": 2,
            "total_buy_orders": 1,
            "total_sell_orders": 1,
            "total_fills": 3,
            "total_filled_orders": 1,
            "total_maker_fills": 3,
            "total_taker_fills": 0,
            "total_maker_fees_cents": 0.0,
            "total_taker_fees_cents": 0.0,
            "total_cancels": 1,
            "active_market_count": 1,
            "snapshot_count": 10,
            "total_round_trips": 1,
            "winning_trades": 1,
            "losing_trades": 0,
            "scratch_trades": 0,
            "win_rate_pct": 100.0,
            "win_rate_ex_scratches_pct": 100.0,
            "gross_wins_cents": 10.0,
            "gross_losses_cents": 0.0,
            "net_gross_realized_cents": 10.0,
            "avg_win_cents": 10.0,
            "avg_loss_cents": 0.0,
            "profit_factor": 999.0,
        },
        "tickers": {},
    }

    obs = " ".join(generate_observations(metrics_with_distinct))
    md = format_markdown_report(metrics_with_distinct)
    assert "50.0% session order conversion" in obs
    assert "150.0% fill conversion" not in obs
    assert "50.0% order conversion" in md
    assert "150.0% fill conversion" not in md

    # When total_filled_orders is unavailable, label ratio explicitly as executions per quoted order
    metrics_legacy = {**metrics_with_distinct, "totals": {**metrics_with_distinct["totals"], "total_filled_orders": 0}}
    obs_legacy = " ".join(generate_observations(metrics_legacy))
    assert "150.0% executions per quoted order" in obs_legacy
    assert "fill conversion rate" not in obs_legacy

    # Defensive invariant: never report > 100% order conversion even on inconsistent totals
    metrics_over = {**metrics_with_distinct, "totals": {**metrics_with_distinct["totals"], "total_filled_orders": 5}}
    obs_over = " ".join(generate_observations(metrics_over))
    assert "order conversion" not in obs_over
    assert "150.0% executions per quoted order" in obs_over


def test_fetch_daily_metrics_excludes_pre_session_orders_from_order_conversion():
    """
    Fills during the session referencing pre-session orders (session_order_id=None)
    must still count in executions/fees/FIFO, NOT inflate order conversion above 100%,
    and fills from the same session order with mixed identifier availability collapse
    to the single canonical session_order_id.
    """
    mock_conn = MagicMock()
    mock_cur = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cur

    now_ts = datetime.datetime(2026, 10, 27, 20, 0, 0, tzinfo=datetime.timezone.utc).timestamp()
    mock_cur.fetchall.side_effect = [
        [{"ticker": "KXCOHORT"}],
        [],
        [],
        [
            # Pre-session resting order fills during today's session -> session_order_id is None
            {
                "client_order_id": "old-order",
                "session_order_id": None,
                "action": "buy",
                "side": "yes",
                "price": 40.0,
                "count": 1,
                "fee_cents": 0.0,
                "is_taker": False,
                "ts": now_ts,
                "ts_ms": None,
                "raw_created_time": None,
                "fill_row_id": 1,
            },
            # Two partial fills on the SAME order created in today's session (one matched via order_id,
            # one matched via client_order_id) both resolve to canonical session_order_id='c-sess-1'
            {
                "client_order_id": "c-sess-1",
                "session_order_id": "c-sess-1",
                "action": "sell",
                "side": "yes",
                "price": 45.0,
                "count": 1,
                "fee_cents": 0.0,
                "is_taker": False,
                "ts": now_ts + 5,
                "ts_ms": None,
                "raw_created_time": None,
                "fill_row_id": 2,
            },
            {
                "client_order_id": "c-sess-1",
                "session_order_id": "c-sess-1",
                "action": "sell",
                "side": "yes",
                "price": 46.0,
                "count": 1,
                "fee_cents": 0.0,
                "is_taker": False,
                "ts": now_ts + 6,
                "ts_ms": None,
                "raw_created_time": None,
                "fill_row_id": 3,
            },
        ],
    ]
    mock_cur.fetchone.side_effect = [
        {"snapshot_count": 0},
        {
            "total_orders": 4,
            "buy_orders": 2,
            "sell_orders": 2,
            "resting_orders": 0,
            "cancelled_orders": 3,
            "total_contracts_quoted": 8,
            "avg_price_cents": 45.5,
        },
    ]

    metrics = fetch_daily_metrics(mock_conn, target_date=datetime.date(2026, 10, 27))

    sqls = [c[0][0] for c in mock_cur.execute.call_args_list]
    assert any("AS session_order_id" in q and "o.kalshi_order_id = kalshi_fills.order_id" in q for q in sqls)

    t = metrics["tickers"]["KXCOHORT"]
    assert t["fills"] == 3
    assert t["filled_orders"] == 1
    assert metrics["totals"]["total_filled_orders"] == 1

    obs = " ".join(generate_observations(metrics))
    assert "3 fills (25.0% session order conversion across 1/4 quoted orders, 75.0% executions per quoted order)" in obs
    assert "50.0% order conversion" not in obs


def test_fetch_daily_metrics_real_sql_handles_mixed_ids_and_pre_session_cohort():
    """
    Database-backed SQL test executing fetch_daily_metrics against an in-memory SQLite DB
    with real `orders` and `kalshi_fills` schemas:
    1. Pre-session order filling during target_date resolves session_order_id=None (excluded from conversion).
    2. Four session orders placed during target_date (`total_orders=4`), where one order has two partial
       fills carrying mixed identifiers (one with order_id only, one with client_order_id only).
    Verifies real SQL collapses both partial fills to the single canonical `session_order_id` (`25.0%`
    conversion across `1/4` quoted orders, `3` total fills, `75.0%` executions per quoted order).
    """
    import sqlite3

    class _SQLiteDictCursor:
        def __init__(self, sqlite_conn: sqlite3.Connection):
            self._cur = sqlite_conn.cursor()

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_val, exc_tb):
            self._cur.close()
            return False

        @staticmethod
        def _normalize_param(p):
            if isinstance(p, datetime.datetime):
                return p.astimezone(datetime.timezone.utc).isoformat()
            return p

        def execute(self, sql, params=None):
            sqlite_sql = sql.replace("%s", "?")
            sqlite_params = tuple(self._normalize_param(p) for p in (params or ()))
            return self._cur.execute(sqlite_sql, sqlite_params)

        def fetchone(self):
            row = self._cur.fetchone()
            return dict(row) if row is not None else None

        def fetchall(self):
            return [dict(row) for row in self._cur.fetchall()]

        @property
        def description(self):
            return self._cur.description

    class _SQLiteDBConn:
        def __init__(self):
            self.conn = sqlite3.connect(":memory:")
            self.conn.row_factory = sqlite3.Row

        def cursor(self, cursor_factory=None):
            return _SQLiteDictCursor(self.conn)

    db = _SQLiteDBConn()
    raw = db.conn
    raw.executescript(
        """
        CREATE TABLE pnl_attribution (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker TEXT NOT NULL,
            timestamp TEXT,
            realized_pnl_cents REAL NOT NULL,
            unrealized_pnl_cents REAL NOT NULL,
            total_fees_cents REAL DEFAULT 0,
            session_start_realized_cents REAL DEFAULT NULL,
            session_start_fees_cents REAL DEFAULT NULL,
            inventory_at_snapshot INTEGER NOT NULL,
            rotation_session_id TEXT NOT NULL
        );
        CREATE TABLE orders (
            client_order_id TEXT PRIMARY KEY,
            kalshi_order_id TEXT,
            ticker TEXT,
            action TEXT,
            side TEXT,
            price INTEGER,
            count REAL,
            status TEXT,
            created_at TEXT,
            updated_at TEXT,
            exchange_index INTEGER
        );
        CREATE TABLE kalshi_fills (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            fill_id TEXT UNIQUE,
            trade_id TEXT,
            order_id TEXT,
            client_order_id TEXT,
            market_ticker TEXT,
            side TEXT,
            action TEXT,
            is_taker INTEGER,
            quantity REAL,
            yes_price_dollars REAL,
            no_price_dollars REAL,
            price_dollars REAL,
            fee_dollars REAL,
            created_time TEXT,
            ts REAL,
            ts_ms REAL,
            post_position REAL
        );
        """
    )

    pre_session_dt = datetime.datetime(2026, 10, 26, 18, 0, 0, tzinfo=datetime.timezone.utc).isoformat()
    sess_dt_1 = datetime.datetime(2026, 10, 27, 18, 0, 0, tzinfo=datetime.timezone.utc).isoformat()
    sess_dt_2 = datetime.datetime(2026, 10, 27, 18, 5, 0, tzinfo=datetime.timezone.utc).isoformat()
    sess_dt_3 = datetime.datetime(2026, 10, 27, 18, 10, 0, tzinfo=datetime.timezone.utc).isoformat()
    sess_dt_4 = datetime.datetime(2026, 10, 27, 18, 15, 0, tzinfo=datetime.timezone.utc).isoformat()

    # Pre-session order + 4 session orders
    raw.executemany(
        "INSERT INTO orders (client_order_id, kalshi_order_id, ticker, action, side, price, count, status, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            ("c-pre", "k-pre", "KXSQL-COHORT", "buy", "yes", 40, 1, "resting", pre_session_dt),
            ("c-s1", "k-s1", "KXSQL-COHORT", "sell", "yes", 46, 2, "verified_executed", sess_dt_1),
            ("c-s2", "k-s2", "KXSQL-COHORT", "buy", "yes", 44, 1, "cancelled", sess_dt_2),
            ("c-s3", "k-s3", "KXSQL-COHORT", "sell", "yes", 48, 1, "cancelled", sess_dt_3),
            ("c-s4", "k-s4", "KXSQL-COHORT", "buy", "yes", 42, 1, "cancelled", sess_dt_4),
        ],
    )

    fill_t0 = datetime.datetime(2026, 10, 27, 19, 0, 0, tzinfo=datetime.timezone.utc).timestamp()
    # Fills during target_date: 1 from pre-session order + 2 partial fills from c-s1 with mixed IDs
    raw.executemany(
        "INSERT INTO kalshi_fills (fill_id, order_id, client_order_id, market_ticker, side, action, is_taker, quantity, yes_price_dollars, fee_dollars, ts) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            ("f-pre", "k-pre", "c-pre", "KXSQL-COHORT", "yes", "buy", 0, 1, 0.40, 0.0, fill_t0),
            ("f-s1-a", "k-s1", None, "KXSQL-COHORT", "yes", "sell", 0, 1, 0.46, 0.0, fill_t0 + 10),
            ("f-s1-b", None, "c-s1", "KXSQL-COHORT", "yes", "sell", 0, 1, 0.46, 0.0, fill_t0 + 15),
        ],
    )
    raw.commit()

    metrics = fetch_daily_metrics(db, target_date=datetime.date(2026, 10, 27))

    t = metrics["tickers"]["KXSQL-COHORT"]
    assert t["total_orders"] == 4
    assert t["fills"] == 3
    assert t["filled_orders"] == 1
    assert metrics["totals"]["total_filled_orders"] == 1

    obs = " ".join(generate_observations(metrics))
    assert "3 fills (25.0% session order conversion across 1/4 quoted orders, 75.0% executions per quoted order)" in obs
    assert "50.0% order conversion" not in obs


def _make_sqlite_report_db():
    """Creates an in-memory SQLite DB with PostgreSQL-compatible cursor wrapper and report tables."""
    import sqlite3

    class _SQLiteDictCursor:
        def __init__(self, sqlite_conn: sqlite3.Connection):
            self._cur = sqlite_conn.cursor()

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc_val, exc_tb):
            self._cur.close()
            return False

        @staticmethod
        def _normalize_param(p):
            if isinstance(p, datetime.datetime):
                return p.astimezone(datetime.timezone.utc).isoformat()
            return p

        def execute(self, sql, params=None):
            sqlite_sql = sql.replace("%s", "?")
            sqlite_params = tuple(self._normalize_param(p) for p in (params or ()))
            return self._cur.execute(sqlite_sql, sqlite_params)

        def fetchone(self):
            row = self._cur.fetchone()
            return dict(row) if row is not None else None

        def fetchall(self):
            return [dict(row) for row in self._cur.fetchall()]

        @property
        def description(self):
            return self._cur.description

    class _SQLiteDBConn:
        def __init__(self):
            self.conn = sqlite3.connect(":memory:")
            self.conn.row_factory = sqlite3.Row

        def cursor(self, cursor_factory=None):
            return _SQLiteDictCursor(self.conn)

    db = _SQLiteDBConn()
    db.conn.executescript(
        """
        CREATE TABLE pnl_attribution (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            ticker TEXT NOT NULL,
            timestamp TEXT,
            realized_pnl_cents REAL NOT NULL,
            unrealized_pnl_cents REAL NOT NULL,
            total_fees_cents REAL DEFAULT 0,
            session_start_realized_cents REAL DEFAULT NULL,
            session_start_fees_cents REAL DEFAULT NULL,
            inventory_at_snapshot INTEGER NOT NULL,
            rotation_session_id TEXT NOT NULL
        );
        CREATE TABLE orders (
            client_order_id TEXT PRIMARY KEY,
            kalshi_order_id TEXT,
            ticker TEXT,
            action TEXT,
            side TEXT,
            price INTEGER,
            count REAL,
            status TEXT,
            created_at TEXT,
            updated_at TEXT,
            exchange_index INTEGER
        );
        CREATE TABLE kalshi_fills (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            fill_id TEXT UNIQUE,
            trade_id TEXT,
            order_id TEXT,
            client_order_id TEXT,
            market_ticker TEXT,
            side TEXT,
            action TEXT,
            is_taker INTEGER,
            quantity REAL,
            yes_price_dollars REAL,
            no_price_dollars REAL,
            price_dollars REAL,
            fee_dollars REAL,
            created_time TEXT,
            ts REAL,
            ts_ms REAL,
            post_position REAL
        );
        """
    )
    return db


def test_fetch_daily_metrics_aggregates_multiple_rotation_sessions_and_pre_restart_fills():
    """
    Reproduces the Dec 22 production bug:
    1. KXDETOKC has 2 rotation_session_ids (+40.65c / 4.35c fees, then -34.28c / 4.28c fees).
       Must sum to +6.37c realized and 8.63c fees instead of reporting only the last session (-34.28c).
    2. KXTORWAS has a first snapshot AFTER the first fill (first_fees=2.18c) across 2 sessions.
       Must sum to -84.25c realized and 26.25c fees without subtracting first_fees.
    3. KXDALGSW has a closing fill AFTER its last pnl_attribution snapshot before deploy restart.
       Must capture -70.71c realized and 10.71c fees from kalshi_fills ground truth.
    """
    db = _make_sqlite_report_db()
    raw = db.conn

    # 1. KXDETOKC: 2 rotation sessions (+40.65c then -34.28c -> net +6.37c)
    raw.executemany(
        "INSERT INTO pnl_attribution (ticker, timestamp, realized_pnl_cents, unrealized_pnl_cents, total_fees_cents, inventory_at_snapshot, rotation_session_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
        [
            ("KXDETOKC", "2026-12-23T00:57:19+00:00", 0.0, 0.0, 0.0, 0, "sess-det-1"),
            ("KXDETOKC", "2026-12-23T01:56:21+00:00", 40.65, 0.0, 4.35, 0, "sess-det-1"),
            ("KXDETOKC", "2026-12-23T01:57:41+00:00", 0.0, 0.0, 0.0, 0, "sess-det-2"),
            ("KXDETOKC", "2026-12-23T02:34:34+00:00", -34.28, 0.0, 4.28, 0, "sess-det-2"),
            # 2. KXTORWAS: 2 rotation sessions, both with first_fees > 0 before first snapshot
            ("KXTORWAS", "2026-12-23T00:57:34+00:00", 0.0, 0.0, 2.18, 5, "sess-tor-1"),
            ("KXTORWAS", "2026-12-23T01:56:38+00:00", -79.44, 0.0, 19.44, 0, "sess-tor-1"),
            ("KXTORWAS", "2026-12-23T01:57:50+00:00", 0.0, 0.0, 2.09, 5, "sess-tor-2"),
            ("KXTORWAS", "2026-12-23T02:20:45+00:00", -4.81, 0.0, 6.81, 0, "sess-tor-2"),
            # 3. KXDALGSW: snapshot stops BEFORE the 23:18:15Z closing fill, then restarts flat
            ("KXDALGSW", "2026-12-22T18:25:59+00:00", 0.0, 0.0, 0.0, 0, "sess-dal-1"),
            ("KXDALGSW", "2026-12-22T23:17:22+00:00", 0.0, -64.68, 2.18, -5, "sess-dal-1"),
            ("KXDALGSW", "2026-12-22T23:57:34+00:00", 0.0, 0.0, 0.0, 0, "sess-dal-2"),
        ],
    )

    def _ts(iso_s: str) -> float:
        return datetime.datetime.fromisoformat(iso_s).timestamp()

    raw.executemany(
        "INSERT INTO kalshi_fills (fill_id, order_id, client_order_id, market_ticker, side, action, is_taker, quantity, yes_price_dollars, fee_dollars, ts, post_position) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            # KXDETOKC: +45c - 4.35c = +40.65c; -30c - 4.28c = -34.28c -> net +6.37c
            ("f-d1", "o-d1", "c-d1", "KXDETOKC", "yes", "buy", 0, 5.0, 0.46, 0.0218, _ts("2026-12-23T01:25:37+00:00"), 5.0),
            ("f-d2", "o-d2", "c-d2", "KXDETOKC", "yes", "sell", 0, 5.0, 0.55, 0.0217, _ts("2026-12-23T01:30:49+00:00"), 0.0),
            ("f-d3", "o-d3", "c-d3", "KXDETOKC", "yes", "buy", 0, 5.0, 0.46, 0.0218, _ts("2026-12-23T02:01:20+00:00"), 5.0),
            ("f-d4", "o-d4", "c-d4", "KXDETOKC", "yes", "sell", 0, 5.0, 0.40, 0.0210, _ts("2026-12-23T02:03:07+00:00"), 0.0),
            # KXTORWAS: gross -58c, fees 26.25c -> net -84.25c
            ("f-t1", "o-t1", "c-t1", "KXTORWAS", "yes", "buy", 0, 5.0, 0.53, 0.0218, _ts("2026-12-23T00:57:06+00:00"), 5.0),
            ("f-t2", "o-t2", "c-t2", "KXTORWAS", "yes", "sell", 0, 5.0, 0.57, 0.0215, _ts("2026-12-23T00:59:07+00:00"), 0.0),
            ("f-t3", "o-t3", "c-t3", "KXTORWAS", "yes", "sell", 0, 5.0, 0.39, 0.0209, _ts("2026-12-23T01:16:21+00:00"), -5.0),
            ("f-t4", "o-t4", "c-t4", "KXTORWAS", "yes", "buy", 0, 5.0, 0.44, 0.0216, _ts("2026-12-23T01:17:53+00:00"), 0.0),
            ("f-t5", "o-t5", "c-t5", "KXTORWAS", "yes", "sell", 0, 5.0, 0.41, 0.0212, _ts("2026-12-23T01:18:20+00:00"), -5.0),
            ("f-t6", "o-t6", "c-t6", "KXTORWAS", "yes", "buy", 1, 5.0, 0.52, 0.0874, _ts("2026-12-23T01:35:13+00:00"), 0.0),
            ("f-t7", "o-t7", "c-t7", "KXTORWAS", "yes", "buy", 0, 5.0, 0.39, 0.0209, _ts("2026-12-23T01:57:08+00:00"), 5.0),
            ("f-t8", "o-t8", "c-t8", "KXTORWAS", "yes", "sell", 0, 2.0, 0.40, 0.0084, _ts("2026-12-23T02:01:06+00:00"), 3.0),
            ("f-t9", "o-t9", "c-t9", "KXTORWAS", "yes", "sell", 0, 3.0, 0.43, 0.0129, _ts("2026-12-23T02:01:15+00:00"), 0.0),
            ("f-t10", "o-t10", "c-t10", "KXTORWAS", "yes", "sell", 0, 3.0, 0.42, 0.0128, _ts("2026-12-23T02:13:09+00:00"), -3.0),
            ("f-t11", "o-t11", "c-t11", "KXTORWAS", "yes", "buy", 0, 3.0, 0.46, 0.0131, _ts("2026-12-23T02:13:19+00:00"), 0.0),
            # KXDALGSW: gross -60c, fees 10.71c -> net -70.71c
            ("f-g1", "o-g1", "c-g1", "KXDALGSW", "yes", "sell", 0, 5.0, 0.46, 0.0218, _ts("2026-12-22T20:15:03+00:00"), -5.0),
            ("f-g2", "o-g2", "c-g2", "KXDALGSW", "yes", "buy", 1, 5.0, 0.58, 0.0853, _ts("2026-12-22T23:18:15+00:00"), 0.0),
        ],
    )
    raw.commit()

    metrics = fetch_daily_metrics(db, target_date=datetime.date(2026, 12, 22), tz_name="America/New_York")

    assert metrics["tickers"]["KXDETOKC"]["realized_delta_cents"] == pytest.approx(6.37, abs=1e-6)
    assert metrics["tickers"]["KXDETOKC"]["fees_delta_cents"] == pytest.approx(8.63, abs=1e-6)
    assert metrics["tickers"]["KXTORWAS"]["realized_delta_cents"] == pytest.approx(-84.25, abs=1e-6)
    assert metrics["tickers"]["KXTORWAS"]["fees_delta_cents"] == pytest.approx(26.25, abs=1e-6)
    assert metrics["tickers"]["KXDALGSW"]["realized_delta_cents"] == pytest.approx(-70.71, abs=1e-6)
    assert metrics["tickers"]["KXDALGSW"]["fees_delta_cents"] == pytest.approx(10.71, abs=1e-6)

    totals = metrics["totals"]
    assert totals["total_realized_delta_cents"] == pytest.approx(-148.59, abs=1e-6)
    assert totals["total_fees_delta_cents"] == pytest.approx(45.59, abs=1e-6)
    assert totals["net_strategy_pnl_cents"] == pytest.approx(-148.59, abs=1e-6)
    # Maker + taker fees strictly equal total_fees_delta_cents
    assert (totals["total_maker_fees_cents"] + totals["total_taker_fees_cents"]) == pytest.approx(
        totals["total_fees_delta_cents"], abs=1e-6
    )


def test_fetch_daily_metrics_cross_midnight_carryover_preserves_pnl_invariant():
    """
    When a rotation_session_id carries open inventory across midnight, realized_delta subtracts
    the prior session baseline and unrealized_delta subtracts prior unrealized PnL so
    Total PnL = Realized Delta + Unrealized Delta holds strictly.
    """
    db = _make_sqlite_report_db()
    raw = db.conn

    # 2026-12-22 ET starts at 2026-12-22T05:00:00Z.
    # Prior snapshot at 04:55Z (yesterday ET): realized=+10c, unrealized=-20c, fees=2c, inv=5.
    # Today at 05:10Z (same session): closed position -> realized=-5c (-15c delta), unrealized=0c (+20c delta), fees=4c (+2c delta), inv=0.
    # Net strategy PnL today = -15c + 20c = +5c.
    raw.executemany(
        "INSERT INTO pnl_attribution (ticker, timestamp, realized_pnl_cents, unrealized_pnl_cents, total_fees_cents, inventory_at_snapshot, rotation_session_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
        [
            ("KXCARRY", "2026-12-22T04:55:00+00:00", 10.0, -20.0, 2.0, 5, "sess-carry"),
            ("KXCARRY", "2026-12-22T05:10:00+00:00", -5.0, 0.0, 4.0, 0, "sess-carry"),
        ],
    )
    raw.commit()

    metrics = fetch_daily_metrics(db, target_date=datetime.date(2026, 12, 22), tz_name="America/New_York")
    t = metrics["tickers"]["KXCARRY"]
    assert t["realized_delta_cents"] == pytest.approx(-15.0, abs=1e-6)
    assert t["unrealized_delta_cents"] == pytest.approx(20.0, abs=1e-6)
    assert t["fees_delta_cents"] == pytest.approx(2.0, abs=1e-6)
    assert t["net_pnl_cents"] == pytest.approx(5.0, abs=1e-6)
    assert metrics["totals"]["net_strategy_pnl_cents"] == pytest.approx(5.0, abs=1e-6)


def test_generate_recommendations_low_sample_size_and_no_stale_hardcoded_spread():
    """
    Small-sample sessions (<20 fills) must not recommend widening spreads or bogus deadband filters,
    and high-sample fee-drag recommendations must not hardcode the obsolete 'from 2c to 6c' baseline.
    """
    small_sample = {
        "totals": {
            "total_realized_delta_cents": -148.59,
            "total_fees_delta_cents": 45.59,
            "total_orders": 3538,
            "total_fills": 19,
            "snapshot_count": 7000,
        },
        "tickers": {
            "KXTORWAS": {"realized_delta_cents": -84.25, "min_inventory": -5, "max_inventory": 5},
        },
    }
    recs_small = generate_recommendations(small_sample)
    joined_small = " ".join(recs_small)
    assert "from 2¢ to 6¢" not in joined_small
    assert "API Efficiency Consensus" not in joined_small
    assert "Secondary Consensus" not in joined_small
    assert "Primary Consensus" not in joined_small
    assert "Sample Size Consensus" in joined_small

    # Pure small-sample with no concentrated drawdown emits Sample Size Consensus
    pure_small = {
        "totals": {
            "total_realized_delta_cents": -30.0,
            "total_fees_delta_cents": 15.0,
            "total_orders": 3538,
            "total_fills": 12,
            "snapshot_count": 500,
        },
        "tickers": {
            "KXTEST": {"realized_delta_cents": -30.0, "min_inventory": -5, "max_inventory": 5},
        },
    }
    recs_pure = generate_recommendations(pure_small)
    assert any("Sample Size Consensus" in r for r in recs_pure)
    assert all(" or " not in r.lower() for r in recs_pure)

    # Large sample with high fee drag triggers Secondary Consensus without hardcoded 2c->6c
    large_sample = {
        "totals": {
            "total_realized_delta_cents": -300.0,
            "total_fees_delta_cents": 120.0,
            "total_orders": 2000,
            "total_fills": 60,
            "snapshot_count": 500,
        },
        "tickers": {
            "KXTEST": {"realized_delta_cents": -300.0, "min_inventory": -5, "max_inventory": 5},
        },
    }
    recs_large = generate_recommendations(large_sample)
    assert any("Secondary Consensus" in r for r in recs_large)
    assert all("from 2¢ to 6¢" not in r for r in recs_large)
    assert all(" or " not in r.lower() for r in recs_large)


def test_stale_pre_midnight_closed_position_does_not_fabricate_unrealized_pnl():
    """
    Comment 1 regression:
    - KXSTALE: yesterday's last snapshot had -64.68c unrealized (inv=-5), a pre-midnight closing fill
      flattened post_position=0 before 05:00Z, and a restarted process records flat snapshots today.
      Today's unrealized_delta must be 0.0 (not +64.68c).
    - KXRESTART-CARRY: yesterday's last snapshot had -20c unrealized (inv=-5), NO pre-midnight flattening
      fill occurred, and a restarted process hydrates inv=-5 today then closes it to 0.
      Today's unrealized_delta must still be +20c (preserving genuine cross-midnight carryover).
    """
    db = _make_sqlite_report_db()
    raw = db.conn

    def _ts(iso_s: str) -> float:
        return datetime.datetime.fromisoformat(iso_s).timestamp()

    raw.executemany(
        "INSERT INTO pnl_attribution (ticker, timestamp, realized_pnl_cents, unrealized_pnl_cents, total_fees_cents, inventory_at_snapshot, rotation_session_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
        [
            # KXSTALE: closed before 05:00Z (midnight ET), restarted flat today
            ("KXSTALE", "2026-12-22T04:50:00+00:00", 0.0, -64.68, 2.18, -5, "sess-old"),
            ("KXSTALE", "2026-12-22T05:10:00+00:00", 0.0, 0.0, 0.0, 0, "sess-new"),
            # KXSTALE-SAME: SAME rotation_session_id across midnight, flattened before 05:00Z
            ("KXSTALE-SAME", "2026-12-22T04:50:00+00:00", 0.0, -64.68, 2.18, -5, "sess-same"),
            ("KXSTALE-SAME", "2026-12-22T05:10:00+00:00", 0.0, 0.0, 2.18, 0, "sess-same"),
            # KXRESTART-CARRY: position survived restart across midnight, closed inside today
            ("KXRESTART-CARRY", "2026-12-22T04:50:00+00:00", 0.0, -20.0, 2.0, -5, "sess-rc-old"),
            ("KXRESTART-CARRY", "2026-12-22T05:05:00+00:00", 0.0, -20.0, 0.0, -5, "sess-rc-new"),
            ("KXRESTART-CARRY", "2026-12-22T05:15:00+00:00", -15.0, 0.0, 2.0, 0, "sess-rc-new"),
        ],
    )
    raw.executemany(
        "INSERT INTO kalshi_fills (fill_id, market_ticker, side, action, is_taker, quantity, yes_price_dollars, fee_dollars, ts, post_position) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            # Flattening fill at 04:55Z (after 04:50Z snapshot, before 05:00Z midnight ET)
            ("f-stale-close", "KXSTALE", "yes", "buy", 1, 5.0, 0.58, 0.0853, _ts("2026-12-22T04:55:00+00:00"), 0.0),
            ("f-stale-same-close", "KXSTALE-SAME", "yes", "buy", 1, 5.0, 0.58, 0.0853, _ts("2026-12-22T04:55:00+00:00"), 0.0),
        ],
    )
    raw.commit()

    metrics = fetch_daily_metrics(db, target_date=datetime.date(2026, 12, 22), tz_name="America/New_York")
    assert metrics["tickers"]["KXSTALE"]["unrealized_delta_cents"] == pytest.approx(0.0, abs=1e-6)
    assert metrics["tickers"]["KXSTALE"]["net_pnl_cents"] == pytest.approx(0.0, abs=1e-6)

    assert metrics["tickers"]["KXSTALE-SAME"]["unrealized_delta_cents"] == pytest.approx(0.0, abs=1e-6)
    assert metrics["tickers"]["KXSTALE-SAME"]["net_pnl_cents"] == pytest.approx(0.0, abs=1e-6)

    rc = metrics["tickers"]["KXRESTART-CARRY"]
    assert rc["realized_delta_cents"] == pytest.approx(-15.0, abs=1e-6)
    assert rc["unrealized_delta_cents"] == pytest.approx(20.0, abs=1e-6)
    assert rc["net_pnl_cents"] == pytest.approx(5.0, abs=1e-6)


def test_retained_in_process_cumulative_session_baselines_not_double_counted():
    """
    Comment 2 regression:
    - KXRETAINED: in-process reset_market_session() retains yesterday's 10c realized / 2c fees in
      session_start_realized_cents / session_start_fees_cents.
      Session 2 today has 0 fills (ends at 10c / 2c) -> must report 0c realized / 0c fees.
      Session 3 today earns +5c on 1c fees (ends at 15c / 3c, baseline 10c / 2c) -> must report +5c / 1c.
    - KXRESTART: process restart resets session_start_* to 0.0 -> Session 2 ending at -34.28c / 4.28c
      reports -34.28c / 4.28c (not subtracted from prior session's +40.65c).
    """
    db = _make_sqlite_report_db()
    raw = db.conn

    raw.executemany(
        "INSERT INTO pnl_attribution (ticker, timestamp, realized_pnl_cents, unrealized_pnl_cents, total_fees_cents, session_start_realized_cents, session_start_fees_cents, inventory_at_snapshot, rotation_session_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            # Yesterday's session on KXRETAINED
            ("KXRETAINED", "2026-12-22T03:00:00+00:00", 10.0, 0.0, 2.0, 0.0, 0.0, 0, "sess-ret-yest"),
            # Today Session 2 (returning ticker, 0 trades today -> retained 10c / 2c)
            ("KXRETAINED", "2026-12-22T10:00:00+00:00", 10.0, 0.0, 2.0, 10.0, 2.0, 0, "sess-ret-2"),
            # Today Session 3 (+5c realized, +1c fees on top of 10c / 2c baseline)
            ("KXRETAINED", "2026-12-22T12:00:00+00:00", 15.0, 0.0, 3.0, 10.0, 2.0, 0, "sess-ret-3"),
            # Process restart: Session 1 (+40.65c / 4.35c) then restarted Session 2 (-34.28c / 4.28c, baseline 0)
            ("KXRESTART", "2026-12-22T10:00:00+00:00", 40.65, 0.0, 4.35, 0.0, 0.0, 0, "sess-rst-1"),
            ("KXRESTART", "2026-12-22T12:00:00+00:00", -34.28, 0.0, 4.28, 0.0, 0.0, 0, "sess-rst-2"),
        ],
    )
    raw.commit()

    metrics = fetch_daily_metrics(db, target_date=datetime.date(2026, 12, 22), tz_name="America/New_York")
    ret = metrics["tickers"]["KXRETAINED"]
    assert ret["realized_delta_cents"] == pytest.approx(5.0, abs=1e-6)
    assert ret["fees_delta_cents"] == pytest.approx(1.0, abs=1e-6)

    rst = metrics["tickers"]["KXRESTART"]
    assert rst["realized_delta_cents"] == pytest.approx(6.37, abs=1e-6)
    assert rst["fees_delta_cents"] == pytest.approx(8.63, abs=1e-6)


def test_fractional_carryover_bypasses_fifo_realized_override():
    """
    Comment 3 regression:
    Carry 0.5 YES bought yesterday @ 40c, marked @ 50c (+5c unrealized, truncated to int(0.5)==0 in
    pnl_attribution). Today: sell 0.5 @ 60c (post_position=0.0), then buy 0.5 @ 50c (post_position=0.5).
    Snapshot realized delta = +10c, unrealized delta = -5c -> daily net = +5c.
    Daily FIFO would match sell@60c and buy@50c for +5c and wrongly yield 0c net if override fired.
    """
    db = _make_sqlite_report_db()
    raw = db.conn

    def _ts(iso_s: str) -> float:
        return datetime.datetime.fromisoformat(iso_s).timestamp()

    raw.executemany(
        "INSERT INTO pnl_attribution (ticker, timestamp, realized_pnl_cents, unrealized_pnl_cents, total_fees_cents, inventory_at_snapshot, rotation_session_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
        [
            # Truncated int(0.5) == 0 in inventory_at_snapshot!
            ("KXFRAC", "2026-12-22T04:55:00+00:00", 0.0, 5.0, 0.0, 0, "sess-frac"),
            ("KXFRAC", "2026-12-22T12:00:00+00:00", 10.0, 0.0, 0.0, 0, "sess-frac"),
        ],
    )
    raw.executemany(
        "INSERT INTO kalshi_fills (fill_id, market_ticker, side, action, is_taker, quantity, yes_price_dollars, fee_dollars, ts, post_position) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            ("f-frac-pre", "KXFRAC", "yes", "buy", 0, 0.5, 0.40, 0.0, _ts("2026-12-22T04:00:00+00:00"), 0.5),
            ("f-frac-1", "KXFRAC", "yes", "sell", 0, 0.5, 0.60, 0.0, _ts("2026-12-22T10:00:00+00:00"), 0.0),
            ("f-frac-2", "KXFRAC", "yes", "buy", 0, 0.5, 0.50, 0.0, _ts("2026-12-22T11:00:00+00:00"), 0.5),
        ],
    )
    raw.commit()

    metrics = fetch_daily_metrics(db, target_date=datetime.date(2026, 12, 22), tz_name="America/New_York")
    t = metrics["tickers"]["KXFRAC"]
    assert t["realized_delta_cents"] == pytest.approx(10.0, abs=1e-6)
    assert t["unrealized_delta_cents"] == pytest.approx(-5.0, abs=1e-6)
    assert t["net_pnl_cents"] == pytest.approx(5.0, abs=1e-6)


def test_legacy_pre_migration_null_baselines_distinguished_from_zero_restarts():
    """
    Follow-Up 2 regression:
    Pre-migration rows have session_start_realized_cents=NULL and session_start_fees_cents=NULL.
    - KXLEGACY-RET: returning ticker with retained 10c realized / 2c fees from yesterday and 0 fills
      today must report 0c realized / 0c fees (not double-counted as 10c / 2c).
    - KXLEGACY-PREFILL: pre-migration session where a fill occurred BEFORE sess_first still preserves
      that fill's realized PnL and fees (baseline=0.0).
    """
    db = _make_sqlite_report_db()
    raw = db.conn

    def _ts(iso_s: str) -> float:
        return datetime.datetime.fromisoformat(iso_s).timestamp()

    raw.executemany(
        "INSERT INTO pnl_attribution (ticker, timestamp, realized_pnl_cents, unrealized_pnl_cents, total_fees_cents, session_start_realized_cents, session_start_fees_cents, inventory_at_snapshot, rotation_session_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            # Pre-migration returning ticker (NULL baselines, no fills today -> 0 delta)
            ("KXLEGACY-RET", "2026-12-22T03:00:00+00:00", 10.0, 0.0, 2.0, None, None, 0, "sess-leg-1"),
            ("KXLEGACY-RET", "2026-12-22T10:00:00+00:00", 10.0, 0.0, 2.0, None, None, 0, "sess-leg-2"),
            ("KXLEGACY-RET", "2026-12-22T10:30:00+00:00", 10.0, 0.0, 2.0, None, None, 0, "sess-leg-2"),
            # Pre-migration session with a fill before its first snapshot (fees=2.18c already in first snap)
            ("KXLEGACY-PREFILL", "2026-12-22T10:05:00+00:00", 0.0, 0.0, 2.18, None, None, 5, "sess-pf-1"),
            ("KXLEGACY-PREFILL", "2026-12-22T10:30:00+00:00", 15.67, 0.0, 4.33, None, None, 0, "sess-pf-1"),
        ],
    )
    raw.executemany(
        "INSERT INTO kalshi_fills (fill_id, market_ticker, side, action, is_taker, quantity, yes_price_dollars, fee_dollars, ts, post_position) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            ("f-pf-1", "KXLEGACY-PREFILL", "yes", "buy", 0, 5.0, 0.53, 0.0218, _ts("2026-12-22T10:01:00+00:00"), 5.0),
            ("f-pf-2", "KXLEGACY-PREFILL", "yes", "sell", 0, 5.0, 0.57, 0.0215, _ts("2026-12-22T10:15:00+00:00"), 0.0),
        ],
    )
    raw.commit()

    metrics = fetch_daily_metrics(db, target_date=datetime.date(2026, 12, 22), tz_name="America/New_York")
    leg = metrics["tickers"]["KXLEGACY-RET"]
    assert leg["realized_delta_cents"] == pytest.approx(0.0, abs=1e-6)
    assert leg["fees_delta_cents"] == pytest.approx(0.0, abs=1e-6)

    pf = metrics["tickers"]["KXLEGACY-PREFILL"]
    assert pf["realized_delta_cents"] == pytest.approx(15.67, abs=1e-6)
    assert pf["fees_delta_cents"] == pytest.approx(4.33, abs=1e-6)


def test_missing_post_position_with_whole_contract_fills_bypasses_fifo_override():
    """
    Follow-Up 3 regression:
    When post_position is NULL on fills and pnl_attribution snapshots exist, a 0.5-contract carryover
    truncated to int(0.5)==0 can survive a matched pair of whole-contract fills (sell 1 @ 60c, buy 1 @ 50c).
    Without reliable non-null post_position evidence, the FIFO override must be bypassed so snapshot
    realized PnL (+20c) and unrealized delta (-5c) are preserved (net +15c, not +10c - 5c = +5c).
    """
    db = _make_sqlite_report_db()
    raw = db.conn

    def _ts(iso_s: str) -> float:
        return datetime.datetime.fromisoformat(iso_s).timestamp()

    raw.executemany(
        "INSERT INTO pnl_attribution (ticker, timestamp, realized_pnl_cents, unrealized_pnl_cents, total_fees_cents, session_start_realized_cents, session_start_fees_cents, inventory_at_snapshot, rotation_session_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            ("KXFRAC-NOPOST", "2026-12-22T04:55:00+00:00", 0.0, 5.0, 0.0, 0.0, 0.0, 0, "sess-fnp"),
            ("KXFRAC-NOPOST", "2026-12-22T12:00:00+00:00", 20.0, 0.0, 0.0, 0.0, 0.0, 0, "sess-fnp"),
        ],
    )
    raw.executemany(
        "INSERT INTO kalshi_fills (fill_id, market_ticker, side, action, is_taker, quantity, yes_price_dollars, fee_dollars, ts, post_position) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        [
            # Pre-window fractional fill with missing post_position (NULL)
            ("f-np-pre", "KXFRAC-NOPOST", "yes", "buy", 0, 0.5, 0.40, 0.0, _ts("2026-12-22T04:00:00+00:00"), None),
            # Matched pair of WHOLE-contract daily fills with missing post_position (NULL)
            ("f-np-1", "KXFRAC-NOPOST", "yes", "sell", 0, 1.0, 0.60, 0.0, _ts("2026-12-22T10:00:00+00:00"), None),
            ("f-np-2", "KXFRAC-NOPOST", "yes", "buy", 0, 1.0, 0.50, 0.0, _ts("2026-12-22T11:00:00+00:00"), None),
        ],
    )
    raw.commit()

    metrics = fetch_daily_metrics(db, target_date=datetime.date(2026, 12, 22), tz_name="America/New_York")
    t = metrics["tickers"]["KXFRAC-NOPOST"]
    assert t["realized_delta_cents"] == pytest.approx(20.0, abs=1e-6)
    assert t["unrealized_delta_cents"] == pytest.approx(-5.0, abs=1e-6)
    assert t["net_pnl_cents"] == pytest.approx(15.0, abs=1e-6)




