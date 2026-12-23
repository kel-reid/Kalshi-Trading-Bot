"""
Prometheus Metrics Exporter

This module exposes real-time performance and financial telemetry for scrape collections. 
It defines Gauge, Histogram, and Counter metrics tracking execution latency, 
inventory positions, balance, placed orders, and API errors.
"""

import time
from prometheus_client import start_http_server, Gauge, Histogram, Counter
import logging

logger = logging.getLogger("Metrics")

# Define Metrics
KALSHI_API_LATENCY = Histogram(
    'kalshi_api_latency_seconds',
    'Latency of Kalshi REST API calls in seconds',
    ['method', 'endpoint']
)
ORDERS_PLACED_TOTAL = Counter(
    "orders_placed_total",
    "Total number of orders attempted to be placed",
    ["ticker", "action", "side"]
)
ORDER_ERRORS_TOTAL = Counter(
    "order_errors_total",
    "Total number of order placement or cancellation errors",
    ["type"]
)
BOT_PNL_CENTS = Gauge(
    "bot_pnl_cents",
    "Current PnL in cents reported by the inventory manager",
    ["ticker"]
)
BOT_INVENTORY_NET_POSITION = Gauge(
    "bot_inventory_net_position",
    "Net YES position for a given market",
    ["ticker"]
)
KALSHI_REALIZED_PNL_CENTS = Gauge(
    "kalshi_realized_pnl_cents",
    "Cumulative realized PnL in cents from closed round-trip trades",
    ["ticker"]
)
KALSHI_UNREALIZED_PNL_CENTS = Gauge(
    "kalshi_unrealized_pnl_cents",
    "Mark-to-market unrealized PnL in cents against live mid-price",
    ["ticker"]
)
KALSHI_FEES_PAID_CENTS = Gauge(
    "kalshi_total_fees_cents",
    "Total exchange fees paid in cents",
    ["ticker"]
)
KALSHI_PORTFOLIO_VALUE_CENTS = Gauge(
    "kalshi_portfolio_value_cents",
    "Total account portfolio value in cents (cash balance plus open positions market value)"
)
KALSHI_POSITIONS_VALUE_CENTS = Gauge(
    "kalshi_positions_value_cents",
    "Live mark-to-market value of open contract positions in cents",
    ["ticker"]
)
KALSHI_ROUND_TRIPS_TOTAL = Counter(
    "kalshi_round_trips_total",
    "Total count of completed round-trip trades",
    ["ticker", "outcome"]
)
KALSHI_ROUND_TRIPS_CURRENT = Gauge(
    "kalshi_round_trips_current",
    "Authoritative correction-aware count of completed round-trip trades per ticker and outcome after any chronological FIFO rebuilds",
    ["ticker", "outcome"]
)
SAFEGUARD_EVENTS_TOTAL = Counter(
    "safeguard_events_total",
    "Total count of risk safeguard trigger events (e.g. price collar breach, expiry cutoff)",
    ["safeguard", "ticker"]
)
KALSHI_MID_PRICE_CENTS = Gauge(
    "kalshi_mid_price_cents",
    "Current Kalshi orderbook midpoint in cents",
    ["ticker"]
)
POLYMARKET_ANCHOR_PRICE_CENTS = Gauge(
    "polymarket_anchor_price_cents",
    "External Polymarket CLOB anchor price in cents",
    ["ticker"]
)
HYBRID_FAIR_VALUE_CENTS = Gauge(
    "hybrid_fair_value_cents",
    "Blended Kalshi + Polymarket fair value in cents",
    ["ticker"]
)
HYBRID_ANCHOR_WEIGHT = Gauge(
    "hybrid_anchor_weight",
    "Effective weight applied to live quotes from the Polymarket anchor (0.0 in shadow mode)",
    ["ticker"]
)
HYBRID_ANCHOR_CANDIDATE_WEIGHT = Gauge(
    "hybrid_anchor_candidate_weight",
    "Hypothetical Polymarket anchor weight before shadow-mode gating (0.0-1.0)",
    ["ticker"]
)
POLYMARKET_ANCHOR_DIVERGENCE_CENTS = Gauge(
    "polymarket_anchor_divergence_cents",
    "Signed divergence (Polymarket anchor minus Kalshi mid) in cents",
    ["ticker"]
)
HYBRID_ANCHOR_STATES_TOTAL = Counter(
    "hybrid_anchor_states_total",
    "Count of hybrid anchor evaluations by outcome reason",
    ["ticker", "reason"]
)
KALSHI_FILL_MARKOUT_CENTS = Gauge(
    "kalshi_fill_markout_cents",
    "Rolling volume-weighted post-fill markout in cents by horizon",
    ["ticker", "horizon"]
)
KALSHI_MARKOUT_SPREAD_PADDING_CENTS = Gauge(
    "kalshi_markout_spread_padding_cents",
    "Adaptive spread padding in cents added due to negative rolling fill markout",
    ["ticker"]
)

_server_started = False

def start_metrics_server(port=8000):
    global _server_started
    if not _server_started:
        try:
            start_http_server(port, addr='0.0.0.0')
            logger.info(f"Prometheus metrics server started on 0.0.0.0:{port}")
            _server_started = True
        except Exception as e:
            logger.error(f"Failed to start Prometheus metrics server: {e}")

class measure_latency:
    """Context manager to measure latency of Kalshi API calls."""
    def __init__(self, method: str, endpoint: str):
        self.method = method
        self.endpoint = endpoint
        self.start_time = None

    def __enter__(self):
        self.start_time = time.time()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        latency = time.time() - self.start_time
        KALSHI_API_LATENCY.labels(method=self.method, endpoint=self.endpoint).observe(latency)
