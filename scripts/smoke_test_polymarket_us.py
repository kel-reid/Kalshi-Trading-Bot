#!/usr/bin/env python3
"""
Read-Only Polymarket US Live Smoke Test CLI.

Verifies connectivity, Ed25519 request signing, public sports market discovery,
L2 orderbook parsing, and authenticated USD balance/position/open-order hydration
against gateway.polymarket.us and api.polymarket.us.

STRICTLY READ-ONLY: places zero orders and modifies zero account state.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any, Dict, List, Optional

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

from auth.polymarket_us_auth import PolymarketUSAuth
from execution.polymarket_us_client import (
    DEFAULT_GATEWAY_BASE_URL,
    DEFAULT_TRADING_BASE_URL,
    PolymarketUSClient,
)
from utils.polymarket_us_discovery import discover_polymarket_us_markets


def run_smoke_test(
    *,
    leagues: List[str],
    limit: int = 5,
    slug: Optional[str] = None,
    public_only: bool = False,
    client: Optional[PolymarketUSClient] = None,
) -> Dict[str, Any]:
    """Executes strictly read-only public and (optionally) authenticated smoke checks."""
    if client is None:
        auth = None
        if not public_only:
            auth = PolymarketUSAuth()
        client = PolymarketUSClient(
            auth=auth,
            trading_base_url=os.getenv("POLYMARKET_US_TRADING_BASE_URL", DEFAULT_TRADING_BASE_URL),
            gateway_base_url=os.getenv("POLYMARKET_US_GATEWAY_BASE_URL", DEFAULT_GATEWAY_BASE_URL),
        )

    report: Dict[str, Any] = {
        "venue": client.venue,
        "public_only": public_only,
        "discovered_markets": [],
        "orderbook_sample": None,
        "authenticated": None,
    }

    # 1. Public discovery (gateway.polymarket.us)
    discovered = discover_polymarket_us_markets(
        client,
        leagues=leagues,
        limit=limit,
        enrich_bbo=True,
    )
    report["discovered_markets"] = [
        {
            "slug": c.slug,
            "league": c.league,
            "title": c.title,
            "end_time": c.end_time.isoformat() if c.end_time else None,
            "volume_dollars": str(c.volume_dollars),
            "liquidity_dollars": str(c.liquidity_dollars),
            "best_bid": str(c.best_bid) if c.best_bid is not None else None,
            "best_ask": str(c.best_ask) if c.best_ask is not None else None,
        }
        for c in discovered
    ]

    # 2. Public L2 orderbook probe (required for complete verification)
    probe_slug = (slug or "").strip() or (discovered[0].slug if discovered else "")
    if not probe_slug:
        raise RuntimeError(
            "Incomplete verification: discovery returned no matching markets and no --slug was provided. "
            "Pass --slug <market-slug> to complete the orderbook check."
        )
    ob = client.get_orderbook(probe_slug)
    report["orderbook_sample"] = {
        "slug": ob.market_id,
        "bid_levels": len(ob.bids),
        "ask_levels": len(ob.asks),
        "best_bid": str(ob.best_bid) if ob.best_bid is not None else None,
        "best_ask": str(ob.best_ask) if ob.best_ask is not None else None,
        "timestamp_ms": ob.timestamp_ms,
    }

    # 3. Authenticated read-only checks (api.polymarket.us)
    if not public_only:
        balance = client.get_balance()
        open_orders = client.get_open_orders()
        positions = client.get_positions()
        report["authenticated"] = {
            "available_dollars": str(balance.available_dollars),
            "total_equity_dollars": str(balance.total_equity_dollars),
            "open_orders_count": len(open_orders),
            "positions_count": len(positions),
            "raw_balance_keys": sorted(balance.raw.keys()) if isinstance(balance.raw, dict) else [],
        }

    return report


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Read-only Polymarket US connectivity & discovery smoke test.")
    parser.add_argument("--leagues", default="nba,nfl", help="Comma-separated sports leagues (default: nba,nfl)")
    parser.add_argument("--limit", type=int, default=5, help="Max markets to display (default: 5)")
    parser.add_argument("--slug", default=None, help="Optional specific market slug to probe L2 orderbook")
    parser.add_argument(
        "--public-only",
        action="store_true",
        help="Run only unauthenticated gateway.polymarket.us discovery and orderbook checks",
    )
    parser.add_argument("--json", action="store_true", help="Emit JSON output")
    args = parser.parse_args(argv)

    leagues = [s.strip().lower() for s in args.leagues.split(",") if s.strip()]
    try:
        report = run_smoke_test(
            leagues=leagues,
            limit=args.limit,
            slug=args.slug,
            public_only=args.public_only,
        )
    except Exception as exc:
        print(f"Polymarket US smoke test FAILED: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print(f"Polymarket US Read-Only Smoke Test ({'PUBLIC ONLY' if args.public_only else 'PUBLIC + AUTH'})")
        print(f"Discovered {len(report['discovered_markets'])} market(s) for leagues={leagues}:")
        for m in report["discovered_markets"]:
            print(
                f"  - [{m['league'].upper()}] {m['slug']} | bid={m['best_bid']} ask={m['best_ask']} "
                f"| liq=${m['liquidity_dollars']} vol=${m['volume_dollars']}"
            )
        if report["orderbook_sample"]:
            ob = report["orderbook_sample"]
            print(
                f"Orderbook sample ({ob['slug']}): {ob['bid_levels']} bids / {ob['ask_levels']} asks "
                f"(BBO: {ob['best_bid']} / {ob['best_ask']})"
            )
        if report["authenticated"]:
            auth_info = report["authenticated"]
            print(
                f"Authenticated Account: available=${auth_info['available_dollars']} | "
                f"total_equity=${auth_info['total_equity_dollars']} | "
                f"open_orders={auth_info['open_orders_count']} | "
                f"positions={auth_info['positions_count']}"
            )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
