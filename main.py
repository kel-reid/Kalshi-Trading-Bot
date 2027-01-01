"""
Primary Production Trading Bot Entrypoint

This script initiates the main Avellaneda-Stoikov market-making loop. 
It selects the target market (or discovers the most liquid in-season sports market
via SportsSeasonRouter if target is blank), retries with backoff if no markets
have active quotes, wires a manual Ctrl+C SIGINT trigger to clean up resting
quotes on termination, and launches the websocket and quoting loops.
"""

import asyncio
import inspect
import math
import os
import signal
import sys
from pathlib import Path


from strategy.market_maker import AvellanedaStoikovBot
from execution.kill_switch import KillSwitch


def _discover_existing_spool_paths(base_spool_path: str) -> list[str]:
    """Returns the base fill spool path and all existing *_slot* sibling spool paths."""
    base = Path(base_spool_path)
    paths: list[str] = []
    if base.exists():
        paths.append(str(base))
    if base.parent.exists():
        pattern = f"{base.stem}_slot*{base.suffix}"
        for match in sorted(base.parent.glob(pattern)):
            match_str = str(match)
            if match.is_file() and match_str not in paths:
                paths.append(match_str)
    return paths


async def _reconcile_all_existing_spools(inv_manager, base_spool_path: str) -> None:
    """Reconciles every existing base and slot spool path; fails closed if any fails."""
    for spool_path in _discover_existing_spool_paths(base_spool_path):
        ok = await inv_manager.reconcile_dirty_spool(spool_path=spool_path)
        if not ok:
            raise RuntimeError(f"Fill spool reconciliation failed for {spool_path}; refusing to resume trading.")


async def _rebalance_shards_on_startup(om, ticker_shards: dict) -> None:
    """
    Sweeps idle non-zero shards (e.g., Shard 3 from previous NBA sessions) back to Shard 0
    when today's active markets need Shard 0 liquidity, and proportionally rebalances mixed
    Shard 0 + Shard N slates so Shard 0 markets are funded before quoting starts.
    """
    get_balances = getattr(om, "get_portfolio_balances", None)
    transfer_fn = getattr(om, "transfer_intra_exchange", None)
    if not callable(get_balances) or not callable(transfer_fn):
        return

    try:
        balances = await asyncio.to_thread(get_balances)
    except Exception as exc:
        print(f"Warning: startup shard rebalance skipped (balance fetch failed: {exc}).")
        return

    if not isinstance(balances, dict):
        return

    raw_shards = balances.get("shard_balances")
    if not isinstance(raw_shards, dict) or not raw_shards:
        return

    shard_balances: dict[int, float] = {}
    for k, v in raw_shards.items():
        try:
            shard_balances[int(k)] = float(v)
        except (TypeError, ValueError):
            continue

    if not ticker_shards or any(s is None or isinstance(s, bool) for s in ticker_shards.values()):
        print("Warning: startup shard rebalance deferred because one or more market shard identities are unconfirmed.")
        return

    normalized_ticker_shards = {}
    for t, s in ticker_shards.items():
        try:
            normalized_ticker_shards[t] = int(s)
        except (TypeError, ValueError):
            print(f"Warning: startup shard rebalance deferred due to invalid shard identity for {t}: {s!r}.")
            return

    active_shards = set(normalized_ticker_shards.values())
    total_count = len(normalized_ticker_shards)
    shard0_count = sum(1 for s in normalized_ticker_shards.values() if s == 0)
    total_balance = float(balances.get("total_balance_dollars") or sum(shard_balances.values()))

    baseline_shard0 = shard_balances.get(0, 0.0)
    total_moved_to_shard0 = 0.0

    # Phase 1: Sweep every idle non-zero shard (not used by any selected market) back to Shard 0
    for shard_idx, bal in sorted(shard_balances.items()):
        if shard_idx == 0 or shard_idx in active_shards:
            continue
        sweep_amt = math.floor(bal * 100.0) / 100.0
        if sweep_amt >= 1.0:
            print(
                f"Startup Shard Rebalance: Sweeping ${sweep_amt:.2f} from idle Shard {shard_idx} -> Shard 0 "
                f"(active shards: {sorted(active_shards)})."
            )
            ok = await asyncio.to_thread(
                transfer_fn,
                source_shard=shard_idx,
                destination_shard=0,
                amount_dollars=sweep_amt,
            )
            if ok:
                total_moved_to_shard0 += sweep_amt
                shard_balances[shard_idx] = max(0.0, bal - sweep_amt)

    # Phase 2: If both Shard 0 and non-zero shards are active, ensure Shard 0 meets its proportional share
    if shard0_count > 0 and len(active_shards) > 1 and total_balance > 0.0:
        projected_shard0 = baseline_shard0 + total_moved_to_shard0
        target_shard0 = round(total_balance * (shard0_count / total_count), 2)
        deficit = round(target_shard0 - projected_shard0, 2)
        if deficit >= 1.0:
            for shard_idx in sorted(s for s in active_shards if s != 0):
                if deficit < 1.0:
                    break
                count_s = sum(1 for s in normalized_ticker_shards.values() if s == shard_idx)
                target_s = round(total_balance * (count_s / total_count), 2)
                bal_s = shard_balances.get(shard_idx, 0.0)
                surplus = round(bal_s - target_s, 2)
                move_amt = math.floor(min(deficit, surplus) * 100.0) / 100.0
                if move_amt >= 1.0:
                    print(
                        f"Startup Shard Rebalance: Moving ${move_amt:.2f} surplus from Shard {shard_idx} -> Shard 0 "
                        f"(target Shard 0: ${target_shard0:.2f})."
                    )
                    ok = await asyncio.to_thread(
                        transfer_fn,
                        source_shard=shard_idx,
                        destination_shard=0,
                        amount_dollars=move_amt,
                    )
                    if ok:
                        total_moved_to_shard0 += move_amt
                        deficit = round(deficit - move_amt, 2)
                        shard_balances[shard_idx] = max(0.0, bal_s - move_amt)

    # Poll briefly for Shard 0 settlement before bots begin placing orders
    if total_moved_to_shard0 >= 1.0:
        expected_shard0 = baseline_shard0 + total_moved_to_shard0 - 0.50
        for attempt in range(6):
            await asyncio.sleep(2.0)
            invalidate_cache = getattr(om, "invalidate_balance_cache", None)
            if callable(invalidate_cache):
                invalidate_cache()
            try:
                refreshed = await asyncio.to_thread(get_balances)
            except Exception:
                continue
            if isinstance(refreshed, dict):
                ref_shards = refreshed.get("shard_balances") or {}
                cur_s0 = float(ref_shards.get(0, 0.0))
                if cur_s0 >= expected_shard0:
                    print(
                        f"Startup Shard Rebalance confirmed: Shard 0 balance is now ${cur_s0:.2f} "
                        f"(attempt {attempt + 1}/6)."
                    )
                    return
        print("Warning: Startup shard transfer accepted, continuing after settlement poll window.")


async def run_polymarket_us_orchestrator() -> None:
    """
    Standalone execution orchestrator for the separate `polymarket-bot` container
    (`EXCHANGE=polymarket_us`). Starts the Prometheus metrics endpoint on port 8000,
    stays cleanly in standby when POLYMARKET_BOT_ENABLED=false, and otherwise runs
    Avellaneda-Stoikov quoting slots against live Polymarket US markets.
    """
    from decimal import Decimal
    import logging
    from auth.polymarket_us_auth import PolymarketUSAuth
    from data.pnl_tracker import PnLTracker
    from config import (
        POLYMARKET_BOT_ENABLED,
        POLYMARKET_DANGER_PRICE_HIGH,
        POLYMARKET_DANGER_PRICE_LOW,
        POLYMARKET_DRY_RUN,
        POLYMARKET_EXPIRATION_BUFFER_MINUTES,
        POLYMARKET_EXIT_REPLACE_TOLERANCE_CENTS,
        POLYMARKET_FAST_INVENTORY_EXIT_ENABLED,
        POLYMARKET_INVENTORY_EXIT_MAX_LOSS_CENTS,
        POLYMARKET_INVENTORY_EXIT_OFFSET_CENTS,
        POLYMARKET_IOC_FLATTEN_SLIPPAGE_CENTS,
        POLYMARKET_KALSHI_ANCHOR_ENABLED,
        POLYMARKET_KALSHI_ANCHOR_MAX_AGE_SECONDS,
        POLYMARKET_KALSHI_ANCHOR_MAX_DIVERGENCE_CENTS,
        POLYMARKET_KALSHI_ANCHOR_MAX_SPREAD_CENTS,
        POLYMARKET_KALSHI_ANCHOR_SHADOW_MODE,
        POLYMARKET_KALSHI_ANCHOR_WEIGHT,
        POLYMARKET_KALSHI_SHIELD_BUFFER_CENTS,
        POLYMARKET_KALSHI_SHIELD_ENABLED,
        POLYMARKET_KALSHI_SHIELD_PULL_CENTS,
        POLYMARKET_KALSHI_SHIELD_WIDEN_CENTS,
        POLYMARKET_KEY_ID,
        POLYMARKET_L2_IMBALANCE_LEVELS,
        POLYMARKET_L2_IMBALANCE_MAX_SHIFT_CENTS,
        POLYMARKET_LEAGUES,
        POLYMARKET_MARKOUT_ADAPTIVE_SPREAD_ENABLED,
        POLYMARKET_MARKOUT_ADVERSE_THRESHOLD_CENTS,
        POLYMARKET_MARKOUT_MAX_PADDING_CENTS,
        POLYMARKET_MARKOUT_MIN_SAMPLES,
        POLYMARKET_MAX_CONCURRENT_MARKETS,
        POLYMARKET_MAX_POSITION_CONTRACTS,
        POLYMARKET_MAX_QUOTE_POSITION_RATIO,
        POLYMARKET_MAX_SESSION_LOSS_CENTS,
        POLYMARKET_MICROPRICE_ENABLED,
        POLYMARKET_MICROPRICE_MAX_SHIFT_CENTS,
        POLYMARKET_MIN_SPREAD_CENTS,
        POLYMARKET_ORDER_DOLLARS,
        POLYMARKET_ORDER_SIZE,
        POLYMARKET_POSITION_STOP_LOSS_CENTS,
        POLYMARKET_POSITION_TIGHTEN_CENTS,
        POLYMARKET_POST_FILL_PAUSE_SECONDS,
        POLYMARKET_PRICE_VELOCITY_QUIESCE_SECONDS,
        POLYMARKET_PRICE_VELOCITY_THRESHOLD_CENTS,
        POLYMARKET_PRICE_VELOCITY_WINDOW_SECONDS,
        POLYMARKET_RISK_GAMMA,
        POLYMARKET_SECRET_KEY,
        POLYMARKET_STATARB_CAP_OFFSET_CENTS,
        POLYMARKET_STATARB_COOLDOWN_SECONDS,
        POLYMARKET_STATARB_HOLD_SECONDS,
        POLYMARKET_STATARB_MAX_KALSHI_SPREAD_CENTS,
        POLYMARKET_STATARB_MAX_QUOTE_AGE_SECONDS,
        POLYMARKET_STATARB_MIN_EDGE_CENTS,
        POLYMARKET_STATARB_MIN_TOUCH_DEPTH,
        POLYMARKET_STATARB_MISS_COOLDOWN_SECONDS,
        POLYMARKET_STATARB_PRICE_HIGH_CENTS,
        POLYMARKET_STATARB_PRICE_LOW_CENTS,
        POLYMARKET_STRATEGY_MODE,
        POLYMARKET_TARGET_SLUG,
        POLYMARKET_US_GATEWAY_BASE_URL,
        POLYMARKET_US_TRADING_BASE_URL,
        get_polymarket_min_spread_cents,
        get_polymarket_position_stop_loss_cents,
        get_polymarket_position_tighten_cents,
    )
    from execution.polymarket_us_client import PolymarketUSClient
    from strategy.polymarket_us_market_maker import (
        PolymarketUSBotConfig,
        PolymarketUSKillSwitch,
        PolymarketUSMarketMaker,
    )
    from strategy.polymarket_us_statarb import (
        PolymarketUSStatArb,
        PolymarketUSStatArbConfig,
    )
    from utils.alerting import send_alert
    from utils.metrics import start_metrics_server
    from utils.polymarket_us_discovery import (
        PolymarketUSMarketCandidate,
        discover_polymarket_us_markets,
    )

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        stream=sys.stdout,
    )
    for _logger_name in (
        "PolymarketUSMarketMaker",
        "PolymarketUSStatArb",
        "PolymarketUSWS",
        "PolymarketUSClient",
        "PolymarketUSDiscovery",
        "KalshiAnchorFeed",
    ):
        logging.getLogger(_logger_name).setLevel(logging.INFO)

    start_metrics_server(8000)

    shutdown_event = asyncio.Event()
    shutdown_in_progress = False

    def handle_shutdown(signum, frame=None):
        nonlocal shutdown_in_progress
        if shutdown_in_progress:
            return
        shutdown_in_progress = True
        print(f"\n\n>>> Signal {signum} received. Initiating Polymarket US graceful shutdown... <<<")
        shutdown_event.set()

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    if not POLYMARKET_BOT_ENABLED:
        print(
            "Polymarket US container is in STANDBY mode (POLYMARKET_BOT_ENABLED=false). "
            "Metrics endpoint active on :8000; awaiting enablement or shutdown signal."
        )
        await shutdown_event.wait()
        return

    if not POLYMARKET_KEY_ID or not POLYMARKET_SECRET_KEY:
        raise ValueError(
            "POLYMARKET_KEY_ID and POLYMARKET_SECRET_KEY must be set when POLYMARKET_BOT_ENABLED=true."
        )

    auth = PolymarketUSAuth(key_id=POLYMARKET_KEY_ID, secret_key=POLYMARKET_SECRET_KEY)
    client = PolymarketUSClient(
        auth=auth,
        trading_base_url=POLYMARKET_US_TRADING_BASE_URL,
        gateway_base_url=POLYMARKET_US_GATEWAY_BASE_URL,
    )
    global_killer = PolymarketUSKillSwitch(client, market_slug=None)
    session_pnl_tracker = PnLTracker()

    is_statarb_mode = POLYMARKET_STRATEGY_MODE == "statarb"
    # Optional read-only Kalshi WS Fair-Value Anchor shared across all Polymarket US slots
    # (REQUIRED in statarb mode; fail closed if Kalshi credentials are absent).
    kalshi_anchor_feed = None
    if is_statarb_mode or POLYMARKET_KALSHI_ANCHOR_ENABLED:
        from data.kalshi_anchor_feed import (
            KalshiAnchorFeed,
            discover_kalshi_matches_for_polymarket_candidates_async,
            has_kalshi_ws_credentials,
        )

        if has_kalshi_ws_credentials():
            kalshi_anchor_feed = KalshiAnchorFeed()
            await kalshi_anchor_feed.start()
            if is_statarb_mode:
                print(
                    f"Kalshi Lead Feed enabled for Polymarket US StatArb "
                    f"(min_edge={POLYMARKET_STATARB_MIN_EDGE_CENTS}c, hold={POLYMARKET_STATARB_HOLD_SECONDS}s, "
                    f"max_k_spread={POLYMARKET_STATARB_MAX_KALSHI_SPREAD_CENTS}c, "
                    f"band={POLYMARKET_STATARB_PRICE_LOW_CENTS:.0f}-{POLYMARKET_STATARB_PRICE_HIGH_CENTS:.0f}c)"
                )
            else:
                print(
                    f"Kalshi Fair-Value Anchor enabled for Polymarket US "
                    f"(weight={POLYMARKET_KALSHI_ANCHOR_WEIGHT:.2f}, shadow={POLYMARKET_KALSHI_ANCHOR_SHADOW_MODE}, "
                    f"shield={POLYMARKET_KALSHI_SHIELD_ENABLED} widen={POLYMARKET_KALSHI_SHIELD_WIDEN_CENTS}c "
                    f"pull={POLYMARKET_KALSHI_SHIELD_PULL_CENTS}c)"
                )
        elif is_statarb_mode:
            raise ValueError(
                "POLYMARKET_STRATEGY_MODE=statarb requires Kalshi WS credentials (KALSHI_API_KEY and KALSHI_PRIVATE_KEY)."
            )
        else:
            print(
                "Warning: POLYMARKET_KALSHI_ANCHOR_ENABLED=true but Kalshi WS credentials are missing; "
                "continuing without external Kalshi anchor."
            )

    def _get_pooled_session_pnl_cents() -> float:
        return sum(
            float(session_pnl_tracker.get_market_summary(slug).get("total_pnl_cents", 0.0))
            for slug in list(session_pnl_tracker.markets.keys())
        )

    mode_label = "DRY-RUN" if POLYMARKET_DRY_RUN else "LIVE"
    if is_statarb_mode:
        print(
            f"Starting Polymarket US Kalshi-Lead StatArb ({mode_label}) | leagues={POLYMARKET_LEAGUES} "
            f"| max_markets={POLYMARKET_MAX_CONCURRENT_MARKETS} | min_edge={POLYMARKET_STATARB_MIN_EDGE_CENTS}c "
            f"| hold={POLYMARKET_STATARB_HOLD_SECONDS}s"
        )
    else:
        print(
            f"Starting Polymarket US Market Maker ({mode_label}) | leagues={POLYMARKET_LEAGUES} "
            f"| max_markets={POLYMARKET_MAX_CONCURRENT_MARKETS} | min_spread={POLYMARKET_MIN_SPREAD_CENTS}c"
        )

    retry_interval = 30
    try:
        while not shutdown_event.is_set():
            if _get_pooled_session_pnl_cents() <= -float(POLYMARKET_MAX_SESSION_LOSS_CENTS):
                print(
                    f"Polymarket US pooled session stop-loss already breached "
                    f"({_get_pooled_session_pnl_cents():.1f}c <= -{POLYMARKET_MAX_SESSION_LOSS_CENTS}c); halting."
                )
                break
            candidates: list[PolymarketUSMarketCandidate] = []
            if POLYMARKET_TARGET_SLUG:
                pinned_tick = Decimal("0.01")
                pinned_end = None
                pinned_game_start = None
                pinned_title = POLYMARKET_TARGET_SLUG
                pinned_league = "custom"
                pinned_raw: dict[str, object] = {}
                try:
                    from utils.polymarket_us_discovery import (
                        _compact_market_raw,
                        _parse_iso_datetime,
                        classify_sports_league,
                    )
                    from execution.polymarket_us_client import _to_decimal

                    meta = await asyncio.to_thread(client.get_market_by_slug, POLYMARKET_TARGET_SLUG)
                    market_meta = meta.get("market", meta) if isinstance(meta, dict) else {}
                    if isinstance(market_meta, dict) and market_meta:
                        raw_tick = _to_decimal(market_meta.get("orderPriceMinTickSize") or market_meta.get("tickSize"))
                        if raw_tick is not None and Decimal("0") < raw_tick < Decimal("1"):
                            pinned_tick = raw_tick
                        pinned_end = _parse_iso_datetime(
                            market_meta.get("endDate") or market_meta.get("end_date")
                        )
                        pinned_game_start = _parse_iso_datetime(
                            market_meta.get("gameStartTime") or market_meta.get("game_start_time")
                        )
                        raw_title = str(
                            market_meta.get("question") or market_meta.get("title") or POLYMARKET_TARGET_SLUG
                        ).strip()
                        if raw_title:
                            pinned_title = raw_title
                        detected_league = classify_sports_league(
                            POLYMARKET_TARGET_SLUG,
                            title=pinned_title,
                            category=str(market_meta.get("category") or ""),
                            tags=market_meta.get("tags") if isinstance(market_meta.get("tags"), list) else None,
                        )
                        if detected_league:
                            pinned_league = detected_league
                        pinned_raw = _compact_market_raw(market_meta)
                except Exception as meta_exc:
                    print(f"Warning: metadata lookup for pinned slug {POLYMARKET_TARGET_SLUG} failed ({meta_exc}); using tick_size=0.01.")

                candidates = [
                    PolymarketUSMarketCandidate(
                        slug=POLYMARKET_TARGET_SLUG,
                        title=pinned_title,
                        league=pinned_league,
                        end_time=pinned_end,
                        game_start_time=pinned_game_start,
                        tick_size=pinned_tick,
                        raw=pinned_raw,
                    )
                ]
            else:
                discovery_limit = (
                    max(POLYMARKET_MAX_CONCURRENT_MARKETS * 3, 12)
                    if is_statarb_mode
                    else POLYMARKET_MAX_CONCURRENT_MARKETS
                )
                try:
                    candidates = await asyncio.to_thread(
                        discover_polymarket_us_markets,
                        client,
                        leagues=POLYMARKET_LEAGUES,
                        limit=discovery_limit,
                        moneyline_only=True,
                    )
                except Exception as exc:
                    print(f"Polymarket US discovery error: {exc}; retrying in {retry_interval}s...")

            if not candidates:
                print(f"No eligible Polymarket US sports moneyline markets found. Retrying in {retry_interval}s...")
                try:
                    await asyncio.wait_for(shutdown_event.wait(), timeout=retry_interval)
                except asyncio.TimeoutError:
                    pass
                continue

            def _build_slot(cand: PolymarketUSMarketCandidate) -> tuple[PolymarketUSMarketMaker, str]:
                league_key = cand.slug if cand.league == "custom" else (cand.league or cand.slug)
                slot_min_spread = get_polymarket_min_spread_cents(league_key)
                slot_tighten = get_polymarket_position_tighten_cents(league_key)
                slot_stop_loss = get_polymarket_position_stop_loss_cents(league_key)
                cfg = PolymarketUSBotConfig(
                    market_slug=cand.slug,
                    tick_size=cand.tick_size,
                    gamma=POLYMARKET_RISK_GAMMA,
                    min_spread_cents=slot_min_spread,
                    order_size=Decimal(str(POLYMARKET_ORDER_SIZE)),
                    order_dollars=Decimal(str(POLYMARKET_ORDER_DOLLARS)),
                    max_position_contracts=Decimal(str(POLYMARKET_MAX_POSITION_CONTRACTS)),
                    max_quote_position_ratio=POLYMARKET_MAX_QUOTE_POSITION_RATIO,
                    danger_price_low_cents=POLYMARKET_DANGER_PRICE_LOW,
                    danger_price_high_cents=POLYMARKET_DANGER_PRICE_HIGH,
                    position_tighten_cents=slot_tighten,
                    position_stop_loss_cents=slot_stop_loss,
                    max_session_loss_cents=POLYMARKET_MAX_SESSION_LOSS_CENTS,
                    expiration_buffer_minutes=POLYMARKET_EXPIRATION_BUFFER_MINUTES,
                    post_fill_pause_seconds=POLYMARKET_POST_FILL_PAUSE_SECONDS,
                    price_velocity_threshold_cents=POLYMARKET_PRICE_VELOCITY_THRESHOLD_CENTS,
                    price_velocity_window_seconds=POLYMARKET_PRICE_VELOCITY_WINDOW_SECONDS,
                    price_velocity_quiesce_seconds=POLYMARKET_PRICE_VELOCITY_QUIESCE_SECONDS,
                    microprice_enabled=POLYMARKET_MICROPRICE_ENABLED,
                    microprice_max_shift_cents=POLYMARKET_MICROPRICE_MAX_SHIFT_CENTS,
                    l2_imbalance_levels=POLYMARKET_L2_IMBALANCE_LEVELS,
                    l2_imbalance_max_shift_cents=POLYMARKET_L2_IMBALANCE_MAX_SHIFT_CENTS,
                    markout_adaptive_spread_enabled=POLYMARKET_MARKOUT_ADAPTIVE_SPREAD_ENABLED,
                    markout_adverse_threshold_cents=POLYMARKET_MARKOUT_ADVERSE_THRESHOLD_CENTS,
                    markout_max_padding_cents=POLYMARKET_MARKOUT_MAX_PADDING_CENTS,
                    markout_min_samples=POLYMARKET_MARKOUT_MIN_SAMPLES,
                    kalshi_anchor_enabled=POLYMARKET_KALSHI_ANCHOR_ENABLED,
                    kalshi_anchor_shadow_mode=POLYMARKET_KALSHI_ANCHOR_SHADOW_MODE,
                    kalshi_anchor_weight=POLYMARKET_KALSHI_ANCHOR_WEIGHT,
                    kalshi_anchor_max_age_seconds=POLYMARKET_KALSHI_ANCHOR_MAX_AGE_SECONDS,
                    kalshi_anchor_max_spread_cents=POLYMARKET_KALSHI_ANCHOR_MAX_SPREAD_CENTS,
                    kalshi_anchor_max_divergence_cents=POLYMARKET_KALSHI_ANCHOR_MAX_DIVERGENCE_CENTS,
                    kalshi_shield_enabled=POLYMARKET_KALSHI_SHIELD_ENABLED,
                    kalshi_shield_widen_cents=POLYMARKET_KALSHI_SHIELD_WIDEN_CENTS,
                    kalshi_shield_pull_cents=POLYMARKET_KALSHI_SHIELD_PULL_CENTS,
                    kalshi_shield_buffer_cents=POLYMARKET_KALSHI_SHIELD_BUFFER_CENTS,
                    fast_inventory_exit_enabled=POLYMARKET_FAST_INVENTORY_EXIT_ENABLED,
                    inventory_exit_offset_cents=POLYMARKET_INVENTORY_EXIT_OFFSET_CENTS,
                    inventory_exit_max_loss_cents=POLYMARKET_INVENTORY_EXIT_MAX_LOSS_CENTS,
                    exit_replace_tolerance_dollars=Decimal(str(POLYMARKET_EXIT_REPLACE_TOLERANCE_CENTS)) / Decimal("100"),
                    ioc_flatten_slippage_cents=POLYMARKET_IOC_FLATTEN_SLIPPAGE_CENTS,
                    dry_run=POLYMARKET_DRY_RUN,
                    end_time=cand.end_time,
                )
                slot_kwargs: dict[str, object] = {
                    "pnl_tracker": session_pnl_tracker,
                    "heartbeat_path": "/tmp/bot_heartbeat",
                }
                if kalshi_anchor_feed is not None:
                    slot_kwargs["kalshi_anchor_feed"] = kalshi_anchor_feed
                if is_statarb_mode:
                    statarb_cfg = PolymarketUSStatArbConfig(
                        market_slug=cand.slug,
                        tick_size=cand.tick_size,
                        gamma=POLYMARKET_RISK_GAMMA,
                        min_spread_cents=slot_min_spread,
                        order_size=Decimal(str(POLYMARKET_ORDER_SIZE)),
                        order_dollars=Decimal(str(POLYMARKET_ORDER_DOLLARS)),
                        max_position_contracts=Decimal(str(POLYMARKET_MAX_POSITION_CONTRACTS)),
                        max_quote_position_ratio=POLYMARKET_MAX_QUOTE_POSITION_RATIO,
                        danger_price_low_cents=POLYMARKET_DANGER_PRICE_LOW,
                        danger_price_high_cents=POLYMARKET_DANGER_PRICE_HIGH,
                        position_tighten_cents=slot_tighten,
                        position_stop_loss_cents=slot_stop_loss,
                        max_session_loss_cents=POLYMARKET_MAX_SESSION_LOSS_CENTS,
                        expiration_buffer_minutes=POLYMARKET_EXPIRATION_BUFFER_MINUTES,
                        ioc_flatten_slippage_cents=POLYMARKET_IOC_FLATTEN_SLIPPAGE_CENTS,
                        statarb_min_edge_cents=POLYMARKET_STATARB_MIN_EDGE_CENTS,
                        statarb_hold_seconds=POLYMARKET_STATARB_HOLD_SECONDS,
                        statarb_cooldown_seconds=POLYMARKET_STATARB_COOLDOWN_SECONDS,
                        statarb_miss_cooldown_seconds=POLYMARKET_STATARB_MISS_COOLDOWN_SECONDS,
                        statarb_max_kalshi_spread_cents=POLYMARKET_STATARB_MAX_KALSHI_SPREAD_CENTS,
                        statarb_max_quote_age_seconds=POLYMARKET_STATARB_MAX_QUOTE_AGE_SECONDS,
                        statarb_price_low_cents=POLYMARKET_STATARB_PRICE_LOW_CENTS,
                        statarb_price_high_cents=POLYMARKET_STATARB_PRICE_HIGH_CENTS,
                        statarb_min_touch_depth=Decimal(str(POLYMARKET_STATARB_MIN_TOUCH_DEPTH)),
                        statarb_cap_offset_cents=POLYMARKET_STATARB_CAP_OFFSET_CENTS,
                        dry_run=POLYMARKET_DRY_RUN,
                        end_time=cand.end_time,
                    )
                    bot = PolymarketUSStatArb(client, statarb_cfg, **slot_kwargs)
                    summary = (
                        f"{cand.slug} (statarb edge>={POLYMARKET_STATARB_MIN_EDGE_CENTS:.1f}c, "
                        f"hold={POLYMARKET_STATARB_HOLD_SECONDS:.1f}s, stop={slot_stop_loss:.1f}c)"
                    )
                    return bot, summary

                bot = PolymarketUSMarketMaker(
                    client,
                    cfg,
                    **slot_kwargs,
                )
                summary = f"{cand.slug} (spread={slot_min_spread:.1f}c, tighten={slot_tighten:.1f}c, stop={slot_stop_loss:.1f}c)"
                return bot, summary

            if shutdown_event.is_set():
                break

            initial_attached_slugs: list[str] = []
            kalshi_matches: dict[str, object] = {}
            if is_statarb_mode:
                selected_cands: list[PolymarketUSMarketCandidate] = []
                if kalshi_anchor_feed is not None and candidates:
                    try:
                        kalshi_matches = await discover_kalshi_matches_for_polymarket_candidates_async(candidates)
                    except Exception as anchor_exc:
                        print(f"Warning: Kalshi anchor match discovery failed: {anchor_exc}")
                        kalshi_matches = {}
                    if shutdown_event.is_set():
                        break
                    for cand in candidates:
                        if len(selected_cands) >= POLYMARKET_MAX_CONCURRENT_MARKETS or shutdown_event.is_set():
                            break
                        match = kalshi_matches.get(cand.slug)
                        if match is None:
                            continue
                        try:
                            await kalshi_anchor_feed.attach_match(match)
                            initial_attached_slugs.append(match.pm_slug)
                            selected_cands.append(cand)
                        except Exception as attach_exc:
                            print(f"Warning: Kalshi anchor attach failed for {match.pm_slug}: {attach_exc}")
            else:
                selected_cands = candidates[:POLYMARKET_MAX_CONCURRENT_MARKETS]
                if kalshi_anchor_feed is not None and selected_cands:
                    try:
                        kalshi_matches = await discover_kalshi_matches_for_polymarket_candidates_async(selected_cands)
                    except Exception as anchor_exc:
                        print(f"Warning: Kalshi anchor match discovery failed: {anchor_exc}")
                        kalshi_matches = {}
                    if shutdown_event.is_set():
                        break
                    for match in kalshi_matches.values():
                        if shutdown_event.is_set():
                            break
                        try:
                            await kalshi_anchor_feed.attach_match(match)
                            initial_attached_slugs.append(match.pm_slug)
                        except Exception as attach_exc:
                            print(f"Warning: Kalshi anchor attach failed for {match.pm_slug}: {attach_exc}")

            if shutdown_event.is_set():
                if kalshi_anchor_feed is not None:
                    for slug in initial_attached_slugs:
                        await kalshi_anchor_feed.detach_slug(slug)
                break

            if is_statarb_mode and not selected_cands:
                print(f"No Kalshi-matched Polymarket US markets available for StatArb; retrying in {retry_interval}s...")
                try:
                    await asyncio.wait_for(shutdown_event.wait(), timeout=retry_interval)
                except asyncio.TimeoutError:
                    pass
                continue

            active_slots: dict[asyncio.Task, PolymarketUSMarketMaker] = {}
            slot_summaries: list[str] = []
            for cand in selected_cands:
                bot, summary = _build_slot(cand)
                active_slots[asyncio.create_task(bot.start())] = bot
                slot_summaries.append(summary)

            slot_slugs = [b.market_slug for b in active_slots.values()]
            print(f"Launching {len(active_slots)} Polymarket US slot(s): {', '.join(slot_summaries)}")
            await send_alert(
                f"Polymarket US Bot started ({mode_label}) on {len(active_slots)} slot(s): {', '.join(slot_slugs)} "
                f"| order_dollars=${POLYMARKET_ORDER_DOLLARS:.2f} | session_stop=-${POLYMARKET_MAX_SESSION_LOSS_CENTS / 100.0:.2f}",
                bypass_throttle=True,
            )
            stop_waiter = asyncio.create_task(shutdown_event.wait())
            session_halted = False
            retired_slugs: set[str] = set()

            async def _drain_and_cancel_active() -> list[BaseException]:
                remaining_tasks = list(active_slots.keys())
                for b in active_slots.values():
                    b.request_stop()
                if remaining_tasks:
                    _finished, still_running = await asyncio.wait(remaining_tasks, timeout=15.0)
                    for t in still_running:
                        t.cancel()
                    results = await asyncio.gather(*remaining_tasks, return_exceptions=True)
                    return [r for r in results if isinstance(r, BaseException) and not isinstance(r, asyncio.CancelledError)]
                return []

            try:
                while active_slots and not shutdown_event.is_set():
                    done, _pending = await asyncio.wait(
                        [*active_slots.keys(), stop_waiter],
                        return_when=asyncio.FIRST_COMPLETED,
                    )

                    if stop_waiter in done:
                        await _drain_and_cancel_active()
                        session_halted = True
                        break

                    finished_tasks = [t for t in done if t is not stop_waiter]
                    slot_exc: BaseException | None = None
                    for t in finished_tasks:
                        if not t.cancelled():
                            exc = t.exception()
                            if exc is not None:
                                slot_exc = exc

                    if slot_exc is not None:
                        current_slugs = [b.market_slug for b in active_slots.values()]
                        sibling_errors = await _drain_and_cancel_active()
                        if slot_exc is None and sibling_errors:
                            slot_exc = sibling_errors[0]
                        print(f"Polymarket US slot exited with error: {slot_exc}")
                        if not POLYMARKET_DRY_RUN:
                            for b in active_slots.values():
                                await b.drain_inflight_submissions(timeout_seconds=None)
                            await global_killer.trigger(reason="slot_crash")
                        await send_alert(
                            f"CRITICAL: Polymarket US slot crashed on {current_slugs}: {slot_exc}",
                            bypass_throttle=True,
                        )
                        raise slot_exc

                    if any(b._session_stop_triggered for b in active_slots.values()) or (
                        _get_pooled_session_pnl_cents() <= -float(POLYMARKET_MAX_SESSION_LOSS_CENTS)
                    ):
                        await _drain_and_cancel_active()
                        flatten_notes: list[str] = []
                        if not POLYMARKET_DRY_RUN:
                            for b in list(active_slots.values()):
                                if hasattr(b, "flatten_position_on_halt"):
                                    res_note = await b.flatten_position_on_halt(reason="session_stop")
                                    if res_note not in ("already_flat", "already_flattened", "dry_run"):
                                        flatten_notes.append(f"{b.market_slug}: {res_note}")
                        flatten_suffix = f" | Flattened: {'; '.join(flatten_notes)}" if flatten_notes else ""
                        print(f"Polymarket US session stop-loss triggered; halting container without respawning.{flatten_suffix}")
                        await send_alert(
                            f"CRITICAL: Polymarket US session stop-loss halted container "
                            f"(pooled PnL={_get_pooled_session_pnl_cents():+.1f}c, limit=-{POLYMARKET_MAX_SESSION_LOSS_CENTS:.0f}c).{flatten_suffix}",
                            bypass_throttle=True,
                        )
                        session_halted = True
                        break

                    # Normal slot exit (settled or expiring): retire ONLY the finished slot(s)
                    # so inventory-holding siblings remain running uninterrupted with active stop-losses.
                    for t in finished_tasks:
                        finished_bot = active_slots.pop(t)
                        finished_bot.request_stop()
                        if not await finished_bot.stop():
                            if not POLYMARKET_DRY_RUN:
                                await global_killer.trigger(reason="slot_retire_unconfirmed")
                            await send_alert(
                                f"CRITICAL: Polymarket US slot retirement failed — open orders unconfirmed for {finished_bot.market_slug}!",
                                bypass_throttle=True,
                            )
                            raise RuntimeError(
                                f"Shutdown failed: active Polymarket US orders could not be confirmed cancelled for {finished_bot.market_slug}."
                            )
                        retired_slugs.add(finished_bot.market_slug)
                        if kalshi_anchor_feed is not None:
                            await kalshi_anchor_feed.detach_slug(finished_bot.market_slug)

                    # If siblings are still active, backfill open slot capacity independently
                    if active_slots and not POLYMARKET_TARGET_SLUG and not shutdown_event.is_set():
                        open_capacity = POLYMARKET_MAX_CONCURRENT_MARKETS - len(active_slots)
                        if open_capacity > 0:
                            active_slugs = {b.market_slug for b in active_slots.values()}
                            excluded = active_slugs | retired_slugs
                            rep_limit = (
                                max(POLYMARKET_MAX_CONCURRENT_MARKETS * 3, 12) + len(excluded)
                                if is_statarb_mode
                                else POLYMARKET_MAX_CONCURRENT_MARKETS + len(excluded)
                            )
                            try:
                                replacements = await asyncio.to_thread(
                                    discover_polymarket_us_markets,
                                    client,
                                    leagues=POLYMARKET_LEAGUES,
                                    limit=rep_limit,
                                    moneyline_only=True,
                                )
                            except Exception as rep_exc:
                                print(f"Warning: Polymarket US slot replacement discovery failed: {rep_exc}")
                                replacements = []
                            if shutdown_event.is_set():
                                await _drain_and_cancel_active()
                                session_halted = True
                                break
                            eligible_replacements: list[PolymarketUSMarketCandidate] = []
                            seen_rep_slugs: set[str] = set()
                            for cand in replacements:
                                if cand.slug in excluded or cand.slug in seen_rep_slugs:
                                    continue
                                seen_rep_slugs.add(cand.slug)
                                eligible_replacements.append(cand)
                            spawned_cands: list[PolymarketUSMarketCandidate] = []
                            rep_attached_slugs: list[str] = []
                            if is_statarb_mode:
                                if kalshi_anchor_feed is not None and eligible_replacements:
                                    try:
                                        rep_matches = await discover_kalshi_matches_for_polymarket_candidates_async(
                                            eligible_replacements
                                        )
                                    except Exception as anchor_exc:
                                        print(f"Warning: Kalshi anchor replacement match discovery failed: {anchor_exc}")
                                        rep_matches = {}
                                    if not shutdown_event.is_set():
                                        for cand in eligible_replacements:
                                            if len(spawned_cands) >= open_capacity or shutdown_event.is_set():
                                                break
                                            match = rep_matches.get(cand.slug)
                                            if match is None:
                                                continue
                                            try:
                                                await kalshi_anchor_feed.attach_match(match)
                                                rep_attached_slugs.append(match.pm_slug)
                                                spawned_cands.append(cand)
                                                excluded.add(cand.slug)
                                            except Exception as attach_exc:
                                                print(
                                                    f"Warning: Kalshi anchor replacement attach failed for "
                                                    f"{match.pm_slug}: {attach_exc}"
                                                )
                            else:
                                spawned_cands = eligible_replacements[:open_capacity]
                                excluded.update(c.slug for c in spawned_cands)
                                if kalshi_anchor_feed is not None and spawned_cands:
                                    try:
                                        rep_matches = await discover_kalshi_matches_for_polymarket_candidates_async(
                                            spawned_cands
                                        )
                                    except Exception as anchor_exc:
                                        print(f"Warning: Kalshi anchor replacement match discovery failed: {anchor_exc}")
                                        rep_matches = {}
                                    if not shutdown_event.is_set():
                                        for match in rep_matches.values():
                                            if shutdown_event.is_set():
                                                break
                                            try:
                                                await kalshi_anchor_feed.attach_match(match)
                                                rep_attached_slugs.append(match.pm_slug)
                                            except Exception as attach_exc:
                                                print(
                                                    f"Warning: Kalshi anchor replacement attach failed for "
                                                    f"{match.pm_slug}: {attach_exc}"
                                                )
                            if shutdown_event.is_set():
                                if kalshi_anchor_feed is not None:
                                    for slug in rep_attached_slugs:
                                        await kalshi_anchor_feed.detach_slug(slug)
                                await _drain_and_cancel_active()
                                session_halted = True
                                break
                            spawned_summaries: list[str] = []
                            for cand in spawned_cands:
                                new_bot, new_summary = _build_slot(cand)
                                active_slots[asyncio.create_task(new_bot.start())] = new_bot
                                spawned_summaries.append(new_summary)
                            if spawned_summaries:
                                print(f"Rotated Polymarket US replacement slot(s): {', '.join(spawned_summaries)}")
            finally:
                stop_waiter.cancel()
                unconfirmed_slugs: list[str] = []
                for b in list(active_slots.values()):
                    b.request_stop()
                    if not await b.stop():
                        unconfirmed_slugs.append(b.market_slug)
                    if kalshi_anchor_feed is not None:
                        await kalshi_anchor_feed.detach_slug(b.market_slug)
                if unconfirmed_slugs:
                    if not POLYMARKET_DRY_RUN:
                        await global_killer.trigger(reason="shutdown_unconfirmed")
                    await send_alert(
                        f"CRITICAL: Polymarket US shutdown failed — open orders unconfirmed for {unconfirmed_slugs}!",
                        bypass_throttle=True,
                    )
                    raise RuntimeError(
                        f"Shutdown failed: active Polymarket US orders could not be confirmed cancelled for {unconfirmed_slugs}."
                    )

            if session_halted or POLYMARKET_TARGET_SLUG:
                break
    finally:
        if kalshi_anchor_feed is not None:
            await kalshi_anchor_feed.stop()


async def main():
    from config import EXCHANGE
    if EXCHANGE == "polymarket_us":
        await run_polymarket_us_orchestrator()
        return

    from config import (
        ENVIRONMENT,
        TARGET_TICKER,
        RISK_GAMMA,
        ORDER_SIZE,
        ORDER_DOLLARS,
        MAX_CONCURRENT_MARKETS,
        SHARD0_RESERVE_DOLLARS,
        DYNAMIC_SPREAD_ENABLED,
        MAX_HEDGE_INVENTORY,
        MAX_POSITION_CONTRACTS,
        MAX_QUOTE_POSITION_RATIO,
        MAX_SESSION_LOSS_CENTS,
    )
    from utils.market_discovery import (
        discover_active_market_async,
        discover_active_markets_async,
        get_market_exchange_index,
    )
    
    loop = asyncio.get_running_loop()
    shutdown_event = asyncio.Event()
    killer = None
    bot = None
    shutdown_in_progress = False

    def handle_shutdown(signum, frame=None):
        nonlocal shutdown_in_progress
        if shutdown_in_progress:
            return
        shutdown_in_progress = True
        print(f"\n\n>>> Signal {signum} received. Initiating graceful shutdown... <<<")
        shutdown_event.set()

    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    # 1. Discover Active Market(s) (Idle and retry loop if sports markets are off-hours / quiet)
    retry_interval = 30
    tickers = []
    while not tickers and not shutdown_event.is_set():
        if MAX_CONCURRENT_MARKETS > 1:
            discovery_task = asyncio.create_task(
                discover_active_markets_async(
                    max_markets=MAX_CONCURRENT_MARKETS,
                    target_preference=TARGET_TICKER,
                )
            )
        else:
            discovery_task = asyncio.create_task(discover_active_market_async(target_preference=TARGET_TICKER))
        wait_task = asyncio.create_task(shutdown_event.wait())
        try:
            done, pending = await asyncio.wait(
                [discovery_task, wait_task],
                return_when=asyncio.FIRST_COMPLETED,
            )
            for p in pending:
                p.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            if wait_task in done or shutdown_event.is_set():
                break
            result = discovery_task.result()
            if isinstance(result, list):
                tickers = result
            elif result:
                tickers = [result]
        except asyncio.CancelledError:
            discovery_task.cancel()
            wait_task.cancel()
            await asyncio.gather(discovery_task, wait_task, return_exceptions=True)
            break

        if not tickers:
            print(
                f"No active in-season sports markets with two-sided quotes currently found on {ENVIRONMENT.capitalize()}. "
                f"Idling and retrying discovery in {retry_interval}s..."
            )
            try:
                sleep_task = asyncio.create_task(asyncio.sleep(retry_interval))
                wait_task = asyncio.create_task(shutdown_event.wait())
                done, pending = await asyncio.wait(
                    [sleep_task, wait_task],
                    return_when=asyncio.FIRST_COMPLETED,
                )
                for p in pending:
                    p.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
                if wait_task in done:
                    break
            except asyncio.CancelledError:
                break

    if not tickers or shutdown_event.is_set():
        print("Startup aborted before an active market was locked in.")
        return

    # Single-market path (unchanged behavior when MAX_CONCURRENT_MARKETS <= 1)
    if len(tickers) == 1:
        ticker = tickers[0]
        print(f"Selected Market: {ticker}")
        print("Starting Avellaneda-Stoikov Bot... Press Ctrl+C to Kill.")

        bot = AvellanedaStoikovBot(
            ticker=ticker,
            gamma=RISK_GAMMA,
            order_size=ORDER_SIZE,
            order_dollars=ORDER_DOLLARS,
            max_hedge_inventory=MAX_HEDGE_INVENTORY,
            max_position_contracts=MAX_POSITION_CONTRACTS,
            max_quote_position_ratio=MAX_QUOTE_POSITION_RATIO,
            target_preference=TARGET_TICKER,
            dynamic_spread_enabled=DYNAMIC_SPREAD_ENABLED,
        )
        killer = KillSwitch(bot.om)
        base_spool_path = os.environ.get("FILL_SPOOL_PATH", "data/fill_spool.sqlite3")
        existing_spools = _discover_existing_spool_paths(base_spool_path)
        if any("_slot" in Path(p).stem for p in existing_spools):
            await _reconcile_all_existing_spools(bot.inv_manager, base_spool_path)

        try:
            raw_shard = getattr(bot, "exchange_index", None)
            if isinstance(raw_shard, int) and not isinstance(raw_shard, bool):
                single_shard = raw_shard
            else:
                single_shard = await asyncio.to_thread(get_market_exchange_index, ticker)
            if isinstance(single_shard, int) and not isinstance(single_shard, bool) and single_shard == 0:
                sync_fn = getattr(bot.om, "sync_and_recover_state", None)
                if callable(sync_fn):
                    res = sync_fn()
                    if inspect.isawaitable(res):
                        await res
                        bot.skip_startup_recovery = True
                await _rebalance_shards_on_startup(bot.om, {ticker: 0})
        except Exception as exc:
            print(f"Warning: single-market startup shard rebalance skipped ({exc}).")

        if shutdown_event.is_set():
            print("Shutdown requested during bot initialization; cleaning up resting quotes and aborting startup.")
            bot.request_stop()
            if killer is not None:
                await killer.trigger(ticker=bot.ticker)
            shutdown_clean = await bot.stop()
            if not shutdown_clean and killer is not None:
                killer.trigger_synchronous(ticker=bot.ticker)
                raise RuntimeError("Shutdown failed: active orders could not be confirmed cancelled on exchange.")
            return

        bot_task = asyncio.create_task(bot.start())
        stop_waiter = asyncio.create_task(shutdown_event.wait())

        task_exception = None
        try:
            done, pending = await asyncio.wait(
                [bot_task, stop_waiter],
                return_when=asyncio.FIRST_COMPLETED,
            )
            if bot_task in done:
                exc = bot_task.exception()
                if exc:
                    print(f"Bot crashed: {exc}")
                    await killer.trigger(ticker=bot.ticker)
                    task_exception = exc
            else:
                print("Shutdown signal detected; triggering kill switch outside signal handler frame.")
                if killer is not None:
                    killer.trigger_synchronous(ticker=bot.ticker if bot else None)
                bot.request_stop()
                bot_task.cancel()
                await asyncio.gather(bot_task, return_exceptions=True)
        except Exception as e:
            print(f"Bot crashed: {e}")
            await killer.trigger(ticker=bot.ticker)
            task_exception = e
        finally:
            stop_waiter.cancel()
            shutdown_clean = await bot.stop()
            if not shutdown_clean and killer is not None:
                killer.trigger_synchronous(ticker=bot.ticker)
                raise RuntimeError("Shutdown failed: active orders could not be confirmed cancelled on exchange.")

        if task_exception:
            raise task_exception
        return

    # Multi-market concurrent path (splits risk budgets across len(tickers) games)
    if MAX_POSITION_CONTRACTS > 0 and len(tickers) > MAX_POSITION_CONTRACTS:
        tickers = tickers[:MAX_POSITION_CONTRACTS]
    count = len(tickers)
    per_market_order_dollars = max(1.0, ORDER_DOLLARS / count)
    per_market_order_size = max(1, ORDER_SIZE // count)
    per_market_max_pos = (MAX_POSITION_CONTRACTS // count) if MAX_POSITION_CONTRACTS > 0 else 0
    per_market_max_hedge = max(5, MAX_HEDGE_INVENTORY // count)

    # Automatically allocate Shard 0 reserve proportionally when markets span multiple shards
    ticker_shards = {
        t: await asyncio.to_thread(get_market_exchange_index, t)
        for t in tickers
    }
    shard0_count = sum(1 for idx in ticker_shards.values() if idx in (0, None))
    other_shard_count = count - shard0_count
    effective_shard0_reserve = SHARD0_RESERVE_DOLLARS

    # Designate a single non-Shard-0 bot to perform Shard 0 sweeps to prevent double-claiming surplus
    sweep_coordinator_idx = next(
        (idx for idx, t in enumerate(tickers) if ticker_shards[t] not in (0, None)),
        None,
    )

    base_spool = Path(os.environ.get("FILL_SPOOL_PATH", "data/fill_spool.sqlite3"))

    bots = [
        AvellanedaStoikovBot(
            ticker=t,
            gamma=RISK_GAMMA,
            order_size=per_market_order_size,
            order_dollars=per_market_order_dollars,
            max_hedge_inventory=per_market_max_hedge,
            max_position_contracts=per_market_max_pos,
            max_quote_position_ratio=MAX_QUOTE_POSITION_RATIO,
            target_preference=t,
            auto_rotate=False,
            auto_sweep_shard0_enabled=(idx == sweep_coordinator_idx),
            auto_sweep_reverse_enabled=False,
            shard0_reserve_dollars=effective_shard0_reserve,
            dynamic_spread_enabled=DYNAMIC_SPREAD_ENABLED,
            skip_startup_recovery=True,
            fill_spool_path=str(base_spool.with_name(f"{base_spool.stem}_slot{idx}{base_spool.suffix}")),
        )
        for idx, t in enumerate(tickers)
    ]

    if shard0_count > 0 and other_shard_count > 0:
        try:
            balances = await asyncio.to_thread(bots[0].om.get_portfolio_balances)
            total_balance = float((balances or {}).get("total_balance_dollars") or 0.0)
            if total_balance > 0.0:
                effective_shard0_reserve = round(total_balance * (shard0_count / count), 2)
        except Exception as exc:
            print(f"Warning: could not compute automatic Shard 0 reserve ({exc}); preserving Shard 0.")
            effective_shard0_reserve = max(SHARD0_RESERVE_DOLLARS, per_market_order_dollars * shard0_count * 2.0)
        for b in bots:
            b.shard0_reserve_dollars = effective_shard0_reserve

    print(
        f"Selected {count} Concurrent Markets: {', '.join(tickers)} | "
        f"Shards: {ticker_shards} | Auto Shard0 reserve: ${effective_shard0_reserve:.2f} | "
        f"Per-market budget: ${per_market_order_dollars:.2f}, max_pos={per_market_max_pos}, max_hedge={per_market_max_hedge}"
    )
    print("Starting Multi-Market Avellaneda-Stoikov Orchestrator... Press Ctrl+C to Kill.")
    killer = KillSwitch(bots[0].om)

    # Share process-wide REST rate limiters, balance cache, and pooled global PnL across all concurrent bots
    shared_rate_limiter = getattr(bots[0].om, "rate_limiter", None)
    shared_portfolio_limiter = getattr(bots[0].om, "portfolio_rate_limiter", None)
    shared_balance_cache = getattr(bots[0].om, "_balance_cache", None)
    shared_balance_cache_ttl = getattr(bots[0].om, "_balance_cache_ttl", 5.0)
    completed_slot_pnl: dict[str, float] = {
        "realized_pnl_cents": 0.0,
        "unrealized_pnl_cents": 0.0,
        "total_fees_cents": 0.0,
    }
    completed_ticker_pnl: dict[str, dict[str, float]] = {}
    finalized_visit_ids: set[int] = set()
    next_visit_id: int = 0
    non_slot_pnl_by_ticker: dict[str, dict[str, float]] = {}
    global_stop_event = asyncio.Event()

    def _snapshot_non_slot_pnl(tracker, excluded_tickers: set[str]) -> None:
        markets_dict = getattr(tracker, "markets", None)
        if not isinstance(markets_dict, dict):
            return
        for m_ticker in list(markets_dict.keys()):
            if m_ticker in excluded_tickers:
                continue
            summary = tracker.get_market_summary(m_ticker)
            if isinstance(summary, dict):
                non_slot_pnl_by_ticker[m_ticker] = {
                    "realized_pnl_cents": float(summary.get("realized_pnl_cents", 0.0) or 0.0),
                    "unrealized_pnl_cents": float(summary.get("unrealized_pnl_cents", 0.0) or 0.0),
                    "total_fees_cents": float(summary.get("total_fees_cents", 0.0) or 0.0),
                }

    def _get_pooled_global_pnl_summary() -> dict[str, float]:
        realized = completed_slot_pnl["realized_pnl_cents"]
        unrealized = completed_slot_pnl["unrealized_pnl_cents"]
        fees = completed_slot_pnl["total_fees_cents"]
        counted_tickers: set[str] = set()
        for active_bot in list(bots):
            inv = getattr(active_bot, "inv_manager", None)
            tracker = getattr(inv, "pnl_tracker", None) if inv is not None else None
            bot_ticker = getattr(active_bot, "ticker", None)
            if tracker is None or not bot_ticker or bot_ticker in counted_tickers:
                continue
            summary = tracker.get_market_summary(bot_ticker)
            if isinstance(summary, dict):
                realized += float(summary.get("realized_pnl_cents", 0.0) or 0.0)
                unrealized += float(summary.get("unrealized_pnl_cents", 0.0) or 0.0)
                fees += float(summary.get("total_fees_cents", 0.0) or 0.0)
                counted_tickers.add(bot_ticker)
        # Refresh and retain non-slot pre-existing account tickers in process-owned state across replacements
        if bots:
            primary_tracker = getattr(getattr(bots[0], "inv_manager", None), "pnl_tracker", None)
            if primary_tracker is not None:
                _snapshot_non_slot_pnl(primary_tracker, counted_tickers)
        for m_ticker, cached in non_slot_pnl_by_ticker.items():
            if m_ticker in counted_tickers:
                continue
            realized += cached["realized_pnl_cents"]
            unrealized += cached["unrealized_pnl_cents"]
            fees += cached["total_fees_cents"]
            counted_tickers.add(m_ticker)
        return {
            "realized_pnl_cents": realized,
            "unrealized_pnl_cents": unrealized,
            "total_pnl_cents": realized + unrealized,
            "total_fees_cents": fees,
        }

    def _share_orchestrator_resources(bot_instance) -> None:
        nonlocal next_visit_id
        next_visit_id += 1
        bot_instance._orchestrator_visit_id = next_visit_id
        if shared_rate_limiter is not None:
            bot_instance.om.rate_limiter = shared_rate_limiter
        if shared_portfolio_limiter is not None:
            bot_instance.om.portfolio_rate_limiter = shared_portfolio_limiter
        if shared_balance_cache is not None:
            bot_instance.om._balance_cache = shared_balance_cache
            bot_instance.om._balance_cache_ttl = shared_balance_cache_ttl
        bot_instance._global_stop_event = global_stop_event
        inv = getattr(bot_instance, "inv_manager", None)
        if inv is not None:
            if shared_rate_limiter is not None:
                inv.rate_limiter = shared_rate_limiter
            if shared_portfolio_limiter is not None:
                inv.portfolio_rate_limiter = shared_portfolio_limiter
            if shared_balance_cache is not None:
                inv._balance_cache = shared_balance_cache
                inv._balance_cache_ttl = shared_balance_cache_ttl
            inv._global_pnl_provider = _get_pooled_global_pnl_summary
            set_owned_ticker = getattr(inv, "set_prometheus_owned_ticker", None)
            if callable(set_owned_ticker) and getattr(bot_instance, "ticker", None):
                set_owned_ticker(bot_instance.ticker)

    for b in bots:
        _share_orchestrator_resources(b)

    # Single global orphan recovery + bidirectional shard rebalance + reconcile ALL existing spools
    await bots[0].om.sync_and_recover_state()
    await _rebalance_shards_on_startup(bots[0].om, ticker_shards)
    await _reconcile_all_existing_spools(bots[0].inv_manager, str(base_spool))

    if shutdown_event.is_set():
        print("Shutdown requested during multi-market initialization; aborting startup.")
        await killer.trigger()
        all_clean = True
        for b in bots:
            b.request_stop()
            if not await b.stop():
                all_clean = False
        if not all_clean:
            killer.trigger_synchronous()
            raise RuntimeError("Shutdown failed: active orders could not be confirmed cancelled on exchange.")
        return

    async def _start_bot_staggered(bot_instance, delay_seconds: float):
        if delay_seconds > 0.0:
            try:
                await asyncio.wait_for(shutdown_event.wait(), timeout=delay_seconds)
                return
            except asyncio.TimeoutError:
                pass
        if shutdown_event.is_set() or global_stop_event.is_set():
            return
        await bot_instance.start()

    task_to_slot = {
        asyncio.create_task(_start_bot_staggered(b, idx * 2.0)): (idx, b)
        for idx, b in enumerate(bots)
    }
    active_tickers = set(tickers)
    completed_tickers: set[str] = set()
    for b in bots:
        b.allow_off_slate_exit = True
        b.slate_preference = TARGET_TICKER
        b._active_tickers_provider = lambda: set(active_tickers)
    stop_waiter = asyncio.create_task(shutdown_event.wait())
    global_stop_waiter = asyncio.create_task(global_stop_event.wait())
    task_exception = None
    try:
        while task_to_slot:
            done, _pending = await asyncio.wait(
                [*task_to_slot.keys(), stop_waiter, global_stop_waiter],
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_waiter in done:
                print("Shutdown signal detected; stopping all concurrent market makers.")
                killer.trigger_synchronous()
                for b in bots:
                    b.request_stop()
                for bt in list(task_to_slot.keys()):
                    bt.cancel()
                await asyncio.gather(*task_to_slot.keys(), return_exceptions=True)
                task_to_slot.clear()
                break
            if global_stop_waiter in done:
                print("Global stop-loss latch signaled; stopping all concurrent market makers without respawning.")
                for b in bots:
                    b.request_stop()
                for bt in list(task_to_slot.keys()):
                    bt.cancel()
                if task_to_slot:
                    await asyncio.gather(*task_to_slot.keys(), return_exceptions=True)
                task_to_slot.clear()
                break

            crashed = False
            global_stop_halted = False
            for bt in done:
                slot_idx, finished_bot = task_to_slot.pop(bt)
                exc = bt.exception()
                if exc:
                    print(f"Concurrent bot crashed: {exc}")
                    task_exception = exc
                    crashed = True
                    break

                finished_hit_global_stop = bool(getattr(finished_bot, "_global_stop_loss_triggered", False))
                # Normal game completion: clean up only this slot without interrupting live bots
                print(f"Slot {slot_idx} ({finished_bot.ticker}) completed cleanly; checking for replacement market...")
                finished_bot.request_stop()
                if not await finished_bot.stop():
                    print(f"Slot {slot_idx} ({finished_bot.ticker}) stop unconfirmed; escalating to fail-closed shutdown.")
                    task_exception = RuntimeError(f"Shutdown failed for completed slot {slot_idx} ({finished_bot.ticker}).")
                    crashed = True
                    break
                # Preserve finalized slot PnL and any non-slot PnL after stop() completes and before removing bot
                finished_inv = getattr(finished_bot, "inv_manager", None)
                finished_tracker = getattr(finished_inv, "pnl_tracker", None) if finished_inv is not None else None
                if finished_tracker is not None:
                    _snapshot_non_slot_pnl(finished_tracker, set(active_tickers) | set(completed_tickers))
                    visit_key = getattr(finished_bot, "_orchestrator_visit_id", None)
                    if visit_key is None:
                        next_visit_id += 1
                        visit_key = next_visit_id
                    if visit_key not in finalized_visit_ids:
                        fin_summary = finished_tracker.get_market_summary(finished_bot.ticker)
                        if isinstance(fin_summary, dict):
                            fin_real = float(fin_summary.get("realized_pnl_cents", 0.0) or 0.0)
                            fin_unreal = float(fin_summary.get("unrealized_pnl_cents", 0.0) or 0.0)
                            fin_fees = float(fin_summary.get("total_fees_cents", 0.0) or 0.0)
                            completed_slot_pnl["realized_pnl_cents"] += fin_real
                            completed_slot_pnl["unrealized_pnl_cents"] += fin_unreal
                            completed_slot_pnl["total_fees_cents"] += fin_fees
                            prev_ticker_pnl = completed_ticker_pnl.setdefault(
                                finished_bot.ticker,
                                {"realized_pnl_cents": 0.0, "total_fees_cents": 0.0},
                            )
                            prev_ticker_pnl["realized_pnl_cents"] += fin_real
                            prev_ticker_pnl["total_fees_cents"] += fin_fees
                            finalized_visit_ids.add(visit_key)
                            non_slot_pnl_by_ticker.pop(finished_bot.ticker, None)
                yielded_off_slate = bool(getattr(finished_bot, "_yielded_off_slate", False))
                if finished_bot in bots:
                    bots.remove(finished_bot)
                active_tickers.discard(finished_bot.ticker)
                if not yielded_off_slate:
                    completed_tickers.add(finished_bot.ticker)
                if getattr(killer, "om", None) is finished_bot.om and bots:
                    killer = KillSwitch(bots[0].om)

                pooled_pnl = _get_pooled_global_pnl_summary()
                pooled_stop_breached = (
                    finished_hit_global_stop
                    or global_stop_event.is_set()
                    or any(bool(getattr(b, "_global_stop_loss_triggered", False)) for b in bots)
                    or float(pooled_pnl.get("total_pnl_cents", 0.0)) <= -float(MAX_SESSION_LOSS_CENTS)
                )
                if pooled_stop_breached:
                    print(
                        f"Global stop-loss active (pooled PnL={pooled_pnl.get('total_pnl_cents', 0.0):.1f}c, "
                        f"limit=-{MAX_SESSION_LOSS_CENTS}c); halting all concurrent slots without respawning."
                    )
                    global_stop_halted = True
                    break

                replacement = None
                try:
                    from utils.market_discovery import discover_active_market_async
                    exclude_with_prefixes = set(active_tickers) | set(completed_tickers)
                    if yielded_off_slate:
                        exclude_with_prefixes.add(finished_bot.ticker)
                    for t in list(exclude_with_prefixes):
                        if "-" in t:
                            exclude_with_prefixes.add(t.rsplit("-", 1)[0])
                    replacement = await discover_active_market_async(
                        target_preference=TARGET_TICKER,
                        exclude_tickers=list(exclude_with_prefixes),
                    )
                except Exception as disc_exc:
                    print(f"Warning: replacement discovery failed for slot {slot_idx}: {disc_exc}")

                if replacement and not shutdown_event.is_set() and not global_stop_event.is_set():
                    print(f"Slot {slot_idx} rotating independently to replacement market {replacement}.")
                    new_bot = AvellanedaStoikovBot(
                        ticker=replacement,
                        gamma=RISK_GAMMA,
                        order_size=per_market_order_size,
                        order_dollars=per_market_order_dollars,
                        max_hedge_inventory=per_market_max_hedge,
                        max_position_contracts=per_market_max_pos,
                        max_quote_position_ratio=MAX_QUOTE_POSITION_RATIO,
                        target_preference=replacement,
                        auto_rotate=False,
                        allow_off_slate_exit=True,
                        slate_preference=TARGET_TICKER,
                        active_tickers_provider=lambda: set(active_tickers),
                        auto_sweep_shard0_enabled=(slot_idx == sweep_coordinator_idx),
                        auto_sweep_reverse_enabled=False,
                        shard0_reserve_dollars=effective_shard0_reserve,
                        dynamic_spread_enabled=DYNAMIC_SPREAD_ENABLED,
                        skip_startup_recovery=True,
                        fill_spool_path=str(base_spool.with_name(f"{base_spool.stem}_slot{slot_idx}{base_spool.suffix}")),
                    )
                    _share_orchestrator_resources(new_bot)
                    prev_ticker_totals = completed_ticker_pnl.get(replacement)
                    if prev_ticker_totals and getattr(new_bot, "inv_manager", None) is not None:
                        setter = getattr(new_bot.inv_manager, "set_prometheus_ticker_offsets", None)
                        if callable(setter):
                            setter(
                                replacement,
                                realized_cents=prev_ticker_totals["realized_pnl_cents"],
                                fees_cents=prev_ticker_totals["total_fees_cents"],
                            )
                    bots.append(new_bot)
                    if getattr(killer, "om", None) is finished_bot.om:
                        killer = KillSwitch(new_bot.om)
                    active_tickers.add(replacement)
                    task_to_slot[asyncio.create_task(_start_bot_staggered(new_bot, 0.5))] = (slot_idx, new_bot)
                else:
                    print(f"No replacement market available for slot {slot_idx}; {len(task_to_slot)} bot(s) remain active.")

            if global_stop_halted:
                for b in bots:
                    b.request_stop()
                for bt in list(task_to_slot.keys()):
                    bt.cancel()
                if task_to_slot:
                    await asyncio.gather(*task_to_slot.keys(), return_exceptions=True)
                task_to_slot.clear()
                break

            if crashed:
                await killer.trigger()
                for b in bots:
                    b.request_stop()
                for bt in list(task_to_slot.keys()):
                    bt.cancel()
                if task_to_slot:
                    await asyncio.gather(*task_to_slot.keys(), return_exceptions=True)
                task_to_slot.clear()
                break
    except Exception as e:
        print(f"Multi-market orchestrator crashed: {e}")
        await killer.trigger()
        task_exception = e
    finally:
        stop_waiter.cancel()
        global_stop_waiter.cancel()
        all_clean = True
        for b in bots:
            b.request_stop()
            if not await b.stop():
                all_clean = False
        if not all_clean:
            killer.trigger_synchronous()
            raise RuntimeError("Shutdown failed: active orders could not be confirmed cancelled on exchange.")

    if task_exception:
        raise task_exception

if __name__ == "__main__":
    asyncio.run(main())
