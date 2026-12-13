"""
Primary Production Trading Bot Entrypoint

This script initiates the main Avellaneda-Stoikov market-making loop. 
It selects the target market (or discovers the most liquid in-season sports market
via SportsSeasonRouter if target is blank), retries with backoff if no markets
have active quotes, wires a manual Ctrl+C SIGINT trigger to clean up resting
quotes on termination, and launches the websocket and quoting loops.
"""

import asyncio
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


async def main():
    from config import (
        ENVIRONMENT,
        TARGET_TICKER,
        RISK_GAMMA,
        MIN_SPREAD,
        ORDER_SIZE,
        ORDER_DOLLARS,
        MAX_CONCURRENT_MARKETS,
        SHARD0_RESERVE_DOLLARS,
        DYNAMIC_SPREAD_ENABLED,
        MAX_HEDGE_INVENTORY,
        MAX_POSITION_CONTRACTS,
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
            min_spread=MIN_SPREAD,
            order_size=ORDER_SIZE,
            order_dollars=ORDER_DOLLARS,
            max_hedge_inventory=MAX_HEDGE_INVENTORY,
            max_position_contracts=MAX_POSITION_CONTRACTS,
            target_preference=TARGET_TICKER,
            dynamic_spread_enabled=DYNAMIC_SPREAD_ENABLED,
        )
        killer = KillSwitch(bot.om)
        base_spool_path = os.environ.get("FILL_SPOOL_PATH", "data/fill_spool.sqlite3")
        existing_spools = _discover_existing_spool_paths(base_spool_path)
        if any("_slot" in Path(p).stem for p in existing_spools):
            await _reconcile_all_existing_spools(bot.inv_manager, base_spool_path)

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
            min_spread=MIN_SPREAD,
            order_size=per_market_order_size,
            order_dollars=per_market_order_dollars,
            max_hedge_inventory=per_market_max_hedge,
            max_position_contracts=per_market_max_pos,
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

    # Share process-wide REST rate limiters and balance cache across all concurrent bots
    shared_rate_limiter = getattr(bots[0].om, "rate_limiter", None)
    shared_portfolio_limiter = getattr(bots[0].om, "portfolio_rate_limiter", None)
    shared_balance_cache = getattr(bots[0].om, "_balance_cache", None)
    shared_balance_cache_ttl = getattr(bots[0].om, "_balance_cache_ttl", 5.0)
    for b in bots:
        if shared_rate_limiter is not None:
            b.om.rate_limiter = shared_rate_limiter
        if shared_portfolio_limiter is not None:
            b.om.portfolio_rate_limiter = shared_portfolio_limiter
        if shared_balance_cache is not None:
            b.om._balance_cache = shared_balance_cache
            b.om._balance_cache_ttl = shared_balance_cache_ttl
        inv = getattr(b, "inv_manager", None)
        if inv is not None:
            if shared_rate_limiter is not None:
                inv.rate_limiter = shared_rate_limiter
            if shared_portfolio_limiter is not None:
                inv.portfolio_rate_limiter = shared_portfolio_limiter
            if shared_balance_cache is not None:
                inv._balance_cache = shared_balance_cache
                inv._balance_cache_ttl = shared_balance_cache_ttl

    # Single global orphan recovery + reconcile ALL existing spools (base + active + inactive slots)
    await bots[0].om.sync_and_recover_state()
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
        if shutdown_event.is_set():
            return
        await bot_instance.start()

    def _share_orchestrator_resources(bot_instance) -> None:
        if shared_rate_limiter is not None:
            bot_instance.om.rate_limiter = shared_rate_limiter
        if shared_portfolio_limiter is not None:
            bot_instance.om.portfolio_rate_limiter = shared_portfolio_limiter
        if shared_balance_cache is not None:
            bot_instance.om._balance_cache = shared_balance_cache
            bot_instance.om._balance_cache_ttl = shared_balance_cache_ttl
        inv = getattr(bot_instance, "inv_manager", None)
        if inv is not None:
            if shared_rate_limiter is not None:
                inv.rate_limiter = shared_rate_limiter
            if shared_portfolio_limiter is not None:
                inv.portfolio_rate_limiter = shared_portfolio_limiter
            if shared_balance_cache is not None:
                inv._balance_cache = shared_balance_cache
                inv._balance_cache_ttl = shared_balance_cache_ttl

    task_to_slot = {
        asyncio.create_task(_start_bot_staggered(b, idx * 2.0)): (idx, b)
        for idx, b in enumerate(bots)
    }
    active_tickers = set(tickers)
    stop_waiter = asyncio.create_task(shutdown_event.wait())
    task_exception = None
    try:
        while task_to_slot:
            done, _pending = await asyncio.wait(
                [*task_to_slot.keys(), stop_waiter],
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

            crashed = False
            for bt in done:
                slot_idx, finished_bot = task_to_slot.pop(bt)
                exc = bt.exception()
                if exc:
                    print(f"Concurrent bot crashed: {exc}")
                    task_exception = exc
                    crashed = True
                    break

                # Normal game completion: clean up only this slot without interrupting live bots
                print(f"Slot {slot_idx} ({finished_bot.ticker}) completed cleanly; checking for replacement market...")
                finished_bot.request_stop()
                if not await finished_bot.stop():
                    print(f"Slot {slot_idx} ({finished_bot.ticker}) stop unconfirmed; escalating to fail-closed shutdown.")
                    task_exception = RuntimeError(f"Shutdown failed for completed slot {slot_idx} ({finished_bot.ticker}).")
                    crashed = True
                    break
                if finished_bot in bots:
                    bots.remove(finished_bot)
                active_tickers.discard(finished_bot.ticker)

                replacement = None
                try:
                    from utils.market_discovery import discover_active_market_async
                    exclude_with_prefixes = set(active_tickers)
                    for t in active_tickers:
                        if "-" in t:
                            exclude_with_prefixes.add(t.rsplit("-", 1)[0])
                    replacement = await discover_active_market_async(
                        target_preference=TARGET_MARKET,
                        exclude_tickers=list(exclude_with_prefixes),
                    )
                except Exception as disc_exc:
                    print(f"Warning: replacement discovery failed for slot {slot_idx}: {disc_exc}")

                if replacement and not shutdown_event.is_set():
                    print(f"Slot {slot_idx} rotating independently to replacement market {replacement}.")
                    new_bot = AvellanedaStoikovBot(
                        ticker=replacement,
                        order_size=per_market_order_size,
                        order_dollars=per_market_order_dollars,
                        max_hedge_inventory=per_market_max_hedge,
                        max_position_contracts=per_market_max_pos,
                        target_preference=replacement,
                        auto_rotate=False,
                        auto_sweep_shard0_enabled=(slot_idx == sweep_coordinator_idx),
                        auto_sweep_reverse_enabled=False,
                        shard0_reserve_dollars=effective_shard0_reserve,
                        dynamic_spread_enabled=DYNAMIC_SPREAD_ENABLED,
                        skip_startup_recovery=True,
                        fill_spool_path=str(base_spool.with_name(f"{base_spool.stem}_slot{slot_idx}{base_spool.suffix}")),
                    )
                    _share_orchestrator_resources(new_bot)
                    bots.append(new_bot)
                    active_tickers.add(replacement)
                    task_to_slot[asyncio.create_task(_start_bot_staggered(new_bot, 0.5))] = (slot_idx, new_bot)
                else:
                    print(f"No replacement market available for slot {slot_idx}; {len(task_to_slot)} bot(s) remain active.")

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
