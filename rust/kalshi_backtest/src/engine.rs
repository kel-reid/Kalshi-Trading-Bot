//! Event-driven chronological replay engine with conservative trade-through fills,
//! simulated cancel/replace latency, exact Kalshi fees, and risk safeguards.

use std::collections::{HashMap, VecDeque};

use crate::fifo::{micro_to_cents, FifoAccounting, FillAction};
use crate::pricing::{
    calculate_optimal_spread, calculate_order_fee_cents_int, RollingVolatilityEstimator,
    DEFAULT_BASELINE_VOLATILITY_CENTS, DEFAULT_KALSHI_FEE_RATE, DEFAULT_KALSHI_MAKER_FEE_RATE,
    DEFAULT_MAX_DYNAMIC_SPREAD_CENTS, DEFAULT_TARGET_EDGE_CENTS, DEFAULT_VOLATILITY_WINDOW_SECONDS,
    MIN_VOLATILITY_SAMPLES,
};

pub const EVENT_BOOK: u8 = 0;
pub const EVENT_TRADE: u8 = 1;
pub const EVENT_POLYMARKET: u8 = 2;

#[derive(Debug, Clone, Copy)]
pub struct MarketEvent {
    pub ts_ms: i64,
    pub kind: u8,
    pub bid_px: f64,
    pub bid_sz: f64,
    pub ask_px: f64,
    pub ask_sz: f64,
    pub trade_px: f64,
    pub trade_qty: f64,
    pub taker_side: i8,
}

#[derive(Debug, Clone)]
pub struct StrategyConfig {
    pub gamma: f64,
    pub order_size: i64,
    pub min_dynamic_spread_cents: i64,
    pub max_dynamic_spread_cents: i64,
    pub target_edge_cents: f64,
    pub maker_fee_rate: f64,
    pub taker_fee_rate: f64,
    pub volatility_window_seconds: f64,
    pub volatility_bucket_seconds: f64,
    pub max_position_contracts: i64,
    pub max_hedge_inventory: i64,
    pub min_mid_price: f64,
    pub max_mid_price: f64,
    pub blackout_danger_price_low: f64,
    pub blackout_danger_price_high: f64,
    pub price_velocity_threshold_cents: f64,
    pub price_velocity_window_seconds: f64,
    pub price_velocity_quiesce_seconds: f64,
    pub post_fill_pause_seconds: f64,
    pub max_session_loss_cents: f64,
    pub quote_replacement_tolerance_cents: i64,
    pub quote_advance_tolerance_cents: i64,
    pub cancel_latency_ms: i64,
    pub require_trade_through: bool,
    pub polymarket_shield_enabled: bool,
    pub polymarket_anchor_weight: f64,
    pub polymarket_max_age_seconds: f64,
    pub polymarket_shield_widen_cents: f64,
    pub polymarket_shield_pull_cents: f64,
    pub polymarket_shield_buffer_cents: i64,
    pub passive_maker_clamp_enabled: bool,
}

impl Default for StrategyConfig {
    fn default() -> Self {
        Self {
            gamma: 1.5,
            order_size: 5,
            min_dynamic_spread_cents: 5,
            max_dynamic_spread_cents: DEFAULT_MAX_DYNAMIC_SPREAD_CENTS,
            target_edge_cents: DEFAULT_TARGET_EDGE_CENTS,
            maker_fee_rate: DEFAULT_KALSHI_MAKER_FEE_RATE,
            taker_fee_rate: DEFAULT_KALSHI_FEE_RATE,
            volatility_window_seconds: DEFAULT_VOLATILITY_WINDOW_SECONDS,
            volatility_bucket_seconds: 1.0,
            max_position_contracts: 10,
            max_hedge_inventory: 15,
            min_mid_price: 15.0,
            max_mid_price: 85.0,
            blackout_danger_price_low: 25.0,
            blackout_danger_price_high: 75.0,
            price_velocity_threshold_cents: 4.0,
            price_velocity_window_seconds: 10.0,
            price_velocity_quiesce_seconds: 15.0,
            post_fill_pause_seconds: 12.0,
            max_session_loss_cents: 2500.0,
            quote_replacement_tolerance_cents: 1,
            quote_advance_tolerance_cents: 2,
            cancel_latency_ms: 150,
            require_trade_through: true,
            polymarket_shield_enabled: true,
            polymarket_anchor_weight: 0.20,
            polymarket_max_age_seconds: 3.0,
            polymarket_shield_widen_cents: 2.0,
            polymarket_shield_pull_cents: 3.0,
            polymarket_shield_buffer_cents: 1,
            passive_maker_clamp_enabled: true,
        }
    }
}

#[derive(Debug, Clone)]
struct RestingOrder {
    price: i64,
    remaining_qty: i64,
    active_ts_ms: i64,
    cancel_effective_ts_ms: Option<i64>,
}

#[derive(Debug, Clone)]
struct PendingQuote {
    price: i64,
    qty: i64,
    active_ts_ms: i64,
}

#[derive(Debug, Clone)]
pub struct ReplayResult {
    pub net_pnl_cents: f64,
    pub realized_pnl_cents: f64,
    pub unrealized_pnl_cents: f64,
    pub gross_pnl_cents: f64,
    pub total_fees_cents: f64,
    pub maker_fees_cents: f64,
    pub taker_fees_cents: f64,
    pub total_fills: u64,
    pub maker_fills: u64,
    pub taker_fills: u64,
    pub contracts_traded: i64,
    pub closed_round_trips: u64,
    pub winning_round_trips: u64,
    pub win_rate: f64,
    pub final_inventory: i64,
    pub max_abs_inventory: i64,
    pub max_drawdown_cents: f64,
    pub final_mark_price_cents: f64,
    pub events_processed: u64,
    pub safeguard_counts: HashMap<String, u64>,
}

fn inc_safeguard(map: &mut HashMap<String, u64>, key: &str) {
    *map.entry(key.to_string()).or_insert(0) += 1;
}

/// Run a single deterministic chronological replay over `events` under `cfg`.
pub fn run_replay(cfg: &StrategyConfig, events: &[MarketEvent]) -> ReplayResult {
    let mut fifo = FifoAccounting::new();
    let mut vol_est = RollingVolatilityEstimator::new(
        cfg.volatility_window_seconds,
        MIN_VOLATILITY_SAMPLES,
        DEFAULT_BASELINE_VOLATILITY_CENTS,
        cfg.volatility_bucket_seconds,
    );

    let mut velocity_history: VecDeque<(i64, f64)> = VecDeque::new();
    let mut drift_history: VecDeque<(i64, f64)> = VecDeque::new();
    let mut safeguard_counts: HashMap<String, u64> = HashMap::new();

    let mut best_bid: Option<(f64, f64)> = None;
    let mut best_ask: Option<(f64, f64)> = None;
    let mut last_mid: Option<f64> = None;

    let mut poly_mid: Option<f64> = None;
    let mut poly_ts_ms: i64 = 0;

    let mut resting_bid: Option<RestingOrder> = None;
    let mut resting_ask: Option<RestingOrder> = None;
    let mut pending_bid: Option<PendingQuote> = None;
    let mut pending_ask: Option<PendingQuote> = None;

    let mut fast_market_until_ms: i64 = 0;
    let mut last_fill_ts_ms: i64 = -1;
    let mut stop_loss_latched = false;

    let mut total_fills: u64 = 0;
    let mut maker_fills: u64 = 0;
    let mut taker_fills: u64 = 0;
    let mut contracts_traded: i64 = 0;
    let mut max_abs_inventory: i64 = 0;
    let mut peak_equity_micro: i64 = 0;
    let mut max_drawdown_micro: i64 = 0;

    let cancel_latency = cfg.cancel_latency_ms.max(0);
    let vel_window_ms = (cfg.price_velocity_window_seconds.max(1.0) * 1000.0) as i64;
    let vel_quiesce_ms = (cfg.price_velocity_quiesce_seconds.max(0.0) * 1000.0) as i64;
    let post_fill_pause_ms = (cfg.post_fill_pause_seconds.max(0.0) * 1000.0) as i64;
    let poly_max_age_ms = (cfg.polymarket_max_age_seconds.max(0.0) * 1000.0) as i64;

    let apply_order_transitions = |now_ms: i64,
                                   r_bid: &mut Option<RestingOrder>,
                                   r_ask: &mut Option<RestingOrder>,
                                   p_bid: &mut Option<PendingQuote>,
                                   p_ask: &mut Option<PendingQuote>| {
        if let Some(ref o) = r_bid {
            if let Some(cancel_ts) = o.cancel_effective_ts_ms {
                if now_ms >= cancel_ts {
                    *r_bid = None;
                }
            }
        }
        if let Some(ref o) = r_ask {
            if let Some(cancel_ts) = o.cancel_effective_ts_ms {
                if now_ms >= cancel_ts {
                    *r_ask = None;
                }
            }
        }
        if r_bid.is_none() {
            if let Some(ref p) = p_bid {
                if now_ms >= p.active_ts_ms {
                    *r_bid = Some(RestingOrder {
                        price: p.price,
                        remaining_qty: p.qty,
                        active_ts_ms: p.active_ts_ms,
                        cancel_effective_ts_ms: None,
                    });
                    *p_bid = None;
                }
            }
        }
        if r_ask.is_none() {
            if let Some(ref p) = p_ask {
                if now_ms >= p.active_ts_ms {
                    *r_ask = Some(RestingOrder {
                        price: p.price,
                        remaining_qty: p.qty,
                        active_ts_ms: p.active_ts_ms,
                        cancel_effective_ts_ms: None,
                    });
                    *p_ask = None;
                }
            }
        }
    };

    let schedule_cancel_all = |now_ms: i64,
                               r_bid: &mut Option<RestingOrder>,
                               r_ask: &mut Option<RestingOrder>,
                               p_bid: &mut Option<PendingQuote>,
                               p_ask: &mut Option<PendingQuote>| {
        *p_bid = None;
        *p_ask = None;
        if let Some(ref mut o) = r_bid {
            if o.cancel_effective_ts_ms.is_none() {
                o.cancel_effective_ts_ms = Some(now_ms + cancel_latency);
            }
        }
        if let Some(ref mut o) = r_ask {
            if o.cancel_effective_ts_ms.is_none() {
                o.cancel_effective_ts_ms = Some(now_ms + cancel_latency);
            }
        }
    };

    for ev in events {
        let now_ms = ev.ts_ms;
        // 1. Activate pending placements and finalize expired cancels at this timestamp
        apply_order_transitions(
            now_ms,
            &mut resting_bid,
            &mut resting_ask,
            &mut pending_bid,
            &mut pending_ask,
        );

        match ev.kind {
            EVENT_POLYMARKET => {
                if ev.bid_px.is_finite() && ev.ask_px.is_finite() && ev.bid_px <= ev.ask_px {
                    poly_mid = Some((ev.bid_px + ev.ask_px) / 2.0);
                    poly_ts_ms = now_ms;
                } else {
                    // Quote withdrawal clears anchor
                    poly_mid = None;
                    poly_ts_ms = 0;
                }
            }
            EVENT_TRADE => {
                if !ev.trade_px.is_finite() || !ev.trade_qty.is_finite() || ev.trade_qty <= 0.0 {
                    continue;
                }
                let avail_qty = ev.trade_qty.floor() as i64;
                if avail_qty <= 0 {
                    continue;
                }

                // Conservative passive BID fill check:
                // Requires strict trade-through (`trade_px < bid_px`) when `require_trade_through`
                // is enabled, else allows touch fills (`trade_px <= bid_px`).
                if let Some(ref mut bid_ord) = resting_bid {
                    if now_ms >= bid_ord.active_ts_ms && bid_ord.remaining_qty > 0 {
                        let triggered = if cfg.require_trade_through {
                            ev.trade_px < (bid_ord.price as f64)
                        } else {
                            ev.trade_px <= (bid_ord.price as f64)
                        };
                        if triggered {
                            let fill_qty = bid_ord.remaining_qty.min(avail_qty);
                            let fee_cents = calculate_order_fee_cents_int(
                                bid_ord.price as f64,
                                fill_qty,
                                cfg.maker_fee_rate,
                            ) as f64;
                            fifo.record_fill(
                                FillAction::Buy,
                                fill_qty,
                                bid_ord.price as f64,
                                fee_cents,
                                true,
                            );
                            bid_ord.remaining_qty -= fill_qty;
                            total_fills += 1;
                            maker_fills += 1;
                            contracts_traded += fill_qty;
                            last_fill_ts_ms = now_ms;
                            if bid_ord.remaining_qty <= 0 {
                                resting_bid = None;
                            }
                        }
                    }
                }

                // Conservative passive ASK fill check:
                if let Some(ref mut ask_ord) = resting_ask {
                    if now_ms >= ask_ord.active_ts_ms && ask_ord.remaining_qty > 0 {
                        let triggered = if cfg.require_trade_through {
                            ev.trade_px > (ask_ord.price as f64)
                        } else {
                            ev.trade_px >= (ask_ord.price as f64)
                        };
                        if triggered {
                            let fill_qty = ask_ord.remaining_qty.min(avail_qty);
                            let fee_cents = calculate_order_fee_cents_int(
                                ask_ord.price as f64,
                                fill_qty,
                                cfg.maker_fee_rate,
                            ) as f64;
                            fifo.record_fill(
                                FillAction::Sell,
                                fill_qty,
                                ask_ord.price as f64,
                                fee_cents,
                                true,
                            );
                            ask_ord.remaining_qty -= fill_qty;
                            total_fills += 1;
                            maker_fills += 1;
                            contracts_traded += fill_qty;
                            last_fill_ts_ms = now_ms;
                            if ask_ord.remaining_qty <= 0 {
                                resting_ask = None;
                            }
                        }
                    }
                }
            }
            EVENT_BOOK => {
                best_bid = if ev.bid_px.is_finite() {
                    Some((ev.bid_px, ev.bid_sz.max(0.0)))
                } else {
                    None
                };
                best_ask = if ev.ask_px.is_finite() {
                    Some((ev.ask_px, ev.ask_sz.max(0.0)))
                } else {
                    None
                };

                // Opposing top-of-book cross fills resting maker quotes immediately
                if let (Some((ask_px, ask_sz)), Some(ref mut bid_ord)) = (best_ask, &mut resting_bid)
                {
                    let avail = ask_sz.floor() as i64;
                    if now_ms >= bid_ord.active_ts_ms
                        && bid_ord.remaining_qty > 0
                        && avail > 0
                        && ask_px <= (bid_ord.price as f64)
                    {
                        let fill_qty = bid_ord.remaining_qty.min(avail);
                        let fee_cents = calculate_order_fee_cents_int(
                            bid_ord.price as f64,
                            fill_qty,
                            cfg.maker_fee_rate,
                        ) as f64;
                        fifo.record_fill(
                            FillAction::Buy,
                            fill_qty,
                            bid_ord.price as f64,
                            fee_cents,
                            true,
                        );
                        bid_ord.remaining_qty -= fill_qty;
                        total_fills += 1;
                        maker_fills += 1;
                        contracts_traded += fill_qty;
                        last_fill_ts_ms = now_ms;
                        if bid_ord.remaining_qty <= 0 {
                            resting_bid = None;
                        }
                    }
                }
                if let (Some((bid_px, bid_sz)), Some(ref mut ask_ord)) = (best_bid, &mut resting_ask)
                {
                    let avail = bid_sz.floor() as i64;
                    if now_ms >= ask_ord.active_ts_ms
                        && ask_ord.remaining_qty > 0
                        && avail > 0
                        && bid_px >= (ask_ord.price as f64)
                    {
                        let fill_qty = ask_ord.remaining_qty.min(avail);
                        let fee_cents = calculate_order_fee_cents_int(
                            ask_ord.price as f64,
                            fill_qty,
                            cfg.maker_fee_rate,
                        ) as f64;
                        fifo.record_fill(
                            FillAction::Sell,
                            fill_qty,
                            ask_ord.price as f64,
                            fee_cents,
                            true,
                        );
                        ask_ord.remaining_qty -= fill_qty;
                        total_fills += 1;
                        maker_fills += 1;
                        contracts_traded += fill_qty;
                        last_fill_ts_ms = now_ms;
                        if ask_ord.remaining_qty <= 0 {
                            resting_ask = None;
                        }
                    }
                }
            }
            _ => continue,
        }

        // 2. Track inventory & drawdown invariants
        let inv = fifo.net_position();
        max_abs_inventory = max_abs_inventory.max(inv.abs());

        let (b_px, b_sz, a_px, a_sz) = match (best_bid, best_ask) {
            (Some((bp, bs)), Some((ap, asz))) if bp < ap => (bp, bs, ap, asz),
            _ => continue,
        };
        let mid_price = (b_px + a_px) / 2.0;
        last_mid = Some(mid_price);

        let equity_micro = fifo.total_pnl_micro(mid_price);
        if equity_micro > peak_equity_micro {
            peak_equity_micro = equity_micro;
        }
        let dd = peak_equity_micro - equity_micro;
        if dd > max_drawdown_micro {
            max_drawdown_micro = dd;
        }

        // Only re-evaluate quotes on book or polymarket updates (or right after a fill)
        if ev.kind == EVENT_TRADE && last_fill_ts_ms != now_ms {
            continue;
        }

        let now_sec = (now_ms as f64) / 1000.0;
        vol_est.update(mid_price, now_sec);

        // Update drift history (never cleared on fast market)
        while let Some(&(ts, _)) = drift_history.front() {
            if ts < now_ms - vel_window_ms {
                drift_history.pop_front();
            } else {
                break;
            }
        }
        drift_history.push_back((now_ms, mid_price));

        // 3. Global stop-loss safeguard
        if cfg.max_session_loss_cents > 0.0
            && micro_to_cents(equity_micro) <= -cfg.max_session_loss_cents
        {
            if !stop_loss_latched {
                inc_safeguard(&mut safeguard_counts, "global_stop_loss");
                stop_loss_latched = true;
            }
            schedule_cancel_all(
                now_ms,
                &mut resting_bid,
                &mut resting_ask,
                &mut pending_bid,
                &mut pending_ask,
            );
            continue;
        }
        if stop_loss_latched {
            continue;
        }

        // 4. Extreme price collar safeguard
        if mid_price < cfg.min_mid_price || mid_price > cfg.max_mid_price {
            inc_safeguard(&mut safeguard_counts, "price_collar");
            schedule_cancel_all(
                now_ms,
                &mut resting_bid,
                &mut resting_ask,
                &mut pending_bid,
                &mut pending_ask,
            );
            continue;
        }

        // 5. Price velocity / fast-market circuit breaker
        let mut pause_accumulating_side = false;
        if now_ms < fast_market_until_ms {
            if inv == 0 {
                schedule_cancel_all(
                    now_ms,
                    &mut resting_bid,
                    &mut resting_ask,
                    &mut pending_bid,
                    &mut pending_ask,
                );
                continue;
            }
            pause_accumulating_side = true;
        } else if cfg.price_velocity_threshold_cents > 0.0 {
            while let Some(&(ts, _)) = velocity_history.front() {
                if ts < now_ms - vel_window_ms {
                    velocity_history.pop_front();
                } else {
                    break;
                }
            }
            velocity_history.push_back((now_ms, mid_price));
            if velocity_history.len() >= 2 {
                let mut min_p = f64::INFINITY;
                let mut max_p = f64::NEG_INFINITY;
                for &(_, p) in &velocity_history {
                    if p < min_p {
                        min_p = p;
                    }
                    if p > max_p {
                        max_p = p;
                    }
                }
                if (max_p - min_p) >= cfg.price_velocity_threshold_cents {
                    inc_safeguard(&mut safeguard_counts, "price_velocity");
                    fast_market_until_ms = now_ms + vel_quiesce_ms;
                    velocity_history.clear();
                    if inv == 0 {
                        schedule_cancel_all(
                            now_ms,
                            &mut resting_bid,
                            &mut resting_ask,
                            &mut pending_bid,
                            &mut pending_ask,
                        );
                        continue;
                    }
                    pause_accumulating_side = true;
                }
            }
        }

        // 6. Post-fill adverse selection backoff pause
        if post_fill_pause_ms > 0 && last_fill_ts_ms >= 0 && (now_ms - last_fill_ts_ms) < post_fill_pause_ms {
            if inv == 0 {
                inc_safeguard(&mut safeguard_counts, "post_fill_pause");
                schedule_cancel_all(
                    now_ms,
                    &mut resting_bid,
                    &mut resting_ask,
                    &mut pending_bid,
                    &mut pending_ask,
                );
                continue;
            }
            pause_accumulating_side = true;
        }

        // 7. Active IOC hedge if inventory reaches max_hedge_inventory
        let hedge_threshold = cfg.max_hedge_inventory.max(1);
        if inv.abs() >= hedge_threshold {
            inc_safeguard(&mut safeguard_counts, "max_hedge_inventory");
            let avail_depth = if inv > 0 {
                b_sz.floor() as i64
            } else {
                a_sz.floor() as i64
            };
            let hedge_qty = cfg.order_size.max(1).min(inv.abs()).min(avail_depth.max(0));
            if hedge_qty > 0 {
                if inv > 0 {
                    let exec_px = b_px;
                    let fee_cents =
                        calculate_order_fee_cents_int(exec_px, hedge_qty, cfg.taker_fee_rate)
                            as f64;
                    fifo.record_fill(FillAction::Sell, hedge_qty, exec_px, fee_cents, false);
                } else {
                    let exec_px = a_px;
                    let fee_cents =
                        calculate_order_fee_cents_int(exec_px, hedge_qty, cfg.taker_fee_rate)
                            as f64;
                    fifo.record_fill(FillAction::Buy, hedge_qty, exec_px, fee_cents, false);
                }
                total_fills += 1;
                taker_fills += 1;
                contracts_traded += hedge_qty;
                last_fill_ts_ms = now_ms;

                // Update equity & drawdown immediately so final-event IOC taker fees are reflected
                let post_equity_micro = fifo.total_pnl_micro(mid_price);
                if post_equity_micro > peak_equity_micro {
                    peak_equity_micro = post_equity_micro;
                }
                let post_dd = peak_equity_micro - post_equity_micro;
                if post_dd > max_drawdown_micro {
                    max_drawdown_micro = post_dd;
                }
            }
            schedule_cancel_all(
                now_ms,
                &mut resting_bid,
                &mut resting_ask,
                &mut pending_bid,
                &mut pending_ask,
            );
            continue;
        }

        // 8. Compute L1 microprice, Polymarket hybrid anchor, reservation price & dynamic spread
        let total_l1 = b_sz + a_sz;
        let kalshi_quote_mid = if total_l1 > 0.0 {
            let raw_micro = ((b_px * a_sz) + (a_px * b_sz)) / total_l1;
            let shift = (raw_micro - mid_price).clamp(-1.5, 1.5);
            mid_price + shift
        } else {
            mid_price
        };

        let fresh_poly_mid = match poly_mid {
            Some(pm) if poly_ts_ms > 0 && (now_ms - poly_ts_ms) <= poly_max_age_ms => Some(pm),
            _ => None,
        };
        let effective_mid = match fresh_poly_mid {
            Some(pm) if cfg.polymarket_anchor_weight > 0.0 => {
                let w = cfg.polymarket_anchor_weight.clamp(0.0, 1.0);
                kalshi_quote_mid * (1.0 - w) + pm * w
            }
            _ => kalshi_quote_mid,
        };

        let adverse_drift_shift = if inv != 0 && drift_history.len() >= 2 {
            let start_p = drift_history.front().unwrap().1;
            let drift = mid_price - start_p;
            if inv > 0 && drift < 0.0 {
                drift.abs() * 0.5
            } else if inv < 0 && drift > 0.0 {
                -drift.abs() * 0.5
            } else {
                0.0
            }
        } else {
            0.0
        };

        let quote_size = cfg.order_size.max(1);
        let reservation_price =
            effective_mid - ((inv as f64) * cfg.gamma) - adverse_drift_shift;

        let realized_vol = vol_est.get_realized_volatility(Some(now_sec));
        let book_depth = (1.0 + b_sz + a_sz).round() as i64;
        let can_shrink_post_cancel =
            cfg.max_position_contracts > 0 || inv.abs() >= hedge_threshold || pause_accumulating_side;
        let fee_size = if can_shrink_post_cancel { 1 } else { quote_size };

        let effective_spread = calculate_optimal_spread(
            mid_price,
            realized_vol,
            cfg.gamma,
            book_depth,
            cfg.target_edge_cents,
            cfg.maker_fee_rate,
            cfg.min_dynamic_spread_cents,
            cfg.max_dynamic_spread_cents,
            fee_size,
            0,
            Some(fee_size),
        );

        let mut opt_bid: Option<i64> =
            Some(((reservation_price - (effective_spread as f64) / 2.0).floor() as i64).clamp(1, 98));
        let mut opt_ask: Option<i64> =
            Some(((reservation_price + (effective_spread as f64) / 2.0).ceil() as i64).clamp(2, 99));
        if let (Some(b), Some(a)) = (opt_bid, opt_ask) {
            if b >= a {
                opt_bid = Some((a - 1).max(1));
            }
        }

        // Passive maker clamp (prevent crossing opposing top-of-book on passive quotes)
        if cfg.passive_maker_clamp_enabled {
            let best_ask_int = a_px.floor() as i64;
            let best_bid_int = b_px.ceil() as i64;
            if let Some(b) = opt_bid {
                if b >= best_ask_int {
                    opt_bid = if best_ask_int > 1 {
                        Some(best_ask_int - 1)
                    } else {
                        None
                    };
                }
            }
            if let Some(a) = opt_ask {
                if a <= best_bid_int {
                    opt_ask = if best_bid_int < 99 {
                        Some(best_bid_int + 1)
                    } else {
                        None
                    };
                }
            }
        }

        // Polymarket asymmetric stale-side shield
        if cfg.polymarket_shield_enabled {
            if let Some(pm) = fresh_poly_mid {
                let div = pm - kalshi_quote_mid;
                if div >= cfg.polymarket_shield_pull_cents {
                    inc_safeguard(&mut safeguard_counts, "polymarket_shield");
                    opt_ask = None;
                } else if div >= cfg.polymarket_shield_widen_cents {
                    inc_safeguard(&mut safeguard_counts, "polymarket_shield");
                    let min_safe_ask = (pm.ceil() as i64 + cfg.polymarket_shield_buffer_cents).min(99);
                    opt_ask = opt_ask.map(|a| a.max(min_safe_ask));
                } else if div <= -cfg.polymarket_shield_pull_cents {
                    inc_safeguard(&mut safeguard_counts, "polymarket_shield");
                    opt_bid = None;
                } else if div <= -cfg.polymarket_shield_widen_cents {
                    inc_safeguard(&mut safeguard_counts, "polymarket_shield");
                    let max_safe_bid = (pm.floor() as i64 - cfg.polymarket_shield_buffer_cents).max(1);
                    opt_bid = opt_bid.map(|b| b.min(max_safe_bid));
                }
            }
        }

        // Danger-zone blackout suppression (suppresses accumulating side near collars)
        if let Some(b) = opt_bid {
            if inv >= 0 && (mid_price <= cfg.blackout_danger_price_low || (b as f64) <= cfg.blackout_danger_price_low) {
                inc_safeguard(&mut safeguard_counts, "blackout_danger_zone");
                opt_bid = None;
            }
        }
        if let Some(a) = opt_ask {
            if inv <= 0 && (mid_price >= cfg.blackout_danger_price_high || (a as f64) >= cfg.blackout_danger_price_high) {
                inc_safeguard(&mut safeguard_counts, "blackout_danger_zone");
                opt_ask = None;
            }
        }

        // Pause accumulating side on fast-market / post-fill pause with open inventory
        if pause_accumulating_side && inv != 0 {
            if inv > 0 {
                opt_bid = None;
            } else {
                opt_ask = None;
            }
        }

        // Soft passive position cap headroom
        let mut target_bid_qty = quote_size;
        let mut target_ask_qty = quote_size;
        if cfg.max_position_contracts > 0 {
            let cap = cfg.max_position_contracts;
            let bid_headroom = (cap - inv).max(0);
            if bid_headroom <= 0 {
                inc_safeguard(&mut safeguard_counts, "max_position_contracts");
                opt_bid = None;
            } else {
                target_bid_qty = target_bid_qty.min(bid_headroom);
            }
            let ask_headroom = (cap + inv).max(0);
            if ask_headroom <= 0 {
                inc_safeguard(&mut safeguard_counts, "max_position_contracts");
                opt_ask = None;
            } else {
                target_ask_qty = target_ask_qty.min(ask_headroom);
            }
        }
        if pause_accumulating_side {
            if inv > 0 {
                target_ask_qty = target_ask_qty.min(inv);
            } else if inv < 0 {
                target_bid_qty = target_bid_qty.min(-inv);
            }
        }

        // 9. Update resting BID / ASK with asymmetric tolerance & simulated cancel/replace latency
        let retreat_tol = cfg.quote_replacement_tolerance_cents.max(1);
        let base_adv_tol = cfg.quote_advance_tolerance_cents.max(retreat_tol);
        let bid_adv_tol = if inv < 0 { retreat_tol } else { base_adv_tol };
        let ask_adv_tol = if inv > 0 { retreat_tol } else { base_adv_tol };

        // BID side transition
        match (opt_bid, &mut resting_bid) {
            (None, Some(ref mut cur)) => {
                pending_bid = None;
                if cur.cancel_effective_ts_ms.is_none() {
                    cur.cancel_effective_ts_ms = Some(now_ms + cancel_latency);
                }
            }
            (None, None) => {
                pending_bid = None;
            }
            (Some(new_px), None) => {
                if pending_bid.as_ref().map(|p| (p.price, p.qty)) != Some((new_px, target_bid_qty)) {
                    pending_bid = Some(PendingQuote {
                        price: new_px,
                        qty: target_bid_qty,
                        active_ts_ms: now_ms + cancel_latency,
                    });
                }
            }
            (Some(new_px), Some(ref mut cur)) => {
                let delta = (new_px - cur.price).abs();
                let tol = if new_px > cur.price { bid_adv_tol } else { retreat_tol };
                let needs_replace = delta >= tol || target_bid_qty != cur.remaining_qty;
                if needs_replace || cur.cancel_effective_ts_ms.is_some() {
                    if cur.cancel_effective_ts_ms.is_none() {
                        cur.cancel_effective_ts_ms = Some(now_ms + cancel_latency);
                    }
                    if pending_bid.as_ref().map(|p| (p.price, p.qty)) != Some((new_px, target_bid_qty)) {
                        pending_bid = Some(PendingQuote {
                            price: new_px,
                            qty: target_bid_qty,
                            active_ts_ms: now_ms + cancel_latency,
                        });
                    }
                }
            }
        }

        // ASK side transition
        match (opt_ask, &mut resting_ask) {
            (None, Some(ref mut cur)) => {
                pending_ask = None;
                if cur.cancel_effective_ts_ms.is_none() {
                    cur.cancel_effective_ts_ms = Some(now_ms + cancel_latency);
                }
            }
            (None, None) => {
                pending_ask = None;
            }
            (Some(new_px), None) => {
                if pending_ask.as_ref().map(|p| (p.price, p.qty)) != Some((new_px, target_ask_qty)) {
                    pending_ask = Some(PendingQuote {
                        price: new_px,
                        qty: target_ask_qty,
                        active_ts_ms: now_ms + cancel_latency,
                    });
                }
            }
            (Some(new_px), Some(ref mut cur)) => {
                let delta = (new_px - cur.price).abs();
                let tol = if new_px < cur.price { ask_adv_tol } else { retreat_tol };
                let needs_replace = delta >= tol || target_ask_qty != cur.remaining_qty;
                if needs_replace || cur.cancel_effective_ts_ms.is_some() {
                    if cur.cancel_effective_ts_ms.is_none() {
                        cur.cancel_effective_ts_ms = Some(now_ms + cancel_latency);
                    }
                    if pending_ask.as_ref().map(|p| (p.price, p.qty)) != Some((new_px, target_ask_qty)) {
                        pending_ask = Some(PendingQuote {
                            price: new_px,
                            qty: target_ask_qty,
                            active_ts_ms: now_ms + cancel_latency,
                        });
                    }
                }
            }
        }
    }

    let final_mark = last_mid.unwrap_or(50.0);
    let realized = micro_to_cents(fifo.realized_pnl_micro);
    let unrealized = micro_to_cents(fifo.unrealized_pnl_micro(final_mark));
    let net = micro_to_cents(fifo.total_pnl_micro(final_mark));
    let gross = micro_to_cents(fifo.gross_total_pnl_micro(final_mark));
    let win_rate = if fifo.closed_round_trips > 0 {
        (fifo.winning_round_trips as f64) / (fifo.closed_round_trips as f64)
    } else {
        0.0
    };

    ReplayResult {
        net_pnl_cents: net,
        realized_pnl_cents: realized,
        unrealized_pnl_cents: unrealized,
        gross_pnl_cents: gross,
        total_fees_cents: micro_to_cents(fifo.total_fees_micro),
        maker_fees_cents: micro_to_cents(fifo.maker_fees_micro),
        taker_fees_cents: micro_to_cents(fifo.taker_fees_micro),
        total_fills,
        maker_fills,
        taker_fills,
        contracts_traded,
        closed_round_trips: fifo.closed_round_trips,
        winning_round_trips: fifo.winning_round_trips,
        win_rate,
        final_inventory: fifo.net_position(),
        max_abs_inventory,
        max_drawdown_cents: micro_to_cents(max_drawdown_micro),
        final_mark_price_cents: final_mark,
        events_processed: events.len() as u64,
        safeguard_counts,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn book_ev(ts_ms: i64, bid: f64, ask: f64) -> MarketEvent {
        MarketEvent {
            ts_ms,
            kind: EVENT_BOOK,
            bid_px: bid,
            bid_sz: 50.0,
            ask_px: ask,
            ask_sz: 50.0,
            trade_px: f64::NAN,
            trade_qty: 0.0,
            taker_side: 0,
        }
    }

    fn trade_ev(ts_ms: i64, px: f64, qty: f64) -> MarketEvent {
        MarketEvent {
            ts_ms,
            kind: EVENT_TRADE,
            bid_px: f64::NAN,
            bid_sz: 0.0,
            ask_px: f64::NAN,
            ask_sz: 0.0,
            trade_px: px,
            trade_qty: qty,
            taker_side: 1,
        }
    }

    #[test]
    fn test_cancel_latency_captures_adverse_fill_during_fast_move() {
        let mut cfg = StrategyConfig::default();
        cfg.cancel_latency_ms = 200;
        cfg.post_fill_pause_seconds = 0.0;
        cfg.price_velocity_threshold_cents = 4.0;
        cfg.min_dynamic_spread_cents = 12; // Bid=44c, Ask=56c on 50c mid
        cfg.order_size = 5;

        // 1. Place passive quotes at 44c/56c (t=1000ms -> active at t=1200ms).
        // 2. At t=1500ms, book drops 4c to 45c/47c (mid 46c): trips price_velocity WITHOUT crossing 44c bid!
        //    Cancel is scheduled for t=1700ms.
        // 3a. Qualifying trade at 43c (< 44c) at t=1600ms (BEFORE cancel deadline) MUST fill.
        let events_before = vec![
            book_ev(1000, 49.0, 51.0),
            book_ev(1250, 49.0, 51.0),
            book_ev(1500, 45.0, 47.0),
            trade_ev(1600, 43.0, 5.0),
        ];
        let res_before = run_replay(&cfg, &events_before);
        assert_eq!(res_before.maker_fills, 1, "expected adverse fill before cancel deadline");
        assert!(res_before.safeguard_counts.get("price_velocity").copied().unwrap_or(0) >= 1);
        assert!((res_before.net_pnl_cents - (res_before.realized_pnl_cents + res_before.unrealized_pnl_cents)).abs() < 1e-6);
        assert!((res_before.net_pnl_cents - (res_before.gross_pnl_cents - res_before.total_fees_cents)).abs() < 1e-6);

        // 3b. Same 43c trade arriving at t=1700ms (AT cancel deadline) must NOT fill.
        let events_after = vec![
            book_ev(1000, 49.0, 51.0),
            book_ev(1250, 49.0, 51.0),
            book_ev(1500, 45.0, 47.0),
            trade_ev(1700, 43.0, 5.0),
        ];
        let res_after = run_replay(&cfg, &events_after);
        assert_eq!(res_after.maker_fills, 0, "expected no fill once cancel deadline has elapsed");
    }

    #[test]
    fn test_strict_trade_through_ignores_midpoint_and_touch_trades() {
        let mut cfg = StrategyConfig::default();
        cfg.cancel_latency_ms = 0;
        cfg.require_trade_through = true;
        cfg.min_dynamic_spread_cents = 6;
        cfg.order_size = 5;

        // Quotes around 50c -> Bid=47c, Ask=53c.
        // Midpoint trade (50c) and touch trade (47c) must NOT fill under strict trade-through.
        let events = vec![
            book_ev(1000, 49.0, 51.0),
            book_ev(1001, 49.0, 51.0),
            trade_ev(1100, 50.0, 10.0),
            trade_ev(1200, 47.0, 10.0),
            trade_ev(1300, 53.0, 10.0),
        ];
        let res = run_replay(&cfg, &events);
        assert_eq!(res.total_fills, 0);
        assert_eq!(res.net_pnl_cents, 0.0);
    }
}
