//! Deterministic pricing, fee-floor, and time-bucketed volatility primitives.
//!
//! Designed for strict mathematical parity with `strategy/dynamic_spread.py`.

use std::collections::VecDeque;

pub const DEFAULT_KALSHI_FEE_RATE: f64 = 0.07;
pub const DEFAULT_KALSHI_MAKER_FEE_RATE: f64 = 0.0175;
pub const DEFAULT_TARGET_EDGE_CENTS: f64 = 2.0;
pub const DEFAULT_MIN_DYNAMIC_SPREAD_CENTS: i64 = 2;
pub const DEFAULT_MAX_DYNAMIC_SPREAD_CENTS: i64 = 15;
pub const DEFAULT_VOLATILITY_WINDOW_SECONDS: f64 = 30.0;
pub const MIN_VOLATILITY_SAMPLES: usize = 3;
pub const DEFAULT_BASELINE_VOLATILITY_CENTS: f64 = 1.0;

#[inline]
fn round_to_decimals(val: f64, scale: f64) -> f64 {
    (val * scale).round_ties_even() / scale
}

/// Round an IEEE-754 float to 4 decimal places using exact decimal round-half-to-even
/// (no pre-scaling artifacts), matching Python's `round(val, 4)`.
#[inline]
fn round_py_4(val: f64) -> f64 {
    if !val.is_finite() {
        return val;
    }
    format!("{val:.4}").parse::<f64>().unwrap_or(val)
}

/// Calculate single-leg Kalshi quadratic fee in cents per contract.
/// Parity target: `strategy.dynamic_spread.calculate_fee_cents`.
pub fn calculate_fee_cents(price_cents: f64, fee_rate: f64) -> f64 {
    if !price_cents.is_finite() || price_cents <= 0.0 || price_cents >= 100.0 {
        return 0.0;
    }
    let rate = if fee_rate.is_finite() && fee_rate > 0.0 {
        fee_rate
    } else {
        DEFAULT_KALSHI_FEE_RATE
    };
    let bounded_p = price_cents.clamp(1.0, 99.0);
    let raw_fee = rate * bounded_p * (100.0 - bounded_p) / 100.0;
    round_py_4(raw_fee).max(0.0)
}

/// Calculate exact integer-cent order fee charged by Kalshi:
/// `ceil(round(per_contract_fee * qty, 9))` in integer cents.
pub fn calculate_order_fee_cents_int(price_cents: f64, qty: i64, fee_rate: f64) -> i64 {
    if qty <= 0 {
        return 0;
    }
    let one_way = calculate_fee_cents(price_cents, fee_rate);
    if one_way <= 0.0 {
        return 0;
    }
    round_to_decimals(one_way * (qty as f64), 1e9).ceil() as i64
}

/// Calculate minimum spread floor in integer cents clearing per-leg rounded round-trip
/// fees plus target profit edge.
/// Parity target: `strategy.dynamic_spread.calculate_spread_floor_cents`.
pub fn calculate_spread_floor_cents(
    mid_price_cents: f64,
    target_edge_cents: f64,
    fee_rate: f64,
    min_floor_cents: i64,
    order_size: i64,
    opposing_order_size: Option<i64>,
) -> i64 {
    if !mid_price_cents.is_finite() {
        return min_floor_cents.max(1);
    }
    let edge = if target_edge_cents.is_finite() && target_edge_cents >= 0.0 {
        target_edge_cents
    } else {
        DEFAULT_TARGET_EDGE_CENTS
    };
    let one_way_fee = calculate_fee_cents(mid_price_cents, fee_rate);

    let per_leg_rounded = |qty: i64| -> f64 {
        let safe_q = qty.max(1) as f64;
        round_to_decimals(one_way_fee * safe_q, 1e9).ceil() / safe_q
    };

    let leg_a = per_leg_rounded(order_size);
    let leg_b = match opposing_order_size {
        Some(opp) => per_leg_rounded(opp),
        None => leg_a,
    };
    let round_trip_fee = leg_a + leg_b;
    let calculated_floor = round_to_decimals(round_trip_fee + edge, 1e9).ceil() as i64;
    min_floor_cents.max(calculated_floor)
}

/// Compute optimal dynamic Avellaneda-Stoikov spread bounded by fee floor and max spread.
/// Parity target: `strategy.dynamic_spread.calculate_optimal_spread`.
#[allow(clippy::too_many_arguments)]
pub fn calculate_optimal_spread(
    mid_price_cents: f64,
    realized_volatility_cents: f64,
    gamma: f64,
    book_depth: i64,
    target_edge_cents: f64,
    fee_rate: f64,
    min_spread_cents: i64,
    max_spread_cents: i64,
    order_size: i64,
    markout_padding_cents: i64,
    opposing_order_size: Option<i64>,
) -> i64 {
    let spread_floor = calculate_spread_floor_cents(
        mid_price_cents,
        target_edge_cents,
        fee_rate,
        min_spread_cents,
        order_size,
        opposing_order_size,
    );

    let safe_gamma = if gamma.is_finite() && gamma > 0.0 {
        gamma
    } else {
        1.2
    };
    let safe_sigma = if realized_volatility_cents.is_finite() && realized_volatility_cents >= 0.0 {
        realized_volatility_cents
    } else {
        DEFAULT_BASELINE_VOLATILITY_CENTS
    };
    let safe_depth = book_depth.max(1) as f64;
    let kappa = (safe_depth * 0.1).max(0.1);
    let tau = 1.0;

    let volatility_term = safe_gamma * safe_sigma * safe_sigma * tau;
    let arrival_term = (2.0 / safe_gamma) * (1.0 + (safe_gamma / kappa)).ln();
    let as_spread_cents = (volatility_term + arrival_term).ceil() as i64;
    let safe_padding = markout_padding_cents.max(0);

    let optimal_spread = spread_floor.max(as_spread_cents) + safe_padding;
    min_spread_cents
        .max(spread_floor)
        .max(optimal_spread.min(max_spread_cents))
}

/// Sliding-window realized volatility estimator with optional monotonic time bucketing.
/// Parity target: `strategy.dynamic_spread.RollingVolatilityEstimator`.
#[derive(Debug, Clone)]
pub struct RollingVolatilityEstimator {
    window_seconds: f64,
    min_samples: usize,
    baseline_volatility: f64,
    bucket_seconds: f64,
    history: VecDeque<(f64, f64)>,
}

impl RollingVolatilityEstimator {
    pub fn new(
        window_seconds: f64,
        min_samples: usize,
        baseline_volatility: f64,
        bucket_seconds: f64,
    ) -> Self {
        Self {
            window_seconds: if window_seconds.is_finite() {
                window_seconds.max(5.0)
            } else {
                DEFAULT_VOLATILITY_WINDOW_SECONDS
            },
            min_samples: min_samples.max(2),
            baseline_volatility: if baseline_volatility.is_finite() {
                baseline_volatility.max(0.1)
            } else {
                DEFAULT_BASELINE_VOLATILITY_CENTS
            },
            bucket_seconds: if bucket_seconds.is_finite() {
                bucket_seconds.max(0.0)
            } else {
                0.0
            },
            history: VecDeque::new(),
        }
    }

    pub fn update(&mut self, mid_price: f64, timestamp_sec: f64) {
        if !mid_price.is_finite() || !timestamp_sec.is_finite() {
            return;
        }
        if self.bucket_seconds > 0.0 {
            if let Some(&(last_ts, _)) = self.history.back() {
                let new_bucket = (timestamp_sec / self.bucket_seconds).floor();
                let last_bucket = (last_ts / self.bucket_seconds).floor();
                if new_bucket < last_bucket {
                    self.prune(last_ts);
                    return;
                }
                if new_bucket == last_bucket {
                    if timestamp_sec >= last_ts {
                        if let Some(last) = self.history.back_mut() {
                            *last = (timestamp_sec, mid_price);
                        }
                    }
                    self.prune(timestamp_sec.max(last_ts));
                    return;
                }
            }
        }
        self.history.push_back((timestamp_sec, mid_price));
        self.prune(timestamp_sec);
    }

    fn prune(&mut self, now_sec: f64) {
        let cutoff = now_sec - self.window_seconds;
        while let Some(&(ts, _)) = self.history.front() {
            if ts < cutoff {
                self.history.pop_front();
            } else {
                break;
            }
        }
    }

    pub fn get_realized_volatility(&mut self, now_sec: Option<f64>) -> f64 {
        if let Some(now) = now_sec {
            if now.is_finite() {
                self.prune(now);
            }
        }
        if self.history.len() < self.min_samples {
            return self.baseline_volatility;
        }
        let m = self.history.len() - 1;
        if m < 2 {
            return self.baseline_volatility;
        }
        let mut diffs = Vec::with_capacity(m);
        for i in 0..m {
            diffs.push(self.history[i + 1].1 - self.history[i].1);
        }
        let mean_d: f64 = diffs.iter().sum::<f64>() / (m as f64);
        let variance: f64 = diffs
            .iter()
            .map(|d| (d - mean_d) * (d - mean_d))
            .sum::<f64>()
            / ((m - 1) as f64);
        let stdev = variance.sqrt();
        round_py_4(stdev).max(0.1)
    }

    pub fn sample_count(&self) -> usize {
        self.history.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fee_and_per_leg_sawtooth_floor_parity() {
        assert!((calculate_fee_cents(50.0, DEFAULT_KALSHI_FEE_RATE) - 1.75).abs() < 1e-6);
        assert!((calculate_fee_cents(50.0, DEFAULT_KALSHI_MAKER_FEE_RATE) - 0.4375).abs() < 1e-6);
        assert_eq!(calculate_fee_cents(0.0, DEFAULT_KALSHI_FEE_RATE), 0.0);
        assert_eq!(calculate_fee_cents(100.0, DEFAULT_KALSHI_FEE_RATE), 0.0);

        // Sawtooth unequal legs (2 vs 3 at 50.5c with 1.9c edge -> 4c; 2 vs 2 -> 3c)
        assert_eq!(
            calculate_spread_floor_cents(50.5, 1.9, DEFAULT_KALSHI_MAKER_FEE_RATE, 2, 2, Some(2)),
            3
        );
        assert_eq!(
            calculate_spread_floor_cents(50.5, 1.9, DEFAULT_KALSHI_MAKER_FEE_RATE, 2, 2, Some(3)),
            4
        );
        assert_eq!(
            calculate_spread_floor_cents(50.5, 1.9, DEFAULT_KALSHI_MAKER_FEE_RATE, 2, 3, Some(2)),
            4
        );
    }

    #[test]
    fn test_bucketed_volatility_invariance() {
        let mut est = RollingVolatilityEstimator::new(30.0, 3, 1.0, 1.0);
        let prices = [50.0, 52.0, 49.0, 53.0, 48.0, 52.0];
        for (sec, &px) in prices.iter().enumerate() {
            for sub in 0..12 {
                est.update(px, 1000.0 + (sec as f64) + (sub as f64) * 0.08);
            }
        }
        assert_eq!(est.sample_count(), prices.len());
        let vol = est.get_realized_volatility(Some(1006.0));
        assert!(vol > 3.0);
    }
}
