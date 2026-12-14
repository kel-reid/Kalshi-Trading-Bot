//! PyO3 + Rayon Python extension module `kalshi_backtest_rs`.

pub mod engine;
pub mod fifo;
pub mod pricing;

use std::collections::HashMap;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList};
use rayon::prelude::*;

use crate::engine::{run_replay, MarketEvent, ReplayResult, StrategyConfig};
use crate::fifo::{micro_to_cents, FifoAccounting, FillAction};
use crate::pricing::{
    calculate_fee_cents as rs_calculate_fee_cents,
    calculate_optimal_spread as rs_calculate_optimal_spread,
    calculate_spread_floor_cents as rs_calculate_spread_floor_cents,
    DEFAULT_KALSHI_FEE_RATE, DEFAULT_MAX_DYNAMIC_SPREAD_CENTS, DEFAULT_MIN_DYNAMIC_SPREAD_CENTS,
    DEFAULT_TARGET_EDGE_CENTS,
};

fn extract_f64(dict: &Bound<'_, PyDict>, key: &str, default: f64) -> PyResult<f64> {
    match dict.get_item(key)? {
        Some(v) if !v.is_none() => v.extract::<f64>(),
        _ => Ok(default),
    }
}

fn extract_i64(dict: &Bound<'_, PyDict>, key: &str, default: i64) -> PyResult<i64> {
    match dict.get_item(key)? {
        Some(v) if !v.is_none() => v.extract::<i64>(),
        _ => Ok(default),
    }
}

fn extract_bool(dict: &Bound<'_, PyDict>, key: &str, default: bool) -> PyResult<bool> {
    match dict.get_item(key)? {
        Some(v) if !v.is_none() => v.extract::<bool>(),
        _ => Ok(default),
    }
}

const KNOWN_CONFIG_KEYS: &[&str] = &[
    "gamma",
    "order_size",
    "min_dynamic_spread_cents",
    "max_dynamic_spread_cents",
    "target_edge_cents",
    "maker_fee_rate",
    "taker_fee_rate",
    "volatility_window_seconds",
    "volatility_bucket_seconds",
    "max_position_contracts",
    "max_hedge_inventory",
    "min_mid_price",
    "max_mid_price",
    "blackout_danger_price_low",
    "blackout_danger_price_high",
    "price_velocity_threshold_cents",
    "price_velocity_window_seconds",
    "price_velocity_quiesce_seconds",
    "post_fill_pause_seconds",
    "max_session_loss_cents",
    "quote_replacement_tolerance_cents",
    "quote_advance_tolerance_cents",
    "cancel_latency_ms",
    "require_trade_through",
    "polymarket_shield_enabled",
    "polymarket_anchor_weight",
    "polymarket_max_age_seconds",
    "polymarket_shield_widen_cents",
    "polymarket_shield_pull_cents",
    "polymarket_shield_buffer_cents",
    "passive_maker_clamp_enabled",
];

fn parse_strategy_config(dict: &Bound<'_, PyDict>) -> PyResult<StrategyConfig> {
    for (k, _) in dict.iter() {
        let key_str = k.extract::<String>()?;
        if !KNOWN_CONFIG_KEYS.contains(&key_str.as_str()) {
            return Err(PyValueError::new_err(format!(
                "Unknown strategy config key: {key_str:?}"
            )));
        }
    }
    let d = StrategyConfig::default();
    Ok(StrategyConfig {
        gamma: extract_f64(dict, "gamma", d.gamma)?,
        order_size: extract_i64(dict, "order_size", d.order_size)?,
        min_dynamic_spread_cents: extract_i64(
            dict,
            "min_dynamic_spread_cents",
            d.min_dynamic_spread_cents,
        )?,
        max_dynamic_spread_cents: extract_i64(
            dict,
            "max_dynamic_spread_cents",
            d.max_dynamic_spread_cents,
        )?,
        target_edge_cents: extract_f64(dict, "target_edge_cents", d.target_edge_cents)?,
        maker_fee_rate: extract_f64(dict, "maker_fee_rate", d.maker_fee_rate)?,
        taker_fee_rate: extract_f64(dict, "taker_fee_rate", d.taker_fee_rate)?,
        volatility_window_seconds: extract_f64(
            dict,
            "volatility_window_seconds",
            d.volatility_window_seconds,
        )?,
        volatility_bucket_seconds: extract_f64(
            dict,
            "volatility_bucket_seconds",
            d.volatility_bucket_seconds,
        )?,
        max_position_contracts: extract_i64(
            dict,
            "max_position_contracts",
            d.max_position_contracts,
        )?,
        max_hedge_inventory: extract_i64(dict, "max_hedge_inventory", d.max_hedge_inventory)?,
        min_mid_price: extract_f64(dict, "min_mid_price", d.min_mid_price)?,
        max_mid_price: extract_f64(dict, "max_mid_price", d.max_mid_price)?,
        blackout_danger_price_low: extract_f64(
            dict,
            "blackout_danger_price_low",
            d.blackout_danger_price_low,
        )?,
        blackout_danger_price_high: extract_f64(
            dict,
            "blackout_danger_price_high",
            d.blackout_danger_price_high,
        )?,
        price_velocity_threshold_cents: extract_f64(
            dict,
            "price_velocity_threshold_cents",
            d.price_velocity_threshold_cents,
        )?,
        price_velocity_window_seconds: extract_f64(
            dict,
            "price_velocity_window_seconds",
            d.price_velocity_window_seconds,
        )?,
        price_velocity_quiesce_seconds: extract_f64(
            dict,
            "price_velocity_quiesce_seconds",
            d.price_velocity_quiesce_seconds,
        )?,
        post_fill_pause_seconds: extract_f64(
            dict,
            "post_fill_pause_seconds",
            d.post_fill_pause_seconds,
        )?,
        max_session_loss_cents: extract_f64(
            dict,
            "max_session_loss_cents",
            d.max_session_loss_cents,
        )?,
        quote_replacement_tolerance_cents: extract_i64(
            dict,
            "quote_replacement_tolerance_cents",
            d.quote_replacement_tolerance_cents,
        )?,
        quote_advance_tolerance_cents: extract_i64(
            dict,
            "quote_advance_tolerance_cents",
            d.quote_advance_tolerance_cents,
        )?,
        cancel_latency_ms: extract_i64(dict, "cancel_latency_ms", d.cancel_latency_ms)?,
        require_trade_through: extract_bool(
            dict,
            "require_trade_through",
            d.require_trade_through,
        )?,
        polymarket_shield_enabled: extract_bool(
            dict,
            "polymarket_shield_enabled",
            d.polymarket_shield_enabled,
        )?,
        polymarket_anchor_weight: extract_f64(
            dict,
            "polymarket_anchor_weight",
            d.polymarket_anchor_weight,
        )?,
        polymarket_max_age_seconds: extract_f64(
            dict,
            "polymarket_max_age_seconds",
            d.polymarket_max_age_seconds,
        )?,
        polymarket_shield_widen_cents: extract_f64(
            dict,
            "polymarket_shield_widen_cents",
            d.polymarket_shield_widen_cents,
        )?,
        polymarket_shield_pull_cents: extract_f64(
            dict,
            "polymarket_shield_pull_cents",
            d.polymarket_shield_pull_cents,
        )?,
        polymarket_shield_buffer_cents: extract_i64(
            dict,
            "polymarket_shield_buffer_cents",
            d.polymarket_shield_buffer_cents,
        )?,
        passive_maker_clamp_enabled: extract_bool(
            dict,
            "passive_maker_clamp_enabled",
            d.passive_maker_clamp_enabled,
        )?,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_events(
    ts_ms: Vec<i64>,
    kind: Vec<u8>,
    bid_px: Vec<f64>,
    bid_sz: Vec<f64>,
    ask_px: Vec<f64>,
    ask_sz: Vec<f64>,
    trade_px: Vec<f64>,
    trade_qty: Vec<f64>,
    taker_side: Vec<i8>,
) -> PyResult<Vec<MarketEvent>> {
    let n = ts_ms.len();
    if kind.len() != n
        || bid_px.len() != n
        || bid_sz.len() != n
        || ask_px.len() != n
        || ask_sz.len() != n
        || trade_px.len() != n
        || trade_qty.len() != n
        || taker_side.len() != n
    {
        return Err(PyValueError::new_err(
            "All event column arrays must have identical length",
        ));
    }
    let mut events = Vec::with_capacity(n);
    for i in 0..n {
        if i > 0 && ts_ms[i] < ts_ms[i - 1] {
            return Err(PyValueError::new_err(format!(
                "Event timestamps must be non-decreasing (index {i}: {} < {})",
                ts_ms[i],
                ts_ms[i - 1]
            )));
        }
        events.push(MarketEvent {
            ts_ms: ts_ms[i],
            kind: kind[i],
            bid_px: bid_px[i],
            bid_sz: bid_sz[i],
            ask_px: ask_px[i],
            ask_sz: ask_sz[i],
            trade_px: trade_px[i],
            trade_qty: trade_qty[i],
            taker_side: taker_side[i],
        });
    }
    Ok(events)
}

fn replay_result_to_pydict<'py>(py: Python<'py>, r: &ReplayResult) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("net_pnl_cents", r.net_pnl_cents)?;
    out.set_item("realized_pnl_cents", r.realized_pnl_cents)?;
    out.set_item("unrealized_pnl_cents", r.unrealized_pnl_cents)?;
    out.set_item("gross_pnl_cents", r.gross_pnl_cents)?;
    out.set_item("total_fees_cents", r.total_fees_cents)?;
    out.set_item("maker_fees_cents", r.maker_fees_cents)?;
    out.set_item("taker_fees_cents", r.taker_fees_cents)?;
    out.set_item("total_fills", r.total_fills)?;
    out.set_item("maker_fills", r.maker_fills)?;
    out.set_item("taker_fills", r.taker_fills)?;
    out.set_item("contracts_traded", r.contracts_traded)?;
    out.set_item("closed_round_trips", r.closed_round_trips)?;
    out.set_item("winning_round_trips", r.winning_round_trips)?;
    out.set_item("win_rate", r.win_rate)?;
    out.set_item("final_inventory", r.final_inventory)?;
    out.set_item("max_abs_inventory", r.max_abs_inventory)?;
    out.set_item("max_drawdown_cents", r.max_drawdown_cents)?;
    out.set_item("final_mark_price_cents", r.final_mark_price_cents)?;
    out.set_item("events_processed", r.events_processed)?;
    let sg: HashMap<String, u64> = r.safeguard_counts.clone();
    out.set_item("safeguard_counts", sg)?;
    Ok(out)
}

#[pyfunction]
#[pyo3(signature = (price_cents, fee_rate = DEFAULT_KALSHI_FEE_RATE))]
fn calculate_fee_cents(price_cents: f64, fee_rate: f64) -> f64 {
    rs_calculate_fee_cents(price_cents, fee_rate)
}

#[pyfunction]
#[pyo3(signature = (
    mid_price_cents,
    target_edge_cents = DEFAULT_TARGET_EDGE_CENTS,
    fee_rate = DEFAULT_KALSHI_FEE_RATE,
    min_floor_cents = DEFAULT_MIN_DYNAMIC_SPREAD_CENTS,
    order_size = 1,
    opposing_order_size = None
))]
fn calculate_spread_floor_cents(
    mid_price_cents: f64,
    target_edge_cents: f64,
    fee_rate: f64,
    min_floor_cents: i64,
    order_size: i64,
    opposing_order_size: Option<i64>,
) -> i64 {
    rs_calculate_spread_floor_cents(
        mid_price_cents,
        target_edge_cents,
        fee_rate,
        min_floor_cents,
        order_size,
        opposing_order_size,
    )
}

#[pyfunction]
#[allow(clippy::too_many_arguments)]
#[pyo3(signature = (
    mid_price_cents,
    realized_volatility_cents,
    gamma = 1.2,
    book_depth = 10,
    target_edge_cents = DEFAULT_TARGET_EDGE_CENTS,
    fee_rate = DEFAULT_KALSHI_FEE_RATE,
    min_spread_cents = DEFAULT_MIN_DYNAMIC_SPREAD_CENTS,
    max_spread_cents = DEFAULT_MAX_DYNAMIC_SPREAD_CENTS,
    order_size = 1,
    markout_padding_cents = 0,
    opposing_order_size = None
))]
fn calculate_optimal_spread(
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
    rs_calculate_optimal_spread(
        mid_price_cents,
        realized_volatility_cents,
        gamma,
        book_depth,
        target_edge_cents,
        fee_rate,
        min_spread_cents,
        max_spread_cents,
        order_size,
        markout_padding_cents,
        opposing_order_size,
    )
}

/// Cross-language FIFO parity helper: replays `(action, qty, price_cents, fee_cents, is_maker)`
/// tuples and returns exact net/realized/unrealized/gross PnL at `mark_price_cents`.
#[pyfunction]
fn simulate_fifo_fills<'py>(
    py: Python<'py>,
    fills: Vec<(String, i64, f64, f64, bool)>,
    mark_price_cents: f64,
) -> PyResult<Bound<'py, PyDict>> {
    if !mark_price_cents.is_finite() {
        return Err(PyValueError::new_err(format!(
            "mark_price_cents must be finite, got {mark_price_cents}"
        )));
    }
    let mut fifo = FifoAccounting::new();
    for (idx, (action, qty, price, fee, is_maker)) in fills.into_iter().enumerate() {
        let act = match action.trim().to_ascii_lowercase().as_str() {
            "buy" => FillAction::Buy,
            "sell" => FillAction::Sell,
            other => {
                return Err(PyValueError::new_err(format!(
                    "Invalid fill action {other:?}; expected 'buy' or 'sell'"
                )));
            }
        };
        if qty <= 0 {
            return Err(PyValueError::new_err(format!(
                "Invalid fill at index {idx}: qty must be > 0, got {qty}"
            )));
        }
        if !price.is_finite() {
            return Err(PyValueError::new_err(format!(
                "Invalid fill at index {idx}: price_cents must be finite, got {price}"
            )));
        }
        if !fee.is_finite() || fee < 0.0 {
            return Err(PyValueError::new_err(format!(
                "Invalid fill at index {idx}: fee_cents must be finite and >= 0, got {fee}"
            )));
        }
        fifo.record_fill(act, qty, price, fee, is_maker);
    }
    let out = PyDict::new(py);
    out.set_item("net_position", fifo.net_position())?;
    out.set_item("realized_pnl_cents", micro_to_cents(fifo.realized_pnl_micro))?;
    out.set_item(
        "unrealized_pnl_cents",
        micro_to_cents(fifo.unrealized_pnl_micro(mark_price_cents)),
    )?;
    out.set_item(
        "total_pnl_cents",
        micro_to_cents(fifo.total_pnl_micro(mark_price_cents)),
    )?;
    out.set_item(
        "gross_total_pnl_cents",
        micro_to_cents(fifo.gross_total_pnl_micro(mark_price_cents)),
    )?;
    out.set_item("total_fees_cents", micro_to_cents(fifo.total_fees_micro))?;
    Ok(out)
}

#[pyfunction]
#[allow(clippy::too_many_arguments)]
fn run_replay_py<'py>(
    py: Python<'py>,
    config: &Bound<'py, PyDict>,
    ts_ms: Vec<i64>,
    kind: Vec<u8>,
    bid_px: Vec<f64>,
    bid_sz: Vec<f64>,
    ask_px: Vec<f64>,
    ask_sz: Vec<f64>,
    trade_px: Vec<f64>,
    trade_qty: Vec<f64>,
    taker_side: Vec<i8>,
) -> PyResult<Bound<'py, PyDict>> {
    let cfg = parse_strategy_config(config)?;
    let events = build_events(
        ts_ms, kind, bid_px, bid_sz, ask_px, ask_sz, trade_px, trade_qty, taker_side,
    )?;
    let result = py.allow_threads(|| run_replay(&cfg, &events));
    replay_result_to_pydict(py, &result)
}

/// Run a multi-core parameter sweep outside the Python GIL using Rayon.
#[pyfunction]
#[allow(clippy::too_many_arguments)]
fn run_parameter_sweep<'py>(
    py: Python<'py>,
    configs: &Bound<'py, PyList>,
    ts_ms: Vec<i64>,
    kind: Vec<u8>,
    bid_px: Vec<f64>,
    bid_sz: Vec<f64>,
    ask_px: Vec<f64>,
    ask_sz: Vec<f64>,
    trade_px: Vec<f64>,
    trade_qty: Vec<f64>,
    taker_side: Vec<i8>,
) -> PyResult<Bound<'py, PyList>> {
    let mut parsed_cfgs = Vec::with_capacity(configs.len());
    for item in configs.iter() {
        let dict = item.downcast::<PyDict>()?;
        parsed_cfgs.push(parse_strategy_config(dict)?);
    }
    let events = build_events(
        ts_ms, kind, bid_px, bid_sz, ask_px, ask_sz, trade_px, trade_qty, taker_side,
    )?;

    let results: Vec<ReplayResult> = py.allow_threads(|| {
        parsed_cfgs
            .par_iter()
            .map(|cfg| run_replay(cfg, &events))
            .collect()
    });

    let py_results = PyList::empty(py);
    for r in &results {
        py_results.append(replay_result_to_pydict(py, r)?)?;
    }
    Ok(py_results)
}

#[pymodule]
fn kalshi_backtest_rs(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(calculate_fee_cents, m)?)?;
    m.add_function(wrap_pyfunction!(calculate_spread_floor_cents, m)?)?;
    m.add_function(wrap_pyfunction!(calculate_optimal_spread, m)?)?;
    m.add_function(wrap_pyfunction!(simulate_fifo_fills, m)?)?;
    m.add_function(wrap_pyfunction!(run_replay_py, m)?)?;
    m.add_function(wrap_pyfunction!(run_parameter_sweep, m)?)?;
    Ok(())
}
