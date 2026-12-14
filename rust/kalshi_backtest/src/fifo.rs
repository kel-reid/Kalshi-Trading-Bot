//! Exact fixed-point FIFO lot accounting for YES/NO prediction contracts.
//!
//! All monetary values are tracked in exact integer micro-cents (1 cent = 10,000 micro-cents)
//! so `Total PnL == Realized PnL + Unrealized PnL` holds strictly across every open,
//! partial close, reversal, and full close without floating-point drift.

use std::collections::VecDeque;

pub const MICRO_PER_CENT: i64 = 10_000;

#[inline]
pub fn cents_to_micro(cents: f64) -> i64 {
    (cents * (MICRO_PER_CENT as f64)).round() as i64
}

#[inline]
pub fn micro_to_cents(micro: i64) -> f64 {
    (micro as f64) / (MICRO_PER_CENT as f64)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FillAction {
    Buy,
    Sell,
}

#[derive(Debug, Clone)]
struct Lot {
    qty: i64,
    price_micro: i64,
    /// Total deferred entry fee remaining on this open lot (in micro-cents).
    entry_fee_micro: i64,
}

#[derive(Debug, Clone, Default)]
pub struct FifoAccounting {
    long_lots: VecDeque<Lot>,
    short_lots: VecDeque<Lot>,
    pub realized_pnl_micro: i64,
    pub gross_realized_pnl_micro: i64,
    pub total_fees_micro: i64,
    pub maker_fees_micro: i64,
    pub taker_fees_micro: i64,
    pub closed_round_trips: u64,
    pub winning_round_trips: u64,
}

impl FifoAccounting {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn net_position(&self) -> i64 {
        let long_qty: i64 = self.long_lots.iter().map(|l| l.qty).sum();
        let short_qty: i64 = self.short_lots.iter().map(|l| l.qty).sum();
        long_qty - short_qty
    }

    /// Record a fill of `qty` contracts at `price_cents` with total order fee `fee_cents`.
    /// Splits fees proportionally on reversals so fees are never lost or double-counted.
    pub fn record_fill(
        &mut self,
        action: FillAction,
        qty: i64,
        price_cents: f64,
        fee_cents: f64,
        is_maker: bool,
    ) {
        if qty <= 0 || !price_cents.is_finite() || !fee_cents.is_finite() || fee_cents < 0.0 {
            return;
        }
        let price_micro = cents_to_micro(price_cents);
        let total_fee_micro = cents_to_micro(fee_cents);

        self.total_fees_micro += total_fee_micro;
        if is_maker {
            self.maker_fees_micro += total_fee_micro;
        } else {
            self.taker_fees_micro += total_fee_micro;
        }

        let mut remaining_qty = qty;
        let mut remaining_fee_micro = total_fee_micro;

        // First close any opposing lots in strict FIFO order
        let closing_longs = matches!(action, FillAction::Sell);
        let opposing = if closing_longs {
            &mut self.long_lots
        } else {
            &mut self.short_lots
        };

        while remaining_qty > 0 && !opposing.is_empty() {
            let front = opposing.front_mut().unwrap();
            let close_qty = remaining_qty.min(front.qty);

            // Proportional exit fee allocated from this fill
            let exit_fee_share = if close_qty == remaining_qty {
                remaining_fee_micro
            } else {
                ((remaining_fee_micro as i128) * (close_qty as i128) / (remaining_qty as i128))
                    as i64
            };
            remaining_fee_micro -= exit_fee_share;

            // Proportional deferred entry fee released from the open lot
            let entry_fee_share = if close_qty == front.qty {
                front.entry_fee_micro
            } else {
                ((front.entry_fee_micro as i128) * (close_qty as i128) / (front.qty as i128)) as i64
            };
            front.entry_fee_micro -= entry_fee_share;
            front.qty -= close_qty;
            remaining_qty -= close_qty;

            let gross_pnl_micro = if closing_longs {
                (price_micro - front.price_micro) * close_qty
            } else {
                (front.price_micro - price_micro) * close_qty
            };
            let net_pnl_micro = gross_pnl_micro - entry_fee_share - exit_fee_share;

            self.gross_realized_pnl_micro += gross_pnl_micro;
            self.realized_pnl_micro += net_pnl_micro;
            self.closed_round_trips += 1;
            if net_pnl_micro > 0 {
                self.winning_round_trips += 1;
            }

            if front.qty == 0 {
                opposing.pop_front();
            }
        }

        // Any remaining quantity opens a new lot carrying the exact remaining fee
        if remaining_qty > 0 {
            let new_lot = Lot {
                qty: remaining_qty,
                price_micro,
                entry_fee_micro: remaining_fee_micro,
            };
            match action {
                FillAction::Buy => self.long_lots.push_back(new_lot),
                FillAction::Sell => self.short_lots.push_back(new_lot),
            }
        }
    }

    /// Mark-to-market unrealized PnL (net of deferred entry fees on open lots) in micro-cents.
    pub fn unrealized_pnl_micro(&self, mark_price_cents: f64) -> i64 {
        if !mark_price_cents.is_finite() {
            return 0;
        }
        let mark_micro = cents_to_micro(mark_price_cents);
        let long_u: i64 = self
            .long_lots
            .iter()
            .map(|l| (mark_micro - l.price_micro) * l.qty - l.entry_fee_micro)
            .sum();
        let short_u: i64 = self
            .short_lots
            .iter()
            .map(|l| (l.price_micro - mark_micro) * l.qty - l.entry_fee_micro)
            .sum();
        long_u + short_u
    }

    /// Gross unrealized PnL (excluding deferred entry fees) in micro-cents.
    pub fn gross_unrealized_pnl_micro(&self, mark_price_cents: f64) -> i64 {
        if !mark_price_cents.is_finite() {
            return 0;
        }
        let mark_micro = cents_to_micro(mark_price_cents);
        let long_u: i64 = self
            .long_lots
            .iter()
            .map(|l| (mark_micro - l.price_micro) * l.qty)
            .sum();
        let short_u: i64 = self
            .short_lots
            .iter()
            .map(|l| (l.price_micro - mark_micro) * l.qty)
            .sum();
        long_u + short_u
    }

    /// Strictly conserved Total PnL = Realized PnL + Unrealized PnL (in micro-cents).
    pub fn total_pnl_micro(&self, mark_price_cents: f64) -> i64 {
        self.realized_pnl_micro + self.unrealized_pnl_micro(mark_price_cents)
    }

    /// Strictly conserved Gross Total PnL = Gross Realized + Gross Unrealized (in micro-cents).
    pub fn gross_total_pnl_micro(&self, mark_price_cents: f64) -> i64 {
        self.gross_realized_pnl_micro + self.gross_unrealized_pnl_micro(mark_price_cents)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fifo_conservation_across_open_partial_reversal_and_close() {
        let mut fifo = FifoAccounting::new();

        // 1. Open long 10 @ 48c, fee = 5c
        fifo.record_fill(FillAction::Buy, 10, 48.0, 5.0, true);
        assert_eq!(fifo.net_position(), 10);
        // Mark @ 50c -> gross unrealized +20c - 5c fee = +15c
        assert_eq!(fifo.realized_pnl_micro, 0);
        assert_eq!(fifo.unrealized_pnl_micro(50.0), cents_to_micro(15.0));
        assert_eq!(
            fifo.total_pnl_micro(50.0),
            fifo.gross_total_pnl_micro(50.0) - fifo.total_fees_micro
        );

        // 2. Partial close 4 @ 52c, fee = 2c -> gross +16c, entry fee share 2c, exit fee 2c -> net +12c
        fifo.record_fill(FillAction::Sell, 4, 52.0, 2.0, true);
        assert_eq!(fifo.net_position(), 6);
        assert_eq!(fifo.realized_pnl_micro, cents_to_micro(12.0));
        assert_eq!(
            fifo.total_pnl_micro(51.0),
            fifo.gross_total_pnl_micro(51.0) - fifo.total_fees_micro
        );

        // 3. Reversal: sell 10 @ 50c, fee = 5c (closes remaining 6 long + opens 4 short)
        fifo.record_fill(FillAction::Sell, 10, 50.0, 5.0, false);
        assert_eq!(fifo.net_position(), -4);
        assert_eq!(
            fifo.total_pnl_micro(49.0),
            fifo.gross_total_pnl_micro(49.0) - fifo.total_fees_micro
        );

        // 4. Full close: buy 4 @ 46c, fee = 2c
        fifo.record_fill(FillAction::Buy, 4, 46.0, 2.0, true);
        assert_eq!(fifo.net_position(), 0);
        assert_eq!(fifo.unrealized_pnl_micro(46.0), 0);
        assert_eq!(
            fifo.total_pnl_micro(46.0),
            fifo.gross_total_pnl_micro(46.0) - fifo.total_fees_micro
        );
        // Gross: (52-48)*4 + (50-48)*6 + (50-46)*4 = 16 + 12 + 16 = 44c; Fees: 5+2+5+2 = 14c -> Net = 30c
        assert_eq!(fifo.realized_pnl_micro, cents_to_micro(30.0));
    }
}
