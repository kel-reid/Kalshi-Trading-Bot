# Kalshi Trading Bot — Terminology & Glossary

A practical reference for every trading, market-microstructure, risk, accounting, infrastructure, and backtesting term used across the **Kalshi Trading Bot** codebase, logs, Prometheus metrics, and Doppler configuration.

---

## Table of Contents
1. [Prediction Market & Kalshi Exchange Mechanics](#1-prediction-market--kalshi-exchange-mechanics)
2. [Market Making & Avellaneda-Stoikov Pricing](#2-market-making--avellaneda-stoikov-pricing)
3. [Adverse Selection, Cross-Venue Anchors & Fill Quality](#3-adverse-selection-cross-venue-anchors--fill-quality)
4. [Risk Management & Safeguards](#4-risk-management--safeguards)
5. [Financial Accounting, State & Reliability](#5-financial-accounting-state--reliability)
6. [Offline Data Recording & Rust Backtesting](#6-offline-data-recording--rust-backtesting)

---

## 1. Prediction Market & Kalshi Exchange Mechanics

| Term | Plain-English Definition | Where It Appears |
| :--- | :--- | :--- |
| **Binary Event Contract (`YES` / `NO`)** | A contract that pays **\$1.00 (100¢)** if an event occurs (e.g., a team wins) and **\$0.00 (0¢)** if it does not. Prices strictly range from `1¢` to `99¢`, representing implied probability. | Everywhere |
| **YES/NO Parity Duality** | Buying `NO` at price $P$ is economically identical to selling `YES` at $100¢ - P$. The bot normalizes all books, fills, and inventory into **YES-equivalent** coordinates (`+` = long YES, `-` = short YES). | `data/orderbook_manager.py`, `data/pnl_tracker.py` |
| **Midpoint (`mid`)** | Arithmetic center of the best bid and best ask: $(P_{\text{bid}} + P_{\text{ask}}) / 2$. Used as the mark-to-market accounting reference. | `strategy/market_maker.py` |
| **Bid-Ask Spread** | Difference between the lowest ask and highest bid: $P_{\text{ask}} - P_{\text{bid}}$. The gross edge harvested when both sides of a quote get filled. | `strategy/dynamic_spread.py` |
| **L1 / L2 Order Book** | **L1 (Top-of-Book)**: only the single best bid and best ask price/size. **L2 (Depth-of-Book)**: all resting price levels and quantities on both sides. | `data/orderbook_manager.py`, `backtest/recorder.py` |
| **Maker (Passive) vs. Taker (Aggressive)** | A **Maker** posts a resting limit order that adds liquidity to the book and waits to be filled. A **Taker** crosses the spread to match an existing resting order immediately. On Kalshi, maker fees are **4× lower** than taker fees. | `execution/order_manager.py`, `strategy/dynamic_spread.py` |
| **`post_only`** | Exchange order flag (`"post_only": true`) guaranteeing an order can **only** rest passively as a maker. If the book moves while the order is in flight and it would cross, Kalshi rejects it rather than charging taker fees. | `execution/order_manager.py` |
| **`GTC` (Good-Till-Canceled)** | Time-in-force for resting passive maker quotes that stay on the book until filled or explicitly canceled. | `execution/order_manager.py` |
| **`IOC` (Immediate-or-Cancel)** | Time-in-force used for emergency active hedges and liquidation: fills whatever is immediately available at/through the limit price and cancels any unfilled remainder. | `strategy/market_maker.py` |
| **`reduce_only`** | Order flag restricting an execution so it can only shrink an existing open position and never accidentally flip inventory to the opposite side. | `strategy/market_maker.py` |
| **Self-Trade Prevention (`STP`)** | Exchange flag (`taker_at_cross`) preventing the bot's own resting bid and ask from matching against each other. | `execution/order_manager.py` |
| **Kalshi Quadratic Fee Curve** | Per-contract fee scales with $P(1 - P)$: `rate * P * (100 - P) / 100`, peaking at `50¢` and shrinking near `1¢`/`99¢`. Default **maker rate** is `0.0175` (~0.44¢/contract at 50¢); **taker rate** is `0.07` (~1.75¢/contract at 50¢). | `strategy/dynamic_spread.py`, `KALSHI_MAKER_FEE_RATE` |
| **Order-Level Ceiling Rounding (Sawtooth Fee)** | Kalshi rounds total order fees **up** to the next whole cent: $\lceil q \cdot f(P) \rceil$. Per-contract effective fee $\lceil q \cdot f(P) \rceil / q$ is non-monotonic (sawtooth) in quantity $q$ and attains its strict upper bound at $q = 1$. | `strategy/dynamic_spread.py` (`calculate_spread_floor_cents`) |
| **Exchange Shards (`Shard 0` vs. `Shard 3`)** | Kalshi partitions markets across isolated matching-engine shards (e.g., NFL on `Shard 0`, NBA on `Shard 3`), each with its own collateral balance. | `execution/order_manager.py`, `main.py` |
| **Intra-Exchange Transfer / Shard Sweep** | Automatic transfer of USD collateral between shards (in centicents, `$1 = 10,000` centicents) so active markets always have funded shards while idle shard funds are swept back to `Shard 0`. | `AUTO_SWEEP_SHARD0_ENABLED`, `AUTO_SWEEP_REVERSE_ENABLED`, `SHARD0_RESERVE_DOLLARS` |

---

## 2. Market Making & Avellaneda-Stoikov Pricing

| Term | Plain-English Definition | Where It Appears |
| :--- | :--- | :--- |
| **Avellaneda-Stoikov (A-S) Model** | Stochastic optimal-control framework that computes optimal bid/ask quotes by shifting the center (**reservation price**) against inventory and widening the **spread** with volatility and risk aversion. | `strategy/market_maker.py`, `docs/QUANTITATIVE_TRADING_GUIDE.md` |
| **Reservation Price ($r_t$)** | The bot's inventory-adjusted indifference price: $r_t = \text{effective\_mid} - (q \cdot \gamma_{\text{eff}}) - \text{adverse\_drift\_shift}$. When long ($q > 0$), $r_t$ shifts down to attract sellers and discourage buying more; when short ($q < 0$), $r_t$ shifts up. | `strategy/market_maker.py` (`[A-S MATH]`) |
| **Risk Aversion ($\gamma$ / `RISK_GAMMA`)** | Controls how aggressively the bot skews quotes to shed inventory and widens spreads during volatility. Higher $\gamma$ = faster inventory reduction and wider spreads. | `config.py`, `RISK_GAMMA` |
| **Normalized Inventory ($q$)** | Current net contract position divided by base `quote_size` (in dollar-sized mode) so inventory skew scales consistently regardless of contract price. | `strategy/market_maker.py` |
| **Dynamic Spread ($s^*$)** | Closed-form A-S spread combining volatility risk ($\gamma \sigma^2 \tau$) and liquidity arrival compensation ($\frac{2}{\gamma}\ln(1 + \gamma/\kappa)$), bounded below by the fee floor and above by `MAX_DYNAMIC_SPREAD_CENTS`. | `strategy/dynamic_spread.py` (`calculate_optimal_spread`) |
| **Spread Floor (Fee Breakeven Floor)** | Minimum integer-cent spread required to cover per-leg rounded round-trip maker fees plus `TARGET_EDGE_CENTS`: $\lceil \text{fee}_{\text{bid}} + \text{fee}_{\text{ask}} + \text{target\_edge} \rceil$. | `strategy/dynamic_spread.py`, `MIN_DYNAMIC_SPREAD_CENTS` |
| **Liquidity Density ($\kappa$)** | Estimate of order-arrival intensity derived from visible L1 orderbook depth. Deeper books imply higher $\kappa$ and tighter optimal spreads. | `strategy/dynamic_spread.py` |
| **Realized Volatility ($\sigma$)** | Rolling sample standard deviation of consecutive midpoint changes in cents over `VOLATILITY_WINDOW_SECONDS`. | `strategy/dynamic_spread.py` (`RollingVolatilityEstimator`) |
| **Time-Bucketed Volatility** | Collapses sub-second ticks into fixed-width time bars (`VOLATILITY_BUCKET_SECONDS = 1.0`) before computing $\sigma$, preventing high-frequency event-driven wakeups (~80 ms) from diluting volatility with zero-change diffs. | `strategy/dynamic_spread.py`, `VOLATILITY_BUCKET_SECONDS` |
| **Orderbook Microprice** | L1 size-weighted fair value: $(P_{\text{bid}} \cdot Q_{\text{ask}} + P_{\text{ask}} \cdot Q_{\text{bid}}) / (Q_{\text{bid}} + Q_{\text{ask}})$, clamped to `KALSHI_MICROPRICE_MAX_SHIFT_CENTS`. Shifts fair value toward the thinner side before a price tick occurs. | `strategy/fair_value.py`, `KALSHI_MICROPRICE_ENABLED` |
| **Adverse Momentum / Drift Skew** | Additional reservation-price retreat applied when holding inventory against a directional midpoint trend, computed from `_drift_price_history` (preserved across Fast Market triggers). | `strategy/market_maker.py`, `MOMENTUM_SKEW_ENABLED` |
| **Asymmetric Replacement Tolerance** | Queue-preserving quote-update rule: **retreat** immediately on a `1¢` move toward danger (`QUOTE_REPLACEMENT_TOLERANCE_CENTS = 1`), but require a `2¢` move to **advance** on flat/accumulating entries (`QUOTE_ADVANCE_TOLERANCE_CENTS = 2`) to preserve FIFO queue priority. Inventory-reducing exits always bypass advance tolerance. | `strategy/market_maker.py` |
| **FIFO Queue Priority** | First-In, First-Out execution ordering at a price level. Canceling and re-submitting a quote at the same or worse price sends you to the back of the queue. | `strategy/market_maker.py` |

---

## 3. Adverse Selection, Cross-Venue Anchors & Fill Quality

| Term | Plain-English Definition | Where It Appears |
| :--- | :--- | :--- |
| **Adverse Selection (Winner's Curse)** | Getting filled precisely because a faster/better-informed trader knows the true price has already moved past your resting quote. | `docs/QUANTITATIVE_TRADING_GUIDE.md` |
| **Informed (Toxic) vs. Uninformed (Noise) Flow** | **Uninformed flow** trades for entertainment/hedging and mean-reverts (profitable to quote against). **Informed flow** reacts instantly to live plays or sharp odds moves and picks off stale quotes. | `strategy/markout_tracker.py` |
| **Polymarket CLOB Anchor** | Read-only live WebSocket + REST top-of-book feed from Polymarket's matching sports moneyline market, used as an external cross-venue price signal. | `data/polymarket_feed.py`, `utils/polymarket_discovery.py` |
| **Hybrid Fair Value Blending** | Blends Kalshi's L1 microprice with a fresh, tight Polymarket anchor weighted by `POLYMARKET_ANCHOR_WEIGHT` (e.g., 20%). Falls back cleanly to Kalshi-only when Polymarket is stale or wide. | `strategy/fair_value.py` (`[HYBRID ANCHOR]`) |
| **Polymarket Asymmetric Stale-Side Shield** | Active defense against cross-venue lead-lag sniping: when Polymarket diverges from Kalshi by `>= POLYMARKET_SHIELD_WIDEN_CENTS`, widens **only** the exposed stale side; at `>= POLYMARKET_SHIELD_PULL_CENTS`, pulls the exposed side completely while keeping the safe side quoting. | `strategy/fair_value.py` (`[POLYMARKET SHIELD]`) |
| **Fill Markout (`5s` / `15s` / `30s`)** | Post-fill price drift measuring whether fills were clean or toxic: for a buy, $P_{t+\Delta t} - P_{\text{fill}}$; for a sell, $P_{\text{fill}} - P_{t+\Delta t}$. Strongly negative markout means the market moved against you right after filling. | `strategy/markout_tracker.py`, `kalshi_fill_markout_cents` |
| **Adaptive Spread Padding** | Automatic `+1¢` to `+4¢` spread widening added per market when rolling 15s volume-weighted markout drops below `MARKOUT_ADVERSE_THRESHOLD_CENTS`. | `strategy/markout_tracker.py`, `kalshi_markout_spread_padding_cents` |

---

## 4. Risk Management & Safeguards

| Term | Plain-English Definition | Where It Appears |
| :--- | :--- | :--- |
| **Price Collar** | Hard quoting bounds (`MIN_MID_PRICE` / `MAX_MID_PRICE`, e.g., `15¢–85¢`). Outside the collar, binary payoff asymmetry is extreme, so the bot cancels quotes and rotates/quiesces. | `strategy/market_maker.py` (`[PRICE COLLAR BREACH]`) |
| **Danger-Zone Blackout** | Inner warning band (`BLACKOUT_DANGER_PRICE_LOW` / `HIGH`, e.g., `25¢` / `75¢`) that suppresses **accumulating** entries near the collar while still allowing inventory-reducing exits. | `strategy/market_maker.py` (`[DANGER-ZONE BLACKOUT]`) |
| **Expiration Blackout & Pin Risk** | Final window before market close (`EXPIRATION_BLACKOUT_SECONDS` / `EXPIRATION_BUFFER_MINUTES_*`) where binary outcomes jump discontinuously to `0¢` or `100¢`. The bot cancels quotes and flattens inventory before entering blackout. | `strategy/market_maker.py`, `utils/market_discovery.py` |
| **Late-Session Inventory Tapering** | Smoothly reduces `max_position` and boosts $\gamma$ during `INVENTORY_TAPER_WINDOW_SECONDS` before blackout. Once `taper_factor < 0.50`, suppresses new entries and unwinds open positions **passively** (GTC maker) rather than dumping via taker IOC. | `strategy/market_maker.py` (`[INVENTORY TAPER]`) |
| **Soft Passive Position Cap (`MAX_POSITION_CONTRACTS`)** | Caps resting quote sizes to remaining headroom within `[-cap, +cap]` and suppresses the accumulating side at the cap without crossing the spread. | `strategy/market_maker.py` (`[POSITION CAP]`) |
| **Active Hedge Threshold (`MAX_HEDGE_INVENTORY`)** | Hard inventory limit where the bot escalates from passive quoting to aggressive `IOC` `reduce_only` crossing orders to immediately cut exposure. | `strategy/market_maker.py` (`[HEDGE ACTIVE]`) |
| **Price Velocity Circuit Breaker (Fast Market)** | Triggers when midpoint swings by `>= PRICE_VELOCITY_THRESHOLD_CENTS` inside `PRICE_VELOCITY_WINDOW_SECONDS`. Pulls quotes if flat (or suppresses accumulating side if holding inventory) for `PRICE_VELOCITY_QUIESCE_SECONDS`. | `strategy/market_maker.py` (`[FAST MARKET / VELOCITY BREACH]`) |
| **Post-Fill Pause** | Brief backoff (`POST_FILL_PAUSE_SECONDS`) after a fill to avoid getting repeatedly run over by clustered toxic sweeps. Suppresses new accumulation while keeping passive exits active. | `strategy/market_maker.py` |
| **Passive Maker Clamp** | Final price guard ensuring skewed passive quotes never cross the local opposing top-of-book (`bid < best_ask`, `ask > best_bid`). | `strategy/market_maker.py` (`_clamp_passive_prices`) |
| **Global Session Stop-Loss** | Session-wide circuit breaker (`MAX_SESSION_LOSS_CENTS` / `MAX_SESSION_FEES_CENTS`) that halts quoting and liquidates/rotates if cumulative session loss or fees exceed operator limits. | `strategy/market_maker.py` |
| **Synchronous Kill Switch** | Emergency shutdown path that synchronously cancels all resting orders on Kalshi (and retries failed cancellations) if critical invariants or consecutive hedge placements fail. | `execution/kill_switch.py` |

---

## 5. Financial Accounting, State & Reliability

| Term | Plain-English Definition | Where It Appears |
| :--- | :--- | :--- |
| **FIFO Lot Accounting** | First-In, First-Out matching of closing fills against the oldest open inventory lots to compute exact realized gains/losses and cost basis. | `data/pnl_tracker.py`, `rust/kalshi_backtest/src/fifo.rs` |
| **Realized PnL** | Locked-in profit or loss from closed round-trip lots, net of both allocated entry fees and exit fees. | `data/pnl_tracker.py` |
| **Unrealized (Mark-to-Market) PnL** | Paper profit or loss on currently open lots marked at the current midpoint, **net of deferred entry fees** already paid on those lots. | `data/pnl_tracker.py` |
| **Financial Conservation Invariant** | Strict accounting identity enforced across Python and Rust: $\text{Total PnL} \equiv \text{Realized PnL} + \text{Unrealized PnL} \equiv \text{Gross PnL} - \text{Total Fees}$. | `.agents/AGENTS.md`, `data/pnl_tracker.py`, `fifo.rs` |
| **Fail-Closed Startup Hydration** | Trading is strictly gated until **both** authoritative REST balances and REST positions are confirmed and all orphaned resting orders are reconciled. | `data/inventory_manager.py`, `strategy/market_maker.py` |
| **Fill Spool & Dirty Latch** | Durable local SQLite write-ahead log (`fills_slotN.sqlite3`) that persists incoming fills before DB commit. If a crash leaves a spool "dirty", startup automatically reconciles missed fills via REST before quoting resumes. | `data/fill_spool.py`, `data/fill_reconciliation.py` |
| **Cross-Field Identity Aliasing** | Deduplication key mapping across Kalshi WebSocket `trade_id` and REST `fill_id` so the same fill delivered over both channels is never double-counted. | `data/fill_store.py`, `data/inventory_manager.py` |
| **Kalshi v2 Fill-Side Canonicalization** | Normalization handling Kalshi's v2 quirk where WS `SELL YES` sends `side="yes"` while REST sends `side="no"` for the exact same execution. | `data/fill_store.py` (`canonicalize_kalshi_fill_side`) |
| **Multi-Market Concurrency & Slate Rotation** | Orchestrator running up to `MAX_CONCURRENT_MARKETS` isolated bots in parallel, automatically rotating out of finished/blacked-out/distant games into imminent active games. | `main.py`, `utils/market_discovery.py` |
| **Sports Season Router** | Dynamic priority router that selects the highest-liquidity active sports series (NFL, NBA, MLB, Power-4/CFP NCAAF, etc.) based on the calendar and game start times. | `utils/market_discovery.py`, `docs/SPORTS_SEASON_ROUTER.md` |

---

## 6. Offline Data Recording & Rust Backtesting

| Term | Plain-English Definition | Where It Appears |
| :--- | :--- | :--- |
| **Passive Market Data Recorder (`kalshi-recorder`)** | Strictly read-only collector (zero order-execution imports) that records live Kalshi L2 book updates (`book`), public trade prints (`trades`), and Polymarket anchor updates (`polymarket`) to partitioned Parquet or JSONL files. | `backtest/recorder.py`, `scripts/record_market_data.py`, `docker-compose.yml` |
| **Partitioned Stream Layout** | Crash-safe directory layout `<output_dir>/date=YYYY-MM-DD/stream=<book\|trades\|polymarket>/part-<ts>-<writer_id>-<seq>.<ext>`, written atomically via temp file + no-clobber `os.link()`. | `backtest/recorder.py` (`PartitionedStreamWriter`) |
| **Event-Driven Replay** | Chronological tick-by-tick simulation of path-dependent strategy state (inventory, cooldowns, resting quotes, stop-losses) — cannot be vectorized across rows because each decision depends on prior fills. | `rust/kalshi_backtest/src/engine.rs` |
| **Strict Trade-Through Fill Model** | Conservative backtest fill rule requiring a public trade to print **strictly through** a resting quote (`trade < bid` or `trade > ask`) or the opposing top-of-book to cross it, preventing unrealistic midpoint fills. | `rust/kalshi_backtest/src/engine.rs` |
| **Simulated Cancel/Replace Latency (`cancel_latency_ms`)** | Models network + exchange round-trip delay (default `150 ms`): resting quotes remain fillable on the exchange until `t + cancel_latency_ms`, realistically capturing adverse selection during fast moves. | `rust/kalshi_backtest/src/engine.rs` |
| **`PyO3` + `maturin` + `Rayon`** | Rust-to-Python native extension stack (`kalshi_backtest_rs`) that releases Python's GIL and runs multi-core parameter grid sweeps in parallel across all CPU cores at native speed. | `rust/kalshi_backtest/`, `backtest/sweep.py` |
| **Parameter Sweep** | Grid search evaluating combinations of strategy parameters (`gamma`, `min_dynamic_spread_cents`, `cancel_latency_ms`, `polymarket_shield_pull_cents`, etc.) over recorded market data, returning a ranked Pandas `DataFrame`. | `backtest/sweep.py`, `scripts/run_backtest_sweep.py` |
| **Cross-Language Parity Tests** | Automated `pytest` suite asserting bit-for-bit agreement between Rust (`kalshi_backtest_rs`) and Python production code (`strategy/dynamic_spread.py`, `data/pnl_tracker.py`) for fees, spread floors, optimal spreads, and FIFO accounting. | `tests/unit/test_rust_backtest_engine.py` |
| **Max Drawdown** | Largest peak-to-trough drop in cumulative Total PnL (`Realized + Unrealized`) observed during a session or replay. | `rust/kalshi_backtest/src/engine.rs` |
