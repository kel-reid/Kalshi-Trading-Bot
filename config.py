import math
import os
from pathlib import Path
import re
from typing import Optional
from dotenv import load_dotenv

# Automatically load environment variables from a .env file if present
load_dotenv()

# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parent

# Target Exchange ("kalshi" or "polymarket_us")
EXCHANGE = os.getenv("EXCHANGE", "kalshi").strip().lower()
if EXCHANGE not in ("kalshi", "polymarket_us"):
    raise ValueError(f"Unsupported EXCHANGE={EXCHANGE!r}. Expected 'kalshi' or 'polymarket_us'.")

# Environment (Options: "demo" or "prod")
ENVIRONMENT = os.getenv("KALSHI_ENV", "prod")

# Base URLs
if ENVIRONMENT == "prod":
    BASE_URL = "https://api.elections.kalshi.com"
else:
    BASE_URL = "https://demo-api.kalshi.co"

# Polymarket US endpoints, enablement & credentials
POLYMARKET_US_TRADING_BASE_URL = os.getenv("POLYMARKET_US_TRADING_BASE_URL", "https://api.polymarket.us")
POLYMARKET_US_GATEWAY_BASE_URL = os.getenv("POLYMARKET_US_GATEWAY_BASE_URL", "https://gateway.polymarket.us")
POLYMARKET_KEY_ID = os.getenv("POLYMARKET_KEY_ID")
POLYMARKET_SECRET_KEY = os.getenv("POLYMARKET_SECRET_KEY")
POLYMARKET_BOT_ENABLED = os.getenv("POLYMARKET_BOT_ENABLED", "false").lower() in ("true", "1", "yes")
POLYMARKET_DRY_RUN = os.getenv("POLYMARKET_DRY_RUN", "true").lower() in ("true", "1", "yes")

# API Authentication configuration
API_KEY = os.getenv("KALSHI_API_KEY")

import sys
if EXCHANGE == "kalshi":
    if not API_KEY:
        raise ValueError("KALSHI_API_KEY environment variable is not set!")

# Private key path
# Use a different default key file for production, or allow overriding via environment variable
default_key_filename = "kalshi_private_key_prod.pem" if ENVIRONMENT == "prod" else "kalshi_private_key_demo.pem"
PRIVATE_KEY_PATH = Path(os.getenv("KALSHI_PRIVATE_KEY_PATH", PROJECT_ROOT / default_key_filename))

# Verify exchange credentials exist on startup to fail-fast (bypassed in pytest)
has_env_key = bool(os.getenv("KALSHI_PRIVATE_KEY"))
if EXCHANGE == "kalshi":
    if "pytest" not in sys.modules and not has_env_key and not PRIVATE_KEY_PATH.exists():
        raise FileNotFoundError(
            f"Kalshi private key file not found at {PRIVATE_KEY_PATH}! "
            f"Please check your KALSHI_PRIVATE_KEY_PATH environment variable."
        )
elif EXCHANGE == "polymarket_us":
    if "pytest" not in sys.modules and POLYMARKET_BOT_ENABLED and (not POLYMARKET_KEY_ID or not POLYMARKET_SECRET_KEY):
        raise ValueError(
            "POLYMARKET_KEY_ID and POLYMARKET_SECRET_KEY environment variables must be set when EXCHANGE='polymarket_us' and POLYMARKET_BOT_ENABLED='true'!"
        )

# Alerting & Reporting
ALERT_WEBHOOK_URL = os.getenv("ALERT_WEBHOOK_URL")
REPORTS_WEBHOOK_URL = os.getenv("REPORTS_WEBHOOK_URL")
REPORTS_SLACK_CHANNEL = os.getenv("REPORTS_SLACK_CHANNEL", "#reports")

def _get_float_env(name: str, default: float, allow_zero: bool = False) -> float:
    val = os.getenv(name)
    if val is None or not str(val).strip():
        return default
    try:
        f = float(val)
        if not math.isfinite(f):
            return default
        if allow_zero:
            if f < 0.0:
                return default
        else:
            if f <= 0.0:
                return default
        return f
    except (ValueError, TypeError):
        return default


def _get_int_env(name: str, default: int, allow_zero: bool = False) -> int:
    val = os.getenv(name)
    if val is None or not str(val).strip():
        return default
    try:
        i = int(str(val).strip())
    except (ValueError, TypeError) as err:
        expected = "a non-negative integer" if allow_zero else "a positive integer"
        raise ValueError(f"{name} must be {expected}, got {val!r}") from err
    if allow_zero:
        if i < 0:
            raise ValueError(f"{name} must be a non-negative integer, got {val!r}")
    else:
        if i <= 0:
            raise ValueError(f"{name} must be a positive integer, got {val!r}")
    return i



# Strategy Tuning Parameters
# Empirically calibrated via multi-game Rust replay sweeps (Issue #86) across live NBA & NFL slates
RISK_GAMMA = float(os.getenv("RISK_GAMMA", "0.15"))
MIN_SPREAD = int(os.getenv("MIN_SPREAD", "5"))
ORDER_SIZE = int(os.getenv("ORDER_SIZE", "1"))
ORDER_DOLLARS = max(1.0, _get_float_env("ORDER_DOLLARS", 3.0))
MAX_CONCURRENT_MARKETS = _get_int_env("MAX_CONCURRENT_MARKETS", 1)
MAX_ORDER_CONTRACTS = _get_int_env("MAX_ORDER_CONTRACTS", 100)
MAX_HEDGE_INVENTORY = _get_int_env("MAX_HEDGE_INVENTORY", 100)
# Soft passive inventory ceiling (0 disables): halts accumulating-side quotes without
# forcing taker spread crosses until abs(inventory) reaches MAX_HEDGE_INVENTORY.
MAX_POSITION_CONTRACTS = _get_int_env("MAX_POSITION_CONTRACTS", 50, allow_zero=True)
# Maximum fraction of per-market MAX_POSITION_CONTRACTS allowed in a single passive quote (0 disables).
# Prevents single-fill instant cap saturation (e.g., 0.35 -> max 5 contracts when max_pos=15).
MAX_QUOTE_POSITION_RATIO = min(1.0, _get_float_env("MAX_QUOTE_POSITION_RATIO", 0.35, allow_zero=True))

# Collateral-Constrained Sizing Ceiling on Low-Price Contracts
# Prevents excessive contract sizing on low-price contracts (< 35c) where short leg requires heavy NO collateral
# and binary underdog losses scale disproportionately
MAX_LOW_PRICE_CONTRACTS = _get_int_env("MAX_LOW_PRICE_CONTRACTS", 50, allow_zero=True)
LOW_PRICE_THRESHOLD_CENTS = _get_int_env("LOW_PRICE_THRESHOLD_CENTS", 35, allow_zero=True)

# Passive Maker Quote Clamping
# Prevents skewed passive A-S quotes from accidentally crossing the opposing top-of-book and paying taker fees
PASSIVE_MAKER_CLAMP_ENABLED = os.getenv("PASSIVE_MAKER_CLAMP_ENABLED", "true").lower() in ("true", "1", "yes")

# Aggressive Momentum Quote Skewing
# Increases inventory penalty gamma during multi-possession runs and adverse price drift
MOMENTUM_SKEW_ENABLED = os.getenv("MOMENTUM_SKEW_ENABLED", "true").lower() in ("true", "1", "yes")
MOMENTUM_GAMMA_FACTOR = _get_float_env("MOMENTUM_GAMMA_FACTOR", 0.5, allow_zero=True)
MAX_GAMMA_MULTIPLIER = max(1.0, _get_float_env("MAX_GAMMA_MULTIPLIER", 2.5))

# Quote Replacement Tolerance (Cents)
# Prevents quote replacement churn and API fee/rate-limit waste when midpoint shift is within tolerance.
# QUOTE_REPLACEMENT_TOLERANCE_CENTS governs retreating (protective) moves; QUOTE_ADVANCE_TOLERANCE_CENTS
# governs advancing (tightening) moves to preserve FIFO queue priority on 1c jitters.
QUOTE_REPLACEMENT_TOLERANCE_CENTS = _get_int_env("QUOTE_REPLACEMENT_TOLERANCE_CENTS", 1, allow_zero=True)
QUOTE_ADVANCE_TOLERANCE_CENTS = _get_int_env("QUOTE_ADVANCE_TOLERANCE_CENTS", 2, allow_zero=True)

# Automated Inter-Shard Capital Sweep (Bidirectional)
# Automatically sweeps idle capital from Shard 0 to active sports shard (Shard 3)
# and sweeps surplus capital back from Shard 3 to Shard 0 on rotation, shutdown, or when idle.
AUTO_SWEEP_SHARD0_ENABLED = os.getenv("AUTO_SWEEP_SHARD0_ENABLED", "true").lower() in ("true", "1", "yes")
AUTO_SWEEP_REVERSE_ENABLED = os.getenv("AUTO_SWEEP_REVERSE_ENABLED", "true").lower() in ("true", "1", "yes")
SHARD0_RESERVE_DOLLARS = _get_float_env("SHARD0_RESERVE_DOLLARS", 1.0, allow_zero=True)
SHARD_RETAIN_DOLLARS = _get_float_env("SHARD_RETAIN_DOLLARS", 10.0, allow_zero=True)

_raw_target = os.getenv("TARGET_TICKER") or os.getenv("TARGET_PREFERENCE") or ""
TARGET_TICKER = _raw_target  # Can be injected to force a specific market or league
TARGET_PREFERENCE = _raw_target

# Dynamic Volatility & Fee-Aware Spread Engine (Phase 1 & Phase 2)
# Replaces static MIN_SPREAD with real-time Avellaneda-Stoikov volatility spread
# bounded from below by the exact round-trip Kalshi fee floor + target edge.
DYNAMIC_SPREAD_ENABLED = os.getenv("DYNAMIC_SPREAD_ENABLED", "true").lower() in ("true", "1", "yes")
TARGET_EDGE_CENTS = _get_float_env("TARGET_EDGE_CENTS", 1.5, allow_zero=True)
MIN_DYNAMIC_SPREAD_CENTS = _get_int_env("MIN_DYNAMIC_SPREAD_CENTS", MIN_SPREAD)
MAX_DYNAMIC_SPREAD_CENTS = _get_int_env("MAX_DYNAMIC_SPREAD_CENTS", 15)
VOLATILITY_WINDOW_SECONDS = _get_float_env("VOLATILITY_WINDOW_SECONDS", 30.0)
VOLATILITY_BUCKET_SECONDS = _get_float_env("VOLATILITY_BUCKET_SECONDS", 1.0, allow_zero=True)
KALSHI_FEE_RATE = _get_float_env("KALSHI_FEE_RATE", 0.07)
KALSHI_MAKER_FEE_RATE = _get_float_env("KALSHI_MAKER_FEE_RATE", 0.0175)

# Extreme Price Collar Safeguards (Cents)
# In binary markets ($0-$1.00), quoting outside safe collars (e.g. < 20c or > 80c) introduces
# asymmetric adverse selection, severe percentage fee drag, and settlement-at-zero holding risk.
MIN_MID_PRICE = _get_int_env("MIN_MID_PRICE", 20)
MAX_MID_PRICE = _get_int_env("MAX_MID_PRICE", 80)
if MIN_MID_PRICE < 1 or MAX_MID_PRICE > 99 or MIN_MID_PRICE >= MAX_MID_PRICE:
    raise ValueError(
        f"Invalid price collar configuration: MIN_MID_PRICE ({MIN_MID_PRICE}) "
        f"must be strictly less than MAX_MID_PRICE ({MAX_MID_PRICE}) and within [1, 99]."
    )

# Expiration Cutoff Safeguard (Seconds / Minutes)
# Cease quoting, liquidate inventory, and rotate away when market close_time is within this buffer.
# Supports either EXPIRATION_BUFFER_MINUTES (Doppler/env) or MIN_TIME_TO_CLOSE_SECONDS (default 45 mins = 2700s).
if os.getenv("EXPIRATION_BUFFER_MINUTES"):
    EXPIRATION_BUFFER_MINUTES = _get_int_env("EXPIRATION_BUFFER_MINUTES", 45, allow_zero=True)
    MIN_TIME_TO_CLOSE_SECONDS = EXPIRATION_BUFFER_MINUTES * 60
else:
    MIN_TIME_TO_CLOSE_SECONDS = _get_int_env("MIN_TIME_TO_CLOSE_SECONDS", 2700, allow_zero=True)
    EXPIRATION_BUFFER_MINUTES = MIN_TIME_TO_CLOSE_SECONDS // 60

# Sport-Specific Expiration Cutoff Buffers (Minutes)
# Real-world sports durations differ widely (NBA: ~2h, MLB: ~2.5h, NFL: ~3.25h, NCAAF: ~3.5-4h).
# Dedicated buffers prevent premature mid-game shutdowns in fast sports (e.g. NBA 4th quarter).
EXPIRATION_BUFFER_MINUTES_NBA = _get_int_env("EXPIRATION_BUFFER_MINUTES_NBA", 25, allow_zero=True)
EXPIRATION_BUFFER_MINUTES_MLB = _get_int_env("EXPIRATION_BUFFER_MINUTES_MLB", 30, allow_zero=True)
EXPIRATION_BUFFER_MINUTES_NFL = _get_int_env("EXPIRATION_BUFFER_MINUTES_NFL", 40, allow_zero=True)
EXPIRATION_BUFFER_MINUTES_NCAAF = _get_int_env("EXPIRATION_BUFFER_MINUTES_NCAAF", 45, allow_zero=True)

SPORT_EXPIRATION_BUFFERS_MINUTES = {
    "NBA": EXPIRATION_BUFFER_MINUTES_NBA,
    "MLB": EXPIRATION_BUFFER_MINUTES_MLB,
    "NFL": EXPIRATION_BUFFER_MINUTES_NFL,
    "NCAAF": EXPIRATION_BUFFER_MINUTES_NCAAF,
}


# Precompiled bounded league matchers (hardcoded literals avoid dynamic regex construction
# and reject non-sports substring collisions such as "KXSTOCK_NFLX-26DEC27" or "FOOKXNFL").
_SPORT_LEAGUE_PATTERNS = (
    # Check NCAAF/CFB before NFL so NCAAF tickers never match NFL
    ("NCAAF", re.compile(r"(?<![A-Z0-9])(?:KX(?:NCAAF|CFB)|(?:NCAAF|CFB)(?![A-Z0-9]))")),
    ("NBA", re.compile(r"(?<![A-Z0-9])(?:KXNBA|NBA(?![A-Z0-9]))")),
    ("MLB", re.compile(r"(?<![A-Z0-9])(?:KXMLB|MLB(?![A-Z0-9]))")),
    ("NFL", re.compile(r"(?<![A-Z0-9])(?:KXNFL|NFL(?![A-Z0-9]))")),
)


_AEC_LEAGUE_MAP = {
    "NBA": "NBA",
    "NFL": "NFL",
    "MLB": "MLB",
    "NCAAF": "NCAAF",
    "CFB": "NCAAF",
}

_EXCLUDED_SPORT_PATTERN = re.compile(
    r"(?<![A-Z0-9])(?:WCBB|WNBA|NCAAW|WBB|NWSL|PWHL)(?![A-Z0-9])|\bWOMEN'?S\b"
)


def _resolve_sport_league(identifier: Optional[str]) -> Optional[str]:
    """
    Resolves a Kalshi ticker (e.g. KXNBAGAME-..., KXNFLGAME-...), Polymarket US slug
    (e.g. aec-nba-..., aec-nfl-...), or league name ('nba', 'nfl') to a canonical
    uppercase league code ('NBA', 'NFL', 'MLB', 'NCAAF'), or None if unrecognized.
    """
    if not identifier:
        return None
    upper = str(identifier).strip().upper()
    if not upper:
        return None
    # Structured Polymarket US sports slugs: AEC-<LEAGUE>-<AWAY>-<HOME>-<DATE>
    # Resolve strictly from the league segment so team codes like North Florida ('NFL')
    # inside 'aec-wcbb-tarl-nfl-2026-12-29' never falsely resolve to NFL.
    if upper.startswith("AEC-"):
        parts = upper.split("-")
        if len(parts) >= 2:
            return _AEC_LEAGUE_MAP.get(parts[1])
        return None
    if _EXCLUDED_SPORT_PATTERN.search(upper):
        return None
    for league, pattern in _SPORT_LEAGUE_PATTERNS:
        if pattern.search(upper):
            return league
    return None


def get_expiration_buffer_seconds(ticker: Optional[str] = None) -> int:
    """
    Returns the appropriate expiration cutoff buffer in seconds based on market ticker.
    Matches sport prefixes (e.g. KXNBA -> 25m, KXMLB -> 30m, KXNFL -> 40m, KXNCAAF/KXCFB -> 45m),
    falling back to MIN_TIME_TO_CLOSE_SECONDS for non-sports or unspecified tickers.
    """
    league = _resolve_sport_league(ticker)
    if league and league in SPORT_EXPIRATION_BUFFERS_MINUTES:
        return SPORT_EXPIRATION_BUFFERS_MINUTES[league] * 60
    return MIN_TIME_TO_CLOSE_SECONDS

MAX_EXPIRATION_DAYS = _get_float_env("MAX_EXPIRATION_DAYS", 8.0) # Rolling window (days) for automated sports discovery

# Trading Blackout Safeguards (Late-Game & Binary Danger Zone)
# Prevents entering toxic inventory traps during late-game blowouts and extreme collar approaches.
BLACKOUT_ENABLED = os.getenv("BLACKOUT_ENABLED", "true").lower() in ("true", "1", "yes")
EXPIRATION_BLACKOUT_SECONDS = _get_int_env("EXPIRATION_BLACKOUT_SECONDS", 1800, allow_zero=True)
BLACKOUT_DANGER_PRICE_LOW = _get_int_env("BLACKOUT_DANGER_PRICE_LOW", 30, allow_zero=True)
BLACKOUT_DANGER_PRICE_HIGH = _get_int_env("BLACKOUT_DANGER_PRICE_HIGH", 70, allow_zero=True)

# Late-Session Dynamic Inventory Tapering Safeguards
# Progressively steps down order sizes and position limits ahead of expiration blackout,
# and enforces reduce-only quoting to prevent toxic settlement cliff inventory accumulation.
INVENTORY_TAPER_ENABLED = os.getenv("INVENTORY_TAPER_ENABLED", "true").lower() in ("true", "1", "yes")
INVENTORY_TAPER_WINDOW_SECONDS = _get_int_env("INVENTORY_TAPER_WINDOW_SECONDS", 1800, allow_zero=True)

# Fee Churn & Session Stop-Loss Safeguards (Cents)
# Cease quoting, liquidate inventory, and rotate away if fees or net loss on a single market session exceed these thresholds.
MAX_SESSION_FEES_CENTS = _get_int_env("MAX_SESSION_FEES_CENTS", 750)
MAX_SESSION_LOSS_CENTS = _get_int_env("MAX_SESSION_LOSS_CENTS", 900)

# Per-Position Underwater Exit Guard (Cents per Contract; 0 disables)
# Protects low-gamma quoting from riding a blowout all the way down to the 20c/80c price collar cliff:
# - Tighten threshold: halts same-side accumulation and moves passive exit quote to top-of-book.
# - Stop-loss threshold: crosses spread via reduce-only IOC to cut the losing position cleanly.
POSITION_TIGHTEN_CENTS_PER_CONTRACT = _get_float_env("POSITION_TIGHTEN_CENTS_PER_CONTRACT", 5.0, allow_zero=True)
POSITION_STOP_LOSS_CENTS_PER_CONTRACT = _get_float_env("POSITION_STOP_LOSS_CENTS_PER_CONTRACT", 8.0, allow_zero=True)

# Sport-Specific Spread & Underwater Exit Overrides (Issue #120)
# NBA has continuous 24s possessions with routine 5-10c 60s runs that frequently mean-revert,
# whereas NFL has discrete scoring plays where 5c/8c thresholds protect cleanly without whipsaw.
MIN_SPREAD_NBA = _get_int_env("MIN_SPREAD_NBA", max(7, MIN_SPREAD))
MIN_SPREAD_NFL = _get_int_env("MIN_SPREAD_NFL", MIN_SPREAD)
MIN_DYNAMIC_SPREAD_CENTS_NBA = _get_int_env("MIN_DYNAMIC_SPREAD_CENTS_NBA", max(MIN_SPREAD_NBA, MIN_DYNAMIC_SPREAD_CENTS))
MIN_DYNAMIC_SPREAD_CENTS_NFL = _get_int_env("MIN_DYNAMIC_SPREAD_CENTS_NFL", MIN_DYNAMIC_SPREAD_CENTS)
_default_position_tighten_nba = (
    max(8.0, POSITION_TIGHTEN_CENTS_PER_CONTRACT)
    if POSITION_TIGHTEN_CENTS_PER_CONTRACT > 0.0
    else 0.0
)
_default_position_stop_loss_nba = (
    max(12.0, POSITION_STOP_LOSS_CENTS_PER_CONTRACT)
    if POSITION_STOP_LOSS_CENTS_PER_CONTRACT > 0.0
    else 0.0
)
POSITION_TIGHTEN_CENTS_NBA = _get_float_env("POSITION_TIGHTEN_CENTS_NBA", _default_position_tighten_nba, allow_zero=True)
POSITION_TIGHTEN_CENTS_NFL = _get_float_env("POSITION_TIGHTEN_CENTS_NFL", POSITION_TIGHTEN_CENTS_PER_CONTRACT, allow_zero=True)
POSITION_STOP_LOSS_CENTS_NBA = _get_float_env("POSITION_STOP_LOSS_CENTS_NBA", _default_position_stop_loss_nba, allow_zero=True)
POSITION_STOP_LOSS_CENTS_NFL = _get_float_env("POSITION_STOP_LOSS_CENTS_NFL", POSITION_STOP_LOSS_CENTS_PER_CONTRACT, allow_zero=True)

SPORT_MIN_SPREADS = {
    "NBA": MIN_SPREAD_NBA,
    "NFL": MIN_SPREAD_NFL,
}
SPORT_MIN_DYNAMIC_SPREADS = {
    "NBA": MIN_DYNAMIC_SPREAD_CENTS_NBA,
    "NFL": MIN_DYNAMIC_SPREAD_CENTS_NFL,
}
SPORT_POSITION_TIGHTEN_CENTS = {
    "NBA": POSITION_TIGHTEN_CENTS_NBA,
    "NFL": POSITION_TIGHTEN_CENTS_NFL,
}
SPORT_POSITION_STOP_LOSS_CENTS = {
    "NBA": POSITION_STOP_LOSS_CENTS_NBA,
    "NFL": POSITION_STOP_LOSS_CENTS_NFL,
}


def get_min_spread_for_ticker(ticker: Optional[str] = None, default: Optional[int] = None) -> int:
    league = _resolve_sport_league(ticker)
    if league in SPORT_MIN_SPREADS:
        return SPORT_MIN_SPREADS[league]
    return MIN_SPREAD if default is None else int(default)


def get_min_dynamic_spread_for_ticker(ticker: Optional[str] = None, default: Optional[int] = None) -> int:
    league = _resolve_sport_league(ticker)
    if league in SPORT_MIN_DYNAMIC_SPREADS:
        return SPORT_MIN_DYNAMIC_SPREADS[league]
    return MIN_DYNAMIC_SPREAD_CENTS if default is None else int(default)


def get_position_tighten_cents_for_ticker(ticker: Optional[str] = None, default: Optional[float] = None) -> float:
    league = _resolve_sport_league(ticker)
    if league in SPORT_POSITION_TIGHTEN_CENTS:
        return SPORT_POSITION_TIGHTEN_CENTS[league]
    return POSITION_TIGHTEN_CENTS_PER_CONTRACT if default is None else max(0.0, float(default))


def get_position_stop_loss_cents_for_ticker(ticker: Optional[str] = None, default: Optional[float] = None) -> float:
    league = _resolve_sport_league(ticker)
    if league in SPORT_POSITION_STOP_LOSS_CENTS:
        return SPORT_POSITION_STOP_LOSS_CENTS[league]
    return POSITION_STOP_LOSS_CENTS_PER_CONTRACT if default is None else max(0.0, float(default))

# Post-Fill Adverse Selection Protection (Seconds)
# Pause quoting after an execution fill to allow orderbook stabilization during rapid information jumps.
POST_FILL_PAUSE_SECONDS = _get_float_env("POST_FILL_PAUSE_SECONDS", 12.0, allow_zero=True)

# Fast Market / Price Velocity Circuit Breaker Safeguards
# Automatically withdraw resting quotes when orderbook midpoint shifts faster than threshold over rolling window.
PRICE_VELOCITY_THRESHOLD_CENTS = _get_float_env("PRICE_VELOCITY_THRESHOLD_CENTS", 4.0, allow_zero=True)
PRICE_VELOCITY_WINDOW_SECONDS = _get_float_env("PRICE_VELOCITY_WINDOW_SECONDS", 20.0, allow_zero=True)
PRICE_VELOCITY_QUIESCE_SECONDS = _get_float_env("PRICE_VELOCITY_QUIESCE_SECONDS", 30.0, allow_zero=True)

# Scheduled Slate Re-Evaluation & Market Dwell Safeguards (Seconds)
# Periodically re-evaluate whether current market is off-slate/distant while inventory is flat.
SLATE_REEVALUATION_INTERVAL_SECONDS = _get_int_env("SLATE_REEVALUATION_INTERVAL_SECONDS", 1800)
MIN_MARKET_DWELL_SECONDS = _get_int_env("MIN_MARKET_DWELL_SECONDS", 1800, allow_zero=True)

# Hybrid Polymarket External Fair-Value Anchor (Stage 2)
# Disabled by default; when enabled, defaults to shadow-only logging until SHADOW_MODE=false.
POLYMARKET_ANCHOR_ENABLED = os.getenv("POLYMARKET_ANCHOR_ENABLED", "false").lower() in ("true", "1", "yes")
POLYMARKET_ANCHOR_SHADOW_MODE = os.getenv("POLYMARKET_ANCHOR_SHADOW_MODE", "true").lower() in ("true", "1", "yes")
POLYMARKET_ANCHOR_WEIGHT = min(1.0, _get_float_env("POLYMARKET_ANCHOR_WEIGHT", 0.75, allow_zero=True))
POLYMARKET_MAX_AGE_SECONDS = _get_float_env("POLYMARKET_MAX_AGE_SECONDS", 10.0)
POLYMARKET_MAX_SPREAD_CENTS = _get_float_env("POLYMARKET_MAX_SPREAD_CENTS", 6.0)
POLYMARKET_MAX_DIVERGENCE_CENTS = _get_float_env("POLYMARKET_MAX_DIVERGENCE_CENTS", 15.0, allow_zero=True)

# Batch B Adverse-Selection Shield: Kalshi L1 Microprice & Polymarket Asymmetric Stale-Side Shield
KALSHI_MICROPRICE_ENABLED = os.getenv("KALSHI_MICROPRICE_ENABLED", "true").lower() in ("true", "1", "yes")
KALSHI_MICROPRICE_MAX_SHIFT_CENTS = _get_float_env("KALSHI_MICROPRICE_MAX_SHIFT_CENTS", 1.5, allow_zero=True)
POLYMARKET_SHIELD_ENABLED = os.getenv("POLYMARKET_SHIELD_ENABLED", "true").lower() in ("true", "1", "yes")
POLYMARKET_SHIELD_WIDEN_CENTS = _get_float_env("POLYMARKET_SHIELD_WIDEN_CENTS", 1.5, allow_zero=True)
POLYMARKET_SHIELD_PULL_CENTS = _get_float_env("POLYMARKET_SHIELD_PULL_CENTS", 2.0, allow_zero=True)
POLYMARKET_SHIELD_BUFFER_CENTS = _get_float_env("POLYMARKET_SHIELD_BUFFER_CENTS", 1.5, allow_zero=True)

# Batch C Adaptive Edge: Real-Time 5s/15s/30s Fill Markout Tracker & Adaptive Spread Padding
MARKOUT_ADAPTIVE_SPREAD_ENABLED = os.getenv("MARKOUT_ADAPTIVE_SPREAD_ENABLED", "true").lower() in ("true", "1", "yes")
try:
    MARKOUT_ADVERSE_THRESHOLD_CENTS = float(os.getenv("MARKOUT_ADVERSE_THRESHOLD_CENTS", "-1.0"))
    if not math.isfinite(MARKOUT_ADVERSE_THRESHOLD_CENTS):
        MARKOUT_ADVERSE_THRESHOLD_CENTS = -1.0
except (ValueError, TypeError):
    MARKOUT_ADVERSE_THRESHOLD_CENTS = -1.0
MARKOUT_MAX_PADDING_CENTS = _get_int_env("MARKOUT_MAX_PADDING_CENTS", 4, allow_zero=True)
MARKOUT_MIN_SAMPLES = _get_int_env("MARKOUT_MIN_SAMPLES", 3)

# Polymarket US Execution Bot Tuning Parameters (used by EXCHANGE=polymarket_us container)
POLYMARKET_LEAGUES = tuple(
    s.strip().lower()
    for s in os.getenv("POLYMARKET_LEAGUES", "nba,nfl,ncaaf").split(",")
    if s.strip()
) or ("nba", "nfl", "ncaaf")
POLYMARKET_TARGET_SLUG = os.getenv("POLYMARKET_TARGET_SLUG", "").strip()
POLYMARKET_MAX_CONCURRENT_MARKETS = _get_int_env("POLYMARKET_MAX_CONCURRENT_MARKETS", 1)
POLYMARKET_RISK_GAMMA = _get_float_env("POLYMARKET_RISK_GAMMA", 0.10)
POLYMARKET_MIN_SPREAD_CENTS = _get_float_env("POLYMARKET_MIN_SPREAD_CENTS", 3.0)
POLYMARKET_ORDER_SIZE = _get_int_env("POLYMARKET_ORDER_SIZE", 5)
POLYMARKET_ORDER_DOLLARS = max(1.0, _get_float_env("POLYMARKET_ORDER_DOLLARS", 25.0))
POLYMARKET_MAX_POSITION_CONTRACTS = _get_int_env("POLYMARKET_MAX_POSITION_CONTRACTS", 5)
POLYMARKET_MAX_QUOTE_POSITION_RATIO = min(1.0, _get_float_env("POLYMARKET_MAX_QUOTE_POSITION_RATIO", 1.0, allow_zero=True))
POLYMARKET_DANGER_PRICE_LOW = _get_float_env("POLYMARKET_DANGER_PRICE_LOW", 30.0, allow_zero=True)
POLYMARKET_DANGER_PRICE_HIGH = _get_float_env("POLYMARKET_DANGER_PRICE_HIGH", 70.0, allow_zero=True)
POLYMARKET_POSITION_TIGHTEN_CENTS = _get_float_env("POLYMARKET_POSITION_TIGHTEN_CENTS", 5.0, allow_zero=True)
POLYMARKET_POSITION_STOP_LOSS_CENTS = _get_float_env("POLYMARKET_POSITION_STOP_LOSS_CENTS", 8.0, allow_zero=True)
# Polymarket US Per-League Spread & Underwater Exit Overrides (Issue #120; 0 disables exit guards)
POLYMARKET_MIN_SPREAD_CENTS_NBA = _get_float_env("POLYMARKET_MIN_SPREAD_CENTS_NBA", max(4.0, POLYMARKET_MIN_SPREAD_CENTS))
POLYMARKET_MIN_SPREAD_CENTS_NFL = _get_float_env("POLYMARKET_MIN_SPREAD_CENTS_NFL", POLYMARKET_MIN_SPREAD_CENTS)
_default_pm_tighten_nba = (
    max(8.0, POLYMARKET_POSITION_TIGHTEN_CENTS)
    if POLYMARKET_POSITION_TIGHTEN_CENTS > 0.0
    else 0.0
)
_default_pm_stop_loss_nba = (
    max(12.0, POLYMARKET_POSITION_STOP_LOSS_CENTS)
    if POLYMARKET_POSITION_STOP_LOSS_CENTS > 0.0
    else 0.0
)
POLYMARKET_POSITION_TIGHTEN_CENTS_NBA = _get_float_env("POLYMARKET_POSITION_TIGHTEN_CENTS_NBA", _default_pm_tighten_nba, allow_zero=True)
POLYMARKET_POSITION_TIGHTEN_CENTS_NFL = _get_float_env("POLYMARKET_POSITION_TIGHTEN_CENTS_NFL", POLYMARKET_POSITION_TIGHTEN_CENTS, allow_zero=True)
POLYMARKET_POSITION_STOP_LOSS_CENTS_NBA = _get_float_env("POLYMARKET_POSITION_STOP_LOSS_CENTS_NBA", _default_pm_stop_loss_nba, allow_zero=True)
POLYMARKET_POSITION_STOP_LOSS_CENTS_NFL = _get_float_env("POLYMARKET_POSITION_STOP_LOSS_CENTS_NFL", POLYMARKET_POSITION_STOP_LOSS_CENTS, allow_zero=True)

POLYMARKET_SPORT_MIN_SPREAD_CENTS = {
    "NBA": POLYMARKET_MIN_SPREAD_CENTS_NBA,
    "NFL": POLYMARKET_MIN_SPREAD_CENTS_NFL,
}
POLYMARKET_SPORT_POSITION_TIGHTEN_CENTS = {
    "NBA": POLYMARKET_POSITION_TIGHTEN_CENTS_NBA,
    "NFL": POLYMARKET_POSITION_TIGHTEN_CENTS_NFL,
}
POLYMARKET_SPORT_POSITION_STOP_LOSS_CENTS = {
    "NBA": POLYMARKET_POSITION_STOP_LOSS_CENTS_NBA,
    "NFL": POLYMARKET_POSITION_STOP_LOSS_CENTS_NFL,
}


def get_polymarket_min_spread_cents(slug_or_league: Optional[str] = None) -> float:
    league = _resolve_sport_league(slug_or_league)
    if league in POLYMARKET_SPORT_MIN_SPREAD_CENTS:
        return POLYMARKET_SPORT_MIN_SPREAD_CENTS[league]
    return POLYMARKET_MIN_SPREAD_CENTS


def get_polymarket_position_tighten_cents(slug_or_league: Optional[str] = None) -> float:
    league = _resolve_sport_league(slug_or_league)
    if league in POLYMARKET_SPORT_POSITION_TIGHTEN_CENTS:
        return POLYMARKET_SPORT_POSITION_TIGHTEN_CENTS[league]
    return POLYMARKET_POSITION_TIGHTEN_CENTS


def get_polymarket_position_stop_loss_cents(slug_or_league: Optional[str] = None) -> float:
    league = _resolve_sport_league(slug_or_league)
    if league in POLYMARKET_SPORT_POSITION_STOP_LOSS_CENTS:
        return POLYMARKET_SPORT_POSITION_STOP_LOSS_CENTS[league]
    return POLYMARKET_POSITION_STOP_LOSS_CENTS
POLYMARKET_MAX_SESSION_LOSS_CENTS = _get_float_env("POLYMARKET_MAX_SESSION_LOSS_CENTS", 2500.0)
POLYMARKET_EXPIRATION_BUFFER_MINUTES = _get_int_env("POLYMARKET_EXPIRATION_BUFFER_MINUTES", 25, allow_zero=True)
# Polymarket US Adverse-Selection Shields (Step 2 / PR #116)
POLYMARKET_POST_FILL_PAUSE_SECONDS = _get_float_env("POLYMARKET_POST_FILL_PAUSE_SECONDS", 12.0, allow_zero=True)
POLYMARKET_PRICE_VELOCITY_THRESHOLD_CENTS = _get_float_env("POLYMARKET_PRICE_VELOCITY_THRESHOLD_CENTS", 4.0, allow_zero=True)
POLYMARKET_PRICE_VELOCITY_WINDOW_SECONDS = _get_float_env("POLYMARKET_PRICE_VELOCITY_WINDOW_SECONDS", 20.0, allow_zero=True)
POLYMARKET_PRICE_VELOCITY_QUIESCE_SECONDS = _get_float_env("POLYMARKET_PRICE_VELOCITY_QUIESCE_SECONDS", 30.0, allow_zero=True)
POLYMARKET_MICROPRICE_ENABLED = os.getenv("POLYMARKET_MICROPRICE_ENABLED", "true").lower() in ("true", "1", "yes")
POLYMARKET_MICROPRICE_MAX_SHIFT_CENTS = _get_float_env("POLYMARKET_MICROPRICE_MAX_SHIFT_CENTS", 1.5, allow_zero=True)
POLYMARKET_L2_IMBALANCE_LEVELS = _get_int_env("POLYMARKET_L2_IMBALANCE_LEVELS", 5, allow_zero=True)
POLYMARKET_L2_IMBALANCE_MAX_SHIFT_CENTS = _get_float_env("POLYMARKET_L2_IMBALANCE_MAX_SHIFT_CENTS", 1.0, allow_zero=True)
POLYMARKET_MARKOUT_ADAPTIVE_SPREAD_ENABLED = os.getenv("POLYMARKET_MARKOUT_ADAPTIVE_SPREAD_ENABLED", "true").lower() in ("true", "1", "yes")
try:
    POLYMARKET_MARKOUT_ADVERSE_THRESHOLD_CENTS = float(os.getenv("POLYMARKET_MARKOUT_ADVERSE_THRESHOLD_CENTS", "-1.0"))
    if not math.isfinite(POLYMARKET_MARKOUT_ADVERSE_THRESHOLD_CENTS):
        POLYMARKET_MARKOUT_ADVERSE_THRESHOLD_CENTS = -1.0
except (ValueError, TypeError):
    POLYMARKET_MARKOUT_ADVERSE_THRESHOLD_CENTS = -1.0
POLYMARKET_MARKOUT_MAX_PADDING_CENTS = _get_int_env("POLYMARKET_MARKOUT_MAX_PADDING_CENTS", 4, allow_zero=True)
POLYMARKET_MARKOUT_MIN_SAMPLES = _get_int_env("POLYMARKET_MARKOUT_MIN_SAMPLES", 3)

# Polymarket US Kalshi Fair-Value Anchor & Asymmetric Stale-Side Shield (Issue #119 Step 4A)
# Uses read-only Kalshi WebSocket BBO as the empirical price-discovery leader for zero-fee PM-US quoting.
POLYMARKET_KALSHI_ANCHOR_ENABLED = os.getenv("POLYMARKET_KALSHI_ANCHOR_ENABLED", "true").lower() in ("true", "1", "yes")
POLYMARKET_KALSHI_ANCHOR_SHADOW_MODE = os.getenv("POLYMARKET_KALSHI_ANCHOR_SHADOW_MODE", "false").lower() in ("true", "1", "yes")
POLYMARKET_KALSHI_ANCHOR_WEIGHT = min(1.0, _get_float_env("POLYMARKET_KALSHI_ANCHOR_WEIGHT", 0.70, allow_zero=True))
POLYMARKET_KALSHI_ANCHOR_MAX_AGE_SECONDS = _get_float_env("POLYMARKET_KALSHI_ANCHOR_MAX_AGE_SECONDS", 5.0)
POLYMARKET_KALSHI_ANCHOR_MAX_SPREAD_CENTS = _get_float_env("POLYMARKET_KALSHI_ANCHOR_MAX_SPREAD_CENTS", 6.0)
POLYMARKET_KALSHI_ANCHOR_MAX_DIVERGENCE_CENTS = _get_float_env("POLYMARKET_KALSHI_ANCHOR_MAX_DIVERGENCE_CENTS", 15.0, allow_zero=True)
POLYMARKET_KALSHI_SHIELD_ENABLED = os.getenv("POLYMARKET_KALSHI_SHIELD_ENABLED", "true").lower() in ("true", "1", "yes")
POLYMARKET_KALSHI_SHIELD_WIDEN_CENTS = _get_float_env("POLYMARKET_KALSHI_SHIELD_WIDEN_CENTS", 1.0, allow_zero=True)
POLYMARKET_KALSHI_SHIELD_PULL_CENTS = _get_float_env("POLYMARKET_KALSHI_SHIELD_PULL_CENTS", 1.5, allow_zero=True)
POLYMARKET_KALSHI_SHIELD_BUFFER_CENTS = _get_float_env("POLYMARKET_KALSHI_SHIELD_BUFFER_CENTS", 1.0, allow_zero=True)
# Polymarket US Fast Passive Inventory Exit & Halt IOC Flatten (PR #127 / #128)
POLYMARKET_FAST_INVENTORY_EXIT_ENABLED = os.getenv("POLYMARKET_FAST_INVENTORY_EXIT_ENABLED", "true").lower() in ("true", "1", "yes")
POLYMARKET_INVENTORY_EXIT_OFFSET_CENTS = _get_float_env("POLYMARKET_INVENTORY_EXIT_OFFSET_CENTS", 0.2, allow_zero=True)
POLYMARKET_INVENTORY_EXIT_MAX_LOSS_CENTS = _get_float_env("POLYMARKET_INVENTORY_EXIT_MAX_LOSS_CENTS", 1.0, allow_zero=True)
POLYMARKET_EXIT_REPLACE_TOLERANCE_CENTS = _get_float_env("POLYMARKET_EXIT_REPLACE_TOLERANCE_CENTS", 0.3, allow_zero=True)
POLYMARKET_IOC_FLATTEN_SLIPPAGE_CENTS = _get_float_env("POLYMARKET_IOC_FLATTEN_SLIPPAGE_CENTS", 3.0, allow_zero=True)

# Polymarket US Strategy Mode & Event-Driven Kalshi-Lead IOC StatArb (PR #129)
# "mm" = passive Avellaneda-Stoikov market making; "statarb" = event-driven price-capped Kalshi-lead IOC StatArb
_raw_pm_strategy_mode = (os.getenv("POLYMARKET_STRATEGY_MODE", "mm") or "mm").strip().lower()
POLYMARKET_STRATEGY_MODE = _raw_pm_strategy_mode if _raw_pm_strategy_mode in ("mm", "statarb") else "mm"
POLYMARKET_STATARB_MIN_EDGE_CENTS = _get_float_env("POLYMARKET_STATARB_MIN_EDGE_CENTS", 1.5, allow_zero=False)
POLYMARKET_STATARB_HOLD_SECONDS = _get_float_env("POLYMARKET_STATARB_HOLD_SECONDS", 5.0, allow_zero=False)
POLYMARKET_STATARB_COOLDOWN_SECONDS = _get_float_env("POLYMARKET_STATARB_COOLDOWN_SECONDS", 5.0, allow_zero=True)
POLYMARKET_STATARB_MISS_COOLDOWN_SECONDS = _get_float_env("POLYMARKET_STATARB_MISS_COOLDOWN_SECONDS", 0.5, allow_zero=True)
POLYMARKET_STATARB_MAX_KALSHI_SPREAD_CENTS = _get_float_env("POLYMARKET_STATARB_MAX_KALSHI_SPREAD_CENTS", 3.0, allow_zero=False)
POLYMARKET_STATARB_MAX_QUOTE_AGE_SECONDS = _get_float_env("POLYMARKET_STATARB_MAX_QUOTE_AGE_SECONDS", 2.0, allow_zero=False)
POLYMARKET_STATARB_PRICE_LOW_CENTS = _get_float_env("POLYMARKET_STATARB_PRICE_LOW_CENTS", 20.0, allow_zero=False)
POLYMARKET_STATARB_PRICE_HIGH_CENTS = _get_float_env("POLYMARKET_STATARB_PRICE_HIGH_CENTS", 80.0, allow_zero=False)
POLYMARKET_STATARB_MIN_TOUCH_DEPTH = _get_float_env("POLYMARKET_STATARB_MIN_TOUCH_DEPTH", 5.0, allow_zero=False)
POLYMARKET_STATARB_CAP_OFFSET_CENTS = _get_float_env("POLYMARKET_STATARB_CAP_OFFSET_CENTS", 0.1, allow_zero=True)

# Database Configurations (PostgreSQL)
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "kalshi_bot")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")

