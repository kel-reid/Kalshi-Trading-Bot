"""
Unit tests for Step 3 (PR #117):
- Kalshi <-> Polymarket US unambiguous moneyline matching (`marketSides` long/short orientation)
- Orientation-aligned top-of-book & exact fee-adjusted cross-venue spread / arb math
- MarketDataRecorder `cross_venue` stream recording, per-side freshness gating, and JSONL flush
- scripts/analyze_cross_venue_spreads.py empirical report generation
"""

from __future__ import annotations

import datetime
from decimal import Decimal
import pathlib
from unittest.mock import MagicMock

import pytest

from backtest.recorder import MarketDataRecorder
from data.cross_venue_shadow import (
    DEFAULT_PM_US_API_TAKER_FEE_RATE,
    VenueTopOfBook,
    align_polymarket_us_book,
    compute_cross_venue_snapshot,
    parse_polymarket_us_ws_bbo,
)
from execution.exchange_gateway import NormalizedBookLevel, NormalizedOrderbook
from scripts.analyze_cross_venue_spreads import format_report, load_cross_venue_rows, summarize_rows
from scripts.record_market_data import parse_args as parse_recorder_args
from strategy.dynamic_spread import (
    DEFAULT_KALSHI_FEE_RATE,
    DEFAULT_KALSHI_MAKER_FEE_RATE,
    calculate_fee_cents,
)
from utils.polymarket_us_discovery import (
    PolymarketUSMarketCandidate,
    PolymarketUSMatch,
    discover_polymarket_us_matches,
    match_kalshi_to_polymarket_us,
)


def _make_pm_us_candidate(
    slug: str = "aec-nba-atl-sa-2026-12-27-v2",
    league: str = "nba",
    long_desc: str = "Hawks",
    long_name: str = "Atlanta Hawks",
    long_abbr: str = "ATL",
    short_desc: str = "Spurs",
    short_name: str = "San Antonio Spurs",
    short_abbr: str = "SAS",
    game_start: datetime.datetime = datetime.datetime(2026, 12, 28, 0, 0, tzinfo=datetime.timezone.utc),
    end_time: datetime.datetime = datetime.datetime(2026, 12, 28, 3, 0, tzinfo=datetime.timezone.utc),
    fee_coefficient: float = 0.11,
) -> PolymarketUSMarketCandidate:
    return PolymarketUSMarketCandidate(
        slug=slug,
        title=f"{long_name} vs {short_name}",
        league=league,
        end_time=end_time,
        game_start_time=game_start,
        tick_size=Decimal("0.001"),
        raw={
            "slug": slug,
            "feeCoefficient": fee_coefficient,
            "marketSides": [
                {
                    "description": long_desc,
                    "long": True,
                    "team": {
                        "name": long_name,
                        "safeName": long_desc,
                        "displayAbbreviation": long_abbr,
                        "abbreviation": long_abbr.lower(),
                    },
                },
                {
                    "description": short_desc,
                    "long": False,
                    "team": {
                        "name": short_name,
                        "safeName": short_desc,
                        "displayAbbreviation": short_abbr,
                        "abbreviation": short_abbr.lower(),
                    },
                },
            ],
        },
    )


class TestPolymarketUSMatcher:
    def test_matches_direct_and_inverted_orientations_from_market_sides(self):
        cand = _make_pm_us_candidate()

        # Kalshi YES = ATL (matches long=True side) -> target_is_long=True
        direct = match_kalshi_to_polymarket_us("KXNBAGAME-26DEC27ATLSAS-ATL", [cand])
        assert direct is not None
        assert direct.pm_slug == "aec-nba-atl-sa-2026-12-27-v2"
        assert direct.target_is_long is True
        assert direct.long_team == "Atlanta Hawks"
        assert direct.short_team == "San Antonio Spurs"

        # Kalshi YES = SAS (matches long=False side) -> target_is_long=False (inverted!)
        inverted = match_kalshi_to_polymarket_us("KXNBAGAME-26DEC27ATLSAS-SAS", [cand])
        assert inverted is not None
        assert inverted.pm_slug == "aec-nba-atl-sa-2026-12-27-v2"
        assert inverted.target_is_long is False

    def test_rejects_missing_sides_wrong_date_wrong_league_and_duplicates(self):
        # Missing marketSides -> fail closed
        no_sides = _make_pm_us_candidate()
        no_sides.raw = {"slug": no_sides.slug}
        assert match_kalshi_to_polymarket_us("KXNBAGAME-26DEC27ATLSAS-ATL", [no_sides]) is None

        # Date more than 1 day away -> rejected
        far_date = _make_pm_us_candidate(
            game_start=datetime.datetime(2026, 12, 31, 0, 0, tzinfo=datetime.timezone.utc)
        )
        assert match_kalshi_to_polymarket_us("KXNBAGAME-26DEC27ATLSAS-ATL", [far_date]) is None

        # Wrong league -> rejected
        wrong_league = _make_pm_us_candidate(league="nfl")
        assert match_kalshi_to_polymarket_us("KXNBAGAME-26DEC27ATLSAS-ATL", [wrong_league]) is None

        # Ambiguous duplicate candidates -> fail closed
        dup1 = _make_pm_us_candidate(slug="aec-nba-atl-sa-2026-12-27-v1")
        dup2 = _make_pm_us_candidate(slug="aec-nba-atl-sa-2026-12-27-v2")
        assert match_kalshi_to_polymarket_us("KXNBAGAME-26DEC27ATLSAS-ATL", [dup1, dup2]) is None

    def test_discover_polymarket_us_matches_single_scan_nfl_and_nba(self):
        client = MagicMock()
        client.list_events.return_value = [
            {
                "slug": "nba-atl-sa",
                "title": "Hawks vs Spurs",
                "endDate": "2026-12-28T03:00:00Z",
                "markets": [
                    {
                        "slug": "aec-nba-atl-sa-2026-12-27-v2",
                        "question": "Hawks vs Spurs",
                        "active": True,
                        "closed": False,
                        "sportsMarketTypeV2": "SPORTS_MARKET_TYPE_MONEYLINE",
                        "gameStartTime": "2026-12-28T00:00:00Z",
                        "endDate": "2027-01-11T00:00:00Z",
                        "orderPriceMinTickSize": 0.001,
                        "feeCoefficient": 0.11,
                        "marketSides": [
                            {"description": "Hawks", "long": True, "team": {"name": "Atlanta Hawks", "displayAbbreviation": "ATL"}},
                            {"description": "Spurs", "long": False, "team": {"name": "San Antonio Spurs", "displayAbbreviation": "SAS"}},
                        ],
                    }
                ],
            },
            {
                "slug": "nfl-ne-nyj",
                "title": "Patriots vs Jets",
                "endDate": "2026-12-27T21:00:00Z",
                "markets": [
                    {
                        "slug": "aec-nfl-ne-nyj-2026-12-27-v2",
                        "question": "Patriots vs Jets",
                        "active": True,
                        "closed": False,
                        "sportsMarketType": "football_team_full_game_winner",
                        "gameStartTime": "2026-12-27T18:00:00Z",
                        "endDate": "2027-01-10T00:00:00Z",
                        "orderPriceMinTickSize": 0.001,
                        "marketSides": [
                            {"description": "Patriots", "long": True, "team": {"name": "New England Patriots", "displayAbbreviation": "NE"}},
                            {"description": "Jets", "long": False, "team": {"name": "New York Jets", "displayAbbreviation": "NYJ"}},
                        ],
                    }
                ],
            },
        ]
        now = datetime.datetime(2026, 12, 27, 15, 0, tzinfo=datetime.timezone.utc)
        matched = discover_polymarket_us_matches(
            client,
            ["KXNBAGAME-26DEC27ATLSAS-SAS", "KXNFLGAME-26DEC27NENYJ-NE"],
            now=now,
        )
        assert set(matched.keys()) == {"KXNBAGAME-26DEC27ATLSAS-SAS", "KXNFLGAME-26DEC27NENYJ-NE"}
        assert matched["KXNBAGAME-26DEC27ATLSAS-SAS"].target_is_long is False
        assert matched["KXNFLGAME-26DEC27NENYJ-NE"].target_is_long is True
        # Single paginated scan shared across all tickers
        client.list_events.assert_called_once()


class TestCrossVenueEdgeMathAndParsing:
    def test_align_polymarket_us_book_direct_and_inverted_and_validation(self):
        direct = align_polymarket_us_book(33.8, 33.9, 50.0, 80.0, target_is_long=True, updated_mono=100.0)
        assert direct is not None
        assert direct.bid_cents == 33.8 and direct.ask_cents == 33.9
        assert direct.bid_size == 50.0 and direct.ask_size == 80.0

        inv = align_polymarket_us_book(33.8, 33.9, 50.0, 80.0, target_is_long=False, updated_mono=100.0)
        assert inv is not None
        assert inv.bid_cents == pytest.approx(66.1)
        assert inv.ask_cents == pytest.approx(66.2)
        assert inv.bid_size == 80.0 and inv.ask_size == 50.0

        # Crossed or out-of-range books rejected
        assert align_polymarket_us_book(50.0, 50.0, 10.0, 10.0, target_is_long=True, updated_mono=100.0) is None
        assert align_polymarket_us_book(51.0, 50.0, 10.0, 10.0, target_is_long=True, updated_mono=100.0) is None

    def test_compute_cross_venue_snapshot_exact_fees_and_staleness_gate(self):
        match = PolymarketUSMatch(
            kalshi_ticker="KXNBAGAME-26DEC27ATLSAS-ATL",
            pm_slug="aec-nba-atl-sa-2026-12-27-v2",
            league="nba",
            target_is_long=True,
            long_team="Atlanta Hawks",
            short_team="San Antonio Spurs",
            tick_size=Decimal("0.001"),
            fee_coefficient=0.11,
            game_start_time=None,
            end_time=None,
        )
        # Kalshi 45/47 (mid 46), Polymarket US 51.8/52.0 (mid 51.9) -> clear positive taker arb!
        k_book = VenueTopOfBook(bid_cents=45.0, ask_cents=47.0, bid_size=10.0, ask_size=12.0, updated_mono=100.0)
        pm_book = VenueTopOfBook(bid_cents=51.8, ask_cents=52.0, bid_size=25.0, ask_size=30.0, updated_mono=101.0)

        snap = compute_cross_venue_snapshot(
            ts_ms=1798387200000,
            match=match,
            kalshi_book=k_book,
            pm_book=pm_book,
            trigger_venue="polymarket_us",
            now_mono=102.0,
            max_age_seconds=10.0,
        )
        assert snap is not None
        assert snap["k_mid"] == pytest.approx(46.0)
        assert snap["pm_mid"] == pytest.approx(51.9)
        assert snap["mid_diff_cents"] == pytest.approx(5.9)
        assert snap["arb_buy_k_sell_pm_gross"] == pytest.approx(4.8)  # 51.8 - 47.0

        expected_k_taker = calculate_fee_cents(47.0, DEFAULT_KALSHI_FEE_RATE)
        expected_pm_taker = calculate_fee_cents(51.8, DEFAULT_PM_US_API_TAKER_FEE_RATE)
        expected_k_maker = calculate_fee_cents(45.0, DEFAULT_KALSHI_MAKER_FEE_RATE)

        assert snap["arb_buy_k_sell_pm_net"] == pytest.approx(4.8 - expected_k_taker - expected_pm_taker, abs=1e-4)
        assert snap["best_taker_arb_net"] == snap["arb_buy_k_sell_pm_net"]
        assert snap["best_taker_arb_net"] > 1.0

        # Make Kalshi buy @ 45 + Hedge PM sell @ 51.8
        assert snap["mm_k_buy_hedge_pm_net"] == pytest.approx(
            (51.8 - 45.0) - expected_k_maker - expected_pm_taker, abs=1e-4
        )
        # Make PM sell @ 52.0 (0c maker fee) + Hedge Kalshi buy @ 47.0 (taker fee)
        assert snap["mm_pm_sell_hedge_k_net"] == pytest.approx(
            (52.0 - 47.0) - expected_k_taker, abs=1e-4
        )

        # Stale Kalshi book (> 10s old) MUST return None
        assert (
            compute_cross_venue_snapshot(
                ts_ms=1798387200000,
                match=match,
                kalshi_book=k_book,
                pm_book=pm_book,
                trigger_venue="polymarket_us",
                now_mono=111.0,
                max_age_seconds=10.0,
            )
            is None
        )

    def test_parse_polymarket_us_ws_bbo_full_and_lite(self):
        full = parse_polymarket_us_ws_bbo(
            {
                "marketData": {
                    "marketSlug": "aec-nba-atl-sa-2026-12-27-v2",
                    "bids": [
                        {"px": {"value": "0.335"}, "qty": "10"},
                        {"px": {"value": "0.338"}, "qty": "42"},
                    ],
                    "offers": [
                        {"px": {"value": "0.342"}, "qty": "15"},
                        {"px": {"value": "0.339"}, "qty": "25"},
                    ],
                }
            }
        )
        assert full == ("aec-nba-atl-sa-2026-12-27-v2", 33.8, 33.9, 42.0, 25.0, True, True)

        lite = parse_polymarket_us_ws_bbo(
            {
                "marketDataLite": {
                    "marketSlug": "aec-nba-atl-sa-2026-12-27-v2",
                    "bestBid": "0.340",
                }
            }
        )
        assert lite == ("aec-nba-atl-sa-2026-12-27-v2", 34.0, None, 0.0, 0.0, True, False)


class TestRecorderCrossVenueAndAnalyzer:
    @pytest.mark.asyncio
    async def test_recorder_emits_aligned_cross_venue_rows_and_analyzer_summarizes(self, tmp_path, caplog):
        clock_val = {"ts_ms": 1798387200000, "mono": 500.0}

        recorder = MarketDataRecorder(
            tickers=["KXNBAGAME-26DEC27ATLSAS-ATL", "KXNBAGAME-26DEC27ATLSAS-SAS"],
            output_dir=tmp_path,
            output_format="jsonl",
            flush_rows=100,
            include_polymarket_us=True,
            cross_venue_max_age_seconds=10.0,
            clock_ms=lambda: clock_val["ts_ms"],
            mono_clock=lambda: clock_val["mono"],
        )

        cand = _make_pm_us_candidate()
        m_atl = match_kalshi_to_polymarket_us("KXNBAGAME-26DEC27ATLSAS-ATL", [cand])
        m_sas = match_kalshi_to_polymarket_us("KXNBAGAME-26DEC27ATLSAS-SAS", [cand])
        assert m_atl is not None and m_sas is not None
        recorder.attach_polymarket_us_match(m_atl)
        recorder.attach_polymarket_us_match(m_sas)

        # Feed Kalshi snapshots for BOTH sides of the game:
        # ATL: YES bid=31, NO bid=67 -> YES ask=33 (mid=32)
        await recorder.handle_kalshi_message(
            {
                "type": "orderbook_snapshot",
                "msg": {
                    "market_ticker": "KXNBAGAME-26DEC27ATLSAS-ATL",
                    "yes": [[31, 10]],
                    "no": [[67, 12]],
                },
            }
        )
        # SAS: YES bid=66, NO bid=32 -> YES ask=68 (mid=67)
        await recorder.handle_kalshi_message(
            {
                "type": "orderbook_snapshot",
                "msg": {
                    "market_ticker": "KXNBAGAME-26DEC27ATLSAS-SAS",
                    "yes": [[66, 15]],
                    "no": [[32, 14]],
                },
            }
        )
        assert recorder.stats.rows_recorded["cross_venue"] == 0  # PM-US book not yet populated

        # Feed Polymarket US marketData (ATL=long=38.0/38.2 -> SAS=short=61.8/62.0):
        # Creates a +1.5c+ pure taker arb on BOTH ATL (buy K@33 / sell PM@38.0) and SAS (buy PM@62.0 / sell K@66)!
        clock_val["ts_ms"] += 1000
        clock_val["mono"] += 1.0
        with caplog.at_level("INFO", logger="MarketDataRecorder"):
            recorder.handle_polymarket_us_ws_message(
                {
                    "marketData": {
                        "marketSlug": "aec-nba-atl-sa-2026-12-27-v2",
                        "bids": [{"px": {"value": "0.380"}, "qty": "40"}],
                        "offers": [{"px": {"value": "0.382"}, "qty": "35"}],
                    }
                }
            )

        assert recorder.stats.rows_recorded["cross_venue"] == 2
        assert any("[CROSS-VENUE EDGE]" in rec.message for rec in caplog.records)

        # Per-side freshness guard: advance 15s and refresh BOTH Kalshi books so ONLY PM-US ask is stale!
        clock_val["ts_ms"] += 15000
        clock_val["mono"] += 15.0
        await recorder.handle_kalshi_message(
            {
                "type": "orderbook_snapshot",
                "msg": {
                    "market_ticker": "KXNBAGAME-26DEC27ATLSAS-ATL",
                    "yes": [[31, 10]],
                    "no": [[67, 12]],
                },
            }
        )
        await recorder.handle_kalshi_message(
            {
                "type": "orderbook_snapshot",
                "msg": {
                    "market_ticker": "KXNBAGAME-26DEC27ATLSAS-SAS",
                    "yes": [[66, 15]],
                    "no": [[32, 14]],
                },
            }
        )
        recorder.handle_polymarket_us_ws_message(
            {
                "marketData": {
                    "marketSlug": "aec-nba-atl-sa-2026-12-27-v2",
                    "bids": [{"px": {"value": "0.385"}, "qty": "20"}],
                }
            }
        )
        assert recorder.stats.rows_recorded["cross_venue"] == 2  # stale PM-US ask still blocks even with fresh Kalshi!

        # Once the PM-US ask refreshes too, recording resumes for both paired tickers
        recorder.handle_polymarket_us_ws_message(
            {
                "marketData": {
                    "marketSlug": "aec-nba-atl-sa-2026-12-27-v2",
                    "offers": [{"px": {"value": "0.387"}, "qty": "25"}],
                }
            }
        )
        assert recorder.stats.rows_recorded["cross_venue"] == 4

        recorder.writer.flush_all(raise_on_error=True)

        # Verify offline analyzer reads and summarizes the flushed JSONL partition cleanly
        rows = load_cross_venue_rows(tmp_path)
        assert len(rows) == 4
        by_ticker = {r["kalshi_ticker"]: r for r in rows[:2]}
        assert by_ticker["KXNBAGAME-26DEC27ATLSAS-ATL"]["target_is_long"] is True
        assert by_ticker["KXNBAGAME-26DEC27ATLSAS-ATL"]["pm_bid"] == pytest.approx(38.0)
        assert by_ticker["KXNBAGAME-26DEC27ATLSAS-ATL"]["best_taker_arb_net"] > 1.0

        assert by_ticker["KXNBAGAME-26DEC27ATLSAS-SAS"]["target_is_long"] is False
        assert by_ticker["KXNBAGAME-26DEC27ATLSAS-SAS"]["pm_ask"] == pytest.approx(62.0)
        assert by_ticker["KXNBAGAME-26DEC27ATLSAS-SAS"]["best_taker_arb_net"] > 0.5

        summary = summarize_rows(rows)
        assert summary["total_snapshots"] == 4
        assert summary["overall"]["pure_taker_arb"]["pos_count"] == 4
        report = format_report(summary)
        assert "Kalshi <-> Polymarket US Cross-Venue Shadow Report" in report
        assert "KXNBAGAME-26DEC27ATLSAS-ATL" in report
        assert "KXNBAGAME-26DEC27ATLSAS-SAS" in report

    def test_cli_flag_and_docker_compose_wiring(self):
        args = parse_recorder_args(["--include-polymarket-us", "--format", "jsonl"])
        assert args.include_polymarket_us is True

        compose_text = (pathlib.Path(__file__).resolve().parents[3] / "docker-compose.yml").read_text()
        assert "--include-polymarket-us" in compose_text
        assert "POLYMARKET_US_GATEWAY_BASE_URL" in compose_text

    @pytest.mark.asyncio
    async def test_recorder_run_polymarket_us_lifecycle_seeds_book_subscribes_and_stops_cleanly(self, tmp_path):
        import asyncio

        slug = "aec-nba-atl-sa-2026-12-27-v2"
        ticker = "KXNBAGAME-26DEC27ATLSAS-ATL"
        # Freeze both recorder & discovery time inside the fixture's valid window (2026-12-27 15:00 UTC)
        frozen_ts_ms = int(datetime.datetime(2026, 12, 27, 15, 0, tzinfo=datetime.timezone.utc).timestamp() * 1000)
        clock_val = {"ts_ms": frozen_ts_ms, "mono": 500.0}

        pm_client = MagicMock()
        pm_client.list_events.return_value = [
            {
                "slug": "nba-atl-sa",
                "title": "Hawks vs Spurs",
                "endDate": "2026-12-28T03:00:00Z",
                "markets": [
                    {
                        "slug": slug,
                        "question": "Hawks vs Spurs",
                        "active": True,
                        "closed": False,
                        "sportsMarketTypeV2": "SPORTS_MARKET_TYPE_MONEYLINE",
                        "gameStartTime": "2026-12-28T00:00:00Z",
                        "endDate": "2027-01-11T00:00:00Z",
                        "orderPriceMinTickSize": 0.001,
                        "feeCoefficient": 0.11,
                        "marketSides": [
                            {"description": "Hawks", "long": True, "team": {"name": "Atlanta Hawks", "displayAbbreviation": "ATL"}},
                            {"description": "Spurs", "long": False, "team": {"name": "San Antonio Spurs", "displayAbbreviation": "SAS"}},
                        ],
                    }
                ],
            }
        ]
        pm_client.get_orderbook.return_value = NormalizedOrderbook(
            venue="polymarket_us",
            market_id=slug,
            bids=[NormalizedBookLevel(price_dollars=Decimal("0.380"), quantity=Decimal("30"))],
            asks=[NormalizedBookLevel(price_dollars=Decimal("0.382"), quantity=Decimal("25"))],
        )

        class _StubPMWS:
            def __init__(self):
                self.handlers = []
                self.subs = []
                self.stopped = False
                self._stop_requested = False

            def add_message_handler(self, fn):
                self.handlers.append(fn)

            def register_subscription(self, sub_type, slugs):
                self.subs.append((sub_type, list(slugs)))

            async def run(self):
                while not self._stop_requested:
                    await asyncio.sleep(0.02)

            async def stop(self):
                self._stop_requested = True
                self.stopped = True

        class _StubKalshiWS:
            def __init__(self):
                self.handlers = []

            def add_message_handler(self, fn):
                self.handlers.append(fn)

            async def subscribe(self, channels, tickers=None):
                pass

            async def connect(self):
                for h in self.handlers:
                    await h(
                        {
                            "type": "orderbook_snapshot",
                            "msg": {
                                "market_ticker": ticker,
                                "yes": [[33, 10]],
                                "no": [[65, 10]],
                            },
                        }
                    )
                await asyncio.sleep(5.0)

        pm_ws = _StubPMWS()
        kalshi_ws = _StubKalshiWS()
        recorder = MarketDataRecorder(
            tickers=[ticker],
            output_dir=tmp_path,
            output_format="jsonl",
            flush_rows=50,
            include_polymarket=False,
            include_polymarket_us=True,
            ws_client=kalshi_ws,
            pm_us_client=pm_client,
            pm_us_ws=pm_ws,
            clock_ms=lambda: clock_val["ts_ms"],
            mono_clock=lambda: clock_val["mono"],
        )

        stats = await recorder.run(duration_seconds=0.15)
        assert pm_ws.stopped is True
        assert ("SUBSCRIPTION_TYPE_MARKET_DATA", [slug]) in pm_ws.subs
        assert stats.rows_flushed["cross_venue"] >= 1
        flushed = load_cross_venue_rows(tmp_path)
        assert len(flushed) >= 1
        assert flushed[0]["kalshi_ticker"] == ticker
        assert flushed[0]["pm_slug"] == slug

    def test_pm_us_subcent_fee_is_not_clamped_to_kalshi_domain(self):
        from data.cross_venue_shadow import _kalshi_fee_cents, _pm_us_fee_cents

        # Sub-cent Polymarket US prices (0.1c and 99.9c) use exact quadratic formula: 0.0695 * 0.1 * 99.9 / 100 = 0.0069c
        assert _pm_us_fee_cents(0.1, DEFAULT_PM_US_API_TAKER_FEE_RATE) == pytest.approx(0.0069, abs=1e-4)
        assert _pm_us_fee_cents(99.9, DEFAULT_PM_US_API_TAKER_FEE_RATE) == pytest.approx(0.0069, abs=1e-4)
        # Kalshi fee helper preserves [1, 99] clamping separately
        assert _kalshi_fee_cents(0.1, DEFAULT_KALSHI_FEE_RATE) == pytest.approx(0.0693, abs=1e-4)

    def test_analyzer_reports_missing_pyarrow_and_corrupt_files_instead_of_silently_skipping(
        self, tmp_path, monkeypatch, capsys
    ):
        import builtins
        from scripts.analyze_cross_venue_spreads import main as analyzer_main

        part_dir = tmp_path / "date=2026-12-27" / "stream=cross_venue"
        part_dir.mkdir(parents=True)
        bad_parquet = part_dir / "part-1.parquet"
        bad_parquet.write_bytes(b"not-a-valid-parquet-file")

        # 1. Simulate missing pyarrow -> must raise RuntimeError naming the file and exit 1
        real_import = builtins.__import__

        def _block_pyarrow(name, *args, **kwargs):
            if name == "pyarrow" or name.startswith("pyarrow."):
                raise ImportError("No module named 'pyarrow'")
            return real_import(name, *args, **kwargs)

        monkeypatch.setattr(builtins, "__import__", _block_pyarrow)
        with pytest.raises(RuntimeError, match="pyarrow is not installed"):
            load_cross_venue_rows(tmp_path)

        exit_code = analyzer_main(["--data-dir", str(tmp_path)])
        assert exit_code == 1
        err_out = capsys.readouterr().err
        assert str(bad_parquet) in err_out
        assert "pyarrow" in err_out

        # 2. Restore real import; corrupt JSONL partition also fails explicitly with file path
        monkeypatch.setattr(builtins, "__import__", real_import)
        bad_parquet.unlink()
        bad_jsonl = part_dir / "part-2.jsonl"
        bad_jsonl.write_text("{corrupt json\n", encoding="utf-8")
        with pytest.raises(RuntimeError, match="Corrupt JSONL"):
            load_cross_venue_rows(tmp_path)
        assert analyzer_main(["--data-dir", str(tmp_path)]) == 1

    def test_importing_recorder_does_not_transitively_load_polymarket_us_client(self):
        import subprocess
        import sys

        proc = subprocess.run(
            [
                sys.executable,
                "-c",
                "import sys, backtest.recorder; print('execution.polymarket_us_client' in sys.modules)",
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        assert proc.stdout.strip() == "False"
