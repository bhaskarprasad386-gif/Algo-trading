"""Regression tests for real canonical records and causal live strategy inputs."""
from dataclasses import replace
from unittest import TestCase
from unittest.mock import patch

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.normalizer import AngelOneTickNormalizer
from app.market_data.registry import InstrumentDescriptor
from app.scanner import early_impulse_signal_runner as runner_module
from app.scanner.early_impulse_engine import evaluate_market_features
from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner, _aligned_impact_window
from app.scanner.early_impulse_signal_store import EarlyImpulseSignalStore
from app.scanner.early_impulse_synchronized_snapshot import TimedQuote


class ConsolidatedIntegrityTests(TestCase):
    def test_normalized_contract_retains_trusted_expiry_family(self):
        key = InstrumentKey("NFO", "NFO", "123")
        descriptor = InstrumentDescriptor(
            key, "NIFTYCE", "option", "NFO", "NFO", "2026-12-10", 26000, "CE",
            underlying="NIFTY", expiry_type="WEEKLY",
        )
        record = AngelOneTickNormalizer().normalize(
            descriptor, {"token": "123", "last_traded_price": 10000, "expiry_type": "MONTHLY"}
        )
        self.assertEqual(record.expiry_type, "WEEKLY")
        self.assertEqual(record.as_dict()["expiry_type"], "WEEKLY")
        self.assertIsNone(MarketDataRecord(
            InstrumentKey("NSE", "NSE", "1"), "INDEX", InstrumentType.INDEX, 1
        ).expiry_type)

    def test_aligned_volume_accumulates_skipped_ticks_and_never_bridges_reset(self):
        def quote(ts, volume, segment=1):
            return TimedQuote("future", ts, 100 + ts, cumulative_volume=volume,
                              volume_segment=segment)
        quotes = [quote(1, 100), quote(2, 140), quote(3, 220)]
        self.assertEqual(_aligned_impact_window(quotes), ([101, 102, 103], [0, 40, 80]))
        reset = quotes + [quote(4, 300, 2), quote(5, 350, 2)]
        self.assertEqual(_aligned_impact_window(reset), ([], []))
        self.assertEqual(_aligned_impact_window(reset + [quote(6, 380, 2)]),
                         ([104, 105, 106], [0, 50, 30]))
        self.assertEqual(_aligned_impact_window(quotes + [quote(4, None)]), ([], []))

    def test_real_live_frames_use_futures_depth_and_causal_auction(self):
        runner = EarlyImpulseLiveRunner()
        roles = {
            "NSE:NSE:1": "spot", "NFO:NFO:2": "future", "NSE:NSE:3": "cross",
        }
        runner.configure_roles(roles)
        runner.enable()
        runner.on_session("LIVE", 7, feed_ready=True, connected=True)
        runner.set_consumer_generation(3)
        runner.set_option_underlying("NIFTY")
        wall = 1_800_000_000_000_000_000
        mono = 10_000_000_000
        # Receive clocks are controlled, but records and all strategy engines
        # are real, not synthetic evaluation-result mocks.
        result = None
        with patch.object(runner_module, "monotonic_ns", side_effect=lambda: mono), \
             patch.object(runner_module, "time_ns", side_effect=lambda: wall):
            # Send spot and cross first, then future at the throttle boundary.
            # Every role advances before each evaluated frame.
            runner._last_eval_ns = mono
            for i, spot in enumerate([100, 101, 99, 102, 100]):
                for j, (key, role) in enumerate(roles.items()):
                    mono += 1_000_000 if j < 2 else 100_000_000
                    wall += 1_000_000 if j < 2 else 100_000_000
                    # Role order is spot/future/cross; every frame is complete
                    # on cross, so control throttle on each incoming record.
                    if j < 2:
                        runner._last_eval_ns = mono
                    price = spot + 10 if role == "future" else spot
                    record = MarketDataRecord(
                        InstrumentKey(*key.split(":")), role,
                        InstrumentType.FUTURE if role == "future" else InstrumentType.INDEX,
                        wall, exchange_timestamp_ns=wall, received_at_monotonic_ns=mono,
                        ltp=price, bid=price - .01 if role == "future" else None,
                        ask=price + .01 if role == "future" else None,
                        bid_qty=1000 if role == "future" else None,
                        ask_qty=100 if role == "future" else None,
                        volume=100 + i * 40 if role == "future" else None,
                    )
                    candidate = runner.on_tick(record, 7, True, mono, consumer_generation=3)
                    if candidate is not None:
                        result = candidate
            self.assertIsNotNone(result)
            features = result["features"]
            self.assertTrue(features["depth_valid"])
            self.assertTrue(features["volume_series_valid"])
            self.assertEqual(features["impact_total_volume"], 160)
            self.assertEqual(features["auction_reference_high"], 101)
            self.assertEqual(features["auction_reference_low"], 99)
            self.assertEqual(features["auction_rejection_direction"], "SELL")
            self.assertAlmostEqual(features["spread_pct"], .02 / 110 * 100, places=5)
            self.assertTrue(runner.snapshot()["core_frame_ready"])
            mono += 3_000_000_000
            wall += 3_000_000_000
            stale = runner.snapshot()
            self.assertFalse(stale["core_frame_ready"])
            self.assertIsNone(stale["last_result"])

    def test_live_generation_rejects_old_source_and_exchange_reordering(self):
        runner = EarlyImpulseLiveRunner()
        runner.configure_roles({"NSE:NSE:1": "spot", "NFO:NFO:2": "future", "NSE:NSE:3": "cross"})
        runner.enable()
        runner.on_session("LIVE", 7, feed_ready=True, connected=True)
        runner.set_consumer_generation(3)
        mono, wall = 10_000_000_000, 1_800_000_000_000_000_000
        record = MarketDataRecord(InstrumentKey("NSE", "NSE", "1"), "NIFTY",
                                  InstrumentType.INDEX, wall, exchange_timestamp_ns=wall, ltp=100)
        with patch.object(runner_module, "monotonic_ns", side_effect=lambda: mono), \
             patch.object(runner_module, "time_ns", side_effect=lambda: wall):
            runner.on_tick(replace(record, exchange_timestamp_ns=wall-3_000_000_000), 7, True, mono, 3)
            self.assertEqual(runner._history, {})
            runner.on_tick(record, 7, True, mono, 3)
            mono += 100_000_000
            runner.on_tick(replace(record, exchange_timestamp_ns=wall-1), 7, True, mono, 3)
            self.assertEqual(len(runner._history["NSE:NSE:1"]), 1)

    def test_opposing_engine_is_excluded_and_auction_requires_reentry(self):
        base = {
            "prices": [100, 101, 99, 102, 100],
            "execution_prices": [100, 101, 102, 103, 104],
            "impact_prices": [100, 101, 102, 103, 104],
            "volumes": [0, 10, 10, 10, 10],
            "bid_qty": 1000, "ask_qty": 100, "bid": 103.99, "ask": 104.01,
            "quote_reference_price": 104, "cross_prices": [100, 101, 102],
            "reference_high": 101, "reference_low": 99,
            "feed_ready": True, "quote_age_seconds": .1,
        }
        result = evaluate_market_features(base)
        self.assertEqual(result["direction"], "BUY")
        self.assertGreater(result["features"]["raw_engine_confidences"]["failed_auction"], 0)
        self.assertEqual(result["components"]["failed_auction"], 0)
        opposite_break = evaluate_market_features({**base, "prices": [100, 101, 99, 102, 98]})
        self.assertEqual(opposite_break["features"]["auction_rejection_direction"], "NEUTRAL")

    def test_delayed_bad_refresh_does_not_retire_newer_pair_or_expand_diagnostics(self):
        runner = EarlyImpulseLiveRunner()
        runner.configure_roles({"NSE:NSE:1": "spot", "NFO:NFO:2": "future", "NSE:NSE:3": "cross"})
        runner.enable()
        runner.on_session("LIVE", 7, feed_ready=True, connected=True)
        runner.set_consumer_generation(3)
        runner.set_option_underlying("NIFTY")
        selection = dict(underlying="NIFTY", strike=26000, expiry="2026-12-10", expiry_type="WEEKLY", ce_key="ce", pe_key="pe")
        runner.set_option_pair_selection(selection)
        mono, wall = 10_000_000_000, 1_800_000_000_000_000_000
        with patch.object(runner_module, "monotonic_ns", return_value=mono), \
             patch.object(runner_module, "time_ns", return_value=wall):
            q = dict(underlying="NIFTY", strike=26000, expiry="2026-12-10", expiry_type="WEEKLY",
                     feed_epoch=7, consumer_generation=3, ltp=100, bid=99.9, ask=100.1,
                     bid_qty=10, ask_qty=10, received_at_monotonic_ns=mono, exchange_timestamp_ns=wall)
            runner.on_option_quote({**q, "key": "ce", "option_type": "CE"}, 7)
            runner.on_option_quote({**q, "key": "pe", "option_type": "PE"}, 7)
            runner.on_option_quote({**q, "key": "ce", "option_type": "CE", "ltp": 0,
                                    "received_at_monotonic_ns": mono - 3_000_000_000}, 7)
            self.assertTrue(runner.snapshot()["option_pair_ready"])
            for i in range(50):
                runner.on_option_quote({**q, "key": str(i), "consumer_generation": 2}, 7)
            self.assertLessEqual(len(runner._option_invalidation_reasons), 2)

    def test_signal_snapshot_cannot_mutate_history(self):
        store = EarlyImpulseSignalStore()
        signal = dict(underlying="NIFTY", direction="BUY", score=85, features={"gates": [True]})
        self.assertTrue(store.publish(signal, now=10))
        signal["features"]["gates"][0] = False
        history = store.snapshot(now=10)
        history["signals"][0]["features"]["gates"][0] = False
        self.assertEqual(store.snapshot(now=10)["signals"][0]["features"]["gates"], [True])
