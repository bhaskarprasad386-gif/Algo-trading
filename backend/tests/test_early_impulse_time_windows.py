"""Elapsed-time and causal replay contracts; deterministic clocks, real engines."""
from dataclasses import replace
from unittest import TestCase

from app.backtesting.early_impulse_replay import replay_early_impulse
from app.backtesting.historical_catalog import HistoricalRecord
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.scanner.early_impulse_engine import _evaluate_market_impact_engine
from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner
from app.scanner.early_impulse_time_windows import MAX_ALIGNED_FRAMES, NS

ROLES = {"NSE:NSE:1": "spot", "NFO:NFO:2": "future", "NSE:NSE:3": "cross"}
WALL = 1_800_000_000 * NS
MONO = 10 * NS


def records(seconds, *, interval_ns=100_000_000):
    """One fixed contract segment with actual distinct spot/future/cross clocks."""
    for i in range(int(seconds * NS / interval_ns) + 1):
        t = i * interval_ns / NS
        # Produce a causal bullish setup with a pullback from the primary
        # range high, independently increasing futures and cross index.
        spot = 100 + (min(t, 24) / 24 if t <= 24 else .7 + (t - 30) * .005)
        for j, (key, role) in enumerate(ROLES.items()):
            received = MONO + i * interval_ns + j * 1_000_000
            wall = WALL + received - MONO
            price = spot if role == "spot" else 110 + t * .1 if role == "future" else 200 + t * .15
            yield MarketDataRecord(
                InstrumentKey(*key.split(":")), role,
                InstrumentType.FUTURE if role == "future" else InstrumentType.INDEX,
                wall, exchange_timestamp_ns=wall, received_at_monotonic_ns=received,
                received_at_wall_ns=wall, underlying="BANKNIFTY" if role == "cross" else "NIFTY",
                expiry="2026-12-31" if role == "future" else None,
                ltp=price, bid=price-.01 if role == "future" else None,
                ask=price+.01 if role == "future" else None,
                bid_qty=1000 if role == "future" else None, ask_qty=1 if role == "future" else None,
                volume=100 + int(t * 5) if role == "future" else None,
            )


def historical(events):
    for seq, r in enumerate(events, 1):
        yield HistoricalRecord("shared-index-runner", r.instrument.value, "tick",
                               r.timestamp_ns, r.as_dict(), seq)


class WindowTests(TestCase):
    def setUp(self):
        self.mono, self.wall = MONO, WALL
        self.runner = EarlyImpulseLiveRunner(elapsed_time_windows=True,
            monotonic_clock=lambda: self.mono, wall_clock=lambda: self.wall)
        self.runner.configure_roles(ROLES)
        self.runner.set_option_underlying("NIFTY")
        self.runner.on_session("LIVE", 1, True, True)
        self.runner.set_consumer_generation(1)
        self.runner.enable()

    def deliver(self, r, *, publish=True):
        self.mono, self.wall = r.received_at_monotonic_ns, r.received_at_wall_ns
        return self.runner.on_tick(r, 1, True, self.mono, 1, publish=publish)

    def test_horizons_depend_on_elapsed_time_not_samples_and_memory_is_bounded(self):
        first_eval = None
        for r in records(185):
            result = self.deliver(r)
            if result is not None and first_eval is None:
                first_eval = (self.mono - MONO) / NS
            if self.mono - MONO < 30 * NS:
                self.assertIsNone(result)
        self.assertIsNotNone(first_eval)
        self.assertGreaterEqual(first_eval, 30)
        self.assertLess(first_eval, 31)
        snapshot = self.runner.snapshot()
        self.assertTrue(all(w["ready"] for w in snapshot["time_windows"].values()))
        self.assertGreater(snapshot["aligned_history_size"], 120)
        self.assertLessEqual(snapshot["aligned_history_size"], MAX_ALIGNED_FRAMES)
        for horizon, window in snapshot["time_windows"].items():
            self.assertGreaterEqual(window["span_seconds"], int(horizon))
            self.assertLessEqual(window["span_seconds"], int(horizon) + 2)

    def test_slower_cadence_matures_only_after_actual_30s(self):
        first = None
        for r in records(32, interval_ns=500_000_000):
            result = self.deliver(r)
            if result is not None and first is None:
                first = self.mono-MONO
        self.assertGreaterEqual(first, 30*NS)
        self.assertLess(first, 32*NS)
        self.assertTrue(self.runner.snapshot()["time_windows"]["30"]["ready"])

    def test_gap_epoch_and_stale_snapshot_retire_history(self):
        for r in records(32, interval_ns=500_000_000):
            self.deliver(r)
        self.assertTrue(self.runner.snapshot()["time_windows"]["30"]["ready"])
        self.mono += 3*NS
        self.wall += 3*NS
        self.assertFalse(self.runner.snapshot()["time_windows"]["30"]["ready"])
        self.assertIsNone(self.runner.snapshot()["last_result"])
        for r in records(2, interval_ns=500_000_000):
            self.deliver(replace(r, received_at_monotonic_ns=r.received_at_monotonic_ns+36*NS,
                received_at_wall_ns=r.received_at_wall_ns+36*NS, exchange_timestamp_ns=r.exchange_timestamp_ns+36*NS))
        self.assertFalse(self.runner.snapshot()["time_windows"]["30"]["ready"])
        self.assertLess(self.runner.snapshot()["aligned_history_size"], 10)
        self.runner.set_consumer_generation(2)
        self.assertEqual(self.runner.snapshot()["aligned_history_size"], 0)

    def test_commit_rejects_candidate_that_expires_after_evaluation(self):
        candidate = None
        for r in records(32, interval_ns=500_000_000):
            result = self.deliver(r, publish=False)
            if result and result["eligible"]:
                candidate = result
                break
        self.assertIsNotNone(candidate)
        self.mono += 3*NS
        self.wall += 3*NS
        self.assertFalse(self.runner.commit_candidate(candidate))
        self.assertEqual(self.runner.store.snapshot(now=self.mono/NS)["signal_count"], 0)

    def test_impact_uses_rate_not_packet_count(self):
        a = _evaluate_market_impact_engine([100, 100.005, 100.01], True, [0, 5000, 5000], 30)
        b = _evaluate_market_impact_engine([100, 100.002, 100.004, 100.006, 100.008, 100.01], True,
                                           [0, 2000, 2000, 2000, 2000, 2000], 30)
        self.assertEqual(a, b)
        self.assertLess(a[-1], 1)


class ReplayTests(TestCase):
    def run_replay(self, rows):
        return replay_early_impulse(rows, roles=ROLES, underlying="NIFTY", dataset_kind="synthetic")

    def test_streaming_replay_is_deterministic_with_real_engine_signals_and_censoring(self):
        def run():
            return self.run_replay(historical(records(215, interval_ns=500_000_000)))
        first = run()
        self.assertEqual(first, run())
        self.assertFalse(first["live_accuracy_verified"])
        self.assertGreater(first["counts"].get("admitted_signals", 0), 0)
        for h, value in first["horizons"].items():
            self.assertEqual(value["evaluated"]+value["censored"], first["counts"]["admitted_signals"])
            self.assertGreater(value["evaluated"], 0, h)
        self.assertGreater(first["horizons"]["180"]["evaluated"], 0)
        # One active impulse can legitimately leave no unresolved outcomes
        # at the end of a long monotonic segment. Exercise censoring on a
        # separate real-engine prefix, not by requiring duplicate entries.
        prefix = self.run_replay(historical(records(36, interval_ns=500_000_000)))
        self.assertGreater(prefix["counts"]["admitted_signals"], 0)
        self.assertEqual(prefix["horizons"]["180"]["censored"], prefix["counts"]["admitted_signals"])
        self.assertEqual(prefix["horizons"]["180"]["evaluated"], 0)

    def test_provider_transition_is_local_generation_and_rejects_retired_session(self):
        events = []
        for i, r in enumerate(records(215, interval_ns=500_000_000)):
            role = ROLES[r.instrument.value]
            elapsed = (r.received_at_monotonic_ns - MONO) / NS
            session = "a"
            if role == "future" and elapsed >= 40:
                session = "a" if 42 <= elapsed < 42.5 else "b"
            events.append(replace(r, provider_session_id=session, provider_sequence_number=i+1))
        result = self.run_replay(historical(events))
        counts = result["counts"]
        self.assertEqual(counts["provider_session_changes"], 1)
        self.assertEqual(counts["role_future_provider_session_changes"], 1)
        self.assertEqual(counts["provider_session_rejections"], 1)
        self.assertEqual(counts["role_future_provider_session_rejections"], 1)
        self.assertEqual(counts["role_spot_stale_records"], 0)
        self.assertGreater(counts["role_spot_fresh_records"], 0)

    def test_first_new_session_stale_or_missing_source_censors_pending_and_rejects_retired(self):
        for missing in (False, True):
            with self.subTest(missing=missing):
                events=[]
                for i,r in enumerate(records(215,interval_ns=500_000_000)):
                    role=ROLES[r.instrument.value]
                    elapsed=(r.received_at_monotonic_ns-MONO)/NS
                    session="a"
                    if role=="future" and elapsed>=40:
                        session="a" if 40.5<=elapsed<41 else "b"
                        if 40<=elapsed<40.5:
                            r=replace(r,exchange_timestamp_ns=None if missing else r.exchange_timestamp_ns-3*NS)
                    events.append(replace(r,provider_session_id=session,provider_sequence_number=i+1))
                result=self.run_replay(historical(events))
                counts=result["counts"]
                self.assertEqual(counts["role_future_provider_session_changes"],1)
                self.assertEqual(counts["role_future_session_changes_on_invalid_source"],1)
                self.assertEqual(counts["role_future_provider_session_rejections"],1)
                self.assertEqual(counts["role_future_exchange_missing_records" if missing else "role_future_exchange_lag_records"],1)
                self.assertGreater(result["horizons"]["30"]["censored"],0)

    def test_role_diagnostics_distinguish_stale_core_and_unselected_records(self):
        rows = list(historical(records(2, interval_ns=500_000_000)))
        # A stale role quote is reported separately from aggregate stream staleness.
        row = rows[0]
        payload = {**row.payload, "exchange_timestamp_ns":row.payload["received_at_wall_ns"]-3*NS}
        rows[0] = replace(row, payload=payload)
        result = self.run_replay(rows)["counts"]
        self.assertEqual(result["role_spot_stale_records"], 1)
        self.assertEqual(result["role_spot_exchange_lag_records"], 1)
        self.assertEqual(result["role_spot_source_lag_at_ingress"], 1)
        self.assertEqual(result["role_spot_receive_outside_records"], 0)
        self.assertEqual(result["role_future_stale_records"], 0)
        self.assertEqual(result["role_cross_stale_records"], 0)
        self.assertGreater(result["evaluations"], 0)
        self.assertEqual(result["evaluations"], self.run_replay(list(historical(records(2, interval_ns=500_000_000))))["counts"]["evaluations"])

    def test_confirmation_suppresses_premature_entries_without_dropping_calculations(self):
        rows = list(historical(records(32, interval_ns=500_000_000)))
        guarded = self.run_replay(rows)
        legacy = replay_early_impulse(rows, roles=ROLES, underlying="NIFTY",
                                     dataset_kind="synthetic", impulse_lifecycle=False)
        self.assertEqual(guarded["counts"]["evaluations"], legacy["counts"]["evaluations"])
        self.assertEqual(guarded["counts"]["eligible_candidates"], legacy["counts"]["eligible_candidates"])
        self.assertGreater(legacy["counts"]["admitted_signals"], 0)
        self.assertEqual(guarded["counts"]["admitted_signals"], 0)
        self.assertGreater(guarded["impulse_lifecycle"]["suppressed_evaluations"], 0)

    def test_short_replay_reports_no_accuracy_without_future_evidence(self):
        result = self.run_replay(historical(records(36, interval_ns=500_000_000)))
        self.assertGreater(result["counts"].get("admitted_signals", 0), 0)
        for stats in result["horizons"].values():
            self.assertEqual(stats["evaluated"], 0)
            self.assertEqual(stats["censored"], result["counts"]["admitted_signals"])
            self.assertIsNone(stats["directional_hit_rate"])

    def test_sequence_gap_restarts_window_and_censors_pending(self):
        rows = list(historical(records(65, interval_ns=500_000_000)))
        cut = 210
        result = self.run_replay([*rows[:cut], *[replace(r, sequence=r.sequence+1) for r in rows[cut:]]])
        self.assertEqual(result["counts"]["sequence_gaps"], 1)
        self.assertEqual(result["horizons"]["30"]["evaluated"], 0)

    def test_unordered_or_missing_sequence_fails_closed(self):
        rows = list(historical(records(1)))
        with self.assertRaises(ValueError):
            self.run_replay([rows[1], rows[0]])
        with self.assertRaises(ValueError):
            self.run_replay([replace(rows[0], sequence=None)])

    def test_recorded_cli_reads_sqlite_without_mutating_it(self):
        import contextlib
        import io
        import json
        import sqlite3
        import sys
        import tempfile
        from pathlib import Path
        from unittest.mock import patch
        from app.backtesting.early_impulse_replay import main

        with tempfile.TemporaryDirectory() as temp:
            db = Path(temp) / "copy.sqlite"
            with sqlite3.connect(db) as connection:
                connection.execute("CREATE TABLE data_catalog (source, instrument, timeframe, timestamp_ns, payload_json, sequence)")
                connection.executemany("INSERT INTO data_catalog VALUES (?, ?, ?, ?, ?, ?)", (
                    (r.source, r.instrument, r.timeframe, r.timestamp_ns, json.dumps(r.payload), r.sequence)
                    for r in historical(records(32, interval_ns=500_000_000))
                ))
            original = db.read_bytes()
            stdout = io.StringIO()
            args = ["replay", "--journal", str(db), "--start-sequence", "1", "--end-sequence", "195",
                    "--roles", json.dumps(ROLES), "--underlying", "NIFTY", "--dataset-kind", "synthetic"]
            with patch.object(sys, "argv", args), contextlib.redirect_stdout(stdout):
                main()
            self.assertEqual(db.read_bytes(), original)
            output = json.loads(stdout.getvalue())
            self.assertEqual(output["counts"]["records"], 195)
            self.assertFalse(output["live_accuracy_verified"])


class LatestAvailablePolicyTests(TestCase):
    def make_runner(self):
        self.mono, self.wall = MONO, WALL
        runner = EarlyImpulseLiveRunner(elapsed_time_windows=True, latest_available=True,
            monotonic_clock=lambda: self.mono, wall_clock=lambda: self.wall)
        runner.configure_roles(ROLES)
        runner.set_option_underlying("NIFTY")
        runner.on_session("LIVE", 1, True, True)
        runner.set_consumer_generation(1)
        runner.enable()
        return runner

    def test_score_invariant_under_clock_offsets_cadence_and_missing_source(self):
        events = list(records(35, interval_ns=500_000_000))
        def run(distort):
            runner = self.make_runner()
            values = []
            for i, r in enumerate(events):
                receive = r.received_at_monotonic_ns
                if distort:
                    receive = MONO + i * 17 * NS
                    r = replace(r, received_at_monotonic_ns=receive,
                        exchange_timestamp_ns=None if i % 3 == 0 else WALL + (500-i)*NS,
                        received_at_wall_ns=WALL + 1000*NS + i)
                self.mono = receive + (60*NS if distort else 0)
                self.wall = r.received_at_wall_ns
                value = runner.on_tick(r, 1, True, receive, 1, publish=False)
                if value:
                    values.append((value["score"], value["direction"], value["eligible"],
                                   value["components"], value["data_valid"]))
            return runner, values
        a, baseline = run(False)
        b, distorted = run(True)
        self.assertTrue(baseline)
        self.assertTrue(any(v[2] for v in baseline))
        self.assertEqual(baseline, distorted)
        self.assertEqual(a.snapshot()["history_sizes"], b.snapshot()["history_sizes"])

    def test_aged_candidate_still_commits_but_retired_generation_cannot(self):
        runner = self.make_runner()
        for r in records(35, interval_ns=500_000_000):
            self.mono, self.wall = r.received_at_monotonic_ns, r.received_at_wall_ns
            result = runner.on_tick(r, 1, True, self.mono, 1, publish=False)
            if result and result["eligible"]:
                break
        else:
            self.fail("fixture must provide a real candidate")
        self.mono += 600*NS
        self.wall += 600*NS
        self.assertTrue(runner.snapshot()["core_frame_ready"])
        self.assertTrue(runner.commit_candidate(result))
        runner.set_consumer_generation(2)
        self.assertFalse(runner.commit_candidate(result))
        self.assertIsNone(runner.snapshot()["last_result"])

    def test_history_bounded_by_observations_not_time(self):
        runner = self.make_runner()
        for r in records(70, interval_ns=500_000_000):
            self.mono, self.wall = r.received_at_monotonic_ns, r.received_at_wall_ns
            runner.on_tick(r, 1, True, self.mono, 1, publish=False)
        snapshot = runner.snapshot()
        self.assertEqual(set(snapshot["history_sizes"].values()), {120})
        self.assertEqual(snapshot["aligned_history_size"], 120)
        self.assertIsNone(snapshot["primary_window_seconds"])
