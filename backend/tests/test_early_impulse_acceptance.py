"""Immutable multi-segment replay evidence gate, real evaluator, synthetic data."""
import hashlib
import json
import sqlite3
from contextlib import closing
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from app.backtesting.early_impulse_acceptance import replay_manifest
from app.backtesting.historical_catalog import HistoricalRecord
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.scanner.early_impulse_time_windows import NS

# Self-contained fixture: CI uses pytest --import-mode=importlib, where test
# modules are not top-level imports. No dependency on another test module.
ROLES = {"NSE:NSE:1": "spot", "NFO:NFO:2": "future", "NSE:NSE:3": "cross"}
WALL = 1_800_000_000 * NS
MONO = 10 * NS


def records(seconds, *, interval_ns):
    for i in range(int(seconds * NS / interval_ns) + 1):
        t = i * interval_ns / NS
        spot = 100 + (min(t, 24) / 24 if t <= 24 else .7 + (t - 30) * .005)
        for j, (key, role) in enumerate(ROLES.items()):
            received = MONO + i * interval_ns + j * 1_000_000
            wall = WALL + received - MONO
            price = spot if role == "spot" else 110 + t * .1 if role == "future" else 200 + t * .15
            yield MarketDataRecord(
                InstrumentKey(*key.split(":")), role,
                InstrumentType.FUTURE if role == "future" else InstrumentType.INDEX,
                wall, exchange_timestamp_ns=wall, received_at_monotonic_ns=received,
                received_at_wall_ns=wall,
                underlying="BANKNIFTY" if role == "cross" else "NIFTY",
                expiry="2026-12-31" if role == "future" else None, ltp=price,
                bid=price-.01 if role == "future" else None,
                ask=price+.01 if role == "future" else None,
                bid_qty=1000 if role == "future" else None,
                ask_qty=1 if role == "future" else None,
                volume=100 + int(t * 5) if role == "future" else None,
            )


def historical(events):
    for seq, r in enumerate(events, 1):
        yield HistoricalRecord("shared-index-runner", r.instrument.value, "tick",
                               r.timestamp_ns, r.as_dict(), seq)



class ManifestTests(TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.directory = Path(self.tmp.name)

    def segment(self, name, underlying="NIFTY", seconds=215, with_pair=False):
        def events():
            for i, original in enumerate(records(seconds, interval_ns=500_000_000)):
                r = original if underlying == "NIFTY" else replace(
                    original, underlying="BANKNIFTY" if original.underlying == "NIFTY" else "NIFTY")
                if with_pair and ROLES[r.instrument.value] == "spot":
                    for side, key, offset in ((OptionType("CE"), "9", 2_000_000), (OptionType("PE"), "10", 1_000_000)):
                        yield replace(r, instrument=InstrumentKey("NFO","NFO",key),
                            symbol=side.value, instrument_type=InstrumentType.OPTION,
                            expiry="2026-12-31", expiry_type="WEEKLY", strike=100, option_type=side,
                            received_at_monotonic_ns=r.received_at_monotonic_ns-offset,
                            received_at_wall_ns=r.received_at_wall_ns-offset,
                            exchange_timestamp_ns=r.exchange_timestamp_ns-offset,
                            timestamp_ns=r.timestamp_ns-offset, ltp=10, bid=9.99, ask=10.01,
                            bid_qty=100, ask_qty=100, volume=100+i, oi=1000+i)
                yield r
        rows = list(historical(events()))
        path = self.directory / (name + ".sqlite")
        with closing(sqlite3.connect(path)) as db:
            db.execute("CREATE TABLE data_catalog (source TEXT, instrument TEXT, timeframe TEXT,"
                       " timestamp_ns INTEGER, payload_json TEXT, sequence INTEGER UNIQUE)")
            db.executemany("INSERT INTO data_catalog VALUES (?, ?, ?, ?, ?, ?)", [
                (r.source, r.instrument, r.timeframe, r.timestamp_ns, json.dumps(r.payload), r.sequence)
                for r in rows
            ])
            db.commit()
        segment = {"id": name, "journal": path.name, "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                   "underlying": underlying, "roles": ROLES.copy(), "start_sequence": 1,
                   "end_sequence": len(rows)}
        if with_pair:
            segment["option_pair"] = {"underlying":underlying, "strike":100, "expiry":"2026-12-31",
                                      "expiry_type":"WEEKLY", "ce_key":"NFO:NFO:9", "pe_key":"NFO:NFO:10"}
        return segment

    def report(self, *segments, kind="synthetic"):
        return replay_manifest({"dataset_kind": kind, "minimum_move_bps": 0, "segments": list(segments)},
                               directory=self.directory)

    def test_both_indices_real_engine_metrics_and_immutable_journal(self):
        n, b = self.segment("n"), self.segment("b", "BANKNIFTY")
        report = self.report(n, b)
        self.assertEqual(report["evidence_status"], "SYNTHETIC_ONLY")
        self.assertEqual(report["comparable_profiles_with_evaluated_outcomes"], ["CORE_ONLY"])
        for segment in (n, b):
            result = report["profiles"][segment["underlying"]+":CORE_ONLY"]
            self.assertGreater(result["admitted_signals"], 0)
            for h in ("30", "60", "180"):
                v = result["horizons"][h]
                self.assertGreater(v["evaluated"], 0)
                self.assertEqual(v["censored"]+v["evaluated"], result["admitted_signals"])
                self.assertIsNotNone(v["descriptive_wilson_95"])
            path = self.directory / segment["journal"]
            self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), segment["sha256"])
        self.assertEqual(len(list(self.directory.iterdir())), 2)
        self.assertFalse(report["live_accuracy_verified"])
        self.assertFalse(report["calibration_accepted"])

    def test_recorded_label_is_not_calibration(self):
        n, b = self.segment("n"), self.segment("b", "BANKNIFTY")
        report = self.report(n, b, kind="recorded")
        self.assertEqual(report["evidence_status"], "RECORDED_EVIDENCE_FOR_REVIEW")
        self.assertFalse(report["live_accuracy_verified"])
        self.assertFalse(report["calibration_accepted"])

    def test_short_segment_censors_and_missing_comparable_profiles(self):
        # Allow the new distinct-spot confirmation to complete, but stop
        # before the first 30s outcome can mature. Keep nonzero censor checks.
        n = self.segment("n", seconds=36)
        report = self.report(n, kind="recorded")
        self.assertEqual(report["evidence_status"], "INSUFFICIENT_COMPARABLE_OUTCOMES")
        for v in report["profiles"]["NIFTY:CORE_ONLY"]["horizons"].values():
            self.assertEqual(v["evaluated"], 0)
            self.assertGreater(v["censored"], 0)
            self.assertIsNone(v["directional_hit_rate"])
            self.assertIsNone(v["descriptive_wilson_95"])

    def test_digest_sidecar_boundary_and_overlap_fail_closed(self):
        n = self.segment("n", seconds=32)
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            self.report({**n, "sha256": "0"*64})
        sidecar = self.directory / (n["journal"]+"-wal")
        sidecar.touch()
        with self.assertRaisesRegex(ValueError, "sidecars"):
            self.report(n)
        sidecar.unlink()
        with self.assertRaisesRegex(ValueError, "boundaries"):
            self.report({**n, "end_sequence": n["end_sequence"]+1})
        with self.assertRaisesRegex(ValueError, "overlapping sequence"):
            self.report(n, {**n, "id": "duplicate"})
        b = self.segment("b", seconds=32)
        path = self.directory / b["journal"]
        with closing(sqlite3.connect(path)) as db:
            db.execute("CREATE TABLE different_shard (x INTEGER)")
            db.commit()
        b["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        self.assertNotEqual(n["sha256"], b["sha256"])
        with self.assertRaisesRegex(ValueError, "overlapping wall-time"):
            self.report(n, b)

    def test_exact_pair_counts_match_actual_option_usable_admission(self):
        n = self.segment("n", with_pair=True)
        report = self.report(n)
        result = report["segments"][0]
        self.assertEqual(result["profile"], "EXACT_ATM_OBSERVED")
        self.assertGreater(result["replay"]["counts"]["selected_ce_records"], 0)
        self.assertGreater(result["replay"]["counts"]["selected_pe_records"], 0)
        self.assertGreater(result["replay"]["counts"]["admitted_signals_with_usable_option_pair"], 0)

    def test_provider_history_exhaustion_cannot_qualify_even_with_prior_outcomes(self):
        a,b = self.segment("n",seconds=230), self.segment("b","BANKNIFTY",seconds=230)
        for seg in (a,b):
            path = self.directory / seg["journal"]
            with closing(sqlite3.connect(path)) as db:
                rows = db.execute("SELECT sequence,payload_json FROM data_catalog").fetchall()
                for seq,raw in rows:
                    payload = json.loads(raw)
                    elapsed = (payload["received_at_monotonic_ns"]-MONO)/NS
                    if payload["instrument_type"]=="future":
                        payload["provider_session_id"] = "a" if elapsed<220 else "b" if elapsed<222 else "c"
                        payload["provider_sequence_number"] = seq
                        db.execute("UPDATE data_catalog SET payload_json=? WHERE sequence=?",(json.dumps(payload),seq))
                db.commit()
            seg["sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
        with patch("app.scanner.early_impulse_provider_session.MAX_RETIRED_SESSIONS_PER_KEY",1):
            report = self.report(a,b,kind="recorded")
        self.assertEqual(report["evidence_status"],"INSUFFICIENT_COMPARABLE_OUTCOMES")
        for profile in report["profiles"].values():
            self.assertEqual(profile["segments_with_provider_history_exhaustion"],1)
            self.assertGreater(profile["horizons"]["180"]["evaluated"],0)

    def test_declared_pair_without_observations_not_comparable(self):
        n = self.segment("n")
        n["option_pair"] = {"underlying":"NIFTY", "strike":100, "expiry":"2026-12-31",
                            "expiry_type":"WEEKLY", "ce_key":"NFO:NFO:9", "pe_key":"NFO:NFO:10"}
        report = self.report(n, kind="recorded")
        self.assertEqual(report["segments"][0]["profile"], "EXACT_ATM_INSUFFICIENT")
        self.assertEqual(report["profiles"]["NIFTY:EXACT_ATM_INSUFFICIENT"]
                         ["admitted_signals_with_usable_option_pair"], 0)
        self.assertEqual(report["comparable_profiles_with_evaluated_outcomes"], [])

    def test_invalid_manifest_contract(self):
        n = self.segment("n", seconds=1)
        for move in (True, -1, float("nan"), None):
            with self.subTest(move=move), self.assertRaisesRegex(ValueError, "minimum_move_bps"):
                replay_manifest({"dataset_kind":"synthetic", "minimum_move_bps":move, "segments":[n]},
                                directory=self.directory)
        wrong = deepcopy(n)
        wrong["roles"] = {}
        with self.assertRaises(ValueError):
            self.report(wrong)


class ConfirmationManifestTests(TestCase):
    setUp=ManifestTests.setUp
    segment=ManifestTests.segment
    # Reuse immutable journal fixture, not a separate mock engine.
    def paired(self,*segments,kind="synthetic"):
        from datetime import date,timedelta
        from app.scanner.early_impulse_structure import source_day,prior_week
        session=date.fromisoformat(source_day(WALL))
        first,_=prior_week(session)
        friday=first+timedelta(days=4)
        levels=dict(previous_high=1000,previous_low=10,weekly_high=1100,weekly_low=5)
        context=dict(contract="impulse-prior-structure-v1",source="NSE_AUTHORIZED_EOD",
            for_session=session.isoformat(),previous_session=friday.isoformat(),
            weekly_first_session=first.isoformat(),weekly_last_session=friday.isoformat(),
            weekly_observations=5,indices={"NIFTY":levels,"BANKNIFTY":dict(levels)})
        rows=[dict(s,structure_context=s.get("structure_context",context),
                   partition=s.get("partition","development")) for s in segments]
        return replay_manifest(dict(dataset_kind=kind,minimum_move_bps=0,
            compare_confirmation_only=True,audit_move_points={"NIFTY":.2,"BANKNIFTY":.2},
            segments=rows),directory=self.directory)

    def test_paired_zero_signal_is_not_success(self):
        n,b=self.segment("n",seconds=32),self.segment("b","BANKNIFTY",seconds=32)
        result=self.paired(n,b,kind="recorded")["confirmation_comparison"]
        self.assertEqual(result["status"],"INSUFFICIENT_PAIRED_EVIDENCE")
        self.assertFalse(result["automatic_activation_allowed"])
        for group in result["groups"].values():
            self.assertEqual(group["baseline"]["counts"]["opportunities"],
                             group["candidate"]["counts"]["opportunities"])
            self.assertEqual(group["candidate"]["counts"]["admitted"],0)
            self.assertIsNone(group["candidate"]["first_touch_rate"])

    def test_same_session_cannot_be_development_and_holdout_even_across_indices(self):
        n,b=self.segment("n",seconds=5),self.segment("b","BANKNIFTY",seconds=5)
        with self.assertRaisesRegex(ValueError,"session leakage"):
            self.paired(n,dict(b,partition="holdout"))

    def test_wrong_session_context_fails_closed(self):
        n=self.segment("n",seconds=5)
        with self.assertRaises(ValueError):
            self.paired(dict(n,structure_context={}))

    def test_unified_research_observes_exact_roster_without_changing_admission(self):
        n=self.segment("n",seconds=32,with_pair=True)
        roster=[dict(key="NFO:NFO:9",symbol="CE",strike=100,side="CE"),
                dict(key="NFO:NFO:10",symbol="PE",strike=100,side="PE")]
        original=self.paired(n)["segments"][0]["candidate_replay"]
        research=self.paired(dict(n,research_option_roster=roster))["segments"][0]["candidate_replay"]
        self.assertEqual(original["counts"],research["counts"])
        self.assertEqual(original["quality_audit"],research["quality_audit"])
        self.assertFalse(research["unified_research"]["live_alert_authority"])
        self.assertEqual(research["unified_research"]["native_iv_status"],"RECEIPTS_NOT_SUPPLIED")
        self.assertGreater(research["unified_research"]["counts"]["option_records"],0)
        with self.assertRaises(ValueError):
            self.paired(dict(n,research_option_roster=roster[:1]))
        with self.assertRaisesRegex(ValueError,"roster identity mismatch"):
            self.paired(dict(n,research_option_roster=[dict(roster[0],symbol="wrong"),roster[1]]))
