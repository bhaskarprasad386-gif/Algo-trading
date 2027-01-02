"""No source reads or filesystem writes in metadata bridge unit tests."""
from datetime import date
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import prepare_compact_input_plan as m

DAY = "2026-12-31"
TODAY = date(2027, 1, 2)
PIN = "a"*64


def report():
    indices = {}
    for symbol in m.INDICES:
        indices[symbol] = {"status":"FULL_REGULAR_MINUTE_COVERAGE_RECONSTRUCTED",
                           "coverage_errors":[], "strict_native_receipts_ready":False,
                           "coverage":{"minutes":375,"joint_minutes":375,"futures_minutes":375,"spot_frames":400,
                                       "data_quality":{"contract":"iv-minute-evidence-v1","minute_count":375,
                                                       "receipt_bundle_supplied":False,"native_receipt_contents_verified":False,
                                                       "covered_minutes":{k:375 for k in m.MINUTE_FLAGS},
                                                       "missing_minute_ranges":{k:[] for k in m.MINUTE_FLAGS}}}}
    return {"contract":"iv-compact-session-input-v1","status":"COMPACT_INPUTS_PREPARED",
            "session":DAY,"indices":list(m.INDICES),"manifest_sha256":"b"*64,
            "files":{"iv.sqlite3":{"sha256":"c"*64,"bytes":123},
                     "futures.sqlite3":{"sha256":"d"*64,"bytes":456}},
            "projections":{k:{"rows":100,"ordered_projection_sha256":"e"*64} for k in m.TABLES},
            "coverage":{"date":DAY,"coverage_errors":[],"indices":indices,
                        "runtime_parity":False,"signals_generated":False},
            **dict.fromkeys(("native_receipt_bundle_supplied","runtime_parity","replay_executed",
                             "live_feed_continuity_certified","authorizes_replay_orders_or_deployment"),False)}


def manifest():
    return {"contract":"iv-archive-readiness-manifest-v1",
            "files":[{"name":n,"kind":"SQLITE","sha256":v["sha256"]} for n,v in report()["files"].items()],
            "sets":[{"id":"compact-session","iv_db":"iv.sqlite3","futures_db":"futures.sqlite3","native_receipts_db":None}]}


class HandoffTests(unittest.TestCase):
    def compile(self, r=None, man=None, *, sessions=None, wrong_size=False, move_bps=None):
        names = m.stage_names(DAY)
        def read(root, pin):
            if pin["name"] == names["preparation"] and pin["sha256"] == PIN:
                return json.dumps(report() if r is None else r).encode()
            if pin["name"] == names["manifest"] and pin["sha256"] == "b"*64:
                return json.dumps(manifest() if man is None else man).encode()
            raise ValueError("unexpected manifest or preparation pin")
        def metadata(root, name, limit):
            if name == names["iv"]:
                return SimpleNamespace(st_size=0 if wrong_size else 123)
            if name == names["futures"]:
                return SimpleNamespace(st_size=456)
            raise AssertionError("unexpected archive name")
        with patch.object(m, "read_pinned", side_effect=read), patch.object(m, "file_metadata", side_effect=metadata):
            return m.compile_plan([(DAY,PIN)] if sessions is None else sessions, today=TODAY, move_bps=move_bps)

    def test_exact_plan_from_explicit_report(self):
        plan, evidence = self.compile()
        self.assertEqual(plan["sessions"][DAY],{
            "iv":{"name":DAY+"-iv.sqlite3","sha256":"c"*64},
            "futures":{"name":DAY+"-futures.sqlite3","sha256":"d"*64},"move_bps":None})
        self.assertFalse(evidence[0]["archive_hashes_verified_on_vps"])
        self.assertFalse(evidence[0]["coverage_recalculated_on_vps"])

    def test_date_scope_and_coverage_rejected(self):
        for change in ({"session":"2026-12-30"},{"indices":["NIFTY"]},{"replay_executed":True},
                       {"native_receipt_bundle_supplied":True}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.compile({**report(), **change})
        for flag in m.MINUTE_FLAGS:
            r=report(); r["coverage"]["indices"]["BANKNIFTY"]["coverage"]["data_quality"]["covered_minutes"][flag]=374
            with self.subTest(flag=flag), self.assertRaisesRegex(ValueError,"same-minute"):
                self.compile(r)
        r=report(); r["coverage"]["coverage_errors"]=["partial"]
        with self.assertRaisesRegex(ValueError,"incomplete"):
            self.compile(r)

    def test_reject_role_and_hash_mismatch(self):
        man = manifest(); man["files"][0]["sha256"] = "0"*64
        with self.assertRaisesRegex(ValueError, "manifest differs"):
            self.compile(man=man)
        man = manifest(); man["sets"][0]["iv_db"] = "futures.sqlite3"
        with self.assertRaisesRegex(ValueError, "manifest differs"):
            self.compile(man=man)
        with self.assertRaisesRegex(ValueError, "size differs"):
            self.compile(wrong_size=True)
        r=report(); r["manifest_sha256"]="0"*64
        with self.assertRaisesRegex(ValueError, "unexpected manifest"):
            self.compile(r)

    def test_partial_and_inconsistent_count_evidence(self):
        r=report(); r["coverage"]["indices"]["NIFTY"]["coverage"]["joint_minutes"]=374
        with self.assertRaisesRegex(ValueError,"session minutes"):
            self.compile(r)
        r=report(); r["projections"]["iv_option_observations"]["rows"]=True
        with self.assertRaisesRegex(ValueError,"projection counts"):
            self.compile(r)
        r=report(); r["coverage"]["indices"]["NIFTY"]["coverage"]["data_quality"]["missing_minute_ranges"]["spot_source"]=[[5,6]]
        with self.assertRaisesRegex(ValueError,"same-minute"):
            self.compile(r)

    def test_today_future_duplicate_and_threshold(self):
        for sessions in ([],[("2027-01-02",PIN)],[("2027-01-03",PIN)],[(DAY,PIN),(DAY,PIN)]):
            with self.subTest(sessions=sessions), self.assertRaises(ValueError):
                self.compile(sessions=sessions)
        for threshold in (True, float("inf"), -1, 1001):
            with self.assertRaises(ValueError):
                self.compile(move_bps=threshold)
        self.assertEqual(self.compile(move_bps=10)[0]["sessions"][DAY]["move_bps"],10)


if __name__ == "__main__":
    unittest.main()
