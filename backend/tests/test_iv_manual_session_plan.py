"""Manual-session planning regression suite; synthetic fixtures, no execution."""
from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from app.backtesting import iv_full_day as full
from app.backtesting import iv_manual_session_plan as planner
from app.backtesting import iv_replay_job as job
from app.backtesting import iv_replay_qualification as q
from app.backtesting.iv_replay_benchmark import benchmark
from app.backtesting.iv_tape_codec import POLICY

DAY="2000-01-03"
START=full.bounds(date.fromisoformat(DAY))[0]
SHA="a"*40


def qualification():
    return {"contract":q.CONTRACT,"status":"QUALIFIED_OFFLINE_WORKER","real_market_data_used":False,
            "evaluator_executed":False,"live_feed_continuity_certified":False,"production_recorder_certified":False,
            "checks":{"internet_socket_families_denied":{"AF_INET":True,"AF_INET6":True},
                      "protected_paths_inaccessible":True,"research_roots_read_only":True,"private_output_roundtrip":True,
                      "private_run_ipc_isolated":True,"io_device_topology_verified":True},
            "context":{"code_sha":SHA,"machine_sha256":"b"*64,"boot_sha256":"c"*64,"kernel_release":"synthetic",
                "runtime":{"python":"synthetic","installed_packages_sha256":"d"*64},
                "controls":{"cpu_quota_us":25000,"cpu_period_us":100000,"memory_max_bytes":768*1024**2,
                    "swap_max_bytes":0,"tasks_max":16,"device":"8:0","filesystem_device":"8:1","read_bytes_per_second":4*1024**2,
                    "write_bytes_per_second":1024**2,"cgroup":"/system.slice/algo-iv-offline-replay.service","dedicated_uid":1001}},
            "started_at":"2000-01-03T18:00:00+05:30","ended_at":"2000-01-03T18:01:00+05:30",
            "synthetic_reader_load":{"contract":"iv-replay-synthetic-reader-benchmark-v1","synthetic_only":True,
                "cadence_seconds":5,"indices":["NIFTY","BANKNIFTY"],**q.LOAD_COUNTS,
                "source_bytes":51425280,"fixture_generation_seconds":5,"reader_wall_seconds":15,
                "reader_cpu_seconds":5,"process_peak_rss_bytes_including_fixture":40*1024**2,
                "option_rows_per_second":14400,"actual_archive_or_vps_certified":False,
                "live_latency_measured":False,"evaluator_executed":False},
            "evaluator_bootstrap":{"contract":"iv-offline-evaluator-bootstrap-v1",
                "status":"EMPTY_INPUT_INITIALIZED_AND_REJECTED","memory_sqlite_connections":1,
                "bootstrap_seconds":2,"private_database_verified":True,"offline_settings_verified":True,
                "historical_data_used":False,"live_startup_modules_imported":False,
                "file_sqlite_connections":0,"socket_attempts":0,"process_spawn_attempts":0,
                "background_thread_starts":0,"live_module_import_attempts":0,
                "evaluator_frames":0,"signals_generated":0,"telegram_sent":0,"live_orders":0},
            "worker_resource_measurement":{"contract":"iv-replay-worker-resource-v1",
                "scope":"CURRENT_ISOLATED_ATTEMPT_BEFORE_PUBLICATION","wall_seconds":50,
                "live_feed_continuity_certified":False,"production_latency_measured":False,
                "cpu_delta":{"usage_usec":10000},"io_delta":{"wbytes":51425280},
                "memory_event_delta":{"oom":0,"oom_kill":0},"memory_peak_bytes":64*1024**2,
                "memory_current_bytes":50*1024**2,"process_peak_rss_bytes":40*1024**2}}


def option(now,side,symbol="NIFTY"):
    return {"token":symbol+side,"underlying":symbol,"expiry":"2000-01-06" if symbol=="NIFTY" else "2000-01-27",
            "strike":100.,"option_type":side,"source_timestamp_ns":now,"sampled_at_ns":now,"spot_timestamp_ns":now,
            "spot_price":100.,"iv":10.,"iv_source":"ANGEL_ONE","iv_timestamp_ns":now,"bid":4.,"ask":5.,
            "ltp":5.,"oi":100,"oi_timestamp_ns":now,"volume":100,"observation_kind":"WS_QUOTE"}


class PlannerTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.iv=self.root/"partial.sqlite"
        with sqlite3.connect(self.iv) as db:
            db.execute("CREATE TABLE iv_option_observations ("+",".join(full.OPTION_COLUMNS)+")")
            db.execute("CREATE TABLE iv_spot_observations (underlying,source_timestamp_ns,received_at_ns,price)")
            db.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",("NIFTY",START,START,100.))
            for side in ("CE","PE"):
                row=option(START,side)
                db.execute("INSERT INTO iv_option_observations VALUES ("+",".join("?" for _ in row)+")",
                           tuple(row[k] for k in full.OPTION_COLUMNS))
        self.qual=self.root/"qualification.json"
        self.qual.write_text(json.dumps(qualification()))

    def manifest(self,files=None,sets=None):
        if files is None:
            files=[(self.iv,"SQLITE")]
        if sets is None:
            sets=[{"id":"chosen","iv_db":self.iv.name,"futures_db":None,"native_receipts_db":None}]
        doc={"contract":"iv-archive-readiness-manifest-v1","files":[
            {"name":p.name,"kind":k,"sha256":sha256(p.read_bytes()).hexdigest()} for p,k in files],"sets":sets}
        raw=json.dumps(doc).encode()
        p=self.root/"manifest.json"
        p.write_bytes(raw)
        return sha256(raw).hexdigest()

    def run_plan(self,*,use_qual=True,manifest_pin=None,**changes):
        pin=manifest_pin if manifest_pin is not None else self.manifest()
        params={"manifest_name":"manifest.json","manifest_sha256":pin,"session_date":DAY,"index":"NIFTY",
                "expected_code_sha":SHA,"set_id":"chosen",
                "qualification":self.qual.name if use_qual else None,
                "qualification_sha256":sha256(self.qual.read_bytes()).hexdigest() if use_qual else None}
        params.update(changes)
        with patch("socket.socket",side_effect=AssertionError("network forbidden")), \
             patch("app.backtesting.iv_full_day.run_saved",side_effect=AssertionError("evaluator entrypoint forbidden")), \
             patch("app.backtesting.iv_full_day.run_tape",side_effect=AssertionError("evaluator entrypoint forbidden")):
            r=planner.prepare(str(self.root),**params)
        self.assertFalse(r["replay_executed"])
        self.assertFalse(r["authorizes_replay_orders_or_deployment"])
        self.assertFalse(r["signals_generated"])
        return r

    def test_partial_requires_explicit_permission_and_exact_scope(self):
        r=self.run_plan()
        self.assertEqual(r["status"],"BLOCKED_MANUAL_PREFLIGHT")
        self.assertIsNone(r["preflight_only_arguments"])
        self.assertIsNone(r["conditional_job_id"])
        before=self.iv.read_bytes()
        r=self.run_plan(allow_partial=True,move_bps=10)
        self.assertEqual(r["status"],"READY_FOR_MANUAL_WORKER_PREFLIGHT")
        self.assertEqual(r["symbols"],["NIFTY"])
        self.assertEqual(list(r["selected_archive_evidence"]["indices"]),["NIFTY"])
        self.assertEqual(r["conditional_job_id"],job.digest(r["conditional_execution_plan"]))
        self.assertEqual(type(r["conditional_execution_plan"]["move_bps"]),float)
        self.assertIn("--allow-partial",r["preflight_only_arguments"])
        self.assertIn("--move-bps=10.0",r["preflight_only_arguments"])
        self.assertNotIn("--execute",r["preflight_only_arguments"])
        self.assertNotIn("--resume",r["preflight_only_arguments"])
        self.assertTrue(r["target_worker_recheck_required"])
        self.assertEqual(before,self.iv.read_bytes())

    def test_worker_preflight_publishes_exact_predicted_plan_without_job(self):
        r=self.run_plan(allow_partial=True,move_bps=10,job_label="repeat-a")
        # Actual reader + offline preflight; only the unavailable kernel
        # environment/qualification probes are mocked. No evaluator execution.
        work=tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        out=Path(work.name)
        with patch.dict(os.environ,{"IV_REPLAY_CODE_SHA":SHA}), \
             patch("app.backtesting.iv_replay_isolation.verify_worker",return_value={}), \
             patch("app.backtesting.iv_replay_isolation.guard_output"), \
             patch("app.backtesting.iv_replay_isolation.worker_sample"), \
             patch("app.backtesting.iv_replay_isolation.worker_measurement",return_value={}), \
             patch.object(q,"verify_qualification",return_value={}), \
             patch.object(job,"runtime_signature",return_value=qualification()["context"]["runtime"]), \
             patch.object(job,"ReplayJob",side_effect=AssertionError("execution job forbidden")), \
             patch("socket.socket",side_effect=AssertionError("network forbidden")), \
             patch("builtins.print"):
            full.main([*r["preflight_only_arguments"],"--input-root",str(self.root),"--output",str(out)])
        proof=next(out.glob("*/report.json"))
        published=json.loads(proof.read_text())
        self.assertEqual(published["status"],"PREFLIGHT_ONLY")
        self.assertEqual(published["signals"],[])
        self.assertFalse(published["authorizes_execution"])
        self.assertEqual(published["preflight_execution_plan"],r["conditional_execution_plan"])
        self.assertEqual(published["preflight_job_id"],r["conditional_job_id"])
        self.assertEqual(len(list(out.iterdir())),1)
        self.assertIn("--job-label=repeat-a",r["preflight_only_arguments"])
        from app.backtesting.iv_replay_admission import verify_proof
        pin=sha256(proof.read_bytes()).hexdigest()
        qualification_pin=sha256(self.qual.read_bytes()).hexdigest()
        approved=verify_proof(proof,pin,plan=r["conditional_execution_plan"],qualification_sha256=qualification_pin)
        self.assertEqual(approved,published["execution_readiness"]["coverage_sha256"])
        with self.assertRaisesRegex(ValueError,"exact execution plan"):
            verify_proof(proof,pin,plan=r["conditional_execution_plan"],qualification_sha256="b"*64)
        # Even a newly hashed report with an edited readiness flag/digest does
        # not pass internal consistency or actual source recheck.
        published["execution_readiness"]["coverage_sha256"]="0"*64
        proof.write_text(json.dumps(published))
        with self.assertRaisesRegex(ValueError,"blocked or inconsistent"):
            verify_proof(proof,sha256(proof.read_bytes()).hexdigest(),plan=r["conditional_execution_plan"],
                         qualification_sha256=qualification_pin)

    def test_allow_partial_cannot_override_no_usable_data(self):
        for kwargs in ({"index":"BOTH"},{"session_date":"2000-01-04"}):
            r=self.run_plan(allow_partial=True,**kwargs)
            self.assertEqual(r["status"],"BLOCKED_MANUAL_PREFLIGHT")
            self.assertTrue(r["fatal_input_blockers"])
            self.assertIsNone(r["preflight_only_arguments"])

    def test_strict_receipts_not_waived_by_allow_partial(self):
        r=self.run_plan(allow_partial=True,require_native_receipts=True)
        self.assertEqual(r["status"],"BLOCKED_MANUAL_PREFLIGHT")
        self.assertIn("strict native receipt verification incomplete",r["fatal_input_blockers"])

    def test_missing_or_wrong_worker_qualification(self):
        r=self.run_plan(use_qual=False,allow_partial=True)
        self.assertEqual(r["qualification_status"],"MISSING")
        self.assertIsNone(r["preflight_only_arguments"])
        with self.assertRaisesRegex(ValueError,"qualification code mismatch"):
            self.run_plan(allow_partial=True,expected_code_sha="e"*40)

    def test_invalid_qualification_signature_even_when_coverage_blocks(self):
        doc=qualification()
        doc["context"]["runtime"]["installed_packages_sha256"]="malformed"
        self.qual.write_text(json.dumps(doc))
        with self.assertRaisesRegex(ValueError,"invalid detached qualification runtime identity"):
            self.run_plan()

    def test_full_coverage_both_indices_no_partial_flag(self):
        work=self.root/"fixture"
        work.mkdir()
        benchmark(60,work)
        iv=self.root/"full-iv.sqlite"; f=self.root/"full-futures.sqlite"
        (work/"synthetic_iv.sqlite").rename(iv)
        (work/"synthetic_futures.sqlite").rename(f)
        pin=self.manifest([(iv,"SQLITE"),(f,"SQLITE")],[{"id":"full","iv_db":iv.name,"futures_db":f.name,"native_receipts_db":None}])
        r=self.run_plan(manifest_pin=pin,index="BOTH",set_id="full")
        self.assertEqual(r["status"],"READY_FOR_MANUAL_WORKER_PREFLIGHT")
        self.assertFalse(r["coverage_errors"])
        self.assertNotIn("--allow-partial",r["preflight_only_arguments"])
        self.assertEqual(r["conditional_execution_plan"]["ordered_input_names"],[iv.name,f.name])

    def test_selected_bytes_pin_and_other_archive_not_opened(self):
        absent=self.root/"never-open.sqlite"
        pin=self.manifest()
        doc=json.loads((self.root/"manifest.json").read_text())
        doc["files"].append({"name":absent.name,"kind":"SQLITE","sha256":"f"*64})
        raw=json.dumps(doc).encode(); (self.root/"manifest.json").write_bytes(raw)
        pin=sha256(raw).hexdigest()
        self.assertEqual(self.run_plan(manifest_pin=pin,allow_partial=True)["status"],"READY_FOR_MANUAL_WORKER_PREFLIGHT")
        self.iv.write_bytes(self.iv.read_bytes()+b"changed")
        with self.assertRaisesRegex(ValueError,"SHA256 mismatch"):
            self.run_plan(manifest_pin=pin,allow_partial=True)

    def test_sealed_tape_explicit_session_and_no_receipt_claim(self):
        tape=self.root/(DAY+"-"+"a"*32+".jsonl")
        rows=[]
        for side in ("CE","PE"):
            row=option(START,side);row.pop("observation_kind");row["iv_input"]="BROKER_NATIVE";rows.append(row)
        frame={"underlying":"NIFTY","expiry":"2000-01-06","now_ns":START,"status":"LIVE",
               "spot":{"price":100.,"timestamp_ns":START},"live_samples":rows,
               "evaluation_policy":dict(zip(("strike_step","max_consolidation_points","wall_tolerance_points","spot_sync_tolerance_points"),POLICY["NIFTY"]))}
        raw=job.canonical(frame)+b"\n";tape.write_bytes(raw)
        seal=Path(str(tape)+".seal.json")
        seal.write_bytes(job.canonical({"contract":"iv-isolated-evaluator-tape-v1","session_date":DAY,
            "generation":"a"*32,"sealed":True,"training_ready":False,"complete_session_certified":False,
            "runtime_parity":False,"offered":1,"written":1,"missing":0,"sequence_gaps":0,
            "bytes":len(raw),"sha256":sha256(raw).hexdigest(),"lossless_offered_prefix":True}))
        pin=self.manifest([(tape,"SEALED_TAPE"),(seal,"TAPE_SEAL")],[])
        r=self.run_plan(manifest_pin=pin,set_id=None,tape=tape.name,allow_partial=True)
        self.assertEqual(r["status"],"READY_FOR_MANUAL_WORKER_PREFLIGHT")
        self.assertIn("--tape="+tape.name,r["preflight_only_arguments"])
        with self.assertRaisesRegex(ValueError,"session differs"):
            self.run_plan(manifest_pin=pin,set_id=None,tape=tape.name,allow_partial=True,session_date="2000-01-04")
        with self.assertRaisesRegex(ValueError,"cannot establish native receipt"):
            self.run_plan(manifest_pin=pin,set_id=None,tape=tape.name,require_native_receipts=True)
