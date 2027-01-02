"""Synthetic copied alert/outbox and sealed report evidence only."""
from copy import deepcopy
from datetime import date
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

from app.backtesting import iv_full_day as full
from app.backtesting import iv_original_publication_review as m
from app.backtesting import iv_replay_comparison as cmp
from app.backtesting import iv_replay_job as job
from app.backtesting.iv_publication_evidence import from_payload
from app.backtesting.iv_tape_codec import POLICY

DAY=date(2000,1,3)
START=full.bounds(DAY)[0]
NS=full.NS


def payload(eid=1,sec=60,side="CE",reason="synthetic original"):
    return {"event_id":eid,"underlying":"NIFTY","strategy":"IV_VOLUME_MOMENTUM","direction":"BULLISH",
            "expiry":"2000-01-06","strike":100.,"observed_at_ns":START+sec*NS,"option_type":side,
            "state":"EARLY_ENTRY","spot":100.,"premium":5.,"iv_change_points":0.3,"volume_ratio":2.,
            "reason":reason,"metadata":{"not_exported":"synthetic private metadata"}}


def tape_frame(now):
    return {"underlying":"NIFTY","expiry":"2000-01-06","now_ns":now,"status":"LIVE",
            "spot":{"timestamp_ns":now,"price":100.},"live_samples":[],
            "evaluation_policy":dict(zip(("strike_step","max_consolidation_points","wall_tolerance_points","spot_sync_tolerance_points"),POLICY["NIFTY"]))}


class ReviewTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)
        self.db=self.root/"copied-alerts.sqlite"
        with sqlite3.connect(self.db) as db:
            db.execute("CREATE TABLE "+m.EVENT_TABLE+" ("+",".join(m.EVENT_COLUMNS)+")")
            db.execute("CREATE TABLE "+m.OUTBOX_TABLE+" ("+",".join(m.OUTBOX_COLUMNS)+")")

    def add(self,p,*,state="EARLY_ENTRY",outbox=True,original_reason=None,channel="TELEGRAM"):
        event={**p,"id":p["event_id"],"state":state,"delivery_status":"SKIPPED" if state!="EARLY_ENTRY" else "SENT"}
        if original_reason is not None: event["reason"]=original_reason
        with sqlite3.connect(self.db) as db:
            db.execute("INSERT INTO "+m.EVENT_TABLE+" VALUES ("+",".join("?" for _ in m.EVENT_COLUMNS)+")",
                       tuple(event[k] for k in m.EVENT_COLUMNS))
            if outbox:
                db.execute("INSERT INTO "+m.OUTBOX_TABLE+" VALUES (?,?,?,?,?)",
                           (p["event_id"]+100,p["event_id"],channel,event["delivery_status"],json.dumps(p)))

    def sealed(self,rows,*,legacy=False,tape=False):
        frames=[tape_frame(p["observed_at_ns"]+NS) for p in rows] or [tape_frame(START)]
        plan={"contract":job.CONTRACT,"code_sha":"a"*40,"runtime":{"python":"synthetic","installed_packages_sha256":"f"*64},
              "session_date":DAY.isoformat(),"input_mode":"RECONSTRUCTED_SAMPLER_ROWS","inputs":{"synthetic.sqlite":"d"*64},
              "ordered_input_names":["synthetic.sqlite"],"symbols":["NIFTY"],"allow_partial":True,"move_bps":None,
              "job_label":"synthetic-publication","require_native_receipts":False}
        if tape:
            path=self.root/(DAY.isoformat()+"-"+"a"*32+".jsonl")
            raw=b"".join(job.canonical(f)+b"\n" for f in frames)
            path.write_bytes(raw)
            seal=Path(str(path)+".seal.json")
            seal.write_bytes(job.canonical({"contract":"iv-isolated-evaluator-tape-v1","session_date":DAY.isoformat(),
                "generation":"a"*32,"sealed":True,"training_ready":False,"complete_session_certified":False,
                "runtime_parity":False,"offered":len(frames),"written":len(frames),"missing":0,"sequence_gaps":0,
                "bytes":len(raw),"sha256":sha256(raw).hexdigest(),"lossless_offered_prefix":True}))
            plan.update(input_mode="VERIFIED_EVALUATOR_TAPE",ordered_input_names=[path.name,seal.name],
                        inputs={p.name:sha256(p.read_bytes()).hexdigest() for p in (path,seal)})
        saved=[];elapsed=[]
        for i,p in enumerate(rows,1001):
            r={**{k:p[k] for k in m.IDENTITY},"id":i,"spot":p["spot"],"decision_ns":p["observed_at_ns"]+NS}
            if not legacy: r["publication_evidence"]=from_payload(p)
            saved.append(r)
            elapsed.append({"event_id":i,"underlying":r["underlying"],"strategy":r["strategy"],
                "direction":r["direction"],"decision_ns":r["decision_ns"],"reference_spot":100.,
                "reference_source_ns":r["decision_ns"],"horizons_seconds":{str(h):{"status":"CENSORED","reason":"NO_OBSERVED_ENDPOINT"}
                                                                         for h in cmp.HORIZONS}})
        with job.ReplayJob(self.root,plan,resume=False).acquired() as j:
            j.begin_attempt()
            list(j.track(frames))
            report={"session_date":plan["session_date"],"input_mode":plan["input_mode"],"status":"PARTIAL_REPLAY",
                    "runtime_parity":False,"coverage":{"synthetic":True},"coverage_errors":["synthetic partial"],
                    "native_receipt_verification":{"status":"UNVERIFIED_NO_BUNDLE"},"signals":saved,"elapsed_outcomes":elapsed,
                    "evaluation":{"contract":"iv-alert-decision-replay-v1","performance":{"frames":len(frames)},
                                  "events":deepcopy(saved),"telegram_sent":0,"private_outbox_rows":len(saved)},
                    "code_sha":plan["code_sha"],"inputs":plan["inputs"],"run_id":j.id,"telegram_sent":0,"live_orders":0,
                    "automatic_execution":False,"live_accuracy_certified":False,
                    "replay_job":{"job_id":j.id,"attempt":j.state["attempt"],"evaluated_input_prefix":j.state["prefix"],
                                  "scanner_state_restored":False}}
            report["reproducibility"]={**job.semantic_signature(report),"contract":"iv-semantic-projection-v2"}
            result=j.publish(report,full.write_result_files)
            state=j.directory/"state.json"
        (self.root/"state.json").write_bytes(state.read_bytes())
        return dict(replay_result=result.name,replay_state="state.json",
                    manifest_sha256=sha256((result/"manifest.json").read_bytes()).hexdigest(),
                    state_sha256=sha256(state.read_bytes()).hexdigest())

    def run_review(self,params,tol=0):
        before=self.db.read_bytes()
        with patch("socket.socket",side_effect=AssertionError("network forbidden")):
            r=m.review(str(self.root),alert_db=self.db.name,alert_db_sha256=sha256(before).hexdigest(),
                       tolerance_seconds=tol,**params)
        self.assertEqual(before,self.db.read_bytes())
        self.assertFalse(r["full_runtime_parity"])
        self.assertFalse(r["replay_executed"])
        self.assertEqual(r["telegram_sent"],0)
        return r

    def test_original_lifecycle_reason_changed_but_outbox_matches(self):
        p=payload()
        self.add(p,state="INVALIDATED",original_reason="later lifecycle reason")
        r=self.run_review(self.sealed([p]))
        self.assertEqual(r["status"],"SUPPLIED_PUBLICATIONS_AGREE")
        c=r["comparison"]
        self.assertEqual(c["counts"]["exact_publication"],1)
        self.assertEqual(c["matched"][0]["observed_clock_shift_seconds"],0)
        self.assertEqual(c["matched"][0]["replay"]["replay_decision_ns"],p["observed_at_ns"]+NS)
        self.assertEqual(c["matched"][0]["original"]["current_state"],"INVALIDATED")
        self.assertNotIn("not_exported",json.dumps(r))
        self.assertFalse(r["original_inventory"]["delivery_receipts_verified"])

    def test_exact_side_and_shift_value_differences(self):
        p=payload()
        self.add(p)
        q=payload(sec=62,reason="changed")
        q["premium"]=6.
        r=self.run_review(self.sealed([q]),tol=3)
        self.assertEqual(r["status"],"PUBLICATION_DIFFERENCES")
        row=r["comparison"]["matched"][0]
        self.assertEqual(row["observed_clock_shift_seconds"],2)
        self.assertEqual(set(row["changed_fields"]),{"premium","reason"})

    def test_opposite_option_side_never_matches(self):
        self.add(payload(side="CE"))
        r=self.run_review(self.sealed([payload(side="PE")]),tol=3)
        self.assertEqual(r["comparison"]["counts"]["original_only"],1)
        self.assertEqual(r["comparison"]["counts"]["replay_only"],1)

    def test_missing_outbox_not_invented_as_original_publication(self):
        self.add(payload(),outbox=False)
        self.add(payload(2,sec=61),state="CONFLICT",outbox=False)
        r=self.run_review(self.sealed([]))
        self.assertEqual(r["status"],"INSUFFICIENT_ORIGINAL_OR_REPLAY_PUBLICATION_EVIDENCE")
        self.assertEqual(len(r["original_inventory"]["nonconflict_rows_without_outbox"]),1)
        self.assertEqual(len(r["original_inventory"]["conflict_rows_without_outbox"]),1)

    def test_legacy_signal_not_certified_as_publication_equal(self):
        self.add(payload())
        r=self.run_review(self.sealed([payload()],legacy=True))
        self.assertEqual(r["status"],"INSUFFICIENT_ORIGINAL_OR_REPLAY_PUBLICATION_EVIDENCE")
        self.assertEqual(r["comparison"]["counts"]["legacy_unverified_fields"],1)

    def test_original_payload_disagreement_fails_closed(self):
        self.add(payload())
        with sqlite3.connect(self.db) as db:
            db.execute("UPDATE "+m.EVENT_TABLE+" SET premium=99")
        with self.assertRaisesRegex(ValueError,"outbox publication differ"):
            self.run_review(self.sealed([payload()]))

    def test_duplicate_outbox_fails_closed(self):
        self.add(payload())
        with sqlite3.connect(self.db) as db:
            db.execute("INSERT INTO "+m.OUTBOX_TABLE+" SELECT id+1,event_id,channel,status,payload_json FROM "+m.OUTBOX_TABLE)
        with self.assertRaisesRegex(ValueError,"duplicate"):
            self.run_review(self.sealed([payload()]))

    def test_exact_tape_prefix_and_replay_frame_link(self):
        self.add(payload())
        params=self.sealed([payload()],tape=True)
        r=self.run_review(params)
        self.assertTrue(r["tape_link"]["selected_prefix_verified"])
        self.assertEqual(r["tape_link"]["replay_alert_evaluator_frames_verified"],1)
        self.assertFalse(r["tape_link"]["production_alert_to_evaluator_frame_identity_proven"])
        loaded=cmp.load_completed(self.root/params["replay_result"],self.root/params["replay_state"],
                                 manifest_pin=params["manifest_sha256"],state_pin=params["state_sha256"])
        with self.assertRaisesRegex(ValueError,"prefix differs"):
            m.tape_link(self.root,loaded["plan"],{**loaded["prefix"],"sha256":"0"*64},loaded["alerts"],m.Budget())
        tape=next(self.root.glob("*.jsonl"))
        tape.write_bytes(tape.read_bytes()+b"corrupt")
        with self.assertRaisesRegex(ValueError,"SHA256 mismatch"):
            self.run_review(params)

    def test_semantic_hash_publication_bound_without_ids(self):
        p=payload()
        params=self.sealed([p])
        report=json.loads((self.root/params["replay_result"]/"report.json").read_text())
        before=job.semantic_signature(report)
        report["signals"][0]["id"]=99
        self.assertEqual(before,job.semantic_signature(report))
        report["signals"][0]["publication_evidence"]["values"]["premium"]=9
        self.assertNotEqual(before,job.semantic_signature(report))
