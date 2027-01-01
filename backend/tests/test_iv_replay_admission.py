"""Proof admission and resume fences, using only fabricated evidence."""
from hashlib import sha256
import json
from pathlib import Path
import tempfile
import unittest

from app.backtesting import iv_replay_admission as admission
from app.backtesting import iv_replay_job as job


class AdmissionTests(unittest.TestCase):
    def setUp(self):
        self.work = tempfile.TemporaryDirectory()
        self.addCleanup(self.work.cleanup)
        self.root = Path(self.work.name)
        self.path = self.root/"preflight.json"
        self.qual = "b"*64
        self.plan = {"contract":job.CONTRACT,"code_sha":"a"*40,
                     "runtime":{"python":"synthetic","installed_packages_sha256":"c"*64},
                     "session_date":"2000-01-03","input_mode":"RECONSTRUCTED_SAMPLER_ROWS",
                     "inputs":{"iv.sqlite":"d"*64},"ordered_input_names":["iv.sqlite"],"symbols":["NIFTY"],
                     "allow_partial":True,"move_bps":None,"job_label":"","require_native_receipts":False}

    def report(self, *, usable=True):
        r={"status":"PREFLIGHT_ONLY","signals":[],"runtime_parity":False,
           "authorizes_execution":False,"automatic_execution":False,"telegram_sent":0,"live_orders":0,
           "session_date":self.plan["session_date"],"input_mode":self.plan["input_mode"],
           "inputs":self.plan["inputs"],"code_sha":self.plan["code_sha"],
           "preflight_execution_plan":self.plan,"preflight_job_id":job.digest(self.plan),
           "preflight_qualification_sha256":self.qual,
           "coverage":{"indices":{"NIFTY":{"joint_minutes":1 if usable else 0}}},
           "coverage_errors":["incomplete synthetic session"],"native_receipt_verification":{"requirements_met":False}}
        r["execution_readiness"]=admission.readiness(r,self.plan["symbols"],allow_partial=True,require_native_receipts=False)
        return r

    def verify(self, report):
        raw=json.dumps(report).encode()
        self.path.write_bytes(raw)
        return admission.verify_proof(self.path,sha256(raw).hexdigest(),plan=self.plan,qualification_sha256=self.qual)

    def test_blocked_proof_even_with_operator_approved_partial(self):
        r=self.report(usable=False)
        with self.assertRaisesRegex(ValueError,"blocked or inconsistent"):
            self.verify(r)
        r["execution_readiness"]["status"]="ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION"
        r["execution_readiness"]["blockers"]=[]
        with self.assertRaisesRegex(ValueError,"blocked or inconsistent"):
            self.verify(r)

    def test_proof_with_live_claims_or_signal_results_rejected(self):
        for field,value in (("authorizes_execution",True),("live_orders",1),("telegram_sent",True),
                            ("signals",[{}]),("runtime_parity",True),("evaluation",{})):
            with self.subTest(field=field),self.assertRaisesRegex(ValueError,"exact execution plan"):
                self.verify({**self.report(),field:value})

    def test_duplicate_keys_and_oversized_proof_rejected(self):
        raw=b'{"status":"PREFLIGHT_ONLY","status":"PREFLIGHT_ONLY"}'
        self.path.write_bytes(raw)
        with self.assertRaisesRegex(ValueError,"duplicate JSON"):
            admission.verify_proof(self.path,sha256(raw).hexdigest(),plan=self.plan,qualification_sha256=self.qual)
        raw=b" "*(admission.MAX_PROOF_BYTES+1)
        self.path.write_bytes(raw)
        with self.assertRaisesRegex(ValueError,"oversized"):
            admission.verify_proof(self.path,sha256(raw).hexdigest(),plan=self.plan,qualification_sha256=self.qual)

    def test_resume_binding_is_durable_and_conflict_cannot_recover(self):
        actual=self.verify(self.report())
        with job.ReplayJob(self.root,self.plan,resume=False).acquired() as j:
            admission.bind_job(j,actual)
            j.begin_attempt()
        with job.ReplayJob(self.root,self.plan,resume=True).acquired() as j:
            admission.bind_job(j,actual)
            with self.assertRaisesRegex(ValueError,"differs from original"):
                admission.bind_job(j,"0"*64)
        other={**self.plan,"job_label":"legacy"}
        with job.ReplayJob(self.root,other,resume=False).acquired() as j:
            j.begin_attempt()
        with job.ReplayJob(self.root,other,resume=True).acquired() as j:
            with self.assertRaisesRegex(ValueError,"lacks manual preflight binding"):
                admission.bind_job(j,actual)
