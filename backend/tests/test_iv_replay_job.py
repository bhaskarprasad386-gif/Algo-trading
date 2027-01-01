"""Synthetic interruption, integrity and publication tests. No real sessions."""
from copy import deepcopy
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from app.backtesting import iv_replay_job as j
from app.backtesting import iv_full_day as full


def plan(label=""):
    return {"contract":j.CONTRACT,"session_date":"2000-01-03","code_sha":"a"*40,
            "inputs":{"synthetic.sqlite":"b"*64},"symbols":["NIFTY"],"job_label":label}


def frames(n=1200):
    for i in range(n):
        yield {"underlying":"NIFTY","now_ns":i+1,"raw":[i,{"iv":10.0}]}


def report():
    result={"session_date":"2000-01-03","input_mode":"RECONSTRUCTED_SAMPLER_ROWS",
            "status":"PARTIAL_REPLAY","coverage":{},"coverage_errors":[],
            "signals":[],"evaluation":{"indices":{}},"elapsed_outcomes":[]}
    result["reproducibility"]=j.semantic_signature(result)
    return result


class JobTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name)

    def job(self,resume=False,label=""):
        return j.ReplayJob(self.root,plan(label),resume=resume)

    def interrupt(self):
        with self.job().acquired() as job:
            job.begin_attempt()
            stream=job.track(frames())
            for _ in range(650): next(stream)
            stream.close()
            self.assertEqual(job.state["prefix"]["frames"],500)
            self.assertEqual(job.state["phase"],"EVALUATING")

    def complete_inputs(self,job):
        job.begin_attempt()
        list(job.track(frames(12)))

    def test_resume_rebuilds_all_frames_and_checks_prefix(self):
        self.interrupt()
        with self.job(True).acquired() as job:
            old=deepcopy(job.state["prefix"])
            job.begin_attempt()
            rows=list(job.track(frames()))
            self.assertEqual(len(rows),1200)
            self.assertEqual(rows[0]["now_ns"],1)
            self.assertEqual(old["frames"],500)
            self.assertEqual(job.state["prefix"]["frames"],1200)
            self.assertEqual(job.state["phase"],"INPUT_CONSUMED")
            self.assertEqual(job.state["attempt"],2)
            final=job.publish(report(),full.write_result_files)
        with self.job(True).acquired() as job:
            self.assertEqual(job.recover_result(),final)
            self.assertEqual(job.state["attempt"],2)
        self.assertEqual(len(list(self.root.glob("iv-2000-*"))),1)

    def test_mismatched_prefix_and_short_input_fail_closed(self):
        self.interrupt()
        for rows,pattern in ((frames(10),"before checkpoint"),
                             (({**r,"raw":[] } for r in frames()),"prefix differs")):
            with self.job(True).acquired() as job:
                job.begin_attempt()
                with self.assertRaisesRegex(ValueError,pattern): list(job.track(rows))
                self.assertEqual(job.state["prefix"]["frames"],500)
                self.assertNotEqual(job.state["phase"],"INPUT_CONSUMED")
        self.assertEqual(list(self.root.glob("iv-2000-*")),[])

    def test_preflight_is_detached_and_durable(self):
        with self.job().acquired() as job:
            p={"coverage":{"rows":123},"signals":[]}
            job.checkpoint_preflight(p)
            p["coverage"]["rows"]=999
            copy=job.cached_preflight()
            copy["coverage"]["rows"]=333
            self.assertEqual(job.cached_preflight()["coverage"]["rows"],123)
        with self.job(True).acquired() as job:
            self.assertEqual(job.cached_preflight()["coverage"]["rows"],123)

    def test_stage_recovery_skips_evaluation(self):
        with self.job().acquired() as job:
            self.complete_inputs(job)
            with patch.object(job,"_commit_stage",side_effect=RuntimeError("interrupted after durable seal")):
                with self.assertRaises(RuntimeError): job.publish(report(),full.write_result_files)
            self.assertEqual(job.state["phase"],"STAGING")
        with self.job(True).acquired() as job:
            path=job.recover_result()
            self.assertTrue((path/"manifest.json").is_file())
            self.assertEqual(job.state["attempt"],1)
            self.assertEqual(job.state["phase"],"COMPLETE")

    def test_rename_before_ledger_commit_recovered_without_duplicate(self):
        with self.job().acquired() as job:
            self.complete_inputs(job)
            original=job.save
            def save():
                if job.state["phase"]=="COMPLETE": raise RuntimeError("power loss after rename")
                original()
            with patch.object(job,"save",side_effect=save):
                with self.assertRaises(RuntimeError): job.publish(report(),full.write_result_files)
            self.assertTrue(job.final.is_dir())
        with self.job(True).acquired() as job:
            self.assertEqual(job.state["phase"],"STAGING")
            self.assertEqual(job.recover_result(),job.final)
        self.assertEqual(len(list(self.root.glob("iv-2000-*"))),1)

    def test_incomplete_stage_preserved_on_explicit_rebuild(self):
        with self.job().acquired() as job:
            self.complete_inputs(job)
            def partial(_,stage):
                (stage/"report.json").write_text("partial")
                raise RuntimeError("interrupted while writing")
            with self.assertRaises(RuntimeError): job.publish(report(),partial)
            abandoned=self.root/job.state["stage"]
        with self.job(True).acquired() as job:
            self.assertIsNone(job.recover_result())
            self.complete_inputs(job)
            final=job.publish(report(),full.write_result_files)
            self.assertEqual(job.state["attempt"],2)
        self.assertEqual((abandoned/"report.json").read_text(),"partial")
        self.assertTrue(final.is_dir())

    def test_corruption_rejected_and_completed_missing_fails(self):
        with self.job().acquired() as job:
            self.complete_inputs(job)
            final=job.publish(report(),full.write_result_files)
        (final/"signals.csv").write_text("damaged")
        with self.job(True).acquired() as job:
            with self.assertRaisesRegex(ValueError,"artifact integrity"): job.recover_result()
        final.rename(self.root/"iv-preserved")
        with self.job(True).acquired() as job:
            with self.assertRaisesRegex(ValueError,"completed replay result missing"): job.recover_result()

    def test_explicit_resume_plan_and_exclusive_lock(self):
        with self.job().acquired() as job:
            with self.assertRaisesRegex(ValueError,"already exists"):
                with self.job().acquired(): pass
            with self.assertRaisesRegex(ValueError,"already running"):
                with self.job(True).acquired(): pass
            with self.assertRaisesRegex(ValueError,"no matching"):
                with self.job(True,"changed-policy").acquired(): pass

    def test_corrupt_ledger_rejected(self):
        with self.job().acquired() as job:
            path=job.directory/"state.json"
        path.write_text('{"payload":{},"sha256":"wrong"}')
        with self.assertRaisesRegex(ValueError,"integrity"):
            with self.job(True).acquired(): pass

    def test_abrupt_process_exit_releases_lock_and_preserves_prefix(self):
        import os
        import subprocess
        import sys
        script="""from pathlib import Path
import json,os,sys
from app.backtesting.iv_replay_job import ReplayJob
root=Path(sys.argv[1])
with ReplayJob(root,json.loads(sys.argv[2]),resume=False).acquired() as job:
    job.begin_attempt()
    stream=job.track({"now_ns":i} for i in range(1000))
    for _ in range(650): next(stream)
    os._exit(91)
"""
        env={**os.environ,"PYTHONPATH":str(Path(full.__file__).resolve().parents[2])}
        process=subprocess.run([sys.executable,"-c",script,str(self.root),j.canonical(plan()).decode()],
                               env=env,timeout=15,capture_output=True)
        self.assertEqual(process.returncode,91,process.stderr.decode())
        with self.job(True).acquired() as job:
            self.assertEqual(job.state["prefix"]["frames"],500)
            job.begin_attempt()
            self.assertEqual(len(list(job.track({"now_ns":i} for i in range(1000)))),1000)

    def test_cli_requires_explicit_resume_and_recovers_exact_job(self):
        import os
        from hashlib import sha256
        root=self.root/"input"; root.mkdir()
        out=self.root/"output"; out.mkdir()
        source=root/"synthetic.sqlite"; source.write_bytes(b"synthetic fixture")
        qual=root/"qualification.json"; qual.write_bytes(b"synthetic worker qualification")
        from app.backtesting.iv_replay_admission import enforce
        cli=["--session","2000-01-03","--input-root",str(root),"--output",str(out),
             "--qualification-report",qual.name,"--qualification-sha256",sha256(qual.read_bytes()).hexdigest(),
             "--iv-db",source.name,"--iv-sha256",sha256(source.read_bytes()).hexdigest(),
             "--index","NIFTY"]
        def evaluate(args,path,future,symbols,*,job=None,check_inputs,receipt_path=None):
            r={"session_date":"2000-01-03","input_mode":"RECONSTRUCTED_SAMPLER_ROWS",
               "status":"PREFLIGHT_ONLY","runtime_parity":False,"signals":[],"coverage_errors":[],
               "coverage":{"indices":{"NIFTY":{"joint_minutes":375}}},
               "native_receipt_verification":{"requirements_met":False}}
            enforce(args,r,symbols)
            if args.execute:
                list(job.track(frames(12)))
                r.update(status="PARTIAL_REPLAY",evaluation={"indices":{}},elapsed_outcomes=[])
            return r
        with patch.dict(os.environ,{"IV_REPLAY_CODE_SHA":"a"*40}), \
             patch("app.backtesting.iv_replay_isolation.verify_worker",return_value={"host_continuity_certified":False}), \
             patch("app.backtesting.iv_replay_isolation.guard_output"), \
             patch("app.backtesting.iv_replay_isolation.worker_sample"), \
             patch("app.backtesting.iv_replay_isolation.worker_measurement",return_value={"synthetic":True}), \
             patch("app.backtesting.iv_replay_qualification.verify_qualification",return_value={"qualified_offline_worker":True}), \
             patch.object(j,"runtime_signature",return_value={"python":"synthetic","installed_packages_sha256":"d"*64}), \
             patch.object(full,"run_saved",side_effect=evaluate) as run, \
             patch("builtins.print"):
            with self.assertRaises(SystemExit): full.main(cli+["--execute"])
            self.assertEqual(run.call_count,0)
            full.main(cli)
            proof=root/"preflight-copy.json"
            proof.write_bytes(next(out.glob("*/report.json")).read_bytes())
            execution=cli+["--execute","--preflight-proof",proof.name,
                           "--preflight-proof-sha256",sha256(proof.read_bytes()).hexdigest()]
            with self.assertRaisesRegex(ValueError,"exact execution plan"):
                full.main(execution+["--move-bps","30"])
            self.assertEqual(run.call_count,1)
            self.assertEqual(len(list(out.glob("iv-job-*"))),0)
            full.main(execution)
            self.assertEqual(run.call_count,2)
            full.main(execution+["--resume"])
            self.assertEqual(run.call_count,2)
            with self.assertRaisesRegex(ValueError,"already exists"): full.main(execution)
            with self.assertRaisesRegex(ValueError,"exact execution plan"): full.main(execution+["--resume","--move-bps","30"])
            proof.write_bytes(proof.read_bytes()+b" ")
            with self.assertRaisesRegex(ValueError,"SHA256 mismatch"): full.main(execution+["--resume"])
            self.assertEqual(run.call_count,2)
        self.assertEqual(len(list(out.glob("iv-2000-*"))),2)
        state=j.read_record(next(out.glob("iv-job-*/state.json")))
        result=next(out.glob("iv-2000-*/manifest.json")).parent
        import json
        output=json.loads((result/"report.json").read_text())
        self.assertEqual(output["manual_preflight_evidence"]["coverage_sha256"],state["manual_preflight_coverage_sha256"])

    def test_semantic_hash_ignores_random_ids_but_not_decisions(self):
        a=report()
        a["signals"]=[{"id":"random-A","underlying":"NIFTY","strategy":"IV_VOLUME_MOMENTUM",
                       "direction":"BULLISH","decision_ns":10,"spot":100.}]
        b=deepcopy(a); b["signals"][0]["id"]="random-B"
        b["evaluation"]["performance"]={"latency":1.2}
        self.assertEqual(j.semantic_signature(a),j.semantic_signature(b))
        b["signals"][0]["decision_ns"]=11
        self.assertNotEqual(j.semantic_signature(a),j.semantic_signature(b))


def test_actual_evaluator_rebuild_matches_uninterrupted(tmp_path,monkeypatch):
    """Production evaluator integration (requires repo backend dependencies)."""
    import sqlite3
    from datetime import date
    from hashlib import sha256
    DAY=date(2026,12,11)  # synthetic evaluator clock, not archive data
    path=tmp_path/"synthetic.sqlite"
    start=full.bounds(DAY)[0]
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE iv_option_observations ("+",".join(full.OPTION_COLUMNS)+")")
        db.execute("CREATE TABLE iv_spot_observations (underlying,source_timestamp_ns,received_at_ns,price)")
        for i in range(16):
            t=start+i*60*full.NS
            db.execute("INSERT INTO iv_spot_observations VALUES (?,?,?,?)",("NIFTY",t,t,25900.0))
            for side in ("CE","PE"):
                qualifies=i==15 and side=="CE"
                row=(f"NIFTY-{side}","NIFTY","2026-12-15",25900.,side,t,t,t,25900.,
                    10.4 if qualifies else 10.0,"ANGEL_ONE",t,104 if qualifies else 99,
                    105 if qualifies else 100,100,900 if qualifies else 1000,t,
                    100+i*10+(100 if qualifies else 0),"WS_QUOTE")
                db.execute("INSERT INTO iv_option_observations VALUES ("+",".join("?" for _ in row)+")",row)
    args=SimpleNamespace(session=DAY,execute=True,allow_partial=True,move_bps=None)
    pins=sha256(path.read_bytes()).hexdigest()
    root=tmp_path/"jobs"; root.mkdir()
    monkeypatch.setattr(j,"CHECKPOINT_FRAMES",4)
    first_plan={**plan("baseline"),"session_date":DAY.isoformat(),"inputs":{"synthetic.sqlite":pins},
                "input_mode":"RECONSTRUCTED_SAMPLER_ROWS","ordered_input_names":["synthetic.sqlite"],
                "runtime":j.runtime_signature(),"allow_partial":True,"move_bps":None,"require_native_receipts":False}
    from app.backtesting import iv_replay_comparison as compare
    def seal_for_comparison(job,report):
        report.update(code_sha=job.plan["code_sha"],inputs=job.plan["inputs"],run_id=job.id,
                      live_accuracy_certified=False,telegram_sent=0,live_orders=0,automatic_execution=False,
                      replay_job={"job_id":job.id,"attempt":job.state["attempt"],
                                  "evaluated_input_prefix":job.state["prefix"],"scanner_state_restored":False})
        report["reproducibility"]=j.semantic_signature(report)
        result=job.publish(report,full.write_result_files)
        state=job.directory/"state.json"
        return compare.load_completed(result,state,
            manifest_pin=sha256((result/"manifest.json").read_bytes()).hexdigest(),
            state_pin=sha256(state.read_bytes()).hexdigest())
    second_plan={**first_plan,"job_label":"interrupted"}
    with j.ReplayJob(root,first_plan,resume=False).acquired() as baseline:
        baseline.begin_attempt()
        reference=full.run_saved(args,path,None,("NIFTY",),job=baseline,check_inputs=lambda:None)
        full.attach_decision_times(reference)
        first_digest=baseline.state["prefix"]
        baseline_result=seal_for_comparison(baseline,reference)
    with j.ReplayJob(root,second_plan,resume=False).acquired() as interrupted:
        interrupted.begin_attempt()
        original=interrupted.track
        def stop_early(stream):
            for n,frame in enumerate(original(stream),1):
                yield frame
                if n==8: raise RuntimeError("synthetic interruption")
        with patch.object(interrupted,"track",side_effect=stop_early):
            import pytest
            with pytest.raises(RuntimeError,match="synthetic interruption"):
                full.run_saved(args,path,None,("NIFTY",),job=interrupted,check_inputs=lambda:None)
        assert interrupted.state["prefix"]["frames"]==4
    with j.ReplayJob(root,second_plan,resume=True).acquired() as resumed:
        resumed.begin_attempt()
        recovered=full.run_saved(args,path,None,("NIFTY",),job=resumed,check_inputs=lambda:None)
        full.attach_decision_times(recovered)
        assert resumed.state["prefix"]==first_digest
        assert len(recovered["signals"])==1
        publication=recovered["signals"][0]["publication_evidence"]
        assert publication["contract"]=="iv-accepted-publication-evidence-v1"
        assert publication["values"]["state"]=="EARLY_ENTRY"
        assert publication["values"]["option_type"]=="CE"
        intelligence=recovered["signal_intelligence"]
        assert intelligence["frame_timeline"]["frame_count"]==16
        assert intelligence["qualified_candidate_count"]>=1
        assert len(intelligence["accepted_signal_context"])==1
        assert recovered["signals"][0]["candidate_id"]==intelligence["accepted_signal_context"][0]["candidate_id"]
        assert intelligence["crossing_attribution"] is None  # explicit barrier not configured
        assert j.semantic_signature(reference)==j.semantic_signature(recovered)
        assert recovered["evaluation"]["telegram_sent"]==0
        resumed_result=seal_for_comparison(resumed,recovered)
        comparison=compare.compare(baseline_result,resumed_result,tolerance_seconds=0)
        assert comparison["same_revision_repeat"]
        assert comparison["alerts"]["counts"]["unchanged_clock"]==1
        assert comparison["alerts"]["counts"]["baseline_only"]==0
        assert comparison["alerts"]["counts"]["candidate_only"]==0
        assert comparison["candidate_transitions"]["status"]=="COMPARED_EXACT_OFFERED_FRAME_AND_CONTRACT"
        assert comparison["candidate_transitions"]["changed_candidates"]==[]
    assert sha256(path.read_bytes()).hexdigest()==pins
