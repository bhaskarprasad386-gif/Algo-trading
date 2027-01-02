"""Tests exercise the dashboard without mounting production data or launching services."""
from copy import deepcopy
from datetime import datetime
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
import time
import unittest
from unittest.mock import patch
from urllib.request import Request, urlopen
from urllib.error import HTTPError
import threading

import dispatcher as d
import gateway as g

DAY="2026-12-31"
SHA="f"*40
PIN="a"*64
ID="9"*24
CAT={"worker_sha":SHA,"block_device":"/dev/vda1","qualification":{"name":"q.json","sha256":PIN},
     "sessions":{DAY:{"iv":{"name":"iv.sqlite3","sha256":PIN},"futures":{"name":"f.sqlite3","sha256":PIN},"move_bps":None}}}
NS=int(datetime.fromisoformat(DAY+"T10:30:00+05:30").timestamp())*10**9+123456789

def fixture():
    a={"candidate_id":1,"underlying":"NIFTY","expiry":"2027-01-05","strategy":"IV_VOLUME_MOMENTUM",
       "direction":"BULLISH","strike":25000,"option_type":"CE","decision_ns":NS,
       "reference_spot":25005,"decision":"ACCEPTED","decision_reason":None,"accepted_event_id":4,
       "features":{"iv_change_points":0.29,"volume_ratio":3.2,"secret_not_allowed":"private"}}
    b={**a,"candidate_id":2,"decision_ns":NS+1_000_000_000,"decision":"STORE_REJECTED",
       "decision_reason":"COOLDOWN","accepted_event_id":None}
    return {"session_date":DAY,"code_sha":SHA,"status":"PARTIAL_REPLAY","input_mode":"RECONSTRUCTED_SAMPLER_ROWS",
            "runtime_parity":False,"automatic_execution":False,"telegram_sent":0,"live_orders":0,
            "coverage_errors":[],"signals":[{**a,"id":4,"max_observed_crossing_lead_seconds":42}],
            "evaluation":{"qualified_setup_research":{"population":"QUALIFIED_CANDIDATES_BEFORE_PUBLICATION","rows":[a,b]}},
            "signal_intelligence":{"qualified_candidate_outcomes":[{"candidate_id":i,"horizons_seconds":{
                "300":{"status":"OBSERVED","directional_bps":12.5,"mfe_bps":18,"mae_bps":2},
                "600":{"status":"CENSORED","reason":"OBSERVATION_GAP"}}} for i in (1,2)]},
            "independent_session_moves":{"barrier_bps":10,"indices":{"NIFTY":{"300":{"moves":[
                {"crossing_source_ns":NS+42*10**9,"direction":"BULLISH","crossing_bps":12,
                 "matching_status":"PRIOR_ACCEPTED","lead_seconds_to_crossing":42}]}}}}}

class ProjectionTests(unittest.TestCase):
    def test_real_contract_projection(self):
        result=d.project(fixture(),DAY,SHA)
        self.assertEqual((result["accepted_count"],result["candidate_count"],result["crossing_count"]),(1,2,1))
        row=result["opportunities"][0]
        self.assertEqual(row["time_ist"],DAY+"T10:30:00.123+05:30")
        self.assertEqual(row["outcomes"]["300"]["directional_bps"],12.5)
        self.assertIsNone(row["outcomes"]["600"]["directional_bps"])
        self.assertNotIn("secret_not_allowed",row["features"])
        self.assertEqual(result["opportunities"][1]["reason"],"COOLDOWN")
        self.assertEqual(result["crossings"][0]["lead_seconds"],42)
    def test_no_fake_crossings(self):
        f=fixture(); del f["independent_session_moves"]
        result=d.project(f,DAY,SHA)
        self.assertIsNone(result["move_bps"])
        self.assertEqual(result["crossing_count"],0)
    def test_reject_invalid_evidence(self):
        for key,v in (("code_sha","b"*40),("live_orders",1),("runtime_parity",True),("automatic_execution",True),("session_date","2027-01-01")):
            f=fixture(); f[key]=v
            with self.subTest(key=key),self.assertRaises(ValueError):d.project(f,DAY,SHA)
        f=fixture(); f["signals"]=[]
        with self.assertRaises(ValueError):d.project(f,DAY,SHA)
        f=fixture(); f["signal_intelligence"]["qualified_candidate_outcomes"].pop()
        with self.assertRaises(ValueError):d.project(f,DAY,SHA)
    def test_pins_and_duplicate_json(self):
        self.assertEqual(d.pin({"name":"file.sqlite3","sha256":PIN})["sha256"],PIN)
        for bad in ("../live.db","/opt/live.db","-execute","a/b","x y"):
            with self.assertRaises(ValueError):d.pin({"name":bad,"sha256":PIN})
        with self.assertRaises(ValueError):d.strict_json('{"op":"job","op":"execute"}')
        with self.assertRaises(ValueError):d.strict_json('{"value":NaN}')
    def test_fixed_worker_args(self):
        w=d.Worker(CAT)
        a=w.arguments({"id":ID,"session":DAY,"proof_sha256":PIN},True)
        self.assertEqual(a[0:2],["/bin/bash",str(d.LAUNCHER)])
        self.assertIn("BOTH",a)
        self.assertIn("dashboard-proof-"+ID+".json",a)
        self.assertNotIn("--allow-partial",a)
        self.assertNotIn("--resume",a)
        self.assertNotIn("--synthetic-load",a)

class FakeWorker:
    def __init__(self,blocked=False):
        self.calls=[]; self.event=Event(); self.blocked=blocked
    def run(self,job,execute):
        self.calls.append(execute)
        if not self.event.wait(2):raise RuntimeError("fixture timed out")
        if execute:return "result",d.project(fixture(),DAY,SHA)
        return "proof",{"gate":"BLOCKED" if self.blocked else "ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION",
                        "proof_sha256":PIN,"blockers":[],"coverage_errors":[],"coverage":{}}

class StateTests(unittest.TestCase):
    def setUp(self):
        self.tmp=TemporaryDirectory(); self.addCleanup(self.tmp.cleanup)
        self.state=Path(self.tmp.name); self.worker=FakeWorker(); self.config=deepcopy(CAT)
        self.guard=patch.object(d,"off_market",return_value=None); self.guard.start(); self.addCleanup(self.guard.stop)
        self.controller=d.Controller(self.config,self.state,self.worker)
    def wait_done(self):
        for _ in range(200):
            with self.controller.lock:
                if self.controller.active is None:return
            time.sleep(.01)
        self.fail("worker not finished")
    def start(self):
        return self.controller.request({"op":"preflight","session":DAY})
    def test_manual_two_phase_and_single_worker(self):
        self.assertEqual(self.worker.calls,[])
        self.controller.request({"op":"catalog"})
        self.assertEqual(self.worker.calls,[])
        with self.assertRaises(ValueError):self.controller.request({"op":"preflight","session":"2099-01-01"})
        j=self.start()
        with self.assertRaises(ValueError):self.start()
        with self.assertRaises(ValueError):self.controller.request({"op":"execute","id":j["id"],"proof_sha256":PIN})
        self.worker.event.set(); self.wait_done()
        self.assertEqual(self.controller.request({"op":"job","id":j["id"]})["status"],"READY")
        self.assertEqual(self.worker.calls,[False])
        with self.assertRaises(ValueError):self.controller.request({"op":"execute","id":j["id"],"proof_sha256":"b"*64})
        self.controller.request({"op":"execute","id":j["id"],"proof_sha256":PIN})
        self.wait_done()
        self.assertEqual(self.worker.calls,[False,True])
        self.assertEqual(self.controller.request({"op":"job","id":j["id"]})["status"],"COMPLETE")
        for kind,total in (("accepted",1),("qualified",2),("crossings",1)):
            page=self.controller.request({"op":"rows","id":j["id"],"kind":kind,"index":"BOTH","offset":0})
            self.assertEqual(page["total"],total)
        self.assertEqual(self.controller.request({"op":"rows","id":j["id"],"kind":"accepted","index":"BANKNIFTY","offset":0})["total"],0)
        with self.assertRaises(ValueError):self.controller.request({"op":"execute","id":j["id"],"proof_sha256":PIN})
    def test_changed_binding_requires_new_preflight(self):
        self.worker.event.set(); j=self.start(); self.wait_done()
        self.config["worker_sha"]="b"*40
        with self.assertRaises(ValueError):self.controller.request({"op":"execute","id":j["id"],"proof_sha256":PIN})
        self.assertEqual(self.worker.calls,[False])
    def test_blocked_preflight(self):
        self.worker.blocked=True; self.worker.event.set(); j=self.start(); self.wait_done()
        self.assertEqual(self.controller.request({"op":"job","id":j["id"]})["status"],"BLOCKED")
        with self.assertRaises(ValueError):self.controller.request({"op":"execute","id":j["id"],"proof_sha256":PIN})
    def test_restart_no_automatic_retry(self):
        d.atomic_json(self.state/"jobs.json",{ID:{"id":ID,"status":"REPLAY_RUNNING","session":DAY}},d.MAX_PROOF)
        other=d.Controller(self.config,self.state,self.worker)
        self.assertEqual(other.request({"op":"job","id":ID})["status"],"INTERRUPTED")
        self.assertEqual(self.worker.calls,[])
    def test_market_gate(self):
        with patch.object(d,"off_market",side_effect=ValueError("market")):
            with self.assertRaises(ValueError):self.start()
        self.assertEqual(self.worker.calls,[])

class GatewayTests(unittest.TestCase):
    def test_routes(self):
        p=g.PREFIX
        self.assertEqual(g.route("GET",p+"/catalog"),{"op":"catalog"})
        self.assertEqual(g.route("POST",p+"/preflight",{"session":DAY})["session"],DAY)
        self.assertEqual(g.route("POST",p+"/jobs/"+ID+"/execute",{"proof_sha256":PIN})["op"],"execute")
        self.assertEqual(g.route("GET",p+"/jobs/"+ID+"/rows?kind=accepted&index=BOTH&offset=50")["offset"],50)
        for method,url,body in [("POST",p+"/preflight",{"session":DAY,"command":"bash"}),
                                ("POST",p+"/jobs/"+ID+"/execute",{"proof_sha256":PIN,"args":["--allow-partial"]}),
                                ("GET",p+"/jobs/../../etc/passwd",None),
                                ("GET",p+"/jobs/"+ID+"/rows?kind=accepted&kind=qualified&index=BOTH&offset=0",None),
                                ("GET","/api/v1/market-data/live-health",None)]:
            with self.subTest(url=url), self.assertRaises(ValueError):g.route(method,url,body)
    def test_unauthorized_requests_never_forward(self):
        server=g.BoundedServer(("127.0.0.1",0),g.Handler)
        server.token=PIN.encode(); server.dispatch_socket=Path("/unused")
        thread=threading.Thread(target=server.serve_forever,daemon=True); thread.start()
        try:
            url="http://127.0.0.1:"+str(server.server_port)+g.PREFIX+"/catalog"
            with patch.object(g,"forward",return_value={"ok":True,"data":{"sessions":[]}}) as f:
                for key in ("","Bearer "+"b"*64):
                    with self.assertRaises(HTTPError) as e:urlopen(Request(url,headers={"Authorization":key}),timeout=2)
                    self.assertEqual(e.exception.code,401)
                f.assert_not_called()
                with urlopen(Request(url,headers={"Authorization":"Bearer "+PIN}),timeout=2) as r:
                    self.assertEqual(json.load(r),{"sessions":[]})
                f.assert_called_once()
        finally:
            server.shutdown(); server.server_close(); thread.join(2)

if __name__=="__main__":unittest.main()
