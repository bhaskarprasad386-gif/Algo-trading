"""Invoke the actual loopback gateway on an explicitly disposable CI machine."""
from hashlib import sha256
import json
import os
from pathlib import Path
import socket
import stat
import subprocess
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

BASE="http://127.0.0.1:8768/api/v1/offline-backtesting"
DAY="2000-01-03"
ROOT=Path("/srv/iv-replay/input")
OUTPUT=Path("/var/lib/algo-iv-offline-replay")
CONFIG=Path("/etc/algo-iv-backtesting")
SOCK=Path("/run/algo-iv-dashboard/dispatch.sock")

def require(ok,message):
    if not ok: raise RuntimeError(message)

def run():
    require(os.geteuid()==0 and os.environ.get("IV_DISPOSABLE_CI")=="1"
            and os.environ.get("GITHUB_ACTIONS")=="true" and os.environ.get("RUNNER_ENVIRONMENT")=="github-hosted","disposable root CI only")
    config=json.loads((CONFIG/"catalog.json").read_text())
    require(set(config["sessions"])=={DAY}
            and config["sessions"][DAY]["iv"]["name"]=="synthetic-iv.sqlite"
            and config["sessions"][DAY]["futures"]["name"]=="synthetic-futures.sqlite","synthetic catalog only")
    for name in ("algo-trading","algo-vptx","algo-positioning","algo-frontend"):
        require(subprocess.check_output(["systemctl","show",name+".service","-p","LoadState","--value"],
                text=True).strip()=="not-found","production service present, refusing acceptance")
    token=(CONFIG/"owner-token").read_text().strip()
    def req(path,body=None,*,key=token,expected=200):
        data=None if body is None else json.dumps(body).encode()
        headers={"Content-Type":"application/json"}
        if key: headers["Authorization"]="Bearer "+key
        try:
            with urlopen(Request(BASE+path,data=data,headers=headers,method="GET" if data is None else "POST"),timeout=25) as r:
                require(r.status==expected,"unexpected gateway status")
                require(r.headers.get("Cache-Control")=="no-store","response not fenced from cache")
                return json.load(r)
        except HTTPError as e:
            require(e.code==expected,"unexpected gateway HTTP status "+str(e.code))
            return json.load(e)
    def eventually_catalog():
        for _ in range(30):
            try: return req("/catalog")
            except (URLError,ConnectionError): time.sleep(1)
        raise RuntimeError("gateway not ready")
    def wait_job(ident,phase,target,seconds):
        end=time.monotonic()+seconds
        while time.monotonic()<end:
            row=req("/jobs/"+ident)
            if row["status"]==target:return row
            require(row["status"]==phase,"worker ended without "+target+": "+str(row.get("error",row["status"])))
            time.sleep(3)
        raise TimeoutError("manual worker did not complete in bounded CI time")

    catalog=eventually_catalog()
    require(catalog["sessions"]==[DAY] and catalog["automatic_execution"] is False and not catalog["jobs"] and not catalog["busy"],
            "unexpected automatic work or dates")
    req("/catalog",key="",expected=401)
    req("/catalog",key="0"*64,expected=401)
    # Root peer is deliberately NOT the gateway UID and must not reach even
    # catalog operations. Root's filesystem privilege is not an IPC credential.
    with socket.socket(socket.AF_UNIX,socket.SOCK_STREAM) as s:
        s.settimeout(3); s.connect(str(SOCK))
        try:
            s.sendall(b'{"op":"catalog"}\n')
            require(s.recv(4096)==b"","wrong peer UID reached dispatcher")
        except (BrokenPipeError,ConnectionResetError):
            pass
    require(stat.S_IMODE(SOCK.stat().st_mode)==0o660,"dispatcher socket not private")
    req("/preflight",{"session":"2099-01-01"},expected=409)
    req("/preflight",{"session":DAY,"command":"not allowed"},expected=400)
    pre=req("/preflight",{"session":DAY})
    ident=pre["id"]
    req("/preflight",{"session":DAY},expected=409)
    req("/jobs/"+ident+"/execute",{"proof_sha256":"0"*64},expected=409)
    ready=wait_job(ident,"PREFLIGHT_RUNNING","READY",360)
    require(ready["preflight"]["coverage_errors"]==[] and all(
        ready["preflight"]["coverage"][s]["joint_minutes"]==375 for s in ("NIFTY","BANKNIFTY")),
        "synthetic session coverage mismatch")
    proof=ROOT/("dashboard-proof-"+ident+".json")
    raw=proof.read_bytes()
    require(sha256(raw).hexdigest()==ready["proof_sha256"] and proof.stat().st_uid==0 and
            stat.S_IMODE(proof.stat().st_mode)==0o444,"preflight proof handoff not immutable and pinned")
    require(json.loads(raw)["signals"]==[],"preflight emitted alerts")
    require(not list(OUTPUT.glob("iv-job-*")),"preflight executed replay")
    req("/jobs/"+ident+"/execute",{"proof_sha256":"0"*64},expected=409)
    req("/jobs/"+ident+"/execute",{"proof_sha256":ready["proof_sha256"]})
    result=wait_job(ident,"REPLAY_RUNNING","COMPLETE",900)
    report_path=OUTPUT/result["worker_artifact"]/"report.json"
    report=json.loads(report_path.read_bytes())
    summary=result["result"]
    require(report["code_sha"]==config["worker_sha"] and report["runtime_parity"] is False
            and report["automatic_execution"] is False and report["live_orders"]==0 and report["telegram_sent"]==0,
            "worker reported a live action or wrong candidate")
    require(report["manual_preflight_evidence"]["proof_sha256"]==ready["proof_sha256"],
            "result is not bound to reviewed preflight")
    require(set(report["evaluation"]["indices"])=={"NIFTY","BANKNIFTY"}
            and all(v["frames"]==375 for v in report["evaluation"]["indices"].values()),
            "real evaluator did not scan both complete synthetic sessions")
    require(summary["accepted_count"]==len(report["signals"])
            and summary["candidate_count"]==len(report["evaluation"]["qualified_setup_research"]["rows"]),
            "dashboard counts differ from sealed evaluator results")
    require(summary["crossing_count"]>0,"known synthetic spot move missing from crossing report")
    for kind,count in (("accepted",summary["accepted_count"]),("qualified",summary["candidate_count"]),("crossings",summary["crossing_count"])):
        rows=[]
        for offset in range(0,max(1,count),50):
            page=req(f"/jobs/{ident}/rows?kind={kind}&index=BOTH&offset={offset}")
            require(page["total"]==count and len(page["rows"])<=50,"pagination count mismatch")
            rows.extend(page["rows"])
        require(len(rows)==count and all(r["time_ist"].startswith(DAY+"T") and
                r["time_ist"].endswith("+05:30") for r in rows),"row/timestamp accounting mismatch")
        split=sum(req(f"/jobs/{ident}/rows?kind={kind}&index={s}&offset=0")["total"] for s in ("NIFTY","BANKNIFTY"))
        require(split==count,"index filter accounting mismatch")
    req("/jobs/"+ident+"/execute",{"proof_sha256":ready["proof_sha256"]},expected=409)
    require(len(list(OUTPUT.glob("iv-job-*")))==1,"unexpected extra execution")
    # Verify that controller restart reads its sealed projection and never
    # starts a replay automatically. Unit startup remains explicit.
    subprocess.run(["systemctl","stop","algo-iv-backtesting-gateway.service","algo-iv-backtesting-dispatch.service"],check=True)
    subprocess.run(["systemctl","start","algo-iv-backtesting-gateway.service"],check=True)
    after=eventually_catalog()
    require(not after["busy"] and len(after["jobs"])==1 and after["jobs"][0]["status"]=="COMPLETE",
            "restart did not preserve terminal job")
    require(req("/jobs/"+ident+"/rows?kind=crossings&index=BOTH&offset=0")["total"]==summary["crossing_count"]
            and len(list(OUTPUT.glob("iv-job-*")))==1,"restart changed result or executed replay")
    print(json.dumps({"contract":"iv-dashboard-real-systemd-synthetic-acceptance-v1","synthetic_only":True,
        "worker_sha":config["worker_sha"],"session":DAY,"worker_evaluator_executed":True,
        "accepted_replay_alerts":summary["accepted_count"],"qualified_candidates":summary["candidate_count"],
        "observed_crossings":summary["crossing_count"],"market_data_used":False,
        "vps_certified":False,"live_feed_continuity_certified":False,"status":"PASS"},sort_keys=True))

if __name__=="__main__":run()
