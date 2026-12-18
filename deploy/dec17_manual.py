"""Explicit one-time Dec 17 maintenance. Never delete the live catalog path."""
import datetime as dt
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import time
import urllib.request
from contextlib import closing, contextmanager

def load(name):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).parent/name)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m

snap = load("drive_snapshot.py")
r = load("offline_retention/retire.py")
require = r.require
SERVICE = "algo-trading.service"
NAME = "shared_index_observations_2026_12_17.sqlite3"
NEW = NAME.replace("_17.", "_18.")
HIGH = 1796300675438458622
COUNT = 1880471
MANIFEST = f"{snap.PHYSICAL_REMOTE[:-1]}2/{NAME}/5ccad0e008653a74ff192a11ff7ae0d5/manifest.json"
NAMES = ("iv-skew-flip-banknifty_monthly", "iv-skew-flip-nifty_weekly")


def early(end):
    now = dt.datetime.now(r.IST)
    require(now.date() == dt.date(2026,12,18) and dt.time(5,45) <= now.time() < end,
            "outside Dec18 maintenance window")


def health():
    if subprocess.run(["systemctl","is-active","--quiet",SERVICE]).returncode:
        return False
    try:
        with urllib.request.urlopen("http://127.0.0.1:8000/health/live",timeout=2) as response:
            return json.loads(response.read(4096)).get("status") == "ok"
    except Exception:
        return False


def live():
    for _ in range(45):
        if health():
            print("BACKEND_LIVE",flush=True)
            return
        time.sleep(2)
    raise RuntimeError("CHECK_BACKEND_NOW")


def controls():
    stream,names=r.controls(HIGH)
    require(names == NAMES, "unexpected consumer names")
    require(r.inventory()[0].name == NEW, "newer session missing")
    with r.ro(r.BASE / NEW) as db:
        require(db.execute("SELECT 1 FROM data_catalog WHERE source='shared-index-runner' "
                           "AND timeframe='tick' AND sequence>? LIMIT 1",(HIGH,)).fetchone(),"no newer tick")
    return stream


COMPONENTS = {'': (8891224064, 'cea4f4b775aa9cbe569e5b60be4664b072ec9bb08a9a5970203953a038429939'), '-wal': (11812072, '6118d4ef3c48117aedeb2a38aa8944b4a5caf3d2f88a5796b747a5754cd96bd4')}


def receipt(path):
    stamp=snap.physical_identity(path)
    require(path==r.BASE/NAME and set(stamp)==set(COMPONENTS),"unexpected database or WAL")
    with r.ro(r.STATE/"evidence.sqlite3") as db:
        rows=db.execute("select records,stamp from physical_copies where name=? and manifest=?",
                        (NAME,MANIFEST)).fetchmany(2)
    require(len(rows)==1,"verified manifest receipt missing or ambiguous")
    records,raw=rows[0]
    require(type(records) is int and records==COUNT,"receipt record count mismatch")
    prior=json.loads(raw)
    require(isinstance(prior,dict) and set(prior)==set(stamp),"receipt component mismatch")
    for suffix,(size,digest) in COMPONENTS.items():
        old=prior[suffix]
        expected=stamp[suffix]
        label=suffix or "main"
        require(isinstance(old,list) and len(old)==5 and all(type(x) is int for x in old)
                and old[:3]==expected[:3] and expected[2]==size,"identity or size mismatch "+label)
        print("HASH_CHECK",label,"changed_fields",
              [k for k,a,b in zip(("mtime","ctime"),old[3:],expected[3:]) if a!=b],flush=True)
        fd=os.open(str(path)+suffix,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
        with os.fdopen(fd,"rb") as src:
            def stable():
                st=os.fstat(src.fileno())
                require([st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns]==expected,
                        "component changed "+label)
            stable()
            actual=hashlib.file_digest(src,"sha256").hexdigest()
            stable()
            require(actual==digest,"Drive SHA256 mismatch "+label)
        snap.ensure_identity(path,stamp)
    print("DEC17_SOURCE_HASHES_VERIFIED",flush=True)
    return stamp


def syncdir(path):
    fd=os.open(path,os.O_RDONLY|os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def lease():
    r.inactive()
    with r.OWNER.open("rb") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        s=os.fstat(lock.fileno())
        require(r.file_id(r.OWNER)[:2]==(s.st_dev,s.st_ino),"owner lock changed")
        r.inactive()
        yield


def isolate(path,held,stamp,stream):
    require(not os.path.lexists(held),"held copy already exists")
    require(path.stat().st_dev==held.parent.stat().st_dev,"different filesystems")
    snap.ensure_identity(path,stamp)
    early(dt.time(7,15))
    # Independent systemd fallback if this process dies during maintenance.
    watchdog="dec17-backend-failsafe-"+os.urandom(5).hex()
    subprocess.run(["systemd-run","--unit="+watchdog,"--on-active=180s",
                    "--timer-property=AccuracySec=1s","/usr/bin/systemctl","start",SERVICE],check=True)
    try:
        subprocess.run(["systemctl","stop",SERVICE],check=True,timeout=90)
        with lease():
            require(subprocess.check_output(["systemctl","show",SERVICE,"-p","Result","--value"],
                                            text=True).strip()=="success","unclean stop")
            sig=r.closed_identity(path)
            require(sig[:2]==tuple(stamp[""][:2]) and sig[2]>=8*1024**3,"source replaced")
            require(controls()==stream,"stream changed")
            with r.ro(path,True) as db:
                require(not db.execute("select 1 from sqlite_master where name like 'shared_replay_%'").fetchone(),
                        "replay history protected")
            require(r.closed_identity(path)==sig,"source changed")
            early(dt.time(7,17))
            r.inactive()
            path.rename(held)
            syncdir(held.parent)
            syncdir(path.parent)
            print("HELD",held,flush=True)
    finally:
        subprocess.run(["systemctl","start",SERVICE],check=True)
        live()
        subprocess.run(["systemctl","stop",watchdog+".timer"],check=False)


def verify_closed(held):
    sig=r.closed_identity(held)
    with r.ro(held,True) as db:
        db.execute("pragma cache_size=-8192")
        require(db.execute("pragma quick_check(1)").fetchone()==("ok",),"integrity failed")
        row=db.execute("""select count(*),max(sequence),sum(case when source='shared-index-runner'
            and timeframe='tick' and typeof(sequence)='integer' and sequence>0 then 1 else 0 end)
            from data_catalog""").fetchone()
        require(row==(COUNT,HIGH,COUNT),"closed contents require review")
    require(r.closed_identity(held)==sig,"held copy changed")
    return sig


def archive(held,stream,ip):
    sig=verify_closed(held)
    key=f"{snap.PHYSICAL_REMOTE[:-1]}2/{NAME}/{os.urandom(16).hex()}"
    original=snap.stream_command
    snap.stream_command=lambda:original()+["--bind",ip,"--low-level-retries","5"]
    try:
        entry=snap.stream_component(held,key+"/"+NAME+".zst",list(sig))
        require(r.closed_identity(held)==sig,"closed copy changed")
        payload=dict(database=NAME,records=COUNT,files={NAME:entry},compression="zstd",level=3,
                     source_quick_check="ok",format="sqlite-physical-v2",
                     captured_at=dt.datetime.now(r.IST).isoformat())
        manifest=key+"/manifest.json"
        snap.readback_manifest(manifest,json.dumps(payload,sort_keys=True).encode())
    finally:
        snap.stream_command=original
    print("CLOSED_READBACK_VERIFIED",manifest,flush=True)
    proof=held.parent/"verified.json"
    with proof.open("x") as out:
        json.dump(dict(stream=stream,original=MANIFEST,closed=manifest,entry=entry,records=COUNT,high=HIGH),out)
        out.flush()
        os.fsync(out.fileno())
    syncdir(held.parent)
    require(health() and controls()==stream,"health or stream changed")
    require(not any(os.path.lexists(str(r.BASE/NAME)+s) for s in ("","-wal","-shm","-journal")),
            "old shard reopened")
    require(r.closed_identity(held)==sig,"held file changed")
    early(dt.time(8,10))
    held.unlink()
    syncdir(held.parent)
    print("DEC17_LOCAL_REMOVED",sig[2],"bytes",flush=True)


def run():
    early(dt.time(7,15))
    require(os.geteuid()==0 and health(),"backend not healthy")
    require(os.access(snap.ZSTD,os.X_OK),"zstd missing")
    path=r.BASE/NAME
    with (r.STATE/"worker.lock").open("rb") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        with r.ro(path) as db:
            require(not db.execute("select 1 from sqlite_master where name like 'shared_replay_%'").fetchone(),
                    "replay history protected")
        stamp=receipt(path)
        stream=controls()
        with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as route:
            route.connect(("www.googleapis.com",443))
            ip=route.getsockname()[0]
        folder=r.STATE/"manual-dec17"
        folder.mkdir(mode=0o700)
        held=folder/NAME
        try:
            isolate(path,held,stamp,stream)
            archive(held,stream,ip)
        finally:
            if held.exists():
                print("LOCAL_COPY_RETAINED",held,flush=True)
            elif not any(folder.iterdir()):
                folder.rmdir()


if __name__=="__main__":
    os.umask(0o077)
    if sys.argv[1:]!=["--retire-dec17"]:
        raise SystemExit("explicit --retire-dec17 required")
    run()
