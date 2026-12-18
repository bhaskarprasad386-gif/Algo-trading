"""Morning recovery for yesterday only. No power to stop services or delete data."""
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import socket
import sqlite3
import sys
import time
from contextlib import closing

sys.path.insert(0,str(Path(__file__).resolve().parent))
import drive_snapshot as snap


def route():
    with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as sock:
        sock.connect(("www.googleapis.com",443))
        return sock.getsockname()[0]


def target(now):
    local=now.astimezone(snap.IST)
    if local.hour not in (5,6) or local.minute > 5:
        raise RuntimeError("OUTSIDE_RETRY_WINDOW")
    day=local.date()-dt.timedelta(days=1)
    return f"shared_index_observations_{day:%Y_%m_%d}.sqlite3"


def run(now=lambda:dt.datetime.now(snap.IST),sleep=time.sleep,resolve=route):
    start=now()
    name=target(start)
    path=snap.BASE/name
    with (snap.STATE/"worker.lock").open("rb") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        if path not in snap.sources():
            raise RuntimeError("NO_YESTERDAY_FILE "+name)
        stamp=snap.physical_identity(path)
        if any(start.timestamp()-max(x[3:])/1e9 < 600 for x in stamp.values()):
            raise RuntimeError("SOURCE_RECENTLY_CHANGED "+name)
        key=json.dumps(stamp,sort_keys=True)
        uri=(snap.STATE/"evidence.sqlite3").as_uri()+"?mode=rw"
        with closing(sqlite3.connect(uri,uri=True,timeout=2)) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("PRAGMA synchronous=FULL")
            def receipt():
                return db.execute("SELECT records,manifest FROM physical_copies WHERE name=? AND stamp=?",
                                  (name,key)).fetchone()
            if receipt() or db.execute("SELECT 1 FROM copies WHERE name=? AND stamp=?",
                                      (name,snap.signature(path))).fetchone():
                snap.ensure_identity(path,stamp)
                print("EXISTING_RECEIPT",name,flush=True)
                return
            sleep(30)
            address=resolve()
            if target(now())!=name:
                raise RuntimeError("DAY_CHANGED")
            snap.ensure_identity(path,stamp)
            original=snap.stream_command
            try:
                snap.stream_command=lambda:original()+["--bind",address,"--low-level-retries","5"]
                print("RETRY_STARTED",name,"IPv4",flush=True)
                snap.physical_snapshot(path,db)
            finally:
                snap.stream_command=original
            row=receipt()
            snap.ensure_identity(path,stamp)
            if not row or type(row[0]) is not int or row[0]<1 or not row[1]:
                raise RuntimeError("MISSING_RETRY_RECEIPT")
            print("RETRY_READBACK_VERIFIED",name,*row,flush=True)


if __name__=="__main__":
    os.umask(0o077)
    run()
