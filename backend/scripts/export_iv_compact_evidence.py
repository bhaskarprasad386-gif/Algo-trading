"""Bounded compact saved-alert research export, not evaluator replay or training.

Run on a closed backup by default. Explicit --allow-live-read permits one
short read-only snapshot of yesterday's SQLite evidence off-market. No raw
journal copy, application startup, broker calls, model fitting or deletion.
"""
from __future__ import annotations

import argparse
from contextlib import closing
from datetime import date,datetime,time
import gzip
from hashlib import sha256
import json
from math import isfinite
import os
from pathlib import Path
import runpy
import shutil
import sqlite3
import stat
import tempfile
from time import monotonic
from zoneinfo import ZoneInfo

IST=ZoneInfo("Asia/Kolkata")
NS=10**9
SYMBOLS=("NIFTY","BANKNIFTY")
MAX_ALERTS=4000
MAX_METADATA=65536
MAX_RAW=8*1024*1024
MAX_COMPRESSED=2*1024*1024
MAX_DIRECTORY=512*1024*1024
MIN_FREE=3*1024**3
MAX_FILES=366
HORIZONS=(1,3,5,15,30)
# Load the existing pure feature whitelist without importing the application
# package (its __init__ imports the store and runtime dependencies).
FEATURES=runpy.run_path(str(Path(__file__).resolve().parents[1]/
    "app/scanner/iv_skew_flip/alerts/research_features.py"))["accepted_signal_features"]


def _num(value):
    return type(value) in (int,float) and isfinite(value)


def _json(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def _outcomes(conn,row,end):
    base=row["spot"]
    if not _num(base) or base<=0 or row["direction"] not in {"BULLISH","BEARISH"}:
        return {"quality":"REFERENCE_UNAVAILABLE","observations":0,"horizons":{}}
    side=1 if row["direction"]=="BULLISH" else -1
    count=0
    mfe=mae=0.
    first=None
    horizons={}
    for obs in conn.execute("""SELECT source_timestamp_ns,received_at_ns,price
        FROM iv_spot_observations WHERE underlying=? AND source_timestamp_ns>?
        AND source_timestamp_ns<? AND received_at_ns>? AND received_at_ns<?
        ORDER BY source_timestamp_ns LIMIT 1000""",
        (row["underlying"],row["observed_at_ns"],end,row["observed_at_ns"],end)):
        if not _num(obs["price"]) or obs["price"]<=0 or obs["received_at_ns"]<obs["source_timestamp_ns"]:
            continue
        count+=1
        move=side*(obs["price"]-base)/base*10000
        mfe=max(mfe,move)
        mae=max(mae,-move)
        if first is None and move:
            first="FAVORABLE" if move>0 else "ADVERSE"
        if count in HORIZONS:
            horizons[str(count)]={"source_ns":obs["source_timestamp_ns"],
                "elapsed_seconds":(obs["source_timestamp_ns"]-row["observed_at_ns"])/NS,
                "signed_move_bps":round(move,8),"mfe_bps":round(mfe,8),"mae_bps":round(mae,8)}
        if count==30:
            break
    return {"quality":"SAVED_SOURCE_ORDER_ONLY","observations":count,
            "first_nonflat_direction":first,"horizons":horizons}


def extract(path,day,*,allow_live_read=False,timeout_seconds=60):
    if type(day) is not date or not 1<=timeout_seconds<=90:
        raise ValueError("invalid export bounds")
    local=datetime.now(IST)
    if allow_live_read and (day>=local.date() or (local.weekday()<5 and time(9,0)<=local.time()<time(15,45))):
        raise ValueError("live read allowed only for prior dates outside ordinary market hours")
    source=Path(path).resolve(strict=True)
    if not source.is_file():
        raise ValueError("regular database required")
    if not allow_live_read and any(Path(str(source)+s).exists() for s in ("-wal","-shm","-journal")):
        raise ValueError("closed backup required; SQLite sidecars present")
    before=source.stat()
    start,end=(int(datetime.combine(day,t,IST).timestamp())*NS for t in (time(9,15),time(15,30)))
    deadline=monotonic()+timeout_seconds
    rows=[]
    counts={s:{"saved_entries":0,"complete_30_updates":0,"first_adverse":0,
               "feature_errors":0} for s in SYMBOLS}
    with closing(sqlite3.connect(source.as_uri()+"?mode=ro",uri=True,timeout=1)) as conn:
        conn.row_factory=sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        conn.execute("PRAGMA temp_store=FILE")
        conn.execute("PRAGMA cache_size=-4096")
        conn.set_progress_handler(lambda:int(monotonic()>deadline),1000)
        conn.execute("BEGIN")
        for symbol in SYMBOLS:
            # Include later invalidated/expired accepted entries, not just
            # currently EARLY_ENTRY. Never use lifecycle state as a predictor.
            result=conn.execute("""SELECT id,underlying,expiry,strategy,strike,direction,option_type,
                state,observed_at_ns,spot,iv_change_points,volume_ratio,delivery_status,
                CASE WHEN length(CAST(metadata_json AS BLOB))<=? THEN metadata_json ELSE NULL END AS metadata_json
                FROM iv_early_entry_alert_events WHERE underlying=? AND observed_at_ns>=?
                AND observed_at_ns<? AND state IN ('EARLY_ENTRY','INVALIDATED','EXPIRED')
                ORDER BY observed_at_ns,id LIMIT ?""",(MAX_METADATA,symbol,start,end,MAX_ALERTS+1))
            for saved in result:
                if len(rows)>=MAX_ALERTS or monotonic()>deadline:
                    raise ValueError("export alert/time bound reached; no partial report")
                row=dict(saved)
                c=counts[symbol]
                c["saved_entries"]+=1
                try:
                    metadata=json.loads(row.pop("metadata_json") or "null")
                    if not isinstance(metadata,dict):
                        raise ValueError("missing or oversized metadata")
                    features=FEATURES({**row,"metadata":metadata})
                    # Permit only finite numeric values, nulls and bounded
                    # categorical strings; no opaque metadata or credentials.
                    if any(v is not None and not _num(v) and
                           not (isinstance(v,str) and len(v)<=100) for v in features.values()):
                        raise ValueError("invalid feature")
                except (ValueError,TypeError,OverflowError):
                    features=None
                    c["feature_errors"]+=1
                outcome=_outcomes(conn,row,end)
                c["complete_30_updates"]+=int(outcome["observations"]==30)
                c["first_adverse"]+=int(outcome.get("first_nonflat_direction")=="ADVERSE")
                rows.append({"event_id":row["id"],"underlying":symbol,
                    "expiry":row["expiry"],"strike":row["strike"],"decision_ns":row["observed_at_ns"],
                    "strategy":row["strategy"],"direction":row["direction"],
                    "saved_state":row["state"],"delivery_status":row["delivery_status"],
                    "features":features,"outcome":outcome})
        conn.rollback()
    if not allow_live_read:
        after=source.stat()
        if (before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns,before.st_ctime_ns)!=(
                after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns):
            raise ValueError("source changed during export")
    if not rows:
        raise ValueError("no saved entry evidence for session")
    return {"contract":"iv-compact-saved-alert-evidence-v1","session_date":day.isoformat(),
        "population":"SAVED_ACCEPTED_ENTRY_STATES_ONLY","indices":counts,"rows":rows,
        "source":"READ_ONLY_SQLITE_SNAPSHOT" if allow_live_read else "CLOSED_SQLITE_BACKUP",
        "chart_history_available":False,"exact_evaluator_frame_parity":False,
        "missed_market_moves_measured":False,"training_ready":False,
        "source_authenticity_certified":False,"live_accuracy_certified":False}


def save(report,directory,*,min_free=MIN_FREE):
    root=Path(directory)
    root.mkdir(mode=0o700,exist_ok=True)
    info=root.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode&0o077:
        raise ValueError("private exporter-owned directory required")
    total=0
    count=0
    for p in root.iterdir():
        s=p.lstat()
        if not stat.S_ISREG(s.st_mode) or s.st_uid!=os.geteuid() or s.st_nlink!=1:
            raise ValueError("unexpected export directory entry")
        total+=s.st_size
        count+=1
        if count>=MAX_FILES:
            raise ValueError("export file count limit")
    day=date.fromisoformat(report["session_date"]).isoformat()
    dest=root/(day+".json.gz")
    raw=_json(report)+b"\n"
    if len(raw)>MAX_RAW:
        raise ValueError("uncompressed export bound")
    packed=gzip.compress(raw,compresslevel=6,mtime=0)
    if len(packed)>MAX_COMPRESSED or total+len(packed)>MAX_DIRECTORY:
        raise ValueError("compact storage budget exhausted")
    if shutil.disk_usage(root).free-len(packed)<min_free:
        raise ValueError("disk reserve reached")
    fd,tmp=tempfile.mkstemp(dir=root,suffix=".partial")
    try:
        with os.fdopen(fd,"wb") as stream:
            stream.write(packed)
            stream.flush()
            os.fsync(stream.fileno())
        # Atomic exclusive publication; never overwrite existing evidence.
        os.link(tmp,dest)
        os.unlink(tmp)
        dirfd=os.open(root,os.O_RDONLY|os.O_DIRECTORY)
        try:
            os.fsync(dirfd)
        finally:
            os.close(dirfd)
    finally:
        Path(tmp).unlink(missing_ok=True)
    return {"path":str(dest),"session_date":day,"rows":len(report["rows"]),
            "uncompressed_bytes":len(raw),"compressed_bytes":len(packed),
            "sha256":sha256(packed).hexdigest(),"indices":report["indices"],
            "training_ready":False}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sqlite",required=True)
    parser.add_argument("--session",required=True,type=date.fromisoformat)
    parser.add_argument("--output-directory",required=True)
    parser.add_argument("--allow-live-read",action="store_true")
    args=parser.parse_args()
    print(json.dumps(save(extract(args.sqlite,args.session,allow_live_read=args.allow_live_read),
                          args.output_directory),sort_keys=True,allow_nan=False))


if __name__=="__main__":
    main()
