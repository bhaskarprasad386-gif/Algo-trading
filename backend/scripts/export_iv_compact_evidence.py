"""Bounded compact saved-alert research export, not evaluator replay or training.

Run on a closed backup by default. Explicit --allow-live-read permits one
short read-only snapshot of yesterday's SQLite evidence off-market. No raw
journal copy, application startup, broker calls, model fitting or deletion.
"""
from __future__ import annotations

import argparse
from contextlib import closing,contextmanager,ExitStack
from datetime import date,datetime,time
import gzip
import fcntl
import resource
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
SPOT_KEYS={"NIFTY":"NSE:NSE:99926000","BANKNIFTY":"NSE:NSE:99926009"}
MAX_ALERTS=4000
MAX_METADATA=65536
MAX_RAW=8*1024*1024
MAX_COMPRESSED=2*1024*1024
MAX_DIRECTORY=512*1024*1024
MIN_FREE=3*1024**3
MAX_FILES=366
HORIZONS=(1,3,5,15,30)
CATEGORIES={
    "strategy":{"IV_VOLUME_MOMENTUM","OI_WALL_REJECTION"},
    "direction":{"BULLISH","BEARISH"},
    "regime":{"TREND_UP","TREND_DOWN","BALANCED_OR_MIXED"},
    "futures_positioning":{"LONG_BUILD_UP","SHORT_COVERING","SHORT_BUILD_UP","LONG_UNWINDING","PRICE_FLAT"},
    "futures_alignment":{"ALIGNED","OPPOSED","MIXED","UNAVAILABLE"},
}
NUMERIC={"iv_change_points","volume_ratio","strike_distance_bps","option_oi_change_pct",
    "regime_efficiency","support_distance_bps","resistance_distance_bps",
    "basis_change_bps","futures_price_change_bps","futures_oi_change"}
DELIVERY={"PENDING","SENT","FAILED","SENDING","SKIPPED","DISABLED",
          "RETRY","WAITING_CONFIG","UNCERTAIN"}
# Load the existing pure feature whitelist without importing the application
# package (its __init__ imports the store and runtime dependencies).
FEATURES=runpy.run_path(str(Path(__file__).resolve().parents[1]/
    "app/scanner/iv_skew_flip/alerts/research_features.py"))["accepted_signal_features"]


def _num(value):
    return type(value) in (int,float) and -1e15<=value<=1e15 and isfinite(value)


def _json(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def _journal_ticks(conn,row,end):
    # Use the existing per-instrument timestamp index. Never scan all
    # option/futures payloads or copy the daily journal.
    for stamp,seq,raw in conn.execute("""SELECT timestamp_ns,sequence,
        CASE WHEN length(CAST(payload_json AS BLOB))<=65536 THEN payload_json ELSE NULL END
        FROM data_catalog WHERE source='shared-index-runner' AND instrument=?
        AND timeframe='tick' AND timestamp_ns>? AND timestamp_ns<?
        ORDER BY timestamp_ns,sequence LIMIT 1000""",
        (SPOT_KEYS[row["underlying"]],row["observed_at_ns"],end)):
        if type(seq) is not int or seq<=0 or raw is None:
            continue
        try:
            payload=json.loads(raw)
            if not isinstance(payload,dict):
                continue
            if (payload.get("instrument_type")!="index" or
                    payload.get("exchange_timestamp_ns")!=stamp or
                    payload.get("timestamp_ns")!=stamp or
                    ":".join(str(payload.get(k)) for k in ("exchange","segment","token"))!=SPOT_KEYS[row["underlying"]]
                    or payload.get("underlying") not in (None,row["underlying"])):
                continue
            received=payload.get("received_at_wall_ns")
            if received is None:
                received=payload.get("journal_received_at_ns")
            yield {"source_timestamp_ns":stamp,"received_at_ns":received,"price":payload.get("ltp")}
        except (ValueError,TypeError,RecursionError):
            continue


def _outcomes(conn,row,end,*,journal=None):
    base=row["spot"]
    if not _num(base) or not 0<base<1e9 or row["direction"] not in {"BULLISH","BEARISH"}:
        return {"quality":"REFERENCE_UNAVAILABLE","observations":0,"horizons":{}}
    side=1 if row["direction"]=="BULLISH" else -1
    count=0
    mfe=mae=0.
    first=None
    previous=row["observed_at_ns"]
    horizons={}
    observations=(_journal_ticks(journal,row,end) if journal is not None else
        conn.execute("""SELECT source_timestamp_ns,received_at_ns,price
        FROM iv_spot_observations WHERE underlying=? AND source_timestamp_ns>?
        AND source_timestamp_ns<? AND received_at_ns>? AND received_at_ns<?
        ORDER BY source_timestamp_ns LIMIT 1000""",
        (row["underlying"],row["observed_at_ns"],end,row["observed_at_ns"],end)))
    for obs in observations:
        stamp=obs["source_timestamp_ns"]
        received=obs["received_at_ns"]
        if (type(stamp) is not int or type(received) is not int or
                not previous<stamp<end or not stamp<=received<end or
                not _num(obs["price"]) or not 0<obs["price"]<1e9):
            continue
        previous=stamp
        count+=1
        move=side*(obs["price"]-base)/base*10000
        if not isfinite(move):
            return {"quality":"INVALID_EXCURSION","observations":0,"horizons":{}}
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
    return {"quality":"JOURNAL_SOURCE_ORDER_ONLY" if journal is not None else "SAVED_SOURCE_ORDER_ONLY",
            "observations":count,
            "first_nonflat_direction":first,"horizons":horizons}


def _closed_identity(path):
    if any(Path(str(path)+s).exists() for s in ("-wal","-shm","-journal")):
        raise ValueError("closed backup required; SQLite sidecars present")
    s=path.stat()
    return (s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns)


def _readonly(stack,path,deadline):
    conn=stack.enter_context(closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=1)))
    conn.row_factory=sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    conn.execute("PRAGMA temp_store=FILE")
    conn.execute("PRAGMA cache_size=-4096")
    conn.set_progress_handler(lambda:int(monotonic()>deadline),1000)
    conn.execute("BEGIN")
    return conn


def _group_complete(rows):
    # Connected outcome intervals per index; not independent observations.
    # Incomplete rows remain ungrouped and cannot be treated as negatives.
    for symbol in SYMBOLS:
        end=0
        group=0
        own=sorted((r for r in rows if r["underlying"]==symbol),
                   key=lambda r:(r["decision_ns"],r["event_id"]))
        for row in own:
            row["correlation_group"]=None
            if row["outcome"]["observations"]!=30:
                continue
            if row["decision_ns"]>end:
                group+=1
                end=0
            end=max(end,row["outcome"]["horizons"]["30"]["source_ns"])
            row["correlation_group"]=f"{symbol}:{group}"


def extract(path,day,*,allow_live_read=False,timeout_seconds=60,journal_path=None):
    if type(day) is not date or not 1<=timeout_seconds<=90:
        raise ValueError("invalid export bounds")
    local=datetime.now(IST)
    if allow_live_read and (day>=local.date() or (local.weekday()<5 and time(9,0)<=local.time()<time(15,45))):
        raise ValueError("live read allowed only for prior dates outside ordinary market hours")
    source=Path(path).resolve(strict=True)
    if not source.is_file():
        raise ValueError("regular database required")
    journal_source=Path(journal_path).resolve(strict=True) if journal_path is not None else None
    if journal_source is not None and (not journal_source.is_file() or journal_source==source):
        raise ValueError("distinct regular journal database required")
    sources=[source]+([journal_source] if journal_source is not None else [])
    identities={p:_closed_identity(p) for p in sources} if not allow_live_read else {}
    start,end=(int(datetime.combine(day,t,IST).timestamp())*NS for t in (time(9,15),time(15,30)))
    deadline=monotonic()+timeout_seconds
    rows=[]
    row_bytes=0
    counts={s:{"saved_entries":0,"complete_30_updates":0,"first_adverse":0,
               "feature_errors":0} for s in SYMBOLS}
    with ExitStack() as stack:
        conn=_readonly(stack,source,deadline)
        journal=_readonly(stack,journal_source,deadline) if journal_source is not None else None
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
                if (type(row["id"]) is not int or row["id"]<=0
                        or type(row["observed_at_ns"]) is not int
                        or not start<=row["observed_at_ns"]<end
                        or row["strategy"] not in CATEGORIES["strategy"]
                        or row["direction"] not in CATEGORIES["direction"]
                        or not _num(row["strike"]) or row["strike"]<=0
                        or not isinstance(row["expiry"],str) or len(row["expiry"])!=10
                        or date.fromisoformat(row["expiry"]).isoformat()!=row["expiry"]):
                    raise ValueError("invalid saved alert identity")
                c=counts[symbol]
                c["saved_entries"]+=1
                try:
                    metadata=json.loads(row.pop("metadata_json") or "null")
                    if not isinstance(metadata,dict):
                        raise ValueError("missing or oversized metadata")
                    features=FEATURES({**row,"metadata":metadata})
                    # Exclude arbitrary diagnostic strings, even short ones.
                    features.pop("futures_evidence_status",None)
                    if set(features)!=NUMERIC|set(CATEGORIES):
                        raise ValueError("unexpected feature schema")
                    if any(v is not None and not _num(v) for k,v in features.items() if k in NUMERIC):
                        raise ValueError("invalid numeric feature")
                    for key,choices in CATEGORIES.items():
                        value=features[key]
                        if value is not None and (not isinstance(value,str) or value not in choices):
                            features[key]=None
                except (ValueError,TypeError,OverflowError,RecursionError):
                    features=None
                    c["feature_errors"]+=1
                outcome=_outcomes(conn,row,end,journal=journal)
                c["complete_30_updates"]+=int(outcome["observations"]==30)
                c["first_adverse"]+=int(outcome.get("first_nonflat_direction")=="ADVERSE")
                compact={"event_id":row["id"],"underlying":symbol,
                    "expiry":row["expiry"],"strike":row["strike"],"decision_ns":row["observed_at_ns"],
                    "reference_spot":row["spot"] if _num(row["spot"]) and 0<row["spot"]<1e9 else None,
                    "strategy":row["strategy"],"direction":row["direction"],
                    "saved_state":row["state"],
                    "delivery_status":row["delivery_status"] if row["delivery_status"] in DELIVERY else "UNKNOWN",
                    "features":features,"outcome":outcome}
                row_bytes+=len(_json(compact))+1
                if row_bytes>MAX_RAW-65536:
                    raise ValueError("incremental export byte limit; no partial report")
                rows.append(compact)
        conn.rollback()
        if journal is not None:
            journal.rollback()
    for path,identity in identities.items():
        if _closed_identity(path)!=identity:
            raise ValueError("source changed during export")
    _group_complete(rows)
    for symbol in SYMBOLS:
        counts[symbol]["complete_correlation_groups"]=len({r["correlation_group"] for r in rows
            if r["underlying"]==symbol and r["correlation_group"] is not None})
    if not rows:
        raise ValueError("no saved entry evidence for session")
    return {"contract":"iv-compact-saved-alert-evidence-v1","session_date":day.isoformat(),
        "population":"SAVED_ACCEPTED_ENTRY_STATES_ONLY","indices":counts,"rows":rows,
        "source":"READ_ONLY_SQLITE_SNAPSHOT" if allow_live_read else "CLOSED_SQLITE_BACKUP",
        "outcome_source":"SHARED_INDEX_JOURNAL" if journal_source is not None else "IV_SPOT_TABLE",
        "cross_database_atomic_snapshot":False,
        "chart_history_available":False,"exact_evaluator_frame_parity":False,
        "missed_market_moves_measured":False,"training_ready":False,
        "source_authenticity_certified":False,"live_accuracy_certified":False}


@contextmanager
def _exclusive_directory(directory):
    root=Path(directory)
    root.mkdir(mode=0o700,exist_ok=True)
    fd=os.open(root,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:
        info=os.fstat(fd)
        if info.st_uid!=os.geteuid() or info.st_mode&0o077:
            raise ValueError("private exporter-owned directory required")
        try:
            fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("another compact export is active") from exc
        yield root
    finally:
        os.close(fd)


def save(report,directory,*,min_free=MIN_FREE):
    with _exclusive_directory(directory) as root:
        return _save_locked(report,root,min_free=min_free)


def _save_locked(report,root,*,min_free=MIN_FREE):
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
    dest=root/(day+("-journal" if report.get("outcome_source")=="SHARED_INDEX_JOURNAL" else "")+".json.gz")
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


def _cli_limits():
    # Limits apply only to this standalone exporter, never the backend.
    for kind,limit in ((resource.RLIMIT_AS,192*1024*1024),
                       (resource.RLIMIT_CPU,30),
                       (resource.RLIMIT_FSIZE,16*1024*1024)):
        soft,hard=resource.getrlimit(kind)
        bounded=min([limit]+[x for x in (soft,hard) if x!=resource.RLIM_INFINITY])
        resource.setrlimit(kind,(bounded,bounded))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sqlite",required=True)
    parser.add_argument("--session",required=True,type=date.fromisoformat)
    parser.add_argument("--output-directory",required=True)
    parser.add_argument("--allow-live-read",action="store_true")
    parser.add_argument("--journal",help="explicit shared-index daily journal for outcomes; no mixing with IV spot rows")
    args=parser.parse_args()
    _cli_limits()
    with _exclusive_directory(args.output_directory) as root:
        suffix="-journal" if args.journal else ""
        if (root/(args.session.isoformat()+suffix+".json.gz")).exists():
            raise FileExistsError("session evidence already exists")
        if shutil.disk_usage(root).free<MIN_FREE:
            raise ValueError("disk reserve reached before extraction")
        report=extract(args.sqlite,args.session,allow_live_read=args.allow_live_read,journal_path=args.journal)
        summary=_save_locked(report,root)
    print(json.dumps(summary,sort_keys=True,allow_nan=False))


if __name__=="__main__":
    main()
