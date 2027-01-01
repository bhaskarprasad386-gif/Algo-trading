"""Strict offline admission of isolated recorder tapes.

A verified seal proves a bounded, internally consistent offered prefix only.
It does not authenticate source, historical roster, or complete session.
"""
from contextlib import contextmanager
from datetime import date,datetime,time
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
from zoneinfo import ZoneInfo

IST=ZoneInfo("Asia/Kolkata")
NS=10**9
MINUTE=60*NS
MAX_BYTES=64*1024*1024
MAX_LINE=65536
MAX_FRAMES=50_000
SYMBOLS=("NIFTY","BANKNIFTY")
HEX=re.compile(r"[0-9a-f]{64}")
GEN=re.compile(r"[0-9a-f]{32}")


def _reject(value):
    raise ValueError("nonfinite tape JSON: "+value)


def _pairs(pairs):
    result={}
    for key,value in pairs:
        if key in result:
            raise ValueError("duplicate tape JSON key")
        result[key]=value
    return result


def _load(raw):
    return json.loads(raw,parse_constant=_reject,object_pairs_hook=_pairs)


def _open_regular(path):
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    stream=os.fdopen(fd,"rb")
    info=os.fstat(stream.fileno())
    if not stat.S_ISREG(info.st_mode):
        stream.close()
        raise ValueError("regular tape file required")
    return stream


def _identity(stream):
    s=os.fstat(stream.fileno())
    return s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns


def _seal(path):
    with _open_regular(Path(str(path)+".seal.json")) as stream:
        raw=stream.read(8193)
    if len(raw)>8192:
        raise ValueError("seal byte bound")
    seal=_load(raw)
    if not isinstance(seal,dict) or seal.get("contract")!="iv-isolated-evaluator-tape-v1":
        raise ValueError("unsupported tape seal")
    day,generation=seal["session_date"],seal["generation"]
    if (date.fromisoformat(day).isoformat()!=day or not isinstance(generation,str)
            or not GEN.fullmatch(generation) or path.name!=day+"-"+generation+".jsonl"):
        raise ValueError("tape/seal identity mismatch")
    if (seal.get("sealed") is not True or seal.get("training_ready") is not False
            or seal.get("complete_session_certified") is not False or seal.get("runtime_parity") is not False):
        raise ValueError("invalid seal authority")
    offered,written,missing,gaps,size=(seal[k] for k in ("offered","written","missing","sequence_gaps","bytes"))
    if (any(type(v) is not int for v in (offered,written,missing,gaps,size))
            or not 1<=written<=offered<=MAX_FRAMES or missing!=offered-written
            or not 0<=gaps<=missing or not 1<=size<=MAX_BYTES
            or not isinstance(seal.get("sha256"),str) or not HEX.fullmatch(seal["sha256"])):
        raise ValueError("invalid seal accounting")
    lossless=missing==0 and gaps==0
    if seal.get("lossless_offered_prefix") is not lossless:
        raise ValueError("inconsistent seal loss accounting")
    if not lossless:
        raise ValueError("lossy tape cannot enter verified replay")
    return seal


def _frames(stream,seal,decode):
    digest=sha256()
    count=size=last=0
    last_symbol={}
    while True:
        raw=stream.readline(MAX_LINE+1)
        if not raw:
            break
        count+=1
        size+=len(raw)
        if (count>seal["written"] or size>seal["bytes"] or len(raw)>MAX_LINE
                or not raw.endswith(b"\n") or not raw.strip()):
            raise ValueError("invalid tape frame bound or termination")
        digest.update(raw)
        frame=_load(raw)
        if not isinstance(frame,dict) or set(frame)-{"underlying","expiry","now_ns","status","spot",
                                  "live_samples","evaluation_policy","futures_context"}:
            raise ValueError("invalid tape frame fields")
        if "evaluation_policy" not in frame:
            raise ValueError("missing captured evaluation policy")
        symbol,expiry,now,status,spot,rows=decode(frame)
        if (datetime.fromtimestamp(now//NS,IST).date().isoformat()!=seal["session_date"]
                or now<last or now<=last_symbol.get(symbol,0)):
            raise ValueError("tape session/order regression")
        last=now
        last_symbol[symbol]=now
        yield frame,(symbol,expiry,now,status,spot,rows)
    if count!=seal["written"] or size!=seal["bytes"] or digest.hexdigest()!=seal["sha256"]:
        raise ValueError("tape digest/count mismatch")


def _coverage(decoded,day):
    session=date.fromisoformat(day)
    start=int(datetime.combine(session,time(9,15),IST).timestamp())*NS
    end=int(datetime.combine(session,time(15,30),IST).timestamp())*NS
    stats={s:{"frames":0,"regular_frames":0,"regular_live_frames":0,"first_regular_ns":None,
              "last_regular_ns":None,"distinct_regular_spot_updates":0,"last_spot":0,
              "minutes":set(),"live_minutes":set(),"expiries":set()} for s in SYMBOLS}
    for _,(symbol,expiry,now,status,spot,rows) in decoded:
        row=stats[symbol]
        row["frames"]+=1
        row["expiries"].add(expiry)
        if start<=now<end:
            row["regular_frames"]+=1
            row["minutes"].add((now-start)//MINUTE)
            if row["first_regular_ns"] is None:
                row["first_regular_ns"]=now
            row["last_regular_ns"]=now
            if status=="LIVE" and rows:
                row["regular_live_frames"]+=1
                row["live_minutes"].add((now-start)//MINUTE)
            if spot is not None and start<=spot.timestamp_ns<=now and spot.timestamp_ns>row["last_spot"]:
                row["distinct_regular_spot_updates"]+=1
                row["last_spot"]=spot.timestamp_ns
    for row in stats.values():
        row["regular_minute_buckets"]=len(row.pop("minutes"))
        row["live_minute_buckets"]=len(row.pop("live_minutes"))
        row["expiries"]=sorted(row["expiries"])
        row.pop("last_spot")
    return stats


@contextmanager
def verified_tape(path,decode):
    """Two streaming passes on one descriptor; validate again during replay.

    The caller must exhaust the returned iterator. A changed descriptor or
    incomplete iterator invalidates the entire report; never publish partial
    replay results. Only use a trusted, quiesced research directory.
    """
    path=Path(path)
    seal=_seal(path)
    with _open_regular(path) as stream:
        before=_identity(stream)
        if before[2]!=seal["bytes"]:
            raise ValueError("tape size mismatch")
        coverage=_coverage(_frames(stream,seal,decode),seal["session_date"])
        if _identity(stream)!=before:
            raise ValueError("tape changed during verification")
        evidence={"contract":"iv-verified-tape-prefix-v1","session_date":seal["session_date"],
                  "generation":seal["generation"],"sha256":seal["sha256"],"frames":seal["written"],
                  "bytes":seal["bytes"],"lossless_offered_prefix":True,"indices":coverage,
                  "source_authenticity_verified":False,"calendar_verified":False,
                  "complete_session_certified":False,"runtime_parity":False,"training_ready":False}
        stream.seek(0)
        exhausted=False
        def replay_iterator():
            nonlocal exhausted
            for frame,_ in _frames(stream,seal,decode):
                yield frame
            exhausted=True
        yield replay_iterator(),evidence
        if not exhausted or _identity(stream)!=before:
            raise ValueError("verified tape replay incomplete or changed")

