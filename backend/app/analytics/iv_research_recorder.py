"""Independent bounded IV research tape receiver; no application DB or broker.

One explicit producer generation per tape. Unsealed files are retained after
crashes, never resumed or silently promoted. Only trusted local IPC callers.
"""
from datetime import date, datetime
from hashlib import sha256
import json
import logging
import os
from pathlib import Path
import re
import shutil
import signal
import stat
from threading import Event
from zoneinfo import ZoneInfo

from app.analytics.unix_ipc import UnixAnalyticsServer

IST=ZoneInfo("Asia/Kolkata")
NS=10**9
MAX_PACKET=65536
MAX_TAPE=64*1024*1024
MAX_TOTAL=1024*1024*1024
MIN_FREE=512*1024*1024
MAX_FRAMES=50_000
MAX_FILES=256
GEN=re.compile(r"[0-9a-f]{32}")


def _json(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


class TapeReceiver:
    def __init__(self,directory,*,max_tape=MAX_TAPE,max_total=MAX_TOTAL,min_free=MIN_FREE):
        self.directory=Path(directory)
        info=self.directory.lstat()
        if not stat.S_ISDIR(info.st_mode) or info.st_uid!=os.geteuid() or info.st_mode&0o022:
            raise ValueError("private recorder-owned directory required")
        if not 1024<=max_tape<=MAX_TAPE or not max_tape<=max_total<=MAX_TOTAL or not 0<=min_free<=MIN_FREE:
            raise ValueError("invalid recorder bounds")
        self.max_tape,self.max_total,self.min_free=max_tape,max_total,min_free
        self.total=0
        self.files=0
        self.active=None
        self.last_day=None
        self.failed=False
        for path in self.directory.iterdir():
            s=path.lstat()
            if not stat.S_ISREG(s.st_mode) or s.st_uid!=os.geteuid() or s.st_nlink!=1:
                raise ValueError("unexpected recorder directory entry")
            self.total+=s.st_size
            self.files+=1
            if self.files>MAX_FILES:
                raise ValueError("recorder file bound")
        if self.total>self.max_total:
            raise ValueError("recorder byte bound")

    def _room(self,size):
        if self.total+size>self.max_total or shutil.disk_usage(self.directory).free-size<self.min_free:
            raise OSError("recorder storage budget exhausted")

    def _abandon(self):
        current,self.active=self.active,None
        if current:
            current["stream"].close()

    def _open(self,day,generation):
        if self.files+2>MAX_FILES:
            raise OSError("recorder file budget exhausted")
        self._room(4096)
        if self.last_day is not None and day<self.last_day:
            raise ValueError("recorder session regression")
        path=self.directory/(day+"-"+generation+".jsonl")
        seal=Path(str(path)+".seal.json")
        if seal.exists() or seal.is_symlink():
            raise FileExistsError("recorder seal exists")
        stream=path.open("xb")
        self.files+=1
        self.active={"day":day,"generation":generation,"path":path,"stream":stream,
                     "bytes":0,"frames":0,"last_seq":0,"gaps":0,"digest":sha256(),
                     "last_now":0,"last_symbol":{}}
        self.last_day=day

    def accept(self,payload):
        if self.failed:
            return False
        try:
            return self._accept(payload)
        except Exception:
            # Fail closed; no further writes after an ambiguous or failed
            # append. Restart creates a new generation, not a repaired tape.
            self.failed=True
            try:
                self._abandon()
            except OSError:
                pass
            return False

    def _accept(self,p):
        if not isinstance(p,dict) or p.get("contract")!="iv-research-tape-ipc-v1":
            raise ValueError("invalid recorder envelope")
        day,generation=p["session_date"],p["generation"]
        if date.fromisoformat(day).isoformat()!=day or not isinstance(generation,str) or not GEN.fullmatch(generation):
            raise ValueError("invalid recorder identity")
        op=p["operation"]
        if op=="frame":
            if set(p)!={"contract","session_date","generation","operation","sequence","frame"}:
                raise ValueError("unexpected frame envelope")
            seq,frame=p["sequence"],p["frame"]
            if type(seq) is not int or not 1<=seq<=MAX_FRAMES:
                raise ValueError("invalid sequence")
            if not isinstance(frame,dict) or not {"underlying","expiry","now_ns","status","spot",
                    "live_samples","evaluation_policy"}<=set(frame) or set(frame)-{
                    "underlying","expiry","now_ns","status","spot","live_samples","evaluation_policy","futures_context"}:
                raise ValueError("invalid frame fields")
            symbol,now=frame["underlying"],frame["now_ns"]
            if (symbol not in {"NIFTY","BANKNIFTY"} or type(now) is not int or not 0<now<2**63
                    or datetime.fromtimestamp(now//NS,IST).date().isoformat()!=day
                    or date.fromisoformat(frame["expiry"]).isoformat()!=frame["expiry"]
                    or not isinstance(frame["live_samples"],list)
                    or len(frame["live_samples"])>(26 if symbol=="NIFTY" else 22)):
                raise ValueError("invalid recorder frame identity")
            if self.active and (day,generation)!=(self.active["day"],self.active["generation"]):
                # A later date can rotate without a seal, but old incomplete
                # evidence remains unsealed. Same-day generation switches
                # require an explicit finish or service restart.
                if day<=self.active["day"]:
                    raise ValueError("unexpected recorder generation")
                self._abandon()
            if self.active is None:
                self._open(day,generation)
            a=self.active
            if seq<=a["last_seq"] or now<a["last_now"] or now<=a["last_symbol"].get(symbol,0):
                raise ValueError("recorder order regression")
            line=_json(frame)+b"\n"
            if len(line)>MAX_PACKET or a["bytes"]+len(line)>self.max_tape or a["frames"]>=MAX_FRAMES:
                raise OSError("tape limit")
            self._room(len(line)+4096)
            if a["stream"].write(line)!=len(line):
                raise OSError("short recorder write")
            a["digest"].update(line)
            a["bytes"]+=len(line)
            self.total+=len(line)
            a["frames"]+=1
            a["gaps"]+=seq-a["last_seq"]-1
            a["last_seq"]=seq
            a["last_now"]=now
            a["last_symbol"][symbol]=now
            return True
        if op!="finish" or set(p)!={"contract","session_date","generation","operation","offered"}:
            raise ValueError("invalid recorder operation")
        if self.active is None or (day,generation)!=(self.active["day"],self.active["generation"]):
            raise ValueError("finish without matching tape")
        a=self.active
        offered=p["offered"]
        if type(offered) is not int or not a["last_seq"]<=offered<=MAX_FRAMES:
            raise ValueError("invalid finish count")
        report={"contract":"iv-isolated-evaluator-tape-v1","session_date":day,"generation":generation,
                "offered":offered,"written":a["frames"],"missing":offered-a["frames"],
                "sequence_gaps":a["gaps"],"bytes":a["bytes"],"sha256":a["digest"].hexdigest(),
                "sealed":True,"lossless_offered_prefix":offered==a["frames"] and a["gaps"]==0,
                "training_ready":False,"complete_session_certified":False,"runtime_parity":False}
        raw=_json(report)+b"\n"
        self._room(len(raw))
        a["stream"].flush()
        os.fsync(a["stream"].fileno())
        a["stream"].close()
        with Path(str(a["path"])+".seal.json").open("xb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        fd=os.open(self.directory,os.O_RDONLY|os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        self.total+=len(raw)
        self.files+=1
        self.active=None
        return True

    def close(self):
        self._abandon()


def main():
    logging.basicConfig(level=logging.INFO)
    if os.environ.get("IV_RESEARCH_RECORDER_ENABLED")!="1":
        return 2
    uid=int(os.environ["IV_RESEARCH_CLIENT_UID"])
    cgroup=os.environ["IV_RESEARCH_CLIENT_CGROUP"]
    if os.geteuid()==0 or uid==os.geteuid() or not cgroup.startswith("/"):
        raise ValueError("dedicated recorder identity and client cgroup required")
    receiver=TapeReceiver("/var/lib/algo-iv-research")
    server=UnixAnalyticsServer("/run/algo-iv-research/ingress.sock",
        allowed_client_uid=uid,allowed_client_cgroup=cgroup,max_message_bytes=MAX_PACKET)
    stop=Event()
    for sig in (signal.SIGINT,signal.SIGTERM):
        signal.signal(sig,lambda *_:stop.set())
    try:
        server.open(backlog=8)
        while not stop.is_set():
            message=server.receive_one(timeout_seconds=.1)
            if message is not None and not receiver.accept(message["payload"]):
                logging.error("IV research recorder stopped accepting evidence")
                return 1
    finally:
        server.close()
        receiver.close()
    return 0


if __name__=="__main__":
    raise SystemExit(main())
