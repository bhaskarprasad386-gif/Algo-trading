"""Opt-in bounded evaluator-prefix tape, written off the evaluator thread.

Single producer, one session, no automatic activation. A seal is evidence
of the captured prefix only, not full evaluator or runtime parity.
"""
from collections import deque
from dataclasses import asdict
from datetime import date,datetime
from hashlib import sha256
import json
import os
from pathlib import Path
from threading import Event,Lock,Thread
from zoneinfo import ZoneInfo

from .data_adapter import option_observation

IST=ZoneInfo("Asia/Kolkata")
NS=10**9
QUEUE=8


class DurableEvaluationCapture:
    def __init__(self,path,*,session_date,max_frames=50_000,max_bytes=64*1024*1024):
        if date.fromisoformat(session_date).isoformat()!=session_date:
            raise ValueError("invalid capture session")
        if type(max_frames) is not int or not 1<=max_frames<=50_000:
            raise ValueError("invalid frame bound")
        if type(max_bytes) is not int or not 1024<=max_bytes<=256*1024*1024:
            raise ValueError("invalid byte bound")
        self.path=Path(path)
        self.manifest=Path(str(self.path)+".seal.json")
        self.session_date=session_date
        self.max_frames=max_frames
        self.max_bytes=max_bytes
        self._queue=deque()
        self._lock=Lock()
        self._wake=Event()
        self._ready=Event()
        self._closing=Event()
        self._thread=None
        self._offered=self._dropped=self._written=self._bytes=0
        self._error=None
        self._sealed=False
        self._digest=sha256()
        self._last_now=0
        self._last_symbol={}

    def start(self):
        # Explicit owner, off-feed only. Single-use capture.
        if self._thread is not None:
            raise RuntimeError("capture already started")
        self._thread=Thread(target=self._write,name="iv-research-tape-writer",daemon=True)
        self._thread.start()
        return self._ready.wait(2) and not self._closing.is_set()

    def offer(self,*,underlying,expiry,now_ns,snapshot,spot,policy,futures_context=None):
        self._offered+=1
        if not self._lock.acquire(blocking=False):
            self._dropped+=1
            return False
        try:
            if not self._ready.is_set() or self._closing.is_set() or len(self._queue)>=QUEUE:
                self._dropped+=1
                return False
            rows=snapshot.get("live_samples",())
            if (underlying not in {"NIFTY","BANKNIFTY"} or not isinstance(rows,tuple)
                    or len(rows)>(26 if underlying=="NIFTY" else 22)):
                self._dropped+=1
                return False
            # Frozen sample references and per-evaluation policy/context
            # owned by producer, never mutated after offer. No JSON or IO.
            self._queue.append((underlying,expiry,now_ns,snapshot.get("status"),rows,
                None if spot is None else (spot.price,spot.timestamp_ns),policy,futures_context))
            self._wake.set()
            return True
        except Exception:
            self._dropped+=1
            return False
        finally:
            self._lock.release()

    def _line(self,item):
        symbol,expiry,now,status,rows,spot,policy,futures=item
        if (type(now) is not int or now<=0 or now<self._last_now
                or now<=self._last_symbol.get(symbol,0)
                or datetime.fromtimestamp(now//NS,IST).date().isoformat()!=self.session_date
                or date.fromisoformat(expiry).isoformat()!=expiry):
            raise ValueError("capture session or evaluation order mismatch")
        payload={"underlying":symbol,"expiry":expiry,"now_ns":now,"status":status,
                 "spot":None if spot is None else {"price":spot[0],"timestamp_ns":spot[1]},
                 "live_samples":[asdict(option_observation(row)) for row in rows],
                 "evaluation_policy":policy}
        if futures is not None:
            payload["futures_context"]=futures
        line=json.dumps(payload,sort_keys=True,separators=(",",":"),allow_nan=False).encode()+b"\n"
        if len(line)>256*1024 or self._bytes+len(line)>self.max_bytes or self._written>=self.max_frames:
            raise ValueError("capture bound exhausted")
        self._last_now=now
        self._last_symbol[symbol]=now
        return line

    def _write(self):
        try:
            if self.manifest.exists() or self.manifest.is_symlink():
                raise FileExistsError("capture seal exists")
            with self.path.open("xb") as stream:
                self._ready.set()
                while True:
                    with self._lock:
                        item=self._queue.popleft() if self._queue else None
                        if item is None:
                            self._wake.clear()
                            if self._closing.is_set():
                                break
                    if item is None:
                        self._wake.wait(.1)
                        continue
                    line=self._line(item)
                    if stream.write(line)!=len(line):
                        raise OSError("short capture write")
                    self._digest.update(line)
                    self._bytes+=len(line)
                    self._written+=1
                stream.flush()
                os.fsync(stream.fileno())
            # Quiesce the producer before close. Exclusive seal creation;
            # missing seal or malformed seal means unverified evidence.
            report=self.snapshot()
            report["sealed"]=True
            report["lossless_offered_prefix"]=(report["offered"]==report["written"] and not report["dropped"])
            with self.manifest.open("x",encoding="utf-8") as stream:
                stream.write(json.dumps(report,sort_keys=True,allow_nan=False)+"\n")
                stream.flush()
                os.fsync(stream.fileno())
            fd=os.open(self.path.parent,os.O_RDONLY|os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            self._sealed=True
        except Exception as exc:
            self._error=type(exc).__name__
            self._closing.set()
            with self._lock:
                self._queue.clear()
        finally:
            self._ready.set()

    def snapshot(self):
        with self._lock:
            return {"contract":"iv-durable-evaluator-prefix-v1","session_date":self.session_date,
                "offered":self._offered,"dropped":self._dropped,"written":self._written,
                "bytes":self._bytes,"sha256":self._digest.hexdigest(),"pending":len(self._queue),
                "error":self._error,"sealed":self._sealed,"runtime_parity":False,
                "training_ready":False,"complete_session_certified":False}

    def close(self,*,timeout=2.0):
        """Only after producer quiesces, never on the evaluator path."""
        self._closing.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
        return self.snapshot()
