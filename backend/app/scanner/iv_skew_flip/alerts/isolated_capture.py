"""Optional single-producer capture bridge to isolated recorder.

No serialization or IPC on the evaluator path. Submission success is only
kernel admission, not durable delivery. The receiver seal is the evidence.
"""
from collections import deque
from dataclasses import asdict
from datetime import date
from threading import Event,Lock,Thread
from uuid import uuid4

from .data_adapter import option_observation


class IsolatedResearchCapture:
    def __init__(self,client,*,session_date):
        if date.fromisoformat(session_date).isoformat()!=session_date:
            raise ValueError("invalid capture session")
        self.client=client
        self.session_date=session_date
        self.generation=uuid4().hex
        self._lock=Lock()
        self._wake=Event()
        self._closing=Event()
        self._queue=deque()
        self._thread=None
        self.offered=0
        self.dropped=0
        self.submitted=0
        self.failed=0
        self.finish_submitted=False
        self.limit_exhausted=False

    def start(self):
        if self._thread is not None:
            raise RuntimeError("single-use capture")
        self._thread=Thread(target=self._run,name="iv-research-ipc",daemon=True)
        self._thread.start()

    def offer(self,*,underlying,expiry,now_ns,snapshot,spot,policy,futures_context=None):
        # Single producer owns counts and immutable frame references.
        # Bound reached disables further evidence without touching native ticks.
        if self.offered>=50_000:
            self.limit_exhausted=True
            self._closing.set()
            self._wake.set()
            return False
        self.offered+=1
        seq=self.offered
        if not self._lock.acquire(blocking=False):
            self.dropped+=1
            return False
        try:
            if self._thread is None or not self._thread.is_alive() or self._closing.is_set() or len(self._queue)>=8:
                self.dropped+=1
                return False
            rows=snapshot.get("live_samples",())
            if (underlying not in {"NIFTY","BANKNIFTY"} or not isinstance(rows,tuple)
                    or len(rows)>(26 if underlying=="NIFTY" else 22)):
                self.dropped+=1
                return False
            self._queue.append((seq,underlying,expiry,now_ns,snapshot.get("status"),rows,
                                None if spot is None else (spot.price,spot.timestamp_ns),policy,futures_context))
            self._wake.set()
            return True
        except Exception:
            self.dropped+=1
            return False
        finally:
            self._lock.release()

    def _envelope(self,operation,**fields):
        return {"contract":"iv-research-tape-ipc-v1","session_date":self.session_date,
                "generation":self.generation,"operation":operation,**fields}

    def _run(self):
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
            try:
                seq,symbol,expiry,now,status,rows,spot,policy,futures=item
                frame={"underlying":symbol,"expiry":expiry,"now_ns":now,"status":status,
                       "spot":None if spot is None else {"price":spot[0],"timestamp_ns":spot[1]},
                       "live_samples":[asdict(option_observation(r)) for r in rows],"evaluation_policy":policy}
                if futures is not None:
                    frame["futures_context"]=futures
                if self.client.submit(self._envelope("frame",sequence=seq,frame=frame)) is None:
                    self.failed+=1
                else:
                    self.submitted+=1
            except Exception:
                self.failed+=1
        # Only an explicit close after producer quiescence can submit finish.
        # Do not seal a tape automatically when a frame limit was reached.
        if getattr(self,"_explicit_close",False) and self.submitted and not self.limit_exhausted:
            try:
                self.finish_submitted=self.client.submit(self._envelope("finish",offered=self.offered)) is not None
            except Exception:
                pass

    def close(self,*,timeout=2.0):
        self._explicit_close=True
        self._closing.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
        return self.snapshot()

    @property
    def running(self):
        return self._thread is not None and self._thread.is_alive()

    def snapshot(self):
        return {"generation":self.generation,"session_date":self.session_date,
                "offered":self.offered,"dropped":self.dropped,"submitted":self.submitted,
                "failed":self.failed,"finish_submitted":self.finish_submitted,
                "limit_exhausted":self.limit_exhausted,
                "durability_verified":False,"training_ready":False}
