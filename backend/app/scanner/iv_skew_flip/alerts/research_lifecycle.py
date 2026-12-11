"""Optional automatic research capture lifecycle, never a live strategy gate.

Explicit session calendar and injected IPC client factory. One generation per
session per owner lifetime; no same-day retries that could overwrite evidence.
All opening/closing takes place on a lifecycle thread, not on evaluation.
"""
from collections import deque
from datetime import date,datetime,time
from threading import Event,Lock,Thread
from time import time_ns
from zoneinfo import ZoneInfo

from .isolated_capture import IsolatedResearchCapture

IST=ZoneInfo("Asia/Kolkata")
NS=10**9
MAX_DAYS=366


class ResearchSessionLifecycle:
    def __init__(self,client_factory,*,sessions,clock_ns=time_ns,capture_factory=IsolatedResearchCapture):
        # Explicit verified-calendar input from operator, not guessed weekdays
        # or a holiday table silently reused in a later year.
        if not isinstance(sessions,(list,tuple)) or not 1<=len(sessions)<=MAX_DAYS:
            raise ValueError("bounded explicit sessions required")
        if list(sessions)!=sorted(set(sessions)):
            raise ValueError("unique chronological sessions required")
        self.windows={}
        for day in sessions:
            parsed=date.fromisoformat(day)
            if parsed.isoformat()!=day:
                raise ValueError("invalid session date")
            self.windows[day]=tuple(int(datetime.combine(parsed,t,IST).timestamp())*NS
                                    for t in (time(9,15),time(15,30)))
        self.client_factory=client_factory
        self.capture_factory=capture_factory
        self.clock_ns=clock_ns
        self._lock=Lock()
        self._stop=Event()
        self._thread=None
        self._active=None
        self._retiring=None
        self._attempted=set()
        self._last_day=None
        self._history=deque(maxlen=16)
        self._state="STOPPED"
        self._error=None
        self._skipped=0

    def start(self):
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return not self._stop.is_set()
            if self._retiring is not None:
                # No overlapping producer generations after uncertain shutdown.
                return False
            self._stop.clear()
            self._state="STARTING"
            self._thread=Thread(target=self._run,name="iv-research-lifecycle",daemon=True)
            self._thread.start()
            return True

    def offer(self,**frame):
        # Best effort only. Lock contention never delays the IV evaluator.
        if not self._lock.acquire(blocking=False):
            self._skipped+=1
            return False
        try:
            active=self._active
            stamp=frame.get("now_ns")
            if (active is None or self._stop.is_set() or type(stamp) is not int
                    or not active[1]<=stamp<active[2]):
                self._skipped+=1
                return False
            return active[0].offer(**frame)
        finally:
            self._lock.release()

    def _detach(self):
        with self._lock:
            if self._active is not None:
                self._retiring=self._active[0]
                self._active=None
            return self._retiring

    def _retire(self):
        capture=self._detach()
        if capture is None:
            return True
        # Never hold the admission lock across join or IPC.
        report=capture.close(timeout=.5)
        if capture.running:
            with self._lock:
                self._state="RETIRE_PENDING"
            return False
        with self._lock:
            self._history.append(dict(report))
            self._retiring=None
            self._state="WAITING"
        return True

    def _step(self):
        now=self.clock_ns()
        day=datetime.fromtimestamp(now//NS,IST).date().isoformat()
        bounds=self.windows.get(day)
        eligible=bounds is not None and bounds[0]<=now<bounds[1]
        active=self._active
        if active is not None and (not eligible or active[0].session_date!=day or not active[0].running):
            if not self._retire():
                return
        elif self._retiring is not None:
            if not self._retire():
                return
        if self._active is not None:
            return
        if not eligible or self._stop.is_set():
            with self._lock:
                self._state="WAITING"
            return
        if day in self._attempted or (self._last_day is not None and day<self._last_day):
            with self._lock:
                self._state="SESSION_ALREADY_ATTEMPTED"
            return
        self._attempted.add(day)
        self._last_day=day
        capture=self.capture_factory(self.client_factory(),session_date=day)
        # Retain ownership even if start raises after creating its thread.
        with self._lock:
            self._retiring=capture
        capture.start()
        with self._lock:
            if self._stop.is_set():
                return
            self._active=(capture,*bounds)
            self._retiring=None
            self._state="CAPTURING"
            self._error=None

    def _run(self):
        try:
            while not self._stop.is_set():
                try:
                    self._step()
                except Exception as exc:
                    with self._lock:
                        self._error=type(exc).__name__
                        self._state="UNAVAILABLE"
                self._stop.wait(.5)
        finally:
            try:
                retired=self._retire()
            except Exception as exc:
                retired=False
                with self._lock:
                    self._error=type(exc).__name__
            with self._lock:
                self._state="STOPPED" if retired else "RETIRE_PENDING"

    def stop(self):
        self._stop.set()
        with self._lock:
            thread=self._thread
        if thread is not None:
            thread.join(timeout=1.0)
        # An uncooperative old producer remains fenced, never replaced.
        # The native scanner is not required to wait for it.

    def snapshot(self):
        with self._lock:
            active=self._active[0] if self._active else None
            return {"state":self._state,"error":self._error,"skipped_offers":self._skipped,
                    "active":active.snapshot() if active else None,
                    "retiring":self._retiring is not None,"history":list(self._history),
                    "durability_verified":False,"complete_session_certified":False,
                    "training_ready":False,"activation_allowed":False}
