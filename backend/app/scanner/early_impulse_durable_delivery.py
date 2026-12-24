"""Opt-in bounded durable delivery; no SQLite/network on scanner callbacks.

One SQLite owner thread and one network thread. The committed outbox is
durable, the bounded pre-commit ingress is not. No auto fallback to the
legacy sender, no blind retry of ambiguous network outcomes.
"""
from collections import Counter
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from zoneinfo import ZoneInfo

from .early_impulse_alerts import alert_text
from .early_impulse_durable_outbox import DurableImpulseOutbox

IST = ZoneInfo("Asia/Kolkata")
EPOCH_UTC = datetime(1970, 1, 1, tzinfo=timezone.utc)


def session_identity():
    return datetime.now(IST).date().isoformat()


class DurableImpulseDelivery:
    def __init__(self, notifier, chat_id, *, path, session_open,
                 session=session_identity, capacity=128, warning_capacity=16, confirmation_only=False):
        if type(confirmation_only) is not bool:
            raise ValueError("invalid delivery policy")
        self.confirmation_only = confirmation_only
        self.notifier, self.chat_id = notifier, chat_id
        self.path = Path(path) if path and Path(path).is_absolute() else None
        self.session_open, self.session = session_open, session
        self.capacity, self.warning_capacity = capacity, warning_capacity
        self.entries, self.warnings = Queue(capacity), Queue(warning_capacity)
        self.health = Queue(8)
        self.send_queue, self.done = Queue(1), Queue(1)
        self.stop_event, self.wake, self.ready = Event(), Event(), Event()
        self.lock = Lock()
        self.owner = self.sender = None
        self.counts = Counter()
        self.durable = {}
        self.fault = None

    @property
    def configured(self):
        return bool(self.path and self.notifier.configured and self.chat_id.strip())

    def _count(self, key, n=1):
        with self.lock:
            self.counts[key] += n

    def start(self):
        if any(t and t.is_alive() for t in (self.owner,self.sender)):
            return
        self.stop_event.clear()
        self.ready.clear()
        if not self.configured:
            with self.lock:self.fault="NOT_CONFIGURED"
            return
        self.sender=Thread(target=self._send_loop,name="impulse-durable-network",daemon=True)
        self.owner=Thread(target=self._owner_loop,name="impulse-durable-writer",daemon=True)
        self.sender.start()
        self.owner.start()

    def offer(self, signal):
        warning=isinstance(signal,dict) and signal.get("stage")=="PRE_IMPULSE_WARNING"
        prefix="warning_" if warning else ""
        if not self.ready.is_set() or self.stop_event.is_set():
            self._count("disabled")
            return
        try:
            from .early_impulse_confirmation import validate_delivery_policy
            validate_delivery_policy(signal,self.confirmation_only)
            message=alert_text(signal)
            stamp=datetime.fromisoformat(signal["timestamp"])
            if stamp.tzinfo is None:raise ValueError("missing observed timezone")
            day=stamp.astimezone(IST).date().isoformat()
            source_ns=((stamp.astimezone(timezone.utc)-EPOCH_UTC)//timedelta(microseconds=1))*1000
            identity=signal["delivery_identity"]
            if not isinstance(identity,(tuple,list)) or len(identity)!=5:
                raise ValueError("missing delivery provenance")
            identity_fields=[day,signal["underlying"],signal["direction"],
                "WARNING" if warning else "ENTRY",identity,signal["timestamp"]]
            if self.confirmation_only:
                identity_fields.append(signal["decision_policy"])
            event_id=sha256(json.dumps(identity_fields,
                separators=(",",":"),allow_nan=False).encode()).hexdigest()
            item=(day,event_id,signal["underlying"],"WARNING" if warning else "ENTRY",message,source_ns)
            (self.warnings if warning else self.entries).put_nowait(item)
            self._count(prefix+"queued")
            self.wake.set()
        except Full:self._count(prefix+"overflow")
        except (KeyError,TypeError,ValueError,OverflowError,OSError):self._count("invalid")

    def offer_health(self,message):
        if not self.ready.is_set() or self.stop_event.is_set() or not isinstance(message,str) or not 0<len(message)<=1024:
            return False
        try:
            self.health.put_nowait(message)
            self._count("health_queued")
            self.wake.set()
            return True
        except Full:
            self._count("health_overflow")
            return False

    def _send_loop(self):
        while not self.stop_event.is_set():
            try:task=self.send_queue.get(timeout=.2)
            except Empty:continue
            claim,day,message=task
            outcome="UNKNOWN"
            retry_after=0.0
            try:
                # Final session check, not age rejection. A request already
                # in flight cannot be revoked. Health is non-trading.
                if not self.stop_event.is_set() and self.configured and (
                    claim is None or (self.session()==day and self.session_open())):
                    send_result = getattr(self.notifier, "send_result", None)
                    if callable(send_result):
                        result = send_result(self.chat_id, message)
                        if getattr(result, "ok", False):
                            outcome = "SENT"
                        elif getattr(result, "status", None) == "REJECTED":
                            outcome = "REJECTED"
                        elif getattr(result, "status", None) == "RETRY":
                            outcome = "RETRY"
                            retry_after = float(getattr(result, "retry_after_seconds", 1.0) or 1.0)
                        else:
                            outcome = "UNKNOWN"
                    elif self.notifier.send_text(self.chat_id, message):
                        outcome = "SENT"
                else:outcome="REJECTED"
            except Exception:pass
            self.done.put_nowait((claim,outcome,retry_after))
            self.wake.set()

    def _owner_loop(self):
        box=None
        inflight=False
        day=None
        try:
            destination=sha256(json.dumps([self.notifier.config.bot_token.strip(),
                                          self.chat_id.strip()],separators=(",",":")).encode()).hexdigest()
            while True:
                self.wake.clear()
                stopping=self.stop_event.is_set()
                current=self.session()
                if box is None or (current!=day and not inflight):
                    if box is not None:box.close()
                    box=DurableImpulseOutbox(self.path,destination=destination,session=current,
                                             capacity=self.capacity,warning_capacity=self.warning_capacity,
                                             confirmation_only=self.confirmation_only)
                    day=current
                    with self.lock:self.fault=None
                    self.ready.set()
                try:claim,outcome,retry_after=self.done.get_nowait()
                except Empty:pass
                else:
                    if claim is None:self._count("health_sent" if outcome=="SENT" else "health_failed")
                    else:
                        box.finish(claim,outcome,retry_after=retry_after)
                        prefix="warning_" if claim.stage=="WARNING" else ""
                        if outcome=="SENT":
                            self._count(prefix+"sent")
                        elif outcome!="RETRY":
                            self._count(prefix+"failed")
                    inflight=False
                # Drain bounded ingress even while Telegram is blocked.
                for q in (self.entries,self.warnings):
                    for _ in range(q.maxsize):
                        try:item=q.get_nowait()
                        except Empty:break
                        if item[0]!=day or current!=day:
                            self._count("session_fenced")
                            continue
                        try:status=box.enqueue(*item[1:])
                        except Exception:
                            self._count("precommit_failed")
                            raise
                        self._count("admission_"+status.lower())
                with self.lock:self.durable=box.status()
                if stopping:
                    # Preserve committed pending entries. An unresolved
                    # claim stays IN_FLIGHT, recovered UNKNOWN next start.
                    break
                if not inflight and current==day and self.configured:
                    claim=box.claim() if self.session_open() else None
                    if claim is not None:
                        self.send_queue.put_nowait((claim,day,claim.message))
                        inflight=True
                    else:
                        try:message=self.health.get_nowait()
                        except Empty:pass
                        else:
                            self.send_queue.put_nowait((None,day,message))
                            inflight=True
                self.wake.wait(.25)
        except Exception:
            with self.lock:self.fault="DURABLE_OWNER_FAILED"
            self._count("owner_failures")
        finally:
            self.ready.clear()
            self.stop_event.set()
            if box is not None:box.close()
            for q in (self.entries,self.warnings,self.health):
                while True:
                    try:q.get_nowait()
                    except Empty:break
                    self._count("precommit_dropped_on_stop")

    def stop(self):
        self.ready.clear()
        self.stop_event.set()
        self.wake.set()
        if self.owner:self.owner.join(timeout=3)
        if self.sender:self.sender.join(timeout=6)
        # A new start must not consume a completion or claim from a prior
        # owner; restart only after both threads have retired.
        if not any(t and t.is_alive() for t in (self.owner,self.sender)):
            for q in (self.send_queue,self.done):
                while True:
                    try:q.get_nowait()
                    except Empty:break

    def snapshot(self):
        with self.lock:
            counts={k:self.counts[k] for k in ("queued","sent","failed","overflow","disabled","invalid",
                "warning_queued","warning_sent","warning_failed","warning_overflow",
                "health_queued","health_sent","health_failed","health_overflow")}
            return {**counts,**dict(self.counts),"configured":self.configured,
                "running":self.ready.is_set(),"pending":self.entries.qsize(),"capacity":self.capacity,
                "warning_pending":self.warnings.qsize(),"warning_capacity":self.warning_capacity,
                "health_pending":self.health.qsize(),"health_capacity":8,
                "delivery_mode":"DURABLE_OPT_IN","confirmation_only":self.confirmation_only,
                "durable":dict(self.durable),"fault":self.fault,
                "precommit_ingress_is_durable":False}
