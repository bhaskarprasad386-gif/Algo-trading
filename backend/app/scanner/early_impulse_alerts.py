"""Bounded alert-only delivery: no Telegram I/O on a scanner or feed worker."""
from __future__ import annotations

from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from math import isfinite
from datetime import datetime
from zoneinfo import ZoneInfo
from typing import Any
from time import monotonic_ns


def alert_text(signal: dict) -> str:
    if signal.get("underlying") not in {"NIFTY", "BANKNIFTY"} or signal.get("direction") not in {"BUY", "SELL"}:
        raise ValueError("invalid Early Impulse alert identity")
    confirmed = signal.get("decision_policy") is not None
    if confirmed:
        from .early_impulse_confirmation import is_confirmed
        if not is_confirmed(signal) or signal.get("stage") == "PRE_IMPULSE_WARNING":
            raise ValueError("unconfirmed entry")
    if not all(type(signal.get(k)) in (int, float) and isfinite(signal[k])
               for k in (("entry", "invalidation", "target_1") if confirmed else ("score", "entry", "invalidation", "target_1"))):
        raise ValueError("invalid Early Impulse alert numbers")
    if not confirmed and not 75 <= signal["score"] <= 100:
        raise ValueError("ineligible score")
    observed = signal.get("timestamp") or "-"
    try:
        stamp = datetime.fromisoformat(observed)
        if stamp.tzinfo is not None:
            observed = stamp.astimezone(ZoneInfo("Asia/Kolkata")).strftime("%d-%b-%Y %H:%M:%S.%f")[:-3] + " IST"
    except (TypeError, ValueError):
        pass
    if confirmed:
        color = "🟢" if signal["direction"] == "BUY" else "🔴"
        intelligence = []
        if signal.get("market_intelligence") is not None:
            from app.market_data.market_intelligence_admission import alert_evidence_lines
            intelligence = alert_evidence_lines(signal.get("market_intelligence"))
        evidence = ("\n".join(intelligence)+"\n") if intelligence else ""
        return (f"{color} EARLY IMPULSE PRO | {signal['underlying']}\n"
                f"CONFIRMED {signal['direction']} | EARLY ENTRY\n"
                f"Policy: {signal['decision_policy']}\n"
                f"Entry: {signal['entry']:.2f}\n"
                f"Invalidation: {signal['invalidation']:.2f}\n"
                f"Projected target: {signal['target_1']:.2f}\n"
                f"Observed: {observed}\n"
                f"{evidence}"
                "Scanner only. No order placed.")
    warning = signal.get("stage") == "PRE_IMPULSE_WARNING"
    if warning:
        return (f"EARLY IMPULSE PRO | {signal['underlying']}\n"
                f"PRE-IMPULSE WARNING (UNCONFIRMED) | {signal['direction']}\n"
                f"Evidence score: {signal['score']:.1f}/100 (not probability)\n"
                f"Reference: {signal['entry']:.2f} | Invalidation: {signal['invalidation']:.2f}\n"
                f"Observed: {observed}\n"
                "Awaiting directional confirmation. Not an entry. No order placed.")
    return (
        f"EARLY IMPULSE PRO | {signal['underlying']}\n"
        f"{signal['direction']} | Score {signal['score']:.1f} | Grade {signal.get('grade') or '-'}\n"
        f"Entry: {signal['entry']:.2f}\n"
        f"Invalidation: {signal['invalidation']:.2f}\n"
        f"Target: {signal['target_1']:.2f}\n"
        f"Observed: {observed}\n"
        "Scanner observation; delivery may be delayed. No order placed."
    )


class EarlyImpulseAlerts:
    """Single sender thread, bounded memory, no blind retry of ambiguous sends."""

    def __init__(self, notifier: Any, chat_id: str, *, capacity: int = 128, confirmation_only=False):
        if type(confirmation_only) is not bool:
            raise ValueError("invalid delivery policy")
        self.confirmation_only = confirmation_only
        self.notifier = notifier
        self.chat_id = chat_id
        self.queue = Queue(maxsize=capacity)
        self.health_queue = Queue(maxsize=8)
        self.warning_queue = Queue(maxsize=16)
        self._latency = {"last_queue_wait_ms":None,"max_queue_wait_ms":None,"last_attempt_ms":None,"max_attempt_ms":None}
        self._stop = Event()
        self._wake = Event()
        self._lock = Lock()
        self._thread = None
        self._last_entry_offer = {}
        self._counts = dict(queued=0, sent=0, failed=0, overflow=0, disabled=0, invalid=0,
                            health_queued=0, health_sent=0, health_failed=0, health_overflow=0,
                            warning_queued=0, warning_sent=0, warning_failed=0, warning_overflow=0,
                            warning_superseded=0)

    def _increment(self, key):
        with self._lock:
            self._counts[key] += 1

    @property
    def configured(self):
        return bool(self.notifier.configured and self.chat_id.strip())

    def start(self):
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = Thread(target=self._run, name="early-impulse-telegram", daemon=True)
        self._thread.start()

    def offer(self, signal):
        warning = isinstance(signal,dict) and signal.get("stage") == "PRE_IMPULSE_WARNING"
        prefix = "warning_" if warning else ""
        try:
            if not self.configured or self._stop.is_set() or not self._thread or not self._thread.is_alive():
                self._increment("disabled")
                return
            from .early_impulse_confirmation import validate_delivery_policy
            validate_delivery_policy(signal, self.confirmation_only)
            message = alert_text(signal)
            queued = monotonic_ns()
            underlying = signal["underlying"]
            if warning:
                self.warning_queue.put_nowait((message,queued,underlying))
            else:
                self.queue.put_nowait((message,queued,underlying))
                with self._lock:
                    self._last_entry_offer[underlying] = queued
            self._wake.set()
            self._increment(prefix+"queued")
        except Full:
            self._increment(prefix+"overflow")
        except (TypeError, ValueError):
            self._increment("invalid")

    def offer_health(self, message):
        """Separate bounded health queue; no network I/O or trade-queue eviction."""
        if not self.configured or self._stop.is_set() or not self._thread or not self._thread.is_alive():
            return False
        if not isinstance(message, str) or not message or len(message) > 1024:
            return False
        try:
            self.health_queue.put_nowait(message)
        except Full:
            self._increment("health_overflow")
            return False
        self._wake.set()
        self._increment("health_queued")
        return True

    def _run(self):
        while not self._stop.is_set():
            # Clear before probing both queues to avoid losing producer wakeups.
            self._wake.clear()
            queue = self.queue
            prefix = ""
            try:
                message = queue.get_nowait()
            except Empty:
                queue = self.warning_queue
                prefix = "warning_"
                try:
                    message = queue.get_nowait()
                except Empty:
                    queue = self.health_queue
                    prefix = "health_"
                    try:
                        message = queue.get_nowait()
                    except Empty:
                        if not self._stop.is_set():
                            self._wake.wait()
                        continue
            start = monotonic_ns()
            queued = None
            underlying = None
            if isinstance(message, tuple):
                message, queued, underlying = message
            try:
                if prefix == "warning_" and queued is not None:
                    with self._lock:
                        superseded = self._last_entry_offer.get(underlying,0) >= queued
                    if superseded:
                        self._increment("warning_superseded")
                        continue
                if self._stop.is_set():
                    self._increment(prefix + "failed")
                    continue
                self._increment(prefix + ("sent" if self.notifier.send_text(self.chat_id, message) else "failed"))
            except Exception:
                # Never log secrets or blindly retry an ambiguous POST.
                self._increment(prefix + "failed")
            finally:
                if queued is not None:
                    with self._lock:
                        for field,value in (("queue_wait_ms",(start-queued)/1e6),("attempt_ms",(monotonic_ns()-start)/1e6)):
                            self._latency["last_"+field] = round(value,3)
                            self._latency["max_"+field] = max(self._latency["max_"+field] or 0,round(value,3))
                queue.task_done()

    def stop(self):
        self._stop.set()
        self._wake.set()
        if self._thread:
            self._thread.join(timeout=6)
        for queue, prefix in ((self.queue, ""), (self.warning_queue, "warning_"), (self.health_queue, "health_")):
            while True:
                try:
                    queue.get_nowait()
                except Empty:
                    break
                queue.task_done()
                self._increment(prefix + "failed")

    def snapshot(self):
        with self._lock:
            return {**self._counts, "confirmation_only": self.confirmation_only, "configured": self.configured,
                    "running": bool(self._thread and self._thread.is_alive()),
                    "pending": self.queue.qsize(), "capacity": self.queue.maxsize,
                    "health_pending": self.health_queue.qsize(), "health_capacity": self.health_queue.maxsize,
                    "warning_pending": self.warning_queue.qsize(), "warning_capacity": self.warning_queue.maxsize,
                    "delivery_latency_ms": dict(self._latency)}

