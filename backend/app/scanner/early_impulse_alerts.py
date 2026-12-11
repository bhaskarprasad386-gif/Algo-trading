"""Bounded alert-only delivery: no Telegram I/O on a scanner or feed worker."""
from __future__ import annotations

from queue import Empty, Full, Queue
from threading import Event, Lock, Thread
from math import isfinite
from typing import Any


def alert_text(signal: dict) -> str:
    if signal.get("underlying") not in {"NIFTY", "BANKNIFTY"} or signal.get("direction") not in {"BUY", "SELL"}:
        raise ValueError("invalid Early Impulse alert identity")
    if not all(type(signal.get(k)) in (int, float) and isfinite(signal[k])
               for k in ("score", "entry", "invalidation", "target_1")):
        raise ValueError("invalid Early Impulse alert numbers")
    if not 75 <= signal["score"] <= 100:
        raise ValueError("ineligible score")
    return (
        f"EARLY IMPULSE PRO | {signal['underlying']}\n"
        f"{signal['direction']} | Score {signal['score']:.1f} | Grade {signal.get('grade') or '-'}\n"
        f"Entry: {signal['entry']:.2f}\n"
        f"Invalidation: {signal['invalidation']:.2f}\n"
        f"Target: {signal['target_1']:.2f}\n"
        f"Observed: {signal.get('timestamp') or '-'}\n"
        "Scanner observation; delivery may be delayed. No order placed."
    )


class EarlyImpulseAlerts:
    """Single sender thread, bounded memory, no blind retry of ambiguous sends."""

    def __init__(self, notifier: Any, chat_id: str, *, capacity: int = 128):
        self.notifier = notifier
        self.chat_id = chat_id
        self.queue = Queue(maxsize=capacity)
        self._stop = Event()
        self._lock = Lock()
        self._thread = None
        self._counts = dict(queued=0, sent=0, failed=0, overflow=0, disabled=0, invalid=0)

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
        try:
            if not self.configured or self._stop.is_set() or not self._thread or not self._thread.is_alive():
                self._increment("disabled")
                return
            message = alert_text(signal)
            self.queue.put_nowait(message)
            self._increment("queued")
        except Full:
            self._increment("overflow")
        except (TypeError, ValueError):
            self._increment("invalid")

    def _run(self):
        while not self._stop.is_set():
            try:
                message = self.queue.get(timeout=.25)
            except Empty:
                continue
            try:
                if self._stop.is_set():
                    self._increment("failed")
                    continue
                self._increment("sent" if self.notifier.send_text(self.chat_id, message) else "failed")
            except Exception:
                # Never log secret-containing HTTP exceptions or retry a POST
                # whose actual delivery outcome is unknown.
                self._increment("failed")
            finally:
                self.queue.task_done()

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=6)
        while True:
            try:
                self.queue.get_nowait()
            except Empty:
                break
            self.queue.task_done()
            self._increment("failed")

    def snapshot(self):
        with self._lock:
            return {**self._counts, "configured": self.configured,
                    "running": bool(self._thread and self._thread.is_alive()),
                    "pending": self.queue.qsize(), "capacity": self.queue.maxsize}
