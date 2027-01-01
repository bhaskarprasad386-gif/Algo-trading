"""Opt-in, isolated VPT-X shadow worker with nonblocking bounded admission.

Never wire this to Angel One's socket callback or recorder ACK. Production
entry/alert decisions are not consumed from this worker. Disabled by default.
"""
from queue import Queue, Full, Empty
from threading import Thread, Event
from app.scanner.vptx_shadow_comparison import shadow_compare

class ShadowEvaluator:
    def __init__(self, *, capacity=16):
        if type(capacity) is not int or capacity < 1 or capacity > 256:
            raise ValueError("invalid shadow capacity")
        self._queue = Queue(maxsize=capacity)
        self._stop = Event()
        self._thread = None
        self.processed = 0
        self.dropped = 0
        self.errors = 0
        self.latest = None

    def submit(self, snapshot, candidates, futures_rows=None, *, asof_ms=None):
        """Nonblocking; caller owns immutable/deep-copied input snapshots."""
        try:
            self._queue.put_nowait((snapshot, candidates, futures_rows, asof_ms))
            return True
        except Full:
            self.dropped += 1
            return False

    def start(self):
        if self._thread is not None:
            raise RuntimeError("shadow evaluator already started")
        self._stop.clear()
        self._thread = Thread(target=self._run, name="vptx-shadow-only", daemon=True)
        self._thread.start()

    def _run(self):
        while not self._stop.is_set():
            try:
                snapshot, candidates, futures_rows, asof_ms = self._queue.get(timeout=0.1)
            except Empty:
                continue
            try:
                self.latest = shadow_compare(snapshot, candidates, futures_rows, asof_ms=asof_ms)
                self.processed += 1
            except Exception:
                self.errors += 1
            finally:
                self._queue.task_done()

    def stop(self, timeout=1.0):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            if not self._thread.is_alive():
                self._thread = None
