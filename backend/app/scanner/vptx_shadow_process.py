"""Opt-in VPT-X shadow evaluator in an independent OS process.

No socket ownership, recorder access, alert routing, or production decision
authority. Never submit directly from a broker callback: a separate bounded
publisher must prepare already-owned, compact immutable payloads.
"""
import json
from multiprocessing import get_context
from queue import Empty, Full
from app.scanner.vptx_shadow_contract import validate_shadow_payload, MAX_PAYLOAD_BYTES

def _evaluate(inbox, outbox, stop):
    from app.scanner.vptx_shadow_comparison import shadow_compare
    from app.scanner.vptx_shadow_resources import apply_shadow_priority
    resource_policy = apply_shadow_priority()
    try:
        outbox.put_nowait({"status": "RESOURCE_POLICY", "policy": resource_policy})
    except Full:
        pass
    while not stop.is_set():
        try:
            item = inbox.get(timeout=0.1)
        except Empty:
            continue
        try:
            snapshot, candidates, futures_rows, asof_ms = json.loads(item)
            result = {"status": "OK", "result": shadow_compare(
                snapshot, candidates, futures_rows, asof_ms=asof_ms)}
        except Exception as exc:
            result = {"status": "ERROR", "error_type": type(exc).__name__}
        try:
            outbox.put_nowait(result)
        except Full:
            # Shadow outputs are expendable; never block live or durable lanes.
            pass


class IsolatedShadowProcess:
    """Explicitly started only; bounded IPC, nonblocking submission, no auto-restart."""

    def __init__(self, *, capacity=8, start_method="spawn"):
        if type(capacity) is not int or not 1 <= capacity <= 64:
            raise ValueError("invalid IPC capacity")
        if start_method != "spawn":
            raise ValueError("spawn required to avoid inherited live-feed descriptors")
        self._ctx = get_context(start_method)
        self._in = None
        self._out = None
        self._stop = None
        self._process = None
        self.capacity = capacity
        self.dropped = 0
        self.rejected = 0
        self.crashes = 0
        self._last_exitcode = None
        self._crash_reported = False

    def start(self):
        if self._process is not None:
            raise RuntimeError("already started")
        self._in = self._ctx.Queue(maxsize=self.capacity)
        self._out = self._ctx.Queue(maxsize=self.capacity)
        self._stop = self._ctx.Event()
        self._process = self._ctx.Process(
            target=_evaluate, args=(self._in, self._out, self._stop),
            name="vptx-shadow-isolated", daemon=True)
        self._process.start()
        self._crash_reported = False

    def health(self):
        """Observe child failure without restarting or touching live lanes."""
        if self._process is None:
            return {"state": "STOPPED", "exitcode": self._last_exitcode,
                    "crashes": self.crashes, "dropped": self.dropped,
                    "rejected": self.rejected}
        if self._process.is_alive():
            return {"state": "RUNNING", "exitcode": None,
                    "crashes": self.crashes, "dropped": self.dropped,
                    "rejected": self.rejected}
        code = self._process.exitcode
        if not self._crash_reported:
            self.crashes += 1
            self._crash_reported = True
        self._last_exitcode = code
        return {"state": "FAILED", "exitcode": code,
                "crashes": self.crashes, "dropped": self.dropped,
                "rejected": self.rejected}

    def submit(self, snapshot, candidates, futures_rows=None, *, asof_ms=None):
        if self.health()["state"] != "RUNNING":
            self.dropped += 1
            return False
        if validate_shadow_payload(snapshot, candidates, futures_rows, asof_ms) is not None:
            self.rejected += 1
            return False
        # Serialize synchronously so a later caller mutation cannot alter queued data.
        # Only the opt-in shadow publisher may invoke this; never a live callback.
        try:
            payload = json.dumps((snapshot, candidates, futures_rows, asof_ms),
                                 allow_nan=False, separators=(",", ":")).encode("utf-8")
        except (TypeError, ValueError, OverflowError):
            self.rejected += 1
            return False
        if len(payload) > MAX_PAYLOAD_BYTES:
            self.rejected += 1
            return False
        try:
            self._in.put_nowait(payload)
            return True
        except Full:
            self.dropped += 1
            return False

    def poll(self):
        if self._out is None:
            return None
        try:
            return self._out.get_nowait()
        except Empty:
            return None

    def stop(self, *, timeout=1.0):
        if self._process is None:
            return
        self._stop.set()
        self._process.join(timeout)
        if self._process.is_alive():
            self._process.terminate()
            self._process.join(timeout)
        if self._process.is_alive():
            self._process.kill()
            self._process.join(timeout)
        self._last_exitcode = self._process.exitcode
        self._process.close()
        self._process = None
        for q in (self._in, self._out):
            q.cancel_join_thread()
            q.close()
        self._in = self._out = self._stop = None
