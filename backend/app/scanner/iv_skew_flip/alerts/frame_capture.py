"""Opt-in, bounded evaluator input capture for controlled research runs.

No filesystem or network access on the evaluator path. This is a bounded
prefix, not an always-on durable recorder or a complete runtime trace.
"""
from __future__ import annotations

from dataclasses import asdict
from threading import Lock
import json

from .data_adapter import option_observation


class EvaluationFrameCapture:
    def __init__(self, *, max_frames=256, max_bytes=4*1024*1024):
        if type(max_frames) is not int or not 1 <= max_frames <= 2048:
            raise ValueError("invalid capture frame bound")
        if type(max_bytes) is not int or not 1024 <= max_bytes <= 16*1024*1024:
            raise ValueError("invalid capture byte bound")
        self._max_frames = max_frames
        self._max_bytes = max_bytes
        self._frames = []
        self._bytes = 0
        self._dropped = 0
        self._error = None
        self._lock = Lock()
        self._closed = False

    def offer(self, *, underlying, expiry, now_ns, snapshot, spot, policy, futures_context=None):
        # The controlled harness owns one writer. If export holds the lock,
        # never wait for it in the scanner; explicitly mark a dropped frame.
        if not self._lock.acquire(blocking=False):
            self._dropped += 1
            return False
        try:
            if self._closed or len(self._frames) >= self._max_frames:
                self._dropped += 1
                self._closed = True
                return False
            if not expiry:
                raise ValueError("missing expiry")
            status = snapshot.get("status")
            rows = tuple(snapshot.get("live_samples", ()))
            if len(rows) > (26 if underlying == "NIFTY" else 22):
                raise ValueError("too many live observations")
            payload = {"underlying":underlying,"expiry":expiry,"now_ns":now_ns,
                "status":status,"spot":None if spot is None else {
                    "price":spot.price,"timestamp_ns":spot.timestamp_ns},
                "live_samples":[asdict(option_observation(row)) for row in rows],
                "evaluation_policy":dict(policy)}
            if futures_context is not None:
                payload["futures_context"] = futures_context
            # Preserve the original live inputs, including missing IV/OI.
            # Serialization failure is evidence loss, never a strategy gate.
            line = json.dumps(payload,sort_keys=True,separators=(",",":"),
                              allow_nan=False).encode("utf-8")+b"\n"
            if len(line)>256*1024 or self._bytes+len(line)>self._max_bytes:
                self._dropped += 1
                self._closed = True
                return False
            self._frames.append(line)
            self._bytes += len(line)
            return True
        except Exception as exc:
            self._error = type(exc).__name__
            self._dropped += 1
            self._closed = True
            return False
        finally:
            self._lock.release()

    def snapshot(self):
        with self._lock:
            return {"frames":len(self._frames),"bytes":self._bytes,
                    "dropped":self._dropped,"error":self._error,
                    "closed":self._closed,"runtime_parity":False}

    def seal(self):
        """Explicit offline export boundary. No writes or path access here."""
        with self._lock:
            self._closed = True
            return tuple(self._frames)
