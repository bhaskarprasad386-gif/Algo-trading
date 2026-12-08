"""Fixed-cardinality ASGI admission bulkheads.

Only browser/API traffic is limited. No path into broker WebSocket ingress.
A slot is held for the complete ASGI lifetime (including streaming bodies).
Overload is explicit; never queue unlimited requests waiting for a slot.
"""
from __future__ import annotations

from dataclasses import dataclass, asdict
from threading import Lock
from typing import Mapping


DEFAULT_LIMITS = {
    "http": 24,
    "readiness": 4,
    "liveness": 8,
    "dashboard_ws": 16,
    "page_ws": 24,
    "other_ws": 24,
}
_HTTP_BUSY_BODY = b'{"detail":"API capacity exhausted","code":"API_BUSY"}'


@dataclass
class _Group:
    limit: int
    active: int = 0
    high_watermark: int = 0
    accepted: int = 0
    rejected: int = 0


class RuntimeAdmission:
    def __init__(self, limits: Mapping[str, int] | None = None):
        limits = DEFAULT_LIMITS if limits is None else limits
        if set(limits) != set(DEFAULT_LIMITS):
            raise ValueError("exact fixed runtime admission groups required")
        if any(type(value) is not int or not 1 <= value <= 256 for value in limits.values()):
            raise ValueError("admission limits must be integers in 1..256")
        self._groups = {name: _Group(limit) for name, limit in limits.items()}
        self._lock = Lock()

    @staticmethod
    def group(scope) -> str | None:
        path = scope.get("path")
        if scope.get("type") == "http":
            if scope.get("method") in {"GET", "HEAD"}:
                if path == "/health/live":
                    return "liveness"
                if path in {"/health", "/health/ready"}:
                    return "readiness"
            return "http"
        if scope.get("type") == "websocket":
            if path == "/ws/dashboard":
                return "dashboard_ws"
            if path == "/ws/page-updates":
                return "page_ws"
            return "other_ws"
        return None

    def try_acquire(self, name: str) -> bool:
        with self._lock:
            group = self._groups[name]
            if group.active >= group.limit:
                group.rejected += 1
                return False
            group.active += 1
            group.accepted += 1
            group.high_watermark = max(group.high_watermark, group.active)
            return True

    def release(self, name: str) -> None:
        with self._lock:
            group = self._groups[name]
            if group.active <= 0:
                raise RuntimeError("admission ownership underflow")
            group.active -= 1

    def snapshot(self) -> dict:
        with self._lock:
            return {name: asdict(group) for name, group in self._groups.items()}


class RuntimeAdmissionMiddleware:
    def __init__(self, app, *, admission: RuntimeAdmission):
        self.app = app
        self.admission = admission

    async def __call__(self, scope, receive, send):
        group = self.admission.group(scope)
        if group is None:
            return await self.app(scope, receive, send)
        if not self.admission.try_acquire(group):
            if scope["type"] == "websocket":
                # Before upgrade, ASGI servers may expose this as HTTP 403.
                # Do not accept or allocate a subscriber queue on overload.
                await send({"type": "websocket.close", "code": 1013, "reason": "browser capacity exhausted"})
            else:
                await send({"type": "http.response.start", "status": 503, "headers": [
                    (b"content-type", b"application/json"), (b"retry-after", b"1"),
                    (b"cache-control", b"no-store"),
                    (b"content-length", str(len(_HTTP_BUSY_BODY)).encode("ascii")),
                ]})
                await send({"type": "http.response.body", "body":
                            b"" if scope.get("method") == "HEAD" else _HTTP_BUSY_BODY})
            return
        try:
            await self.app(scope, receive, send)
        finally:
            self.admission.release(group)
