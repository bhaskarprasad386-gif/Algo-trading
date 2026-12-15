"""Dedicated read-only HTTP response planes for cached telemetry snapshots.

FastAPI runs a synchronous endpoint in AnyIO's pool, but serializes its
returned dict on the ASGI loop. Return already encoded bytes instead; no
shared feed or broker state is changed by the response path.
"""
from functools import wraps

from starlette.responses import JSONResponse, Response

from app.core.bounded_read_executor import (
    BoundedReadExecutor,
    ReadExecutorBusy,
    ReadExecutorTimeout,
)


class SnapshotResponsePlane:
    def __init__(self, name: str, capacity: int):
        self.executor = BoundedReadExecutor(name, capacity)

    def route(self, router, path: str):
        """Register a no-argument cached JSON HTTP endpoint.

        Keep the original synchronous function for internal Python consumers
        (including the dashboard WebSocket publisher) and their cache API.
        """
        def register(function):
            body_factory = function.snapshot_http_body

            @wraps(function)
            async def endpoint():
                try:
                    body = await self.executor.run(body_factory, timeout=4.0)
                except (ReadExecutorBusy, ReadExecutorTimeout, TimeoutError):
                    # No successful/stale-looking health result on timeout.
                    # The running read keeps its capacity until actual exit.
                    return JSONResponse(
                        status_code=503,
                        content={"detail": "Snapshot capacity or deadline unavailable",
                                 "code": "SNAPSHOT_UNAVAILABLE", "live_orders": "OFF"},
                        headers={"Retry-After": "1", "Cache-Control": "no-store"},
                    )
                return Response(content=body, media_type="application/json")

            router.get(path, response_class=JSONResponse)(endpoint)
            return function

        return register

    def snapshot(self):
        return self.executor.snapshot()


# Keep detailed diagnostics independent of routine UI reads and lightweight
# feed health. /health and /health/live retain their existing independent plane.
runtime_diagnostics_responses = SnapshotResponsePlane("runtime-diagnostics-http", 2)
feed_health_responses = SnapshotResponsePlane("feed-health-http", 2)
dashboard_responses = SnapshotResponsePlane("dashboard-http", 2)
