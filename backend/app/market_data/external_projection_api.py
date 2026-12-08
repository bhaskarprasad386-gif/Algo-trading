"""Opt-in read-only market-data API process; never imports the application owner.

One bounded mailbox reader pre-serializes a compact projection. HTTP requests
serve immutable bytes without opening SQLite, contacting Angel or invoking a
strategy. No production routes are redirected by this qualification module.
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
from time import monotonic_ns

from fastapi import FastAPI
from fastapi.responses import JSONResponse, Response

from app.core.bounded_read_executor import BoundedReadExecutor
from app.core.process_cpu_budget import ProcessCPUBudget
from app.core.runtime_admission import RuntimeAdmission, RuntimeAdmissionMiddleware
from .shared_index_process_snapshot import (
    HEARTBEAT_MAX_SECONDS, MAX_BYTES, read_feed_process_snapshot,
)

MAX_SAMPLE_AGE_NS = 1_500_000_000
MAX_OWNER_AGE_NS = int(HEARTBEAT_MAX_SECONDS * 1e9)


@dataclass(frozen=True)
class _Projection:
    body: bytes
    owner_instance: str
    publication_sequence: int
    capture_ns: int
    sampled_ns: int
    processing_ready: bool


def _build_projection(path: Path) -> _Projection:
    frame = read_feed_process_snapshot(path)
    records = []
    for record in frame.records:
        data = record.as_dict(include_payload=False)
        records.append(data)
    manifest = frame.replay_manifest
    # Shard file names / inode metadata are internal; expose only committed
    # sequence, not the owner's filesystem structure or any broker payload.
    result = {
        "schema_version": 1, "source": "SHARED_INDEX_PROCESS_PROJECTION",
        "owner_instance": frame.owner_instance, "publication_sequence": frame.sequence,
        "capture_monotonic_ns": frame.capture_monotonic_ns,
        "run_generation": frame.run_generation,
        "processing_ready": frame.processing_ready,
        "enabled": frame.enabled,
        "durable_admission_failed": frame.durable_admission_failed,
        "lanes": frame.lanes,
        "descriptors": [asdict(item) for item in frame.descriptors],
        "records": records,
        "committed_sequence": manifest["committed_sequence"] if manifest is not None else None,
        "live_orders": "OFF",
    }
    body = json.dumps(result, separators=(",", ":"), allow_nan=False).encode()
    if len(body) > MAX_BYTES:
        raise ValueError("projection byte bound exceeded")
    return _Projection(body, frame.owner_instance, frame.sequence, frame.capture_monotonic_ns,
                       monotonic_ns(), frame.processing_ready)


class ProjectionCache:
    def __init__(self, path: Path):
        self.path = path
        self.executor = BoundedReadExecutor("external-api-projection", 1)
        self.current: _Projection | None = None
        self._last_owner = None
        self._last_sequence = 0
        self._last_capture = 0
        self.last_error = "NOT_SAMPLED"
        self.samples = self.failures = 0

    async def refresh(self):
        try:
            value = await self.executor.run(_build_projection, self.path, timeout=.75)
            if value.owner_instance == self._last_owner and (
                    value.publication_sequence < self._last_sequence
                    or value.capture_ns < self._last_capture):
                raise ValueError("owner publication regressed")
            self._last_owner = value.owner_instance
            self._last_sequence = value.publication_sequence
            self._last_capture = value.capture_ns
            self.current = value
            self.samples += 1
            self.last_error = None
        except Exception as exc:
            self.current = None
            self.failures += 1
            self.last_error = type(exc).__name__

    def latest(self):
        current = self.current
        now = monotonic_ns()
        if (current is None or not 0 <= now-current.sampled_ns <= MAX_SAMPLE_AGE_NS
                or not 0 <= now-current.capture_ns <= MAX_OWNER_AGE_NS):
            return None
        return current

    async def run(self):
        while True:
            await self.refresh()
            await asyncio.sleep(.25)


class ProjectionCPUPacing:
    """Bounded async wait inside the existing HTTP admission slot.

    Only the read-only latest route waits. Health remains independently
    responsive; a hard OS quota still bounds the whole isolated process.
    """

    WAIT_LIMIT_SECONDS = .5

    def __init__(self, fraction: float, *, min_fraction: float | None = None):
        self.budget = ProcessCPUBudget(fraction, min_fraction=min_fraction)
        self.lock = asyncio.Lock()
        self.timeouts = 0

    async def acquire(self) -> bool:
        try:
            # Deadline includes lock acquisition; admitted waiters cannot
            # form an unbounded second queue.
            async with asyncio.timeout(self.WAIT_LIMIT_SECONDS):
                async with self.lock:
                    while (delay := self.budget.delay_seconds()) > 0:
                        await asyncio.sleep(delay)
            return True
        except TimeoutError:
            self.timeouts += 1
            return False

    def snapshot(self) -> dict:
        return {**self.budget.snapshot(), "wait_timeouts": self.timeouts}


def create_app(snapshot_path: str | Path | None = None, *, cpu_budget_fraction: float | None = None,
               adaptive_min_cpu_fraction: float | None = None) -> FastAPI:
    configured = snapshot_path if snapshot_path is not None else os.environ.get("SHARED_INDEX_EXPORT_SNAPSHOT_PATH")
    if not configured or not Path(configured).is_absolute():
        raise ValueError("an absolute feed mailbox path is required")
    cache = ProjectionCache(Path(configured))
    admission = RuntimeAdmission()
    if cpu_budget_fraction is None:
        raw_budget = os.environ.get("SHARED_INDEX_PROJECTION_CPU_FRACTION")
        if raw_budget is not None:
            cpu_budget_fraction = float(raw_budget)
    if adaptive_min_cpu_fraction is None:
        raw_minimum = os.environ.get("SHARED_INDEX_PROJECTION_CPU_MIN_FRACTION")
        if raw_minimum is not None:
            adaptive_min_cpu_fraction = float(raw_minimum)
    if adaptive_min_cpu_fraction is not None and cpu_budget_fraction is None:
        raise ValueError("adaptive CPU pacing requires a configured maximum")
    pacing = (ProjectionCPUPacing(cpu_budget_fraction, min_fraction=adaptive_min_cpu_fraction)
              if cpu_budget_fraction is not None else None)

    @asynccontextmanager
    async def lifespan(app):
        task = asyncio.create_task(cache.run(), name="read-only-market-data-projection")
        try:
            yield
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            cache.current = None

    app = FastAPI(title="Read-only shared market-data projection", lifespan=lifespan,
                  docs_url=None, redoc_url=None, openapi_url=None)
    app.state.projection_cache = cache
    app.state.projection_cpu_budget = pacing
    app.add_middleware(RuntimeAdmissionMiddleware, admission=admission)

    @app.get("/health/live")
    async def liveness():
        return {"status": "ok", "mode": "READ_ONLY_PROJECTION"}

    @app.get("/health/ready")
    async def readiness():
        current = cache.latest()
        available = current is not None and current.processing_ready
        return JSONResponse(
            status_code=200 if available else 503,
            content={"status": "ready" if available else "unavailable",
                     "projection_available": current is not None,
                     "read_executor": cache.executor.snapshot(),
                     "samples": cache.samples, "failures": cache.failures,
                     "last_error": cache.last_error,
                     "cpu_budget": pacing.snapshot() if pacing is not None else None},
        )

    @app.get("/api/v1/market-data/external/latest")
    async def latest():
        if pacing is not None and not await pacing.acquire():
            return JSONResponse(status_code=503, content={"status": "CPU_BUDGET_WAIT"},
                                headers={"Cache-Control": "no-store", "Retry-After": "1"})
        current = cache.latest()
        if current is None:
            return JSONResponse(status_code=503, content={"status": "UNAVAILABLE"},
                                headers={"Cache-Control": "no-store"})
        return Response(current.body, media_type="application/json",
                        headers={"Cache-Control": "no-store"})

    return app
