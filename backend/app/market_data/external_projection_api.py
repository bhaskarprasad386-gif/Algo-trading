"""Opt-in read-only market-data API process; never imports the application owner.

One bounded mailbox reader pre-serializes a compact projection. HTTP requests
serve immutable bytes without opening SQLite, contacting Angel or invoking a
strategy. No production routes are redirected by this qualification module.
"""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import asdict, dataclass, replace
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
    HEARTBEAT_MAX_SECONDS, MAX_BYTES, FeedSnapshotUnavailable, read_feed_process_snapshot,
    _read_snapshot_bytes, _strict_json, _decode, _validate_owner_liveness,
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


def _build_projection(path: Path, *, frame=None) -> _Projection:
    if frame is None:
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


@dataclass(frozen=True)
class _ValidatedProjection:
    encoded: bytes
    pid: int
    start_ticks: int
    boot_id: str
    value: _Projection


class _ProjectionReader:
    """One immutable byte-identical mailbox cache, with live owner revalidation.

    Like the replay-manifest reader, changed bytes must pass the full decoder.
    No stale fallback, inode-only shortcut, or publication-sequence shortcut.
    The single bounded executor owns this cache, not HTTP request handlers.
    """
    def __init__(self, path: Path):
        self.path = path
        self.cached: _ValidatedProjection | None = None

    def read(self) -> _Projection:
        try:
            encoded = _read_snapshot_bytes(self.path)
            cached = self.cached
            if cached is not None and encoded == cached.encoded:
                _validate_owner_liveness(cached.pid, cached.start_ticks, cached.boot_id,
                                         cached.value.capture_ns, monotonic_ns(), MAX_OWNER_AGE_NS)
                return replace(cached.value, sampled_ns=monotonic_ns())
            raw = _strict_json(encoded)
            frame = _decode(raw, now_ns=monotonic_ns(), heartbeat_max_ns=MAX_OWNER_AGE_NS)
            value = _build_projection(self.path, frame=frame)
            self.cached = _ValidatedProjection(encoded, frame.owner_pid,
                                              raw["owner"]["start_ticks"],
                                              raw["owner"]["boot_id"], value)
            return value
        except (OSError, ValueError, TypeError, KeyError, IndexError, OverflowError) as exc:
            self.cached = None
            raise FeedSnapshotUnavailable(f"feed process snapshot unavailable: {type(exc).__name__}") from exc
        except Exception:
            self.cached = None
            raise


class ProjectionCache:
    def __init__(self, path: Path):
        self.path = path
        self.executor = BoundedReadExecutor("external-api-projection", 1)
        self._reader = _ProjectionReader(path)
        self.current: _Projection | None = None
        self._last_owner = None
        self._last_sequence = 0
        self._last_capture = 0
        self.last_error = "NOT_SAMPLED"
        self.samples = self.failures = 0

    async def refresh(self):
        try:
            value = await self.executor.run(self._reader.read, timeout=.75)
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

    async def run(self, pacing=None):
        while True:
            if pacing is None:
                await self.refresh()
            else:
                # Account for periodic decode/encoding even when HTTP is idle.
                # Keep the refresh claim until the bounded read completes.
                pacing.begin_refresh()
                try:
                    if await pacing.acquire(refresh=True):
                        await self.refresh()
                    else:
                        pacing.refresh_deferrals += 1
                finally:
                    pacing.end_refresh()
            await asyncio.sleep(.25)


class ProjectionCPUPacing:
    """One budget for periodic projection work and bounded HTTP waiters.

    Refresh gets first claim on replenished credit so queued HTTP requests
    cannot starve the only producer of immutable response bytes. Health
    bypasses this cooperative limiter and uses its existing separate slots.
    """

    WAIT_LIMIT_SECONDS = .5

    def __init__(self, fraction: float, *, min_fraction: float | None = None, shared_client=None):
        self.budget = ProcessCPUBudget(fraction, min_fraction=min_fraction, shared_client=shared_client)
        self.timeout_requests = self.refresh_deferrals = 0
        self.refresh_done = asyncio.Event()
        self.refresh_done.set()
        self.request_lock = asyncio.Lock()
        self.waiters = 0

    def begin_refresh(self):
        self.refresh_done.clear()

    def end_refresh(self):
        self.refresh_done.set()

    async def _wait(self, refresh):
        while True:
            if not refresh:
                await self.refresh_done.wait()
            self.budget.set_demand(3 if self.waiters >= 8 else 2 if self.waiters >= 3 else
                                   1 if self.waiters else 0)
            delay = self.budget.delay_seconds()
            if not delay:
                return True
            await asyncio.sleep(delay)

    async def acquire(self, *, refresh=False) -> bool:
        if not refresh:
            self.waiters += 1
        try:
            # Serialize HTTP debt waits without allowing their lock to delay
            # the independent refresh claim. No await between eligibility and
            # CPU bookkeeping; the event loop is the sole budget owner.
            async with asyncio.timeout(self.WAIT_LIMIT_SECONDS):
                if refresh:
                    return await self._wait(True)
                async with self.request_lock:
                    return await self._wait(False)
        except TimeoutError:
            if not refresh:
                self.timeout_requests += 1
            return False
        finally:
            if not refresh:
                self.waiters -= 1

    def snapshot(self) -> dict:
        return {**self.budget.snapshot(), "wait_timeouts": self.timeout_requests,
                "refresh_deferrals": self.refresh_deferrals, "request_waiters": self.waiters}


def create_app(snapshot_path: str | Path | None = None, *, cpu_budget_fraction: float | None = None,
               adaptive_min_cpu_fraction: float | None = None,
               shared_cpu_client=None) -> FastAPI:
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
    shared_directory = os.environ.get("SHARED_INDEX_CPU_ALLOCATION_DIRECTORY")
    shared_policy = os.environ.get("SHARED_INDEX_CPU_ALLOCATION_POLICY")
    shared_slot = os.environ.get("SHARED_INDEX_CPU_ALLOCATION_SLOT")
    if any(x is not None for x in (shared_directory, shared_policy, shared_slot)):
        if shared_cpu_client is not None or not all((shared_directory, shared_policy, shared_slot)):
            raise ValueError("complete, unambiguous shared CPU allocation configuration required")
        from app.core.shared_cpu_budget import AllocationPolicy
        policy = AllocationPolicy.load(shared_policy)
        slot = policy.worker(shared_slot)
        if (cpu_budget_fraction is not None and cpu_budget_fraction != slot.ceiling / 10000
                or adaptive_min_cpu_fraction is not None and adaptive_min_cpu_fraction != slot.floor / 10000):
            raise ValueError("shared CPU slot does not match configured process limits")
        cpu_budget_fraction, adaptive_min_cpu_fraction = slot.ceiling / 10000, slot.floor / 10000
    if shared_cpu_client is not None:
        slot = shared_cpu_client.limit
        if (cpu_budget_fraction is not None and cpu_budget_fraction != slot.ceiling / 10000
                or adaptive_min_cpu_fraction is not None and adaptive_min_cpu_fraction != slot.floor / 10000):
            raise ValueError("shared CPU slot does not match configured process limits")
        cpu_budget_fraction, adaptive_min_cpu_fraction = slot.ceiling / 10000, slot.floor / 10000
    if adaptive_min_cpu_fraction is not None and cpu_budget_fraction is None:
        raise ValueError("adaptive CPU pacing requires a configured maximum")
    pacing = (ProjectionCPUPacing(cpu_budget_fraction, min_fraction=adaptive_min_cpu_fraction,
                                  shared_client=shared_cpu_client)
              if cpu_budget_fraction is not None else None)

    @asynccontextmanager
    async def lifespan(app):
        nonlocal pacing
        owned = None
        if shared_directory is not None:
            from app.core.shared_cpu_budget import SharedCPUClient
            owned = SharedCPUClient(shared_directory, policy, shared_slot)
            try:
                pacing = ProjectionCPUPacing(cpu_budget_fraction, min_fraction=adaptive_min_cpu_fraction,
                                             shared_client=owned)
            except BaseException:
                owned.close()
                raise
            app.state.projection_cpu_budget = pacing
        task = asyncio.create_task(cache.run(pacing), name="read-only-market-data-projection")
        try:
            yield
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            cache.current = None
            if owned is not None:
                owned.close()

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
