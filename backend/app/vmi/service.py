"""Standalone OS-process entry point for Visual Market Intelligence (algo-vmi.service).

Runs completely independently of FastAPI/Uvicorn, Angel One WebSockets,
live scanners, and the historical recorder.
"""
from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
import signal
import sys

from app.core.config import settings
from app.vmi.storage import VMIStore
from app.vmi.worker import VMIWorker, build_default_vision_router

logger = logging.getLogger("algo.vmi.service")


def is_vmi_disabled() -> tuple[bool, str]:
    if not settings.VMI_ENABLED:
        return True, "VMI_ENABLED=false"
    flag = Path(settings.VMI_DISABLE_FLAG_PATH)
    if flag.exists():
        return True, f"Disable flag present: {flag}"
    return False, ""


class VMIHealthServer:
    """Minimal asyncio HTTP server for independent health, readiness, and status."""

    def __init__(self, worker: VMIWorker, store: VMIStore, *, host: str, port: int) -> None:
        self._worker = worker
        self._store = store
        self._host = host
        self._port = int(port)
        self._server: asyncio.AbstractServer | None = None
        self._shutting_down = False

    def set_ready(self, ready: bool) -> None:
        self._shutting_down = not ready

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle_client, self._host, self._port)
        self._shutting_down = False

    async def stop(self) -> None:
        self._shutting_down = True
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    def _is_ready(self) -> tuple[bool, str]:
        if self._shutting_down:
            return False, "shutting_down"
        task = getattr(self._worker, "_task", None)
        if task is None or task.done():
            return False, "worker_not_running"
        if not self._store.check_health():
            return False, "storage_unavailable"
        return True, "ready"

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            raw = await asyncio.wait_for(reader.read(2048), timeout=2.0)
            first_line = raw.decode("utf-8", errors="replace").splitlines()[0] if raw else ""
            parts = first_line.split()
            method = parts[0] if len(parts) >= 1 else "GET"
            path = parts[1].split("?")[0] if len(parts) >= 2 else "/"

            if method != "GET":
                status_code, body = 405, {"error": "Method not allowed"}
            elif path == "/health/live":
                status_code, body = 200, {"status": "live", "service": "algo-vmi"}
            elif path == "/health/ready":
                ok, reason = self._is_ready()
                if ok:
                    status_code, body = 200, {"status": "ready", "service": "algo-vmi"}
                else:
                    status_code, body = 503, {"status": "not_ready", "reason": reason, "service": "algo-vmi"}
            elif path == "/status":
                status_code, body = 200, self._worker.status()
            else:
                status_code, body = 404, {"error": "Not found"}

            payload = json.dumps(body, default=str).encode("utf-8")
            reason_phrase = {
                200: "OK",
                404: "Not Found",
                405: "Method Not Allowed",
                503: "Service Unavailable",
            }.get(status_code, "OK")
            header = (
                f"HTTP/1.1 {status_code} {reason_phrase}\r\n"
                f"Content-Type: application/json\r\n"
                f"Content-Length: {len(payload)}\r\n"
                f"Connection: close\r\n\r\n"
            ).encode("ascii")
            writer.write(header + payload)
            await writer.drain()
        except Exception:
            pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass


async def run_vmi_service(stop_event: asyncio.Event | None = None) -> int:
    disabled, reason = is_vmi_disabled()
    if disabled:
        logger.info("VMI service disabled (%s); exiting cleanly.", reason)
        return 0

    try:
        store = VMIStore(
            db_path=settings.VMI_DB_PATH,
            upload_dir=settings.VMI_UPLOAD_DIR,
            chart_dir=settings.VMI_CHART_CACHE_DIR,
            retention_days=settings.VMI_RETENTION_DAYS,
            max_queue_size=settings.VMI_QUEUE_MAX,
            max_payload_bytes=settings.VMI_MAX_JOB_PAYLOAD_BYTES,
        )
    except Exception as exc:
        logger.error("Failed to initialize VMIStore: %s", exc)
        return 1

    worker = VMIWorker(
        store=store,
        vision_router=build_default_vision_router(),
        snapshot_dir=settings.VMI_SNAPSHOT_DIR,
        auto_queue_max=settings.VMI_AUTO_QUEUE_MAX,
        max_concurrent_jobs=settings.VMI_MAX_CONCURRENT_JOBS,
        max_concurrent_renders=settings.VMI_MAX_CONCURRENT_RENDERS,
        max_concurrent_ai=settings.VMI_MAX_CONCURRENT_AI,
        cpu_load_limit_ratio=settings.VMI_CPU_LOAD_LIMIT_RATIO,
        min_free_memory_mb=settings.VMI_MIN_FREE_MEMORY_MB,
    )
    health_server = VMIHealthServer(
        worker,
        store,
        host=settings.VMI_SERVICE_HOST,
        port=settings.VMI_SERVICE_PORT,
    )

    internal_stop = stop_event or asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, internal_stop.set)
        except NotImplementedError:
            pass

    worker.start()
    try:
        await health_server.start()
    except OSError as exc:
        logger.error(
            "VMI health server failed to bind %s:%s: %s; aborting startup.",
            settings.VMI_SERVICE_HOST,
            settings.VMI_SERVICE_PORT,
            exc,
        )
        await worker.stop(timeout_seconds=3.0)
        store.close()
        return 1

    logger.info("algo-vmi.service started (isolated mode)")
    try:
        while not internal_stop.is_set():
            try:
                await asyncio.wait_for(internal_stop.wait(), timeout=300.0)
            except asyncio.TimeoutError:
                try:
                    await asyncio.to_thread(store.prune_expired)
                except Exception as exc:
                    logger.warning("VMI prune_expired failed: %s", exc)
    finally:
        logger.info("algo-vmi.service shutting down...")
        await health_server.stop()
        await worker.stop(timeout_seconds=5.0)
        store.close()
        logger.info("algo-vmi.service stopped cleanly.")
    return 0


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    return asyncio.run(run_vmi_service())


if __name__ == "__main__":
    sys.exit(main())
