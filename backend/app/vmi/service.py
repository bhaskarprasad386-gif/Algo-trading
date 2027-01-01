"""Standalone ASGI application: never starts the trading backend or broker."""
from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.core.config import settings
from app.vmi.proxy import MAX_UPLOAD_BODY
from app.vmi.routes import (
    configure_vmi_runtime, get_vmi_store, get_vmi_worker, router, shutdown_vmi_runtime,
)
from app.vmi.scheduler import VMIScheduler
from app.vmi.tape_cache import TapeCache


@asynccontextmanager
async def lifespan(app):
    # Process state and all writes are confined to the service's own state dir.
    cache = TapeCache(Path(settings.VMI_DB_PATH).parent / "vmi_tape.sqlite3")
    try:
        store = get_vmi_store()
        worker = get_vmi_worker(tick_loader=cache.load)
        scheduler = VMIScheduler(worker, cache)
        configure_vmi_runtime(store, worker, scheduler)
        if settings.VMI_ENABLED and settings.VMI_AUTO_ENABLED:
            worker.start()
            scheduler.start()
        try:
            yield
        finally:
            await scheduler.stop()
            await shutdown_vmi_runtime()
    finally:
        cache.close()


app = FastAPI(title="Isolated Visual Market Intelligence", lifespan=lifespan,
              docs_url=None, redoc_url=None, openapi_url=None)
app.include_router(router)
_inflight = {"GET": 0, "POST": 0}


@app.middleware("http")
async def admission(request: Request, call_next):
    method = request.method
    if method not in _inflight:
        return JSONResponse({"detail": "Method not allowed"}, 405)
    if method == "POST":
        try:
            n = int(request.headers.get("content-length", "0"))
        except ValueError:
            return JSONResponse({"detail": "Invalid Content-Length"}, 400)
        if n < 0 or n > MAX_UPLOAD_BODY:
            return JSONResponse({"detail": "VMI upload body too large"}, 413)
    if _inflight[method] >= (4 if method == "GET" else 1):
        return JSONResponse({"detail": "VMI service capacity reached"}, 503)
    _inflight[method] += 1
    try:
        return await call_next(request)
    finally:
        _inflight[method] -= 1
