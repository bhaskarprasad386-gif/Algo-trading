"""FastAPI routes for Visual Market Intelligence (VMI)."""
from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Any

from fastapi import APIRouter, Depends, File, Form, Header, HTTPException, Query, Response, UploadFile

from app.brokers.real_owner_auth import require_real_owner_access
from app.core.config import settings
from app.core.security import decode_access_token
from app.vmi.contracts import (
    AnalysisSource,
    AnalysisType,
    CHART_TIMEFRAMES,
    SupportedInstrument,
    SupportedTimeframe,
    VMIAnalysisResult,
)
from app.vmi.storage import ImageUploadSecurityError, VMIStore, validate_and_sanitize_image_upload
from app.vmi.validation_engine import validate_timestamp_ns
from app.vmi.vision_provider import (
    CircuitBreakerOpenError,
    ProviderMalformedResponseError,
    ProviderQuotaExceededError,
    ProviderTimeoutError,
    ProviderUnavailableError,
    VisionProviderError,
)
from app.vmi.worker import VMIWorker, build_default_vision_router, read_system_pressure

router = APIRouter(prefix="/api/v1/vmi", tags=["Visual Market Intelligence"])

_vmi_store: VMIStore | None = None
_vmi_worker: VMIWorker | None = None
_vmi_scheduler = None


def get_vmi_store() -> VMIStore:
    global _vmi_store
    if _vmi_store is None:
        _vmi_store = VMIStore(
            db_path=settings.VMI_DB_PATH,
            upload_dir=settings.VMI_UPLOAD_DIR,
            chart_dir=settings.VMI_CHART_CACHE_DIR,
            retention_days=settings.VMI_RETENTION_DAYS,
        )
    return _vmi_store


def get_vmi_worker(*, tick_loader=None) -> VMIWorker:
    global _vmi_worker
    if _vmi_worker is None:
        _vmi_worker = VMIWorker(
            store=get_vmi_store(),
            vision_router=build_default_vision_router(),
            tick_loader=tick_loader,
            auto_queue_max=settings.VMI_AUTO_QUEUE_MAX,
            max_concurrent_renders=settings.VMI_MAX_CONCURRENT_RENDERS,
            max_concurrent_ai=settings.VMI_MAX_CONCURRENT_AI,
            cpu_load_limit_ratio=settings.VMI_CPU_LOAD_LIMIT_RATIO,
            min_free_memory_mb=settings.VMI_MIN_FREE_MEMORY_MB,
        )
    return _vmi_worker


def configure_vmi_runtime(store: VMIStore | None, worker: VMIWorker | None, scheduler=None) -> None:
    """Allow lifespan or tests to inject/reset the VMI store & worker."""
    global _vmi_store, _vmi_worker, _vmi_scheduler
    _vmi_store = store
    _vmi_worker = worker
    _vmi_scheduler = scheduler


async def shutdown_vmi_runtime(timeout_seconds: float = 3.0) -> None:
    """Stop VMI worker and close store only if initialized."""
    global _vmi_store, _vmi_worker, _vmi_scheduler
    _vmi_scheduler = None
    worker = _vmi_worker
    store = _vmi_store
    _vmi_worker = None
    _vmi_store = None
    if worker is not None:
        await worker.stop(timeout_seconds=timeout_seconds)
    if store is not None:
        store.close()


def require_vmi_access(authorization: str | None = Header(default=None)) -> str:
    """Authenticate VMI mutating/upload requests via owner or user Bearer JWT."""
    try:
        require_real_owner_access(authorization=authorization)
        return "real-trading-owner"
    except HTTPException as owner_exc:
        if authorization and authorization.startswith("Bearer ") and len(settings.SECRET_KEY) >= 32:
            try:
                claims = decode_access_token(authorization[7:].strip())
                sub = str(claims.get("sub") or "").strip()
                if sub:
                    return sub
            except ValueError:
                pass
        raise owner_exc


@router.get("/status")
def vmi_status() -> dict[str, Any]:
    worker = get_vmi_worker()
    return {**worker.status(), **(_vmi_scheduler.status() if _vmi_scheduler else {
        "scheduler_running": False, "scheduler_skip_reason": "NOT_STARTED"
    }), "isolated_service": True}


@router.get("/analyses", response_model=list[VMIAnalysisResult])
def list_vmi_analyses(
    instrument: SupportedInstrument | None = Query(default=None),
    timeframe: SupportedTimeframe | None = Query(default=None),
    source: AnalysisSource | None = Query(default=None),
    limit: int = Query(default=25, ge=1, le=100),
) -> list[VMIAnalysisResult]:
    store = get_vmi_store()
    return store.list_analyses(instrument=instrument, timeframe=timeframe, source=source, limit=limit)


@router.get("/analyses/{analysis_id}", response_model=VMIAnalysisResult)
def get_vmi_analysis(analysis_id: str) -> VMIAnalysisResult:
    if not analysis_id or not analysis_id.isalnum() or len(analysis_id) > 64:
        raise HTTPException(status_code=400, detail="Invalid analysis_id")
    store = get_vmi_store()
    res = store.get_analysis(analysis_id)
    if res is None:
        raise HTTPException(status_code=404, detail="VMI analysis not found")
    return res


@router.get("/charts/image/{analysis_id}")
def get_vmi_chart_image(analysis_id: str) -> Response:
    if not analysis_id or not analysis_id.isalnum() or len(analysis_id) > 64:
        raise HTTPException(status_code=400, detail="Invalid analysis_id")
    store = get_vmi_store()
    png = store.get_chart_png_bytes(analysis_id)
    if png is None:
        raise HTTPException(status_code=404, detail="Chart image not found")
    return Response(content=png, media_type="image/png", headers={"Cache-Control": "no-store"})


def _require_resource_headroom() -> None:
    pressure, _ = read_system_pressure(
        cpu_load_limit_ratio=settings.VMI_CPU_LOAD_LIMIT_RATIO,
        min_free_memory_mb=settings.VMI_MIN_FREE_MEMORY_MB,
    )
    if pressure:
        raise HTTPException(status_code=503, detail="VMI deferred under system pressure")


@router.post("/charts/generate", response_model=VMIAnalysisResult)
async def generate_auto_vmi_chart(
    instrument: SupportedInstrument = Query(...),
    timeframe: SupportedTimeframe = Query(...),
    analysis_type: AnalysisType = Query(default=AnalysisType.FULL_STRUCTURE),
    run_ai: bool = Query(default=False),
    _subject: str = Depends(require_vmi_access),
) -> VMIAnalysisResult:
    if not settings.VMI_ENABLED or not settings.VMI_AUTO_ENABLED:
        raise HTTPException(status_code=503, detail="Automatic VMI is disabled")
    if timeframe.value not in CHART_TIMEFRAMES:
        raise HTTPException(status_code=400, detail="1m timeframe is numerical-only; use 5m, 15m, 1h, or 1d for charts")
    _require_resource_headroom()
    worker = get_vmi_worker()
    try:
        return await worker.run_auto_analysis(
            instrument=instrument,
            timeframe=timeframe,
            analysis_type=analysis_type,
            run_ai=run_ai,
        )
    except ProviderQuotaExceededError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except CircuitBreakerOpenError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except ProviderTimeoutError as exc:
        raise HTTPException(status_code=504, detail=str(exc)) from exc
    except VisionProviderError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@router.post("/manual/upload", response_model=VMIAnalysisResult)
async def upload_manual_vmi_chart(
    instrument: SupportedInstrument = Form(...),
    timeframe: SupportedTimeframe = Form(...),
    analysis_type: AnalysisType = Form(default=AnalysisType.FULL_STRUCTURE),
    chart_timestamp_iso: str | None = Form(default=None),
    files: list[UploadFile] = File(...),
    _subject: str = Depends(require_vmi_access),
) -> VMIAnalysisResult:
    if not settings.VMI_ENABLED or not settings.VMI_MANUAL_ENABLED:
        raise HTTPException(status_code=503, detail="Manual VMI upload is disabled")
    if timeframe.value not in CHART_TIMEFRAMES:
        raise HTTPException(status_code=400, detail="Manual chart timeframe must be 5m, 15m, 1h, or 1d")
    if not files or len(files) > settings.VMI_MAX_UPLOAD_COUNT:
        raise HTTPException(
            status_code=400,
            detail=f"Upload between 1 and {settings.VMI_MAX_UPLOAD_COUNT} images",
        )

    if chart_timestamp_iso and chart_timestamp_iso.strip():
        try:
            dt = datetime.fromisoformat(chart_timestamp_iso.strip().replace("Z", "+00:00"))
            chart_ts_ns = int(dt.timestamp() * 1_000_000_000)
            validate_timestamp_ns(chart_ts_ns)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=f"Invalid chart timestamp: {exc}") from exc
    else:
        import time
        chart_ts_ns = time.time_ns()

    _require_resource_headroom()
    validated_images = []
    try:
        for upload in files:
            raw = await upload.read(settings.VMI_MAX_UPLOAD_BYTES + 1)
            try:
                validated_images.append(
                    await asyncio.to_thread(validate_and_sanitize_image_upload,
                        raw,
                        max_bytes=settings.VMI_MAX_UPLOAD_BYTES,
                        max_pixels=settings.VMI_MAX_UPLOAD_PIXELS,
                    )
                )
            except ImageUploadSecurityError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
    finally:
        for upload in files:
            await upload.close()

    worker = get_vmi_worker()
    try:
        return await worker.run_manual_analysis(
            instrument=instrument,
            timeframe=timeframe,
            analysis_type=analysis_type,
            chart_timestamp_ns=chart_ts_ns,
            images=validated_images,
        )
    except ProviderQuotaExceededError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except CircuitBreakerOpenError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except ProviderTimeoutError as exc:
        raise HTTPException(status_code=504, detail=str(exc)) from exc
    except ProviderMalformedResponseError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except ProviderUnavailableError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except VisionProviderError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@router.get("/compare")
def compare_manual_vs_auto(
    instrument: SupportedInstrument = Query(...),
    timeframe: SupportedTimeframe = Query(...),
) -> dict[str, Any]:
    store = get_vmi_store()
    auto_list = store.list_analyses(
        instrument=instrument,
        timeframe=timeframe,
        source=AnalysisSource.AUTO_GENERATED,
        limit=1,
    )
    manual_list = store.list_analyses(
        instrument=instrument,
        timeframe=timeframe,
        source=AnalysisSource.MANUAL_VISUAL,
        limit=1,
    )
    auto = auto_list[0] if auto_list else None
    manual = manual_list[0] if manual_list else None

    auto_patterns = {p.pattern for p in auto.pattern_candidates} if auto else set()
    manual_patterns = {p.pattern for p in manual.pattern_candidates} if manual else set()

    return {
        "instrument": instrument.value,
        "timeframe": timeframe.value,
        "auto": auto.model_dump() if auto else None,
        "manual": manual.model_dump() if manual else None,
        "comparison": {
            "both_available": bool(auto and manual),
            "bias_aligned": (auto.bias == manual.bias) if (auto and manual) else None,
            "shared_patterns": sorted(auto_patterns & manual_patterns),
            "auto_only_patterns": sorted(auto_patterns - manual_patterns),
            "manual_only_patterns": sorted(manual_patterns - auto_patterns),
            "research_only": True,
        },
    }
