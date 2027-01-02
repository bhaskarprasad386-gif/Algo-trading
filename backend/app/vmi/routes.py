"""FastAPI routes for Visual Market Intelligence (VMI).

Strictly decoupled from Gemini execution and live market-data WebSockets:
- Read endpoints query only the dedicated VMI SQLite database.
- Mutating endpoints validate uploads/inputs and enqueue bounded jobs into
  the persistent VMI queue for execution by the standalone algo-vmi.service.
- Gemini API calls are NEVER executed inside FastAPI request handlers.
"""
from __future__ import annotations

from datetime import datetime
import hashlib
import os
import time
from typing import Any

from fastapi import APIRouter, Depends, File, Form, Header, HTTPException, Query, Response, UploadFile
import httpx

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
    VMIJobRecord,
    VMIJobStatus,
    VMIJobType,
)
from app.vmi.storage import (
    ImageUploadSecurityError,
    VMIDatabaseError,
    VMIDiskFullError,
    VMIQueueFullError,
    VMIStore,
    validate_and_sanitize_image_upload,
)
from app.vmi.validation_engine import validate_timestamp_ns

router = APIRouter(prefix="/api/v1/vmi", tags=["Visual Market Intelligence"])

_vmi_store: VMIStore | None = None


def get_vmi_store() -> VMIStore:
    global _vmi_store
    if _vmi_store is None:
        _vmi_store = VMIStore(
            db_path=settings.VMI_DB_PATH,
            upload_dir=settings.VMI_UPLOAD_DIR,
            chart_dir=settings.VMI_CHART_CACHE_DIR,
            retention_days=settings.VMI_RETENTION_DAYS,
            max_queue_size=settings.VMI_QUEUE_MAX,
            max_payload_bytes=settings.VMI_MAX_JOB_PAYLOAD_BYTES,
        )
    return _vmi_store


def configure_vmi_runtime(store: VMIStore | None, _worker: Any = None) -> None:
    """Allow tests to inject/reset the VMI store."""
    global _vmi_store
    _vmi_store = store


async def shutdown_vmi_runtime(timeout_seconds: float = 3.0) -> None:
    """Close VMI store if initialized."""
    global _vmi_store
    store = _vmi_store
    _vmi_store = None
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


def _read_host_pressure() -> dict[str, Any]:
    cpu_count = max(1, os.cpu_count() or 1)
    try:
        load_1m = os.getloadavg()[0]
    except OSError:
        load_1m = 0.0
    load_ratio = load_1m / cpu_count
    mem_avail_mb = None
    try:
        with open("/proc/meminfo", "r", encoding="utf-8") as fh:
            for line in fh:
                if line.startswith("MemAvailable:"):
                    mem_avail_mb = int(line.split()[1]) // 1024
                    break
    except (OSError, ValueError, IndexError):
        mem_avail_mb = None
    cpu_p = load_ratio >= settings.VMI_CPU_LOAD_LIMIT_RATIO
    ram_p = mem_avail_mb is not None and mem_avail_mb < settings.VMI_MIN_FREE_MEMORY_MB
    return {
        "cpu_count": cpu_count,
        "load_1m": round(load_1m, 2),
        "load_ratio": round(load_ratio, 3),
        "mem_available_mb": mem_avail_mb,
        "under_pressure": cpu_p or ram_p,
    }


_STATUS_CACHE_TTL_SECONDS = 2.0
_status_cache_ts: float = 0.0
_status_cache_payload: dict[str, Any] | None = None


def _reset_vmi_status_cache() -> None:
    global _status_cache_ts, _status_cache_payload
    _status_cache_ts = 0.0
    _status_cache_payload = None


def _read_snapshot_metrics_safe() -> dict[str, Any]:
    from app.vmi.snapshot import read_snapshot_status

    return read_snapshot_status(settings.VMI_SNAPSHOT_DIR)


@router.get("/status")
async def vmi_status() -> dict[str, Any]:
    global _status_cache_ts, _status_cache_payload
    now_mono = time.monotonic()
    if _status_cache_payload is not None and (now_mono - _status_cache_ts) < _STATUS_CACHE_TTL_SECONDS:
        return dict(_status_cache_payload)

    store = get_vmi_store()
    q_metrics = store.queue_metrics()
    snap_metrics = _read_snapshot_metrics_safe()
    service_status: dict[str, Any] | None = None
    service_reachable = False

    url = f"http://{settings.VMI_SERVICE_HOST}:{settings.VMI_SERVICE_PORT}/status"
    try:
        async with httpx.AsyncClient(timeout=0.2) as client:
            resp = await client.get(url)
            if resp.status_code == 200:
                service_status = resp.json()
                service_reachable = True
    except Exception:
        service_reachable = False

    if service_status is not None and isinstance(service_status, dict):
        service_status["service_reachable"] = True
        service_status.setdefault("snapshot_metrics", snap_metrics)
        _status_cache_payload = service_status
        _status_cache_ts = now_mono
        return dict(service_status)

    counts = q_metrics.get("counts", {})
    degraded_reasons = [] if not settings.VMI_ENABLED else ["VMI_SERVICE_UNREACHABLE"]
    fallback = {
        "enabled": settings.VMI_ENABLED,
        "service_mode": "isolated_process",
        "service_reachable": False,
        "degraded": bool(degraded_reasons),
        "degraded_reasons": degraded_reasons,
        "snapshot_status": snap_metrics.get("last_status", "UNKNOWN"),
        "snapshot_metrics": snap_metrics,
        "auto_enabled": settings.VMI_AUTO_ENABLED,
        "auto_shadow_mode": settings.VMI_AUTO_SHADOW_MODE,
        "manual_enabled": settings.VMI_MANUAL_ENABLED,
        "ai_scanner_influence_enabled": settings.VMI_AI_SCANNER_INFLUENCE_ENABLED,
        "auto_trading_enabled": settings.VMI_AUTO_TRADING_ENABLED,
        "auto_queue_depth": q_metrics["queue_depth"],
        "auto_queue_max": q_metrics["queue_max"],
        "queue": q_metrics,
        "dropped_auto_jobs": counts.get("CANCELLED", 0),
        "skipped_under_pressure": counts.get("DEFERRED", 0),
        "completed_auto": 0,
        "completed_manual": 0,
        "last_error": None,
        "system_pressure": _read_host_pressure(),
        "provider_health": {
            "primary_provider": settings.VMI_VISION_PROVIDER,
            "primary_model": settings.GEMINI_VISION_MODEL,
            "api_key_configured": bool((settings.GEMINI_API_KEY or "").strip()),
            "gemini_configured": bool((settings.GEMINI_API_KEY or "").strip()) and settings.VMI_VISION_PROVIDER == "gemini",
            "fallback_configured": bool(settings.VMI_ALT_VISION_BASE_URL.strip()),
            "circuit_breaker": {
                "state": "UNKNOWN",
                "consecutive_failures": 0,
                "cooldown_remaining_seconds": 0.0,
            },
            "quota": {
                "rpm_used": 0,
                "rpm_limit": settings.VMI_AI_RPM_LIMIT,
                "rpd_used": 0,
                "rpd_limit": settings.VMI_AI_RPD_LIMIT,
            },
            "cache_entries": 0,
        },
    }
    _status_cache_payload = fallback
    _status_cache_ts = now_mono
    return dict(fallback)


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


@router.get("/jobs", response_model=list[VMIJobRecord])
def list_vmi_jobs(
    status: VMIJobStatus | None = Query(default=None),
    limit: int = Query(default=25, ge=1, le=100),
) -> list[VMIJobRecord]:
    store = get_vmi_store()
    return store.list_jobs(status=status, limit=limit)


@router.get("/jobs/{job_id}", response_model=VMIJobRecord)
def get_vmi_job(job_id: str) -> VMIJobRecord:
    if not job_id or not job_id.isalnum() or len(job_id) > 64:
        raise HTTPException(status_code=400, detail="Invalid job_id")
    store = get_vmi_store()
    job = store.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="VMI job not found")
    return job


async def _enqueue_via_ipc_or_store(
    *,
    idempotency_key: str,
    job_type: VMIJobType,
    instrument: SupportedInstrument,
    timeframe: SupportedTimeframe,
    analysis_type: AnalysisType,
    payload: dict[str, Any],
    max_retries: int,
) -> VMIJobRecord:
    """Prefer bounded local HTTP IPC to algo-vmi.service; fall back to shared VMIStore if unreachable."""
    ipc_url = f"http://{settings.VMI_SERVICE_HOST}:{settings.VMI_SERVICE_PORT}/internal/jobs/enqueue"
    body = {
        "idempotency_key": idempotency_key,
        "job_type": job_type.value,
        "instrument": instrument.value,
        "timeframe": timeframe.value,
        "analysis_type": analysis_type.value,
        "payload": payload,
        "max_retries": max_retries,
    }
    headers = {}
    if (settings.VMI_INTERNAL_TOKEN or "").strip():
        headers["X-VMI-Internal-Token"] = settings.VMI_INTERNAL_TOKEN.strip()
    try:
        async with httpx.AsyncClient(timeout=0.4) as client:
            resp = await client.post(ipc_url, json=body, headers=headers)
            if resp.status_code in (200, 202):
                return VMIJobRecord.model_validate(resp.json())
            if resp.status_code == 429:
                raise HTTPException(status_code=429, detail=resp.json().get("detail", "VMI queue full"))
            if resp.status_code == 507:
                raise HTTPException(status_code=507, detail=resp.json().get("detail", "VMI disk full"))
            if resp.status_code == 400:
                raise HTTPException(status_code=400, detail=resp.json().get("detail", "Invalid VMI job"))
    except HTTPException:
        raise
    except Exception:
        pass

    store = get_vmi_store()
    try:
        job, _ = store.enqueue_job(
            idempotency_key=idempotency_key,
            job_type=job_type,
            instrument=instrument,
            timeframe=timeframe,
            analysis_type=analysis_type,
            payload=payload,
            max_retries=max_retries,
        )
        return job
    except VMIQueueFullError as exc:
        raise HTTPException(status_code=429, detail=str(exc)) from exc
    except VMIDiskFullError as exc:
        raise HTTPException(status_code=507, detail=str(exc)) from exc
    except VMIDatabaseError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc


@router.post("/charts/generate", response_model=VMIJobRecord, status_code=202)
async def enqueue_auto_vmi_chart(
    instrument: SupportedInstrument = Query(...),
    timeframe: SupportedTimeframe = Query(...),
    analysis_type: AnalysisType = Query(default=AnalysisType.FULL_STRUCTURE),
    run_ai: bool = Query(default=False),
    _subject: str = Depends(require_vmi_access),
) -> VMIJobRecord:
    """Enqueue an automatic chart generation job without executing Gemini in FastAPI."""
    if not settings.VMI_ENABLED or not settings.VMI_AUTO_ENABLED:
        raise HTTPException(status_code=503, detail="Automatic VMI is disabled")
    if timeframe.value not in CHART_TIMEFRAMES:
        raise HTTPException(status_code=400, detail="1m timeframe is numerical-only; use 5m, 15m, 1h, or 1d for charts")

    now_ns = time.time_ns()
    bucket = now_ns // (15 * 1_000_000_000)
    idem_key = f"auto:{instrument.value}:{timeframe.value}:{analysis_type.value}:{int(run_ai)}:{bucket}"
    return await _enqueue_via_ipc_or_store(
        idempotency_key=idem_key,
        job_type=VMIJobType.AUTO_CHART,
        instrument=instrument,
        timeframe=timeframe,
        analysis_type=analysis_type,
        payload={"run_ai": bool(run_ai)},
        max_retries=settings.VMI_JOB_MAX_RETRIES,
    )


@router.post("/manual/upload", response_model=VMIJobRecord, status_code=202)
async def upload_manual_vmi_chart(
    instrument: SupportedInstrument = Form(...),
    timeframe: SupportedTimeframe = Form(...),
    analysis_type: AnalysisType = Form(default=AnalysisType.FULL_STRUCTURE),
    chart_timestamp_iso: str | None = Form(default=None),
    files: list[UploadFile] = File(...),
    _subject: str = Depends(require_vmi_access),
) -> VMIJobRecord:
    """Validate and stage manual chart upload, enqueuing work for algo-vmi.service."""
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
        chart_ts_ns = time.time_ns()

    validated_images = []
    try:
        for upload in files:
            raw = await upload.read(settings.VMI_MAX_UPLOAD_BYTES + 1)
            try:
                validated_images.append(
                    validate_and_sanitize_image_upload(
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

    store = get_vmi_store()
    try:
        staged_files = []
        for im in validated_images:
            _, filename = store.save_staged_upload_file(im)
            staged_files.append(
                {
                    "filename": filename,
                    "mime_type": im.mime_type,
                    "sha256": im.sha256,
                    "width": im.width,
                    "height": im.height,
                }
            )
    except VMIDiskFullError as exc:
        raise HTTPException(status_code=507, detail=str(exc)) from exc
    except VMIDatabaseError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc

    hashes_digest = hashlib.sha256(",".join(im.sha256 for im in validated_images).encode("ascii")).hexdigest()[:24]
    idem_key = f"manual:{instrument.value}:{timeframe.value}:{analysis_type.value}:{chart_ts_ns}:{hashes_digest}"
    return await _enqueue_via_ipc_or_store(
        idempotency_key=idem_key,
        job_type=VMIJobType.MANUAL_UPLOAD,
        instrument=instrument,
        timeframe=timeframe,
        analysis_type=analysis_type,
        payload={
            "chart_timestamp_ns": chart_ts_ns,
            "staged_files": staged_files,
        },
        max_retries=settings.VMI_JOB_MAX_RETRIES,
    )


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
