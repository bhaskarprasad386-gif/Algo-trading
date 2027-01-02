"""Isolated, resource-limited background worker for Visual Market Intelligence.

Runs exclusively in the standalone algo-vmi.service OS process.
Never runs inside WebSocket callbacks, never awaited by live scanners,
never touches Angel One WebSockets, and never writes to live recorder DBs.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import os
from pathlib import Path
import time
from typing import Any, Callable, Sequence
import uuid

from app.core.config import settings
from app.vmi.chart_renderer import RenderedChart, render_vmi_chart
from app.vmi.contracts import (
    AnalysisSource,
    AnalysisType,
    DataQualityStatus,
    SupportedInstrument,
    SupportedTimeframe,
    VMIAnalysisResult,
    VMIJobType,
)
from app.vmi.data_quality import (
    CandleSeries,
    ReadOnlyShardReader,
    ReadOnlySnapshotReader,
    RecordedTick,
    SECOND_NS,
    TIMEFRAME_SECONDS,
    aggregate_candles_strict,
    summarize_coverage,
)
from app.vmi.indicators import (
    DerivativesMetrics,
    compute_derivatives_metrics,
    compute_indicators,
)
from app.vmi.snapshot import SnapshotCorruptError, SnapshotMissingError
from app.vmi.storage import VMIQueueFullError, VMIStore, ValidatedImage
from app.vmi.validation_engine import validate_and_normalize_analysis
from app.vmi.vision_provider import (
    CircuitBreaker,
    GeminiVisionProvider,
    OpenAICompatibleVisionProvider,
    QuotaRateLimiter,
    VisionAnalysisRequest,
    VisionImageInput,
    VisionProviderError,
    VisionProviderRouter,
    _backoff_with_jitter,
)


@dataclass(frozen=True, slots=True)
class AutoVMIJob:
    instrument: SupportedInstrument
    timeframe: SupportedTimeframe
    analysis_type: AnalysisType = AnalysisType.FULL_STRUCTURE
    requested_at_ns: int = 0


def read_system_pressure(
    *,
    cpu_load_limit_ratio: float = 0.85,
    min_free_memory_mb: int = 512,
) -> tuple[bool, dict[str, Any]]:
    """Check CPU loadavg and available RAM without blocking."""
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
                    kb = int(line.split()[1])
                    mem_avail_mb = kb // 1024
                    break
    except (OSError, ValueError, IndexError):
        mem_avail_mb = None

    cpu_pressure = load_ratio >= cpu_load_limit_ratio
    ram_pressure = mem_avail_mb is not None and mem_avail_mb < min_free_memory_mb
    return (cpu_pressure or ram_pressure), {
        "cpu_count": cpu_count,
        "load_1m": round(load_1m, 2),
        "load_ratio": round(load_ratio, 3),
        "mem_available_mb": mem_avail_mb,
        "under_pressure": cpu_pressure or ram_pressure,
    }


def build_default_vision_router() -> VisionProviderRouter:
    primary = GeminiVisionProvider(
        api_key=settings.GEMINI_API_KEY,
        model=settings.GEMINI_VISION_MODEL,
        timeout_seconds=settings.VMI_AI_TIMEOUT_SECONDS,
        max_retries=settings.VMI_AI_MAX_RETRIES,
    )
    fallback = None
    if (
        settings.VMI_ALT_VISION_BASE_URL.strip()
        and settings.VMI_ALT_VISION_API_KEY.strip()
        and settings.VMI_ALT_VISION_MODEL.strip()
    ):
        fallback = OpenAICompatibleVisionProvider(
            base_url=settings.VMI_ALT_VISION_BASE_URL,
            api_key=settings.VMI_ALT_VISION_API_KEY,
            model=settings.VMI_ALT_VISION_MODEL,
            timeout_seconds=settings.VMI_AI_TIMEOUT_SECONDS,
        )
    return VisionProviderRouter(
        primary=primary,
        fallback=fallback,
        rate_limiter=QuotaRateLimiter(
            rpm_limit=settings.VMI_AI_RPM_LIMIT,
            rpd_limit=settings.VMI_AI_RPD_LIMIT,
        ),
        circuit_breaker=CircuitBreaker(
            failure_threshold=settings.VMI_CIRCUIT_BREAKER_THRESHOLD,
            cooldown_seconds=settings.VMI_CIRCUIT_BREAKER_COOLDOWN_SECONDS,
        ),
    )


class VMIWorker:
    """Bounded, persistent-queue worker for isolated Visual Market Intelligence."""

    def __init__(
        self,
        *,
        store: VMIStore,
        vision_router: VisionProviderRouter,
        snapshot_dir: Path | str | None = None,
        lease_dir: Path | str | None = None,
        shard_paths_provider: Callable[[], Sequence[Path]] | None = None,
        shared_cache_getter: Callable[[], Any] | None = None,
        auto_queue_max: int = 16,
        max_concurrent_jobs: int = 1,
        max_concurrent_renders: int = 1,
        max_concurrent_ai: int = 1,
        cpu_load_limit_ratio: float = 0.85,
        min_free_memory_mb: int = 512,
        poll_interval_seconds: float = 0.25,
    ) -> None:
        self.store = store
        self.vision_router = vision_router
        self._snapshot_dir = Path(snapshot_dir) if snapshot_dir is not None else Path(settings.VMI_SNAPSHOT_DIR)
        self._lease_dir = Path(lease_dir) if lease_dir is not None else Path(settings.VMI_LEASE_DIR)
        self._shard_paths_provider = shard_paths_provider
        # Kept only as optional injected test hook; never wired to live feed in production service
        self._shared_cache_getter = shared_cache_getter
        self._auto_queue_max = max(1, int(auto_queue_max))
        self._job_sem = asyncio.Semaphore(max(1, int(max_concurrent_jobs)))
        self._render_sem = asyncio.Semaphore(max(1, int(max_concurrent_renders)))
        self._ai_sem = asyncio.Semaphore(max(1, int(max_concurrent_ai)))
        self._cpu_limit = cpu_load_limit_ratio
        self._min_ram_mb = min_free_memory_mb
        self._poll_interval = max(0.05, float(poll_interval_seconds))
        self._dropped_jobs = 0
        self._skipped_pressure = 0
        self._completed_auto = 0
        self._completed_manual = 0
        self._recovered_jobs = 0
        self._last_error: str | None = None
        self._snapshot_status: str = "UNKNOWN"
        self._last_snapshot_ref: str | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._active_tasks: set[asyncio.Task[None]] = set()

    def start(self) -> None:
        if self._task is None or self._task.done():
            recovery = self.store.recover_interrupted_jobs()
            self._recovered_jobs += recovery.get("requeued", 0)
            self._stop_event.clear()
            self._task = asyncio.create_task(self._run_job_loop(), name="vmi-isolated-worker")

    async def stop(self, timeout_seconds: float = 5.0) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await asyncio.wait_for(asyncio.gather(self._task, return_exceptions=True), timeout=timeout_seconds)
            except asyncio.TimeoutError:
                pass
            self._task = None
        if self._active_tasks:
            for t in list(self._active_tasks):
                t.cancel()
            try:
                await asyncio.wait_for(
                    asyncio.gather(*list(self._active_tasks), return_exceptions=True),
                    timeout=timeout_seconds,
                )
            except asyncio.TimeoutError:
                pass
            self._active_tasks.clear()

    def enqueue_auto(self, job: AutoVMIJob) -> bool:
        """Non-blocking enqueue into persistent bounded queue."""
        if not settings.VMI_ENABLED or not settings.VMI_AUTO_ENABLED:
            return False
        q = self.store.queue_metrics()
        if q["queue_depth"] >= self._auto_queue_max:
            self._dropped_jobs += 1
            return False
        bucket_ns = job.requested_at_ns or (time.time_ns() // (60 * SECOND_NS))
        key = f"auto:{job.instrument.value}:{job.timeframe.value}:{job.analysis_type.value}:{bucket_ns}"
        try:
            _, created = self.store.enqueue_job(
                idempotency_key=key,
                job_type=VMIJobType.AUTO_CHART,
                instrument=job.instrument,
                timeframe=job.timeframe,
                analysis_type=job.analysis_type,
                payload={"run_ai": True},
                max_retries=settings.VMI_JOB_MAX_RETRIES,
            )
            if not created:
                self._dropped_jobs += 1
            return created
        except VMIQueueFullError:
            self._dropped_jobs += 1
            return False

    async def _run_job_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self._job_sem.acquire()
            except asyncio.CancelledError:
                break

            claimed = None
            try:
                claimed = await asyncio.to_thread(self.store.claim_next_job)
            except asyncio.CancelledError:
                self._job_sem.release()
                break
            except Exception as exc:
                self._last_error = str(exc)[:256]
                self._job_sem.release()
                await asyncio.sleep(self._poll_interval)
                continue

            if claimed is None:
                self._job_sem.release()
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=self._poll_interval)
                except asyncio.TimeoutError:
                    pass
                continue

            job, payload = claimed
            task = asyncio.create_task(self._execute_claimed_job(job, payload))
            self._active_tasks.add(task)
            task.add_done_callback(self._active_tasks.discard)

    async def _execute_claimed_job(self, job, payload: dict[str, Any]) -> None:
        t0 = time.monotonic()
        try:
            if job.job_type == VMIJobType.AUTO_CHART:
                under_pressure, _ = read_system_pressure(
                    cpu_load_limit_ratio=self._cpu_limit,
                    min_free_memory_mb=self._min_ram_mb,
                )
                if under_pressure:
                    self._skipped_pressure += 1
                    self.store.fail_or_retry_job(
                        job.job_id,
                        error="Deferred due to host CPU/RAM pressure",
                        retryable=True,
                        backoff_seconds=15.0,
                        duration_ms=(time.monotonic() - t0) * 1000.0,
                    )
                    return

                run_ai = bool(payload.get("run_ai", True))
                result = await self.run_auto_analysis(
                    instrument=job.instrument,
                    timeframe=job.timeframe,
                    analysis_type=job.analysis_type,
                    run_ai=run_ai,
                )
                self.store.complete_job(
                    job.job_id,
                    analysis_id=result.analysis_id,
                    duration_ms=(time.monotonic() - t0) * 1000.0,
                    snapshot_ref=self._last_snapshot_ref,
                )
            elif job.job_type == VMIJobType.MANUAL_UPLOAD:
                staged_files = payload.get("staged_files") or []
                chart_ts_ns = int(payload.get("chart_timestamp_ns") or time.time_ns())
                images: list[ValidatedImage] = []
                for meta in staged_files:
                    raw_bytes = self.store.read_staged_upload_bytes(meta["filename"])
                    images.append(
                        ValidatedImage(
                            data=raw_bytes,
                            mime_type=str(meta["mime_type"]),
                            sha256=str(meta["sha256"]),
                            width=int(meta["width"]),
                            height=int(meta["height"]),
                        )
                    )
                result = await self.run_manual_analysis(
                    instrument=job.instrument,
                    timeframe=job.timeframe,
                    analysis_type=job.analysis_type,
                    chart_timestamp_ns=chart_ts_ns,
                    images=images,
                    staged_filenames=[m["filename"] for m in staged_files],
                )
                self.store.complete_job(
                    job.job_id,
                    analysis_id=result.analysis_id,
                    duration_ms=(time.monotonic() - t0) * 1000.0,
                )
        except asyncio.CancelledError:
            raise
        except VisionProviderError as exc:
            dur_ms = (time.monotonic() - t0) * 1000.0
            self._last_error = str(exc)[:256]
            try:
                self.store.record_provider_event(
                    job_id=job.job_id,
                    provider="gemini",
                    model=settings.GEMINI_VISION_MODEL,
                    status="FAILED",
                    error_class=type(exc).__name__,
                    http_status=getattr(exc, "http_status", None),
                    attempt=job.attempt_count,
                    latency_ms=dur_ms,
                    detail=str(exc),
                )
                self.store.fail_or_retry_job(
                    job.job_id,
                    error=str(exc),
                    retryable=bool(getattr(exc, "retryable", True)),
                    backoff_seconds=_backoff_with_jitter(job.attempt_count, base=2.0, cap=60.0),
                    dead_letter_reason=type(exc).__name__ if not getattr(exc, "retryable", True) else None,
                    duration_ms=dur_ms,
                )
            except Exception:
                pass
        except Exception as exc:
            dur_ms = (time.monotonic() - t0) * 1000.0
            self._last_error = str(exc)[:256]
            try:
                self.store.fail_or_retry_job(
                    job.job_id,
                    error=str(exc),
                    retryable=False,
                    backoff_seconds=5.0,
                    dead_letter_reason=type(exc).__name__,
                    duration_ms=dur_ms,
                )
            except Exception:
                pass
        finally:
            self._job_sem.release()

    def _load_market_ticks(
        self,
        instrument: SupportedInstrument,
        timeframe: SupportedTimeframe,
        now_ns: int,
    ) -> tuple[list[RecordedTick], DerivativesMetrics]:
        from app.vmi.options_intelligence import compute_options_intelligence, compute_previous_day_levels

        period_s = TIMEFRAME_SECONDS[timeframe.value]
        lookback_ns = period_s * 120 * SECOND_NS
        candle_start_ns = max(1, now_ns - lookback_ns)
        # Ensure at least 4 calendar days of lookback for previous-trading-day PDH/PDL/PDC
        pd_lookback_ns = max(lookback_ns, 4 * 86400 * SECOND_NS)
        start_ns = max(1, now_ns - pd_lookback_ns)

        all_ticks: list[RecordedTick] = []
        if self._shard_paths_provider is not None:
            reader = ReadOnlyShardReader(self._shard_paths_provider(), max_rows=20_000)
            all_ticks = reader.read_ticks(instrument=instrument.value, start_ns=start_ns, end_ns=now_ns)
            self._snapshot_status = "DIRECT_RO_SHARD_TEST"
        else:
            snap_reader = ReadOnlySnapshotReader(
                self._snapshot_dir,
                lease_dir=self._lease_dir,
                max_rows=20_000,
                max_snapshot_age_seconds=settings.VMI_SNAPSHOT_MAX_AGE_SECONDS,
            )
            try:
                all_ticks, snap_ref = snap_reader.read_ticks(
                    instrument=instrument.value,
                    start_ns=start_ns,
                    end_ns=now_ns,
                    now_ns=now_ns,
                )
                self._snapshot_status = "HEALTHY"
                self._last_snapshot_ref = snap_ref
            except SnapshotMissingError as exc:
                self._snapshot_status = "DEGRADED_MISSING"
                self._last_error = str(exc)[:256]
                all_ticks = []
            except SnapshotCorruptError as exc:
                self._snapshot_status = "DEGRADED_CORRUPT"
                self._last_error = str(exc)[:256]
                all_ticks = []

        if self._shared_cache_getter is not None:
            cache = self._shared_cache_getter()
            if cache is not None and hasattr(cache, "get"):
                for suffix in ("NSE:INDEX:" + instrument.value, f"NSE|INDEX|{instrument.value}", instrument.value):
                    snap = cache.get(suffix)
                    if isinstance(snap, dict) and snap.get("ltp"):
                        ts = int(snap.get("timestamp_ns") or now_ns)
                        all_ticks.append(
                            RecordedTick(
                                timestamp_ns=ts,
                                price=float(snap["ltp"]),
                                volume=int(snap["volume"]) if snap.get("volume") is not None else None,
                                instrument=instrument.value,
                            )
                        )
                        break

        all_spot_ticks = [t for t in all_ticks if t.segment == "index"]
        pd_levels = compute_previous_day_levels(all_spot_ticks, now_ns=now_ns)
        spot_ticks = [t for t in all_spot_ticks if t.timestamp_ns >= candle_start_ns]
        option_ticks = [t for t in all_ticks if t.segment == "option"]
        future_ticks = [t for t in all_ticks if t.segment == "future"]
        spot_price = max(spot_ticks, key=lambda t: t.timestamp_ns).price if spot_ticks else (
            max(all_spot_ticks, key=lambda t: t.timestamp_ns).price if all_spot_ticks else None
        )

        deriv, opt_summary = compute_options_intelligence(
            instrument=instrument.value,
            spot_price=spot_price,
            option_ticks=option_ticks,
            future_ticks=future_ticks,
            now_ns=now_ns,
        )
        self._last_options_summary = opt_summary
        self._last_pd_levels = pd_levels
        return spot_ticks, deriv

    async def generate_auto_chart(
        self,
        *,
        instrument: SupportedInstrument,
        timeframe: SupportedTimeframe,
        ticks: Sequence[RecordedTick] | None = None,
        derivatives: DerivativesMetrics | None = None,
        now_ns: int | None = None,
    ) -> tuple[CandleSeries, RenderedChart, DerivativesMetrics]:
        ref_ns = now_ns if now_ns is not None else time.time_ns()
        if ticks is None:
            loaded_ticks, loaded_deriv = await asyncio.to_thread(
                self._load_market_ticks, instrument, timeframe, ref_ns
            )
            deriv = derivatives if derivatives is not None else loaded_deriv
        else:
            loaded_ticks = list(ticks)
            deriv = derivatives if derivatives is not None else DerivativesMetrics(available=False, scope="NONE")
            self._last_options_summary = None
            self._last_pd_levels = None

        async with self._render_sem:
            series = await asyncio.to_thread(
                aggregate_candles_strict,
                loaded_ticks,
                instrument=instrument,
                timeframe=timeframe,
                now_ns=ref_ns,
            )
            all_candles = list(series.candles) + ([series.developing] if series.developing else [])
            indicators = await asyncio.to_thread(compute_indicators, all_candles)
            chart = await asyncio.to_thread(render_vmi_chart, series, indicators, deriv)
        return series, chart, deriv

    async def run_auto_analysis(
        self,
        *,
        instrument: SupportedInstrument,
        timeframe: SupportedTimeframe,
        analysis_type: AnalysisType = AnalysisType.FULL_STRUCTURE,
        ticks: Sequence[RecordedTick] | None = None,
        derivatives: DerivativesMetrics | None = None,
        run_ai: bool = True,
        now_ns: int | None = None,
    ) -> VMIAnalysisResult:
        ref_ns = now_ns if now_ns is not None else time.time_ns()
        series, chart, deriv = await self.generate_auto_chart(
            instrument=instrument,
            timeframe=timeframe,
            ticks=ticks,
            derivatives=derivatives,
            now_ns=ref_ns,
        )
        opt_summary = getattr(self, "_last_options_summary", None)
        pd_levels = getattr(self, "_last_pd_levels", None)
        extra_notes = list(opt_summary.limitations) if opt_summary else []
        coverage = summarize_coverage(
            series,
            has_derivatives=deriv.available,
            derivatives_scope=deriv.scope,
            extra_notes=extra_notes,
        )
        enriched_facts = dict(chart.numerical_facts)
        if pd_levels and pd_levels.available:
            enriched_facts.update({
                "pdh": pd_levels.pdh,
                "pdl": pd_levels.pdl,
                "pdc": pd_levels.pdc,
                "prev_day_date": pd_levels.prev_day_date,
            })
        if opt_summary is not None:
            enriched_facts.update({
                "pcr_scope": opt_summary.pcr_scope,
                "atm_strike": opt_summary.atm_strike,
                "atm_window_pcr": opt_summary.atm_window_pcr,
                "available_strikes_pcr": opt_summary.available_strikes_pcr,
                "full_chain_pcr": opt_summary.full_chain_pcr,
                "atm_window_strikes_paired": opt_summary.atm_window_strikes_paired,
                "selected_expiry": opt_summary.selected_expiry,
                "expiry_status": opt_summary.expiry_status,
                "call_oi_wall": opt_summary.call_oi_wall,
                "put_oi_wall": opt_summary.put_oi_wall,
                "futures_price": opt_summary.futures_price,
                "futures_oi": opt_summary.futures_oi,
                "spot_futures_basis": opt_summary.spot_futures_basis,
            })
        candle_close_ns = series.candles[-1].end_ns if series.candles else ref_ns

        if not run_ai or series.status == DataQualityStatus.MISSING_DATA:
            from app.vmi.contracts import NumericalValidation, NumericalValidationStatus, ProviderInfo, SupportingEvidence

            result = VMIAnalysisResult(
                analysis_id=uuid.uuid4().hex[:24],
                instrument=instrument,
                timeframe=timeframe,
                source=AnalysisSource.AUTO_GENERATED,
                analysis_type=analysis_type,
                chart_timestamp_ns=candle_close_ns,
                analysis_timestamp_ns=ref_ns,
                provider=ProviderInfo(provider="deterministic-only", model="none", model_version="v1"),
                data_coverage=coverage,
                summary=(
                    "INSUFFICIENT_DATA: No recorded market candles available to run Vision AI."
                    if series.status == DataQualityStatus.MISSING_DATA
                    else f"Chart rendered ({series.status.value}); AI inference not requested."
                ),
                bias="UNCERTAIN",
                pattern_candidates=[],
                supporting_evidence=SupportingEvidence(data_limitations=coverage.notes),
                numerical_validation=NumericalValidation(
                    status=NumericalValidationStatus.INSUFFICIENT_DATA,
                    notes="Vision AI was not invoked.",
                ),
                confidence_score=0.0,
                uncertainty_notes="No AI inference executed; deterministic chart metrics only.",
                is_calibrated_probability=False,
                research_only=True,
                image_hash=chart.image_sha256,
                image_hashes=[chart.image_sha256],
                chart_available=True,
                numerical_facts=enriched_facts,
            )
            chart_file = self.store.save_chart_png(result.analysis_id, chart.png_bytes)
            self.store.save_analysis(result, chart_file_name=chart_file)
            self.store.save_chart_metadata(
                analysis_id=result.analysis_id,
                instrument=instrument,
                timeframe=timeframe,
                snapshot_ref=self._last_snapshot_ref,
                candle_count=coverage.candle_count,
                data_status=coverage.status.value,
                image_sha256=chart.image_sha256,
                byte_size=len(chart.png_bytes),
                created_at_ns=ref_ns,
            )
            self._completed_auto += 1
            return result

        req = VisionAnalysisRequest(
            instrument=instrument,
            timeframe=timeframe,
            source=AnalysisSource.AUTO_GENERATED,
            analysis_type=analysis_type,
            candle_close_ns=candle_close_ns,
            images=(VisionImageInput(chart.png_bytes, "image/png", chart.image_sha256),),
            data_status=series.status.value,
            numerical_facts=enriched_facts,
        )
        async with self._ai_sem:
            raw_resp, cache_hit = await self.vision_router.analyze(req)

        self.store.record_provider_event(
            job_id=None,
            provider=raw_resp.provider,
            model=raw_resp.model,
            status="CACHE_HIT" if cache_hit else "SUCCESS",
            latency_ms=raw_resp.latency_ms,
            created_at_ns=ref_ns,
        )

        result = validate_and_normalize_analysis(
            raw=raw_resp,
            instrument=instrument,
            timeframe=timeframe,
            source=AnalysisSource.AUTO_GENERATED,
            analysis_type=analysis_type,
            chart_timestamp_ns=candle_close_ns,
            data_coverage=coverage,
            image_hashes=[chart.image_sha256],
            numerical_facts=enriched_facts,
            chart_available=True,
            now_ns=ref_ns,
        )
        chart_file = self.store.save_chart_png(result.analysis_id, chart.png_bytes)
        self.store.save_analysis(result, chart_file_name=chart_file)
        self.store.save_chart_metadata(
            analysis_id=result.analysis_id,
            instrument=instrument,
            timeframe=timeframe,
            snapshot_ref=self._last_snapshot_ref,
            candle_count=coverage.candle_count,
            data_status=coverage.status.value,
            image_sha256=chart.image_sha256,
            byte_size=len(chart.png_bytes),
            created_at_ns=ref_ns,
        )
        self._completed_auto += 1
        return result

    async def run_manual_analysis(
        self,
        *,
        instrument: SupportedInstrument,
        timeframe: SupportedTimeframe,
        analysis_type: AnalysisType,
        chart_timestamp_ns: int,
        images: Sequence[ValidatedImage],
        staged_filenames: Sequence[str] | None = None,
        now_ns: int | None = None,
    ) -> VMIAnalysisResult:
        if not images:
            raise ValueError("At least one validated image is required")
        ref_ns = now_ns if now_ns is not None else time.time_ns()

        from app.vmi.contracts import DataCoverageSummary

        coverage = DataCoverageSummary(
            status=DataQualityStatus.PARTIAL,
            candle_count=0,
            complete_candle_count=0,
            missing_interval_count=0,
            freshness_seconds=None,
            has_derivatives=False,
            derivatives_scope="VISUAL_ONLY",
            notes=[
                "Manual screenshot upload (MANUAL_VISUAL): visual context only; does not replace broker observations.",
                "Research-only: never generates live trading orders or Telegram entry alerts.",
            ],
        )

        req = VisionAnalysisRequest(
            instrument=instrument,
            timeframe=timeframe,
            source=AnalysisSource.MANUAL_VISUAL,
            analysis_type=analysis_type,
            candle_close_ns=chart_timestamp_ns,
            images=tuple(VisionImageInput(im.data, im.mime_type, im.sha256) for im in images),
            data_status="MANUAL_VISUAL",
            numerical_facts={},
        )
        async with self._ai_sem:
            raw_resp, cache_hit = await self.vision_router.analyze(req)

        self.store.record_provider_event(
            job_id=None,
            provider=raw_resp.provider,
            model=raw_resp.model,
            status="CACHE_HIT" if cache_hit else "SUCCESS",
            latency_ms=raw_resp.latency_ms,
            created_at_ns=ref_ns,
        )

        result = validate_and_normalize_analysis(
            raw=raw_resp,
            instrument=instrument,
            timeframe=timeframe,
            source=AnalysisSource.MANUAL_VISUAL,
            analysis_type=analysis_type,
            chart_timestamp_ns=chart_timestamp_ns,
            data_coverage=coverage,
            image_hashes=[im.sha256 for im in images],
            numerical_facts={},
            chart_available=False,
            now_ns=ref_ns,
        )
        for idx, im in enumerate(images):
            existing = staged_filenames[idx] if staged_filenames and idx < len(staged_filenames) else None
            self.store.save_manual_upload(result.analysis_id, im, existing_filename=existing)
        self.store.save_analysis(result, chart_file_name=None)
        self._completed_manual += 1
        return result

    def status(self) -> dict[str, Any]:
        from app.vmi.snapshot import read_snapshot_status

        under_pressure, sys_info = read_system_pressure(
            cpu_load_limit_ratio=self._cpu_limit,
            min_free_memory_mb=self._min_ram_mb,
        )
        q_metrics = self.store.queue_metrics()
        provider_health = self.vision_router.health()
        breaker_open = provider_health.get("circuit_breaker", {}).get("state") == "OPEN"
        snap_metrics = read_snapshot_status(self._snapshot_dir)

        degraded_reasons: list[str] = []
        if breaker_open:
            degraded_reasons.append("GEMINI_CIRCUIT_BREAKER_OPEN")
        if self._snapshot_status.startswith("DEGRADED"):
            degraded_reasons.append(self._snapshot_status)
        if under_pressure:
            degraded_reasons.append("HOST_RESOURCE_PRESSURE")

        return {
            "enabled": settings.VMI_ENABLED,
            "service_mode": "isolated_process",
            "auto_enabled": settings.VMI_AUTO_ENABLED,
            "auto_shadow_mode": settings.VMI_AUTO_SHADOW_MODE,
            "manual_enabled": settings.VMI_MANUAL_ENABLED,
            "ai_scanner_influence_enabled": settings.VMI_AI_SCANNER_INFLUENCE_ENABLED,
            "auto_trading_enabled": settings.VMI_AUTO_TRADING_ENABLED,
            "degraded": bool(degraded_reasons),
            "degraded_reasons": degraded_reasons,
            "snapshot_status": self._snapshot_status,
            "last_snapshot_ref": self._last_snapshot_ref,
            "snapshot_metrics": snap_metrics,
            "auto_queue_depth": q_metrics["queue_depth"],
            "auto_queue_max": q_metrics["queue_max"],
            "queue": q_metrics,
            "dropped_auto_jobs": self._dropped_jobs,
            "skipped_under_pressure": self._skipped_pressure,
            "recovered_jobs": self._recovered_jobs,
            "completed_auto": self._completed_auto,
            "completed_manual": self._completed_manual,
            "last_successful_analysis_ns": self.store.last_successful_analysis_ns(),
            "effective_commit": os.environ.get("ALGO_DEPLOYED_SHA", "unknown"),
            "last_error": self._last_error,
            "system_pressure": sys_info,
            "provider_health": provider_health,
        }
