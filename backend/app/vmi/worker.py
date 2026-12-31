"""Isolated, resource-limited background worker for Visual Market Intelligence.

Never runs inside WebSocket callbacks, never awaited by live scanners, and
never drops live market observations under VMI pressure.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
import os
from pathlib import Path
import time
from typing import Any, Callable, Sequence

from app.core.config import settings
from app.vmi.chart_renderer import RenderedChart, render_vmi_chart
from app.vmi.contracts import (
    AnalysisSource,
    AnalysisType,
    DataQualityStatus,
    SupportedInstrument,
    SupportedTimeframe,
    VMIAnalysisResult,
)
from app.vmi.data_quality import (
    CandleSeries,
    ReadOnlyShardReader,
    RecordedTick,
    SECOND_NS,
    TIMEFRAME_SECONDS,
    aggregate_candles_strict,
    summarize_coverage,
)
from app.vmi.indicators import (
    DerivativesMetrics,
    OptionStrikeObservation,
    compute_derivatives_metrics,
    compute_indicators,
)
from app.vmi.storage import VMIStore, ValidatedImage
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
    """Bounded async worker for automatic & manual Visual Market Intelligence."""

    def __init__(
        self,
        *,
        store: VMIStore,
        vision_router: VisionProviderRouter,
        shard_paths_provider: Callable[[], Sequence[Path]] | None = None,
        shared_cache_getter: Callable[[], Any] | None = None,
        auto_queue_max: int = 16,
        max_concurrent_renders: int = 1,
        max_concurrent_ai: int = 1,
        cpu_load_limit_ratio: float = 0.85,
        min_free_memory_mb: int = 512,
    ) -> None:
        self.store = store
        self.vision_router = vision_router
        self._shard_paths_provider = shard_paths_provider or self._default_shard_paths
        self._shared_cache_getter = shared_cache_getter
        self._auto_queue: asyncio.Queue[AutoVMIJob] = asyncio.Queue(maxsize=max(1, auto_queue_max))
        self._render_sem = asyncio.Semaphore(max(1, max_concurrent_renders))
        self._ai_sem = asyncio.Semaphore(max(1, max_concurrent_ai))
        self._cpu_limit = cpu_load_limit_ratio
        self._min_ram_mb = min_free_memory_mb
        self._pending_keys: set[str] = set()
        self._dropped_jobs = 0
        self._skipped_pressure = 0
        self._completed_auto = 0
        self._completed_manual = 0
        self._last_error: str | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()

    @staticmethod
    def _default_shard_paths() -> list[Path]:
        base = Path(settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB)
        paths: list[Path] = []
        if base.exists():
            paths.append(base)
        parent = base.parent
        if parent.exists():
            for p in sorted(parent.glob(f"{base.stem}*.sqlite3"), reverse=True)[:3]:
                if p not in paths:
                    paths.append(p)
        return paths

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._stop_event.clear()
            self._task = asyncio.create_task(self._run_auto_loop(), name="vmi-auto-worker")

    async def stop(self, timeout_seconds: float = 5.0) -> None:
        self._stop_event.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await asyncio.wait_for(asyncio.gather(self._task, return_exceptions=True), timeout=timeout_seconds)
            except asyncio.TimeoutError:
                pass
            self._task = None

    def enqueue_auto(self, job: AutoVMIJob) -> bool:
        """Non-blocking enqueue; drops duplicate or overflow jobs without blocking caller."""
        if not settings.VMI_ENABLED or not settings.VMI_AUTO_ENABLED:
            return False
        key = f"{job.instrument.value}:{job.timeframe.value}:{job.analysis_type.value}"
        if key in self._pending_keys:
            self._dropped_jobs += 1
            return False
        if self._auto_queue.full():
            self._dropped_jobs += 1
            return False
        try:
            self._auto_queue.put_nowait(job)
            self._pending_keys.add(key)
            return True
        except asyncio.QueueFull:
            self._dropped_jobs += 1
            return False

    async def _run_auto_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                job = await asyncio.wait_for(self._auto_queue.get(), timeout=1.0)
            except asyncio.TimeoutError:
                continue
            except asyncio.CancelledError:
                break

            key = f"{job.instrument.value}:{job.timeframe.value}:{job.analysis_type.value}"
            try:
                under_pressure, _ = read_system_pressure(
                    cpu_load_limit_ratio=self._cpu_limit,
                    min_free_memory_mb=self._min_ram_mb,
                )
                if under_pressure:
                    self._skipped_pressure += 1
                    continue
                await self.run_auto_analysis(
                    instrument=job.instrument,
                    timeframe=job.timeframe,
                    analysis_type=job.analysis_type,
                    run_ai=True,
                )
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self._last_error = str(exc)[:256]
            finally:
                self._pending_keys.discard(key)
                self._auto_queue.task_done()

    def _load_market_ticks(
        self,
        instrument: SupportedInstrument,
        timeframe: SupportedTimeframe,
        now_ns: int,
    ) -> tuple[list[RecordedTick], DerivativesMetrics]:
        period_s = TIMEFRAME_SECONDS[timeframe.value]
        lookback_ns = period_s * 120 * SECOND_NS
        start_ns = max(1, now_ns - lookback_ns)

        reader = ReadOnlyShardReader(self._shard_paths_provider(), max_rows=20_000)
        ticks = reader.read_ticks(instrument=instrument.value, start_ns=start_ns, end_ns=now_ns)

        # Also inspect approved shared-cache snapshot without creating any broker connection
        opt_obs: list[OptionStrikeObservation] = []
        fut_price: float | None = None
        fut_oi: int | None = None
        if self._shared_cache_getter is not None:
            cache = self._shared_cache_getter()
            if cache is not None and hasattr(cache, "get"):
                for suffix in ("NSE:INDEX:" + instrument.value, f"NSE|INDEX|{instrument.value}", instrument.value):
                    snap = cache.get(suffix)
                    if isinstance(snap, dict) and snap.get("ltp"):
                        ts = int(snap.get("timestamp_ns") or now_ns)
                        ticks.append(
                            RecordedTick(
                                timestamp_ns=ts,
                                price=float(snap["ltp"]),
                                volume=int(snap["volume"]) if snap.get("volume") is not None else None,
                                instrument=instrument.value,
                            )
                        )
                        break

        deriv = compute_derivatives_metrics(
            opt_obs,
            futures_price=fut_price,
            futures_oi=fut_oi,
        )
        return ticks, deriv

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
        coverage = summarize_coverage(
            series,
            has_derivatives=deriv.available,
            derivatives_scope=deriv.scope,
        )
        candle_close_ns = series.candles[-1].end_ns if series.candles else ref_ns

        if not run_ai or series.status == DataQualityStatus.MISSING_DATA:
            # Deterministic chart-only record when data is missing or AI skipped
            from app.vmi.contracts import NumericalValidation, NumericalValidationStatus, ProviderInfo, SupportingEvidence
            import uuid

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
                numerical_facts=chart.numerical_facts,
            )
            chart_file = self.store.save_chart_png(result.analysis_id, chart.png_bytes)
            self.store.save_analysis(result, chart_file_name=chart_file)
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
            numerical_facts=chart.numerical_facts,
        )
        async with self._ai_sem:
            raw_resp, _ = await self.vision_router.analyze(req)

        result = validate_and_normalize_analysis(
            raw=raw_resp,
            instrument=instrument,
            timeframe=timeframe,
            source=AnalysisSource.AUTO_GENERATED,
            analysis_type=analysis_type,
            chart_timestamp_ns=candle_close_ns,
            data_coverage=coverage,
            image_hashes=[chart.image_sha256],
            numerical_facts=chart.numerical_facts,
            chart_available=True,
            now_ns=ref_ns,
        )
        chart_file = self.store.save_chart_png(result.analysis_id, chart.png_bytes)
        self.store.save_analysis(result, chart_file_name=chart_file)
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
            raw_resp, _ = await self.vision_router.analyze(req)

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
        for im in images:
            self.store.save_manual_upload(result.analysis_id, im)
        self.store.save_analysis(result, chart_file_name=None)
        self._completed_manual += 1
        return result

    def status(self) -> dict[str, Any]:
        under_pressure, sys_info = read_system_pressure(
            cpu_load_limit_ratio=self._cpu_limit,
            min_free_memory_mb=self._min_ram_mb,
        )
        return {
            "enabled": settings.VMI_ENABLED,
            "auto_enabled": settings.VMI_AUTO_ENABLED,
            "auto_shadow_mode": settings.VMI_AUTO_SHADOW_MODE,
            "manual_enabled": settings.VMI_MANUAL_ENABLED,
            "ai_scanner_influence_enabled": settings.VMI_AI_SCANNER_INFLUENCE_ENABLED,
            "auto_trading_enabled": settings.VMI_AUTO_TRADING_ENABLED,
            "auto_queue_depth": self._auto_queue.qsize(),
            "auto_queue_max": self._auto_queue.maxsize,
            "dropped_auto_jobs": self._dropped_jobs,
            "skipped_under_pressure": self._skipped_pressure,
            "completed_auto": self._completed_auto,
            "completed_manual": self._completed_manual,
            "last_error": self._last_error,
            "system_pressure": sys_info,
            "provider_health": self.vision_router.health(),
        }
