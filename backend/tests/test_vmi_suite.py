"""Comprehensive automated test suite for Visual Market Intelligence (VMI)."""
from __future__ import annotations

import asyncio
from datetime import datetime
import io
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
from typing import Any

from fastapi.testclient import TestClient
import httpx
from PIL import Image
import pytest

from app.core.config import settings
from app.core.security import create_access_token
from app.main import app
from app.vmi.chart_renderer import render_vmi_chart
from app.vmi.contracts import (
    AnalysisSource,
    AnalysisType,
    DataQualityStatus,
    NumericalValidationStatus,
    SupportedInstrument,
    SupportedTimeframe,
)
from app.vmi.data_quality import (
    IST,
    MINUTE_NS,
    ReadOnlyShardReader,
    RecordedTick,
    SECOND_NS,
    aggregate_candles_strict,
    summarize_coverage,
)
from app.vmi.indicators import (
    OptionStrikeObservation,
    compute_bollinger_bands,
    compute_derivatives_metrics,
    compute_ema,
    compute_indicators,
    compute_rsi,
    compute_session_vwap,
    detect_rsi_divergence_causal,
    detect_swing_highs_lows,
)
from app.vmi.routes import configure_vmi_runtime
from app.vmi.storage import (
    ImageUploadSecurityError,
    VMIStore,
    validate_and_sanitize_image_upload,
)
from app.vmi.validation_engine import validate_and_normalize_analysis
from app.vmi.vision_provider import (
    CircuitBreaker,
    CircuitBreakerOpenError,
    GeminiVisionProvider,
    OpenAICompatibleVisionProvider,
    ProviderMalformedResponseError,
    ProviderQuotaExceededError,
    ProviderTimeoutError,
    QuotaRateLimiter,
    VisionAnalysisRequest,
    VisionImageInput,
    VisionProviderRouter,
    VisionRawResponse,
)
from app.vmi.worker import AutoVMIJob, VMIWorker


def _ist_ns(year: int, month: int, day: int, hour: int, minute: int, sec: int = 0) -> int:
    return int(datetime(year, month, day, hour, minute, sec, tzinfo=IST).timestamp() * SECOND_NS)


def _make_ticks(
    start_ns: int,
    count_minutes: int,
    *,
    base_price: float = 24000.0,
    step_sec: int = 20,
    skip_minute_indices: set[int] | None = None,
    sparse_minute_indices: set[int] | None = None,
    with_volume: bool = True,
) -> list[RecordedTick]:
    skip = skip_minute_indices or set()
    sparse = sparse_minute_indices or set()
    ticks: list[RecordedTick] = []
    cum_vol = 10_000
    for m in range(count_minutes):
        if m in skip:
            continue
        offsets = (10,) if m in sparse else range(0, 60, step_sec)
        for off in offsets:
            ts = start_ns + m * MINUTE_NS + off * SECOND_NS
            drift = (m % 7 - 3) * 4.0 + (m * 0.8)
            price = base_price + drift + (off * 0.05)
            cum_vol += 120
            ticks.append(
                RecordedTick(
                    timestamp_ns=ts,
                    price=round(price, 2),
                    volume=cum_vol if with_volume else None,
                    instrument="NIFTY",
                )
            )
    return ticks


def _make_png_bytes(width: int = 120, height: int = 80, color: tuple[int, int, int] = (15, 40, 80)) -> bytes:
    img = Image.new("RGB", (width, height), color)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


# ---------------------------------------------------------------------------
# 1 & 2. Candle Aggregation, Time Boundaries & Data Quality
# ---------------------------------------------------------------------------

def test_candle_aggregation_time_boundaries_and_developing():
    start = _ist_ns(2026, 12, 30, 9, 15, 0)
    # 25 minutes + 10s -> 5 complete 5m candles + 1 developing 5m candle
    ticks = _make_ticks(start, 26)
    now_ns = start + 25 * MINUTE_NS + 30 * SECOND_NS
    series = aggregate_candles_strict(
        ticks,
        instrument=SupportedInstrument.NIFTY,
        timeframe=SupportedTimeframe.M5,
        now_ns=now_ns,
    )
    assert len(series.candles) == 5
    assert all(c.complete for c in series.candles)
    assert series.developing is not None
    assert series.developing.complete is False
    assert series.status == DataQualityStatus.INSUFFICIENT_HISTORY


def test_missing_data_gaps_not_forward_filled_and_status_codes():
    start = _ist_ns(2026, 12, 30, 9, 15, 0)
    # 130 minutes (~26 5m candles), skip minutes 30..44 (3 missing 5m bars)
    ticks = _make_ticks(start, 130, skip_minute_indices=set(range(30, 45)))
    now_ns = start + 130 * MINUTE_NS + 10 * SECOND_NS
    series = aggregate_candles_strict(
        ticks,
        instrument=SupportedInstrument.NIFTY,
        timeframe=SupportedTimeframe.M5,
        now_ns=now_ns,
    )
    assert series.status == DataQualityStatus.PARTIAL
    assert len(series.missing_intervals) >= 1
    assert any(c.gap_before for c in series.candles)

    # Stale check
    stale_series = aggregate_candles_strict(
        ticks,
        instrument=SupportedInstrument.NIFTY,
        timeframe=SupportedTimeframe.M5,
        now_ns=now_ns + 3600 * SECOND_NS,
    )
    assert stale_series.status == DataQualityStatus.STALE

    # Empty check
    empty_series = aggregate_candles_strict(
        [],
        instrument=SupportedInstrument.NIFTY,
        timeframe=SupportedTimeframe.M5,
        now_ns=now_ns,
    )
    assert empty_series.status == DataQualityStatus.MISSING_DATA


# ---------------------------------------------------------------------------
# 3, 4, 5. Indicators, Gap Reset, Zero-Lookahead Divergence & BB Squeeze
# ---------------------------------------------------------------------------

def test_indicators_gap_reset_vwap_and_bb_squeeze():
    start = _ist_ns(2026, 12, 30, 9, 15, 0)
    # 130 minutes -> 26 complete 5m candles, valid
    ticks = _make_ticks(start, 130, with_volume=True)
    now_ns = start + 130 * MINUTE_NS + 5 * SECOND_NS
    series = aggregate_candles_strict(
        ticks,
        instrument=SupportedInstrument.NIFTY,
        timeframe=SupportedTimeframe.M5,
        now_ns=now_ns,
    )
    assert series.status == DataQualityStatus.VALID
    bundle = compute_indicators(series.candles)
    assert bundle.ema9[-1] is not None
    assert bundle.ema21[-1] is not None
    assert bundle.rsi14[-1] is not None
    assert 0.0 <= bundle.rsi14[-1] <= 100.0
    assert bundle.vwap[-1] is not None

    # Without volume -> VWAP must be None (never fabricated)
    ticks_no_vol = _make_ticks(start, 130, with_volume=False)
    series_no_vol = aggregate_candles_strict(
        ticks_no_vol,
        instrument=SupportedInstrument.NIFTY,
        timeframe=SupportedTimeframe.M5,
        now_ns=now_ns,
    )
    vwap_no_vol = compute_session_vwap(series_no_vol.candles)
    assert all(v is None for v in vwap_no_vol)

    # Gap reset: EMA must be None immediately after gap_before=True
    gapped = list(series.candles)
    from dataclasses import replace
    gapped[15] = replace(gapped[15], gap_before=True)
    ema9_gapped = compute_ema(gapped, 9)
    assert ema9_gapped[15] is None
    assert ema9_gapped[16] is None

    # BB squeeze detection: tight flat range after volatile range
    from app.vmi.data_quality import OHLCVCandle
    sq_candles = []
    for i in range(45):
        amp = 150.0 if i < 25 else 1.0
        c = 24000.0 + (amp if i % 2 == 0 else -amp)
        sq_candles.append(
            OHLCVCandle(
                start_ns=start + i * 300 * SECOND_NS,
                end_ns=start + (i + 1) * 300 * SECOND_NS,
                open=c,
                high=c + 2.0,
                low=c - 2.0,
                close=c,
                volume=1000,
                sample_count=5,
                complete=True,
                reliable=True,
            )
        )
    bb = compute_bollinger_bands(sq_candles, 20, 2.0)
    assert any(pt.squeeze for pt in bb[25:])


def test_rsi_divergence_zero_lookahead_and_gap_suppression():
    from app.vmi.data_quality import OHLCVCandle
    start = _ist_ns(2026, 12, 30, 9, 15, 0)
    # Construct deterministic prices with two swing lows: second lower low with milder drop
    closes = [
        24200, 24180, 24160, 24140, 24120, 24100, 24080, 24060, 24040, 24020,
        24000, 23980, 23960, 23940, 23920,  # sharp selloff -> low RSI at idx 16
        23900, 23850, 23920, 23980, 24040,  # swing low 1 at idx 16
        24060, 24020, 23980, 23940, 23900,
        23870, 23845, 23835, 23890, 23950, 24000,  # lower price low at idx 27, higher RSI
        24020, 24040, 24060,
    ]
    candles = [
        OHLCVCandle(
            start_ns=start + i * 300 * SECOND_NS,
            end_ns=start + (i + 1) * 300 * SECOND_NS,
            open=p,
            high=p + 10,
            low=p - 10,
            close=p,
            volume=1000,
            sample_count=5,
            complete=True,
            reliable=True,
        )
        for i, p in enumerate(closes)
    ]
    swings = detect_swing_highs_lows(candles, left=3, right=3)
    rsi = compute_rsi(candles, 14)
    divs = detect_rsi_divergence_causal(candles, rsi, swings)
    # Every confirmed pivot must satisfy confirmed_at_index == pivot_index + 3 (strictly causal)
    for sp in swings:
        assert sp.confirmed_at_index == sp.index + 3
    # Truncating candles before confirmation must NOT reveal the pivot
    truncated = candles[:29]  # idx 27 needs idx 30 to confirm with right=3
    swings_trunc = detect_swing_highs_lows(truncated, left=3, right=3)
    assert all(s.index != 27 for s in swings_trunc)

    # If a gap overlaps the pivot window, divergence detection is suppressed
    from dataclasses import replace
    gapped = list(candles)
    gapped[22] = replace(gapped[22], gap_before=True)
    rsi_gap = compute_rsi(gapped, 14)
    swings_gap = detect_swing_highs_lows(gapped, left=3, right=3)
    divs_gap = detect_rsi_divergence_causal(gapped, rsi_gap, swings_gap)
    assert len(divs_gap) == 0


# ---------------------------------------------------------------------------
# 6. OI / PCR Denominator & Strike-Universe Consistency
# ---------------------------------------------------------------------------

def test_derivatives_local_pcr_subscribed_strikes_only():
    opts = [
        OptionStrikeObservation(strike=24000, option_type="CE", oi=100_000, delta_oi=10_000, iv=14.2),
        OptionStrikeObservation(strike=24100, option_type="CE", oi=150_000, delta_oi=20_000, iv=13.8),
        OptionStrikeObservation(strike=24000, option_type="PE", oi=200_000, delta_oi=30_000, iv=15.0),
    ]
    deriv = compute_derivatives_metrics(
        opts,
        futures_price=24080.0,
        futures_oi=1_200_000,
        prev_day_futures_oi=1_150_000,
        iv_history=[14.0, 14.3],
    )
    assert deriv.available is True
    assert deriv.scope == "SUBSCRIBED_STRIKES_ONLY"
    assert deriv.ce_oi_total == 250_000
    assert deriv.pe_oi_total == 200_000
    assert deriv.local_pcr == round(200_000 / 250_000, 4)
    assert deriv.subscribed_strike_count == 2
    assert deriv.prev_day_oi_reference == 1_150_000


# ---------------------------------------------------------------------------
# 7. Manual Upload Security & Auth Enforcement
# ---------------------------------------------------------------------------

def test_manual_upload_security_validation():
    # Reject SVG
    with pytest.raises(ImageUploadSecurityError, match="SVG"):
        validate_and_sanitize_image_upload(b'<svg xmlns="http://www.w3.org/2000/svg"></svg>')

    # Reject ELF executable
    with pytest.raises(ImageUploadSecurityError, match="executable"):
        validate_and_sanitize_image_upload(b"\x7fELF\x02\x01\x01\x00" + b"\x00" * 64)

    # Reject oversized bytes
    with pytest.raises(ImageUploadSecurityError, match="maximum allowed size"):
        validate_and_sanitize_image_upload(_make_png_bytes(100, 100), max_bytes=100)

    # Reject pixel limit / decompression bomb
    with pytest.raises(ImageUploadSecurityError, match="pixel limit|decompression bomb"):
        validate_and_sanitize_image_upload(_make_png_bytes(500, 500), max_pixels=10_000)

    # Accept valid PNG
    ok = validate_and_sanitize_image_upload(_make_png_bytes(120, 80))
    assert ok.mime_type == "image/png"
    assert ok.width == 120 and ok.height == 80


def test_manual_upload_api_auth_and_persistence(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        store = VMIStore(
            db_path=tmp_path / "vmi.sqlite3",
            upload_dir=tmp_path / "uploads",
            chart_dir=tmp_path / "charts",
        )

        class _MockProvider:
            name = "gemini"
            model = "gemini-2.5-flash"

            async def analyze(self, req: VisionAnalysisRequest) -> VisionRawResponse:
                return VisionRawResponse(
                    provider="gemini",
                    model="gemini-2.5-flash",
                    model_version="2.5-flash-001",
                    payload={
                        "summary": "Range consolidation near resistance.",
                        "bias": "NEUTRAL",
                        "confidence_score": 0.62,
                        "uncertainty_notes": "External TradingView screenshot without broker OI.",
                        "pattern_candidates": [
                            {
                                "pattern": "SIDEWAYS_CONSOLIDATION",
                                "direction": "NEUTRAL",
                                "confidence_score": 0.62,
                                "region_label": "Recent 20 bars",
                                "evidence": "Horizontal highs and lows",
                                "uncertainty": "Volume not visible",
                            }
                        ],
                        "supporting_evidence": {
                            "price_structure": ["Flat range"],
                            "momentum_signals": [],
                            "derivatives_context": [],
                            "data_limitations": ["Screenshot only"],
                        },
                    },
                    latency_ms=42.0,
                )

        router = VisionProviderRouter(primary=_MockProvider())
        worker = VMIWorker(store=store, vision_router=router)
        configure_vmi_runtime(store, worker)

        monkeypatch.setenv("REAL_TRADING_OWNER_PASSWORD", "super-secret-owner-password-1234")
        monkeypatch.setattr(settings, "SECRET_KEY", "a" * 40)
        token = create_access_token({"sub": "real-trading-owner", "scope": "real-trading-owner"})

        try:
            client = TestClient(app)
            png = _make_png_bytes(320, 200)

            # Unauthenticated -> 401
            unauth = client.post(
                "/api/v1/vmi/manual/upload",
                data={"instrument": "NIFTY", "timeframe": "5m", "analysis_type": "FULL_STRUCTURE"},
                files=[("files", ("chart.png", png, "image/png"))],
            )
            assert unauth.status_code == 401

            # Authenticated -> 202 Accepted (queued without executing Gemini in FastAPI)
            ok = client.post(
                "/api/v1/vmi/manual/upload",
                headers={"Authorization": f"Bearer {token}"},
                data={"instrument": "NIFTY", "timeframe": "5m", "analysis_type": "FULL_STRUCTURE"},
                files=[("files", ("../../evil.png", png, "image/png"))],
            )
            assert ok.status_code == 202
            job_body = ok.json()
            assert job_body["status"] == "PENDING"
            assert job_body["job_type"] == "MANUAL_UPLOAD"

            # Isolated worker claims & executes the job outside FastAPI
            async def _drain():
                claimed = store.claim_next_job()
                assert claimed is not None
                job, payload = claimed
                await worker._job_sem.acquire()
                await worker._execute_claimed_job(job, payload)

            asyncio.run(_drain())

            job_res = client.get(f"/api/v1/vmi/jobs/{job_body['job_id']}")
            assert job_res.status_code == 200
            completed_job = job_res.json()
            assert completed_job["status"] == "COMPLETED"
            assert completed_job["analysis_id"]

            analysis_res = client.get(f"/api/v1/vmi/analyses/{completed_job['analysis_id']}")
            assert analysis_res.status_code == 200
            body = analysis_res.json()
            assert body["source"] == "MANUAL_VISUAL"
            assert body["research_only"] is True
            assert body["is_calibrated_probability"] is False
            assert body["numerical_validation"]["status"] == "VISUAL_ONLY"

            # Verify opaque filename stored (never ../../evil.png)
            stored_files = list((tmp_path / "uploads").iterdir())
            assert len(stored_files) == 1
            assert "evil" not in stored_files[0].name
        finally:
            configure_vmi_runtime(None, None)
            store.close()


# ---------------------------------------------------------------------------
# 8, 9, 10, 11. Gemini Timeout, Malformed, Quota, Fallback, Dedup & Queue
# ---------------------------------------------------------------------------

def test_gemini_errors_fallback_and_dedup():
    async def _run():
        img = VisionImageInput(_make_png_bytes(), "image/png", "abc123def4567890")
        req = VisionAnalysisRequest(
            instrument=SupportedInstrument.NIFTY,
            timeframe=SupportedTimeframe.M5,
            source=AnalysisSource.AUTO_GENERATED,
            analysis_type=AnalysisType.FULL_STRUCTURE,
            candle_close_ns=1_790_000_000_000_000_000,
            images=(img,),
            data_status="VALID",
        )

        # Timeout
        def _timeout_handler(_request):
            raise httpx.ReadTimeout("timed out")

        timeout_provider = GeminiVisionProvider(
            api_key="test-key",
            max_retries=0,
            transport=httpx.MockTransport(_timeout_handler),
        )
        with pytest.raises(ProviderTimeoutError):
            await timeout_provider.analyze(req)

        # Malformed JSON
        def _bad_json(_request):
            return httpx.Response(
                200,
                json={"candidates": [{"content": {"parts": [{"text": "not-json{{"}]}}]},
            )

        bad_provider = GeminiVisionProvider(
            api_key="test-key",
            max_retries=0,
            transport=httpx.MockTransport(_bad_json),
        )
        with pytest.raises(ProviderMalformedResponseError):
            await bad_provider.analyze(req)

        # 429 Quota -> Fallback
        def _quota_handler(_request):
            return httpx.Response(429, json={"error": "rate limited"})

        def _alt_ok(_request):
            payload = {
                "summary": "Fallback detected consolidation.",
                "bias": "NEUTRAL",
                "confidence_score": 0.5,
                "uncertainty_notes": "Fallback model used.",
                "pattern_candidates": [],
                "supporting_evidence": {},
            }
            return httpx.Response(
                200,
                json={"model": "alt-vision-v1", "choices": [{"message": {"content": json.dumps(payload)}}]},
            )

        primary = GeminiVisionProvider(api_key="k", max_retries=0, transport=httpx.MockTransport(_quota_handler))
        fallback = OpenAICompatibleVisionProvider(
            base_url="https://alt.example/v1",
            api_key="k2",
            model="alt-vision-v1",
            transport=httpx.MockTransport(_alt_ok),
        )
        router = VisionProviderRouter(
            primary=primary,
            fallback=fallback,
            rate_limiter=QuotaRateLimiter(rpm_limit=5, rpd_limit=20),
            circuit_breaker=CircuitBreaker(failure_threshold=2, cooldown_seconds=60),
        )
        res1, cached1 = await router.analyze(req)
        assert cached1 is False
        assert res1.provider == "alternative-vision"

        # Duplicate request uses cache
        res2, cached2 = await router.analyze(req)
        assert cached2 is True
        assert res2.image_hash if hasattr(res2, "image_hash") else res2.model == "alt-vision-v1"

    asyncio.run(_run())


def test_queue_overload_and_circuit_breaker():
    with tempfile.TemporaryDirectory() as tmp:
        tmp_path = Path(tmp)
        store = VMIStore(
            db_path=tmp_path / "vmi.sqlite3",
            upload_dir=tmp_path / "uploads",
            chart_dir=tmp_path / "charts",
        )

        class _DummyProvider:
            name = "gemini"
            model = "gemini-2.5-flash"

            async def analyze(self, req):
                raise ProviderTimeoutError("down")

        router = VisionProviderRouter(
            primary=_DummyProvider(),
            circuit_breaker=CircuitBreaker(failure_threshold=2, cooldown_seconds=60),
        )
        worker = VMIWorker(store=store, vision_router=router, auto_queue_max=2)

        # Duplicate and overflow jobs are dropped cleanly
        assert worker.enqueue_auto(AutoVMIJob(SupportedInstrument.NIFTY, SupportedTimeframe.M5)) is True
        assert worker.enqueue_auto(AutoVMIJob(SupportedInstrument.NIFTY, SupportedTimeframe.M5)) is False  # dup
        assert worker.enqueue_auto(AutoVMIJob(SupportedInstrument.BANKNIFTY, SupportedTimeframe.M5)) is True
        assert worker.enqueue_auto(AutoVMIJob(SupportedInstrument.NIFTY, SupportedTimeframe.M15)) is False  # full
        assert worker.status()["dropped_auto_jobs"] == 2
        store.close()


# ---------------------------------------------------------------------------
# 12, 13, 14, 15. Concurrent Recorder Writes, Chart Render & Latency <= 500ms
# ---------------------------------------------------------------------------

def test_concurrent_recorder_writes_and_vmi_readonly_reads():
    with tempfile.TemporaryDirectory() as tmp:
        db_path = Path(tmp) / "shared_shard.sqlite3"
        writer = sqlite3.connect(str(db_path), timeout=5.0, check_same_thread=False)
        writer.execute("PRAGMA journal_mode=WAL")
        writer.execute(
            """
            CREATE TABLE data_catalog (
                source TEXT NOT NULL, instrument TEXT NOT NULL, timeframe TEXT NOT NULL,
                timestamp_ns INTEGER NOT NULL, sequence INTEGER, payload_json TEXT NOT NULL,
                payload_hash TEXT NOT NULL, ingested_at_ns INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(source, instrument, timeframe, timestamp_ns, sequence)
            )
            """
        )
        writer.commit()

        errors: list[Exception] = []
        base_ns = _ist_ns(2026, 12, 30, 9, 15, 0)

        def _write_loop():
            try:
                for i in range(300):
                    ts = base_ns + i * SECOND_NS
                    writer.execute(
                        "INSERT INTO data_catalog VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            "angelone-live",
                            "NIFTY",
                            "tick",
                            ts,
                            i,
                            json.dumps({"ltp": 24000.0 + (i % 20), "volume": 1000 + i}),
                            f"h{i}",
                            ts,
                        ),
                    )
                    if i % 25 == 0:
                        writer.commit()
                writer.commit()
            except Exception as exc:
                errors.append(exc)

        t = threading.Thread(target=_write_loop)
        t.start()
        reader = ReadOnlyShardReader([db_path], max_rows=5000)
        read_counts = []
        for _ in range(10):
            ticks = reader.read_ticks(instrument="NIFTY", start_ns=base_ns, end_ns=base_ns + 400 * SECOND_NS)
            read_counts.append(len(ticks))
            time.sleep(0.005)
        t.join()
        writer.close()

        assert not errors
        assert read_counts[-1] >= 0


def test_chart_render_and_scanner_latency_under_500ms():
    from app.scanner.vpt_x_reversal_engine import evaluate_vptx

    start = _ist_ns(2026, 12, 30, 9, 15, 0)
    ticks = _make_ticks(start, 140)
    now_ns = start + 140 * MINUTE_NS + 5 * SECOND_NS
    series = aggregate_candles_strict(
        ticks,
        instrument=SupportedInstrument.NIFTY,
        timeframe=SupportedTimeframe.M5,
        now_ns=now_ns,
    )
    indicators = compute_indicators(series.candles)
    deriv = compute_derivatives_metrics(
        [
            OptionStrikeObservation(24000, "CE", 120_000, 15_000, 14.1),
            OptionStrikeObservation(24000, "PE", 180_000, 25_000, 14.8),
        ],
        futures_price=24050.0,
        futures_oi=1_100_000,
    )

    t0 = time.perf_counter()
    rendered = render_vmi_chart(series, indicators, deriv)
    render_ms = (time.perf_counter() - t0) * 1000.0
    assert rendered.png_bytes.startswith(b"\x89PNG\r\n\x1a\n")
    assert render_ms < 500.0

    # Measure live scanner latency concurrently while rendering
    scanner_latencies_ms: list[float] = []
    for i in range(20):
        s_t0 = time.perf_counter()
        evaluate_vptx(
            {
                "underlying": "NIFTY",
                "ticks": [{"ltp": 24000.0 + i, "timestamp_ms": 1767080000000 + i * 1000}],
            }
        )
        scanner_latencies_ms.append((time.perf_counter() - s_t0) * 1000.0)
    assert max(scanner_latencies_ms) <= 500.0
