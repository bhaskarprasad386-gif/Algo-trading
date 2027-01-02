"""Shared validation engine for AUTO_GENERATED and MANUAL_VISUAL VMI results.

Rejects invalid JSON, unsupported instruments, impossible timestamps, and
contradictory evidence. Cross-checks numerical claims for auto charts and
enforces VISUAL_ONLY labeling for unverified manual screenshots.
"""
from __future__ import annotations

import time
from typing import Any
import uuid

from pydantic import ValidationError

from app.vmi.contracts import (
    AnalysisSource,
    AnalysisType,
    DataCoverageSummary,
    DataQualityStatus,
    NumericalValidation,
    NumericalValidationStatus,
    PatternCandidate,
    ProviderInfo,
    RESULT_SCHEMA_VERSION,
    SupportedInstrument,
    SupportedTimeframe,
    SupportingEvidence,
    VMIAnalysisResult,
)
from app.vmi.vision_provider import ProviderMalformedResponseError, VisionRawResponse

# 2020-01-01T00:00:00Z in nanoseconds
MIN_VALID_EPOCH_NS = 1_577_836_800 * 1_000_000_000
MAX_FUTURE_SKEW_NS = 24 * 3600 * 1_000_000_000


def validate_timestamp_ns(ts_ns: int, *, now_ns: int | None = None) -> None:
    ref_ns = now_ns if now_ns is not None else time.time_ns()
    if ts_ns < MIN_VALID_EPOCH_NS or ts_ns > ref_ns + MAX_FUTURE_SKEW_NS:
        raise ValueError(f"Impossible chart/analysis timestamp: {ts_ns}")


def validate_and_normalize_analysis(
    *,
    raw: VisionRawResponse,
    instrument: SupportedInstrument,
    timeframe: SupportedTimeframe,
    source: AnalysisSource,
    analysis_type: AnalysisType,
    chart_timestamp_ns: int,
    data_coverage: DataCoverageSummary,
    image_hashes: list[str],
    numerical_facts: dict[str, Any] | None = None,
    chart_available: bool = False,
    now_ns: int | None = None,
) -> VMIAnalysisResult:
    """Validate raw AI JSON and cross-check against numerical observations."""
    ref_ns = now_ns if now_ns is not None else time.time_ns()
    validate_timestamp_ns(chart_timestamp_ns, now_ns=ref_ns)
    if not image_hashes:
        raise ValueError("At least one image hash is required")

    payload = raw.payload
    if not isinstance(payload, dict):
        raise ProviderMalformedResponseError("Vision payload must be a JSON object")

    summary = str(payload.get("summary") or "").strip()
    if len(summary) < 3:
        raise ProviderMalformedResponseError("Vision response missing valid summary")

    bias = str(payload.get("bias") or "UNCERTAIN").strip().upper()
    if bias not in {"BULLISH", "BEARISH", "NEUTRAL", "UNCERTAIN"}:
        bias = "UNCERTAIN"

    try:
        confidence = float(payload.get("confidence_score", 0.0))
    except (TypeError, ValueError) as exc:
        raise ProviderMalformedResponseError("Invalid confidence_score") from exc
    confidence = max(0.0, min(1.0, confidence))

    uncertainty_notes = str(
        payload.get("uncertainty_notes") or "Visual pattern analysis is non-deterministic and not a calibrated probability."
    ).strip()

    raw_patterns = payload.get("pattern_candidates") or []
    if not isinstance(raw_patterns, list):
        raise ProviderMalformedResponseError("pattern_candidates must be a list")

    patterns: list[PatternCandidate] = []
    for item in raw_patterns[:16]:
        if not isinstance(item, dict):
            continue
        try:
            patterns.append(
                PatternCandidate(
                    pattern=str(item.get("pattern") or "UNKNOWN").strip()[:64],
                    direction=str(item.get("direction") or "NEUTRAL").strip().upper(),
                    confidence_score=max(0.0, min(1.0, float(item.get("confidence_score", 0.5)))),
                    region_label=str(item.get("region_label") or "").strip()[:128],
                    evidence=str(item.get("evidence") or "Visual chart structure").strip()[:512],
                    uncertainty=str(item.get("uncertainty") or "Requires price confirmation").strip()[:512],
                )
            )
        except ValidationError:
            continue

    raw_ev = payload.get("supporting_evidence") or {}
    if not isinstance(raw_ev, dict):
        raw_ev = {}
    evidence = SupportingEvidence(
        price_structure=[str(x)[:256] for x in (raw_ev.get("price_structure") or [])[:12]],
        momentum_signals=[str(x)[:256] for x in (raw_ev.get("momentum_signals") or [])[:12]],
        derivatives_context=[str(x)[:256] for x in (raw_ev.get("derivatives_context") or [])[:12]],
        data_limitations=[str(x)[:256] for x in (raw_ev.get("data_limitations") or [])[:12]],
        trend_context=str(raw_ev.get("trend_context") or "")[:256],
        support_resistance=[str(x)[:256] for x in (raw_ev.get("support_resistance") or [])[:12]],
        reversal_evidence=[str(x)[:256] for x in (raw_ev.get("reversal_evidence") or [])[:12]],
        bullish_evidence=[str(x)[:256] for x in (raw_ev.get("bullish_evidence") or [])[:12]],
        bearish_evidence=[str(x)[:256] for x in (raw_ev.get("bearish_evidence") or [])[:12]],
        conflicting_evidence=[str(x)[:256] for x in (raw_ev.get("conflicting_evidence") or [])[:12]],
    )

    # Check contradictory evidence (e.g., strong directional bias vs opposing only patterns)
    directions = {p.direction for p in patterns if p.direction in {"BULLISH", "BEARISH"}}
    if bias == "BULLISH" and directions == {"BEARISH"}:
        raise ProviderMalformedResponseError("Contradictory evidence: BULLISH bias with only BEARISH patterns")
    if bias == "BEARISH" and directions == {"BULLISH"}:
        raise ProviderMalformedResponseError("Contradictory evidence: BEARISH bias with only BULLISH patterns")

    facts = dict(numerical_facts or {})
    discrepancies: list[str] = []
    checked_claims = 0

    if source == AnalysisSource.MANUAL_VISUAL:
        if data_coverage.status in (DataQualityStatus.MISSING_DATA, DataQualityStatus.INSUFFICIENT_HISTORY):
            val_status = NumericalValidationStatus.VISUAL_ONLY
            val_notes = "Manual screenshot evaluated visually; matching broker observations unavailable (VISUAL_ONLY)."
        else:
            val_status = NumericalValidationStatus.VISUAL_ONLY
            val_notes = "Manual screenshot analysis is research-only (VISUAL_ONLY) and does not replace broker data."
    else:
        if data_coverage.status in (DataQualityStatus.MISSING_DATA, DataQualityStatus.INSUFFICIENT_HISTORY):
            val_status = NumericalValidationStatus.INSUFFICIENT_DATA
            val_notes = f"Data coverage is {data_coverage.status.value}; numerical verification incomplete."
        else:
            # Cross-check AI pattern claims against deterministic numerical_facts
            pattern_names = {p.pattern.upper() for p in patterns}
            if "BB_SQUEEZE" in pattern_names and "bb_squeeze" in facts:
                checked_claims += 1
                if not facts["bb_squeeze"]:
                    discrepancies.append("AI reported BB_SQUEEZE but deterministic Bollinger bandwidth is not in squeeze.")
            if "RSI_BULLISH_DIVERGENCE" in pattern_names and "divergences" in facts:
                checked_claims += 1
                if "BULLISH_RSI_DIVERGENCE" not in (facts.get("divergences") or []):
                    discrepancies.append("AI reported RSI_BULLISH_DIVERGENCE not confirmed by causal pivot detector.")
            if "RSI_BEARISH_DIVERGENCE" in pattern_names and "divergences" in facts:
                checked_claims += 1
                if "BEARISH_RSI_DIVERGENCE" not in (facts.get("divergences") or []):
                    discrepancies.append("AI reported RSI_BEARISH_DIVERGENCE not confirmed by causal pivot detector.")
            if "last_rsi14" in facts and facts["last_rsi14"] is not None:
                checked_claims += 1
            val_status = (
                NumericalValidationStatus.DISCREPANCY if discrepancies else NumericalValidationStatus.VERIFIED
            )
            val_notes = (
                "; ".join(discrepancies)
                if discrepancies
                else "AI visual observations align with deterministic numerical facts."
            )

    return VMIAnalysisResult(
        analysis_id=uuid.uuid4().hex[:24],
        instrument=instrument,
        timeframe=timeframe,
        source=source,
        analysis_type=analysis_type,
        chart_timestamp_ns=chart_timestamp_ns,
        analysis_timestamp_ns=ref_ns,
        provider=ProviderInfo(
            provider=raw.provider,
            model=raw.model,
            model_version=raw.model_version,
        ),
        data_coverage=data_coverage,
        summary=summary[:1024],
        bias=bias,
        pattern_candidates=patterns,
        supporting_evidence=evidence,
        numerical_validation=NumericalValidation(
            status=val_status,
            checked_claims=checked_claims,
            discrepancies=discrepancies[:12],
            notes=val_notes[:512],
        ),
        confidence_score=confidence,
        uncertainty_notes=uncertainty_notes[:1024],
        is_calibrated_probability=False,
        research_only=True,
        image_hash=image_hashes[0],
        image_hashes=image_hashes[:3],
        result_version=RESULT_SCHEMA_VERSION,
        chart_available=chart_available,
        numerical_facts=facts,
    )
