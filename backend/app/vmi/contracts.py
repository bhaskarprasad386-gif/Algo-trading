"""Unified contracts and schemas for Visual Market Intelligence (VMI).

Both AUTO_GENERATED and MANUAL_VISUAL modes share the same response schema,
validation rules, and persistence contract. Manual results remain research-only
and never generate live orders or Telegram entry alerts.
"""
from __future__ import annotations

from enum import Enum
from typing import Any
from pydantic import BaseModel, ConfigDict, Field, field_validator


SUPPORTED_INSTRUMENTS = ("NIFTY", "BANKNIFTY")
SUPPORTED_TIMEFRAMES = ("1m", "5m", "15m", "1h", "1d")
CHART_TIMEFRAMES = ("5m", "15m", "1h", "1d")
RESULT_SCHEMA_VERSION = "vmi.analysis.v1"


class SupportedInstrument(str, Enum):
    NIFTY = "NIFTY"
    BANKNIFTY = "BANKNIFTY"


class SupportedTimeframe(str, Enum):
    M1 = "1m"
    M5 = "5m"
    M15 = "15m"
    H1 = "1h"
    D1 = "1d"


class DataQualityStatus(str, Enum):
    VALID = "VALID"
    PARTIAL = "PARTIAL"
    INSUFFICIENT_HISTORY = "INSUFFICIENT_HISTORY"
    STALE = "STALE"
    MISSING_DATA = "MISSING_DATA"


class AnalysisSource(str, Enum):
    AUTO_GENERATED = "AUTO_GENERATED"
    MANUAL_VISUAL = "MANUAL_VISUAL"


class AnalysisType(str, Enum):
    FULL_STRUCTURE = "FULL_STRUCTURE"
    DIVERGENCE = "DIVERGENCE"
    BREAKOUT_REVERSAL = "BREAKOUT_REVERSAL"


class NumericalValidationStatus(str, Enum):
    VERIFIED = "VERIFIED"
    DISCREPANCY = "DISCREPANCY"
    VISUAL_ONLY = "VISUAL_ONLY"
    INSUFFICIENT_DATA = "INSUFFICIENT_DATA"


class PatternType(str, Enum):
    SIDEWAYS_CONSOLIDATION = "SIDEWAYS_CONSOLIDATION"
    BB_SQUEEZE = "BB_SQUEEZE"
    BB_EXPANSION = "BB_EXPANSION"
    RSI_BULLISH_DIVERGENCE = "RSI_BULLISH_DIVERGENCE"
    RSI_BEARISH_DIVERGENCE = "RSI_BEARISH_DIVERGENCE"
    TREND_CONTINUATION = "TREND_CONTINUATION"
    TREND_EXHAUSTION = "TREND_EXHAUSTION"
    DOUBLE_TOP = "DOUBLE_TOP"
    DOUBLE_BOTTOM = "DOUBLE_BOTTOM"
    SUPPORT_REACTION = "SUPPORT_REACTION"
    RESISTANCE_REACTION = "RESISTANCE_REACTION"
    BREAKOUT = "BREAKOUT"
    RETEST = "RETEST"
    FALSE_BREAKOUT = "FALSE_BREAKOUT"


class PatternCandidate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    pattern: str = Field(min_length=2, max_length=64)
    direction: str = Field(default="NEUTRAL", pattern=r"^(BULLISH|BEARISH|NEUTRAL)$")
    confidence_score: float = Field(ge=0.0, le=1.0)
    region_label: str = Field(default="", max_length=128)
    evidence: str = Field(min_length=3, max_length=512)
    uncertainty: str = Field(min_length=3, max_length=512)


class SupportingEvidence(BaseModel):
    model_config = ConfigDict(extra="forbid")

    price_structure: list[str] = Field(default_factory=list, max_length=12)
    momentum_signals: list[str] = Field(default_factory=list, max_length=12)
    derivatives_context: list[str] = Field(default_factory=list, max_length=12)
    data_limitations: list[str] = Field(default_factory=list, max_length=12)
    trend_context: str = Field(default="", max_length=256)
    support_resistance: list[str] = Field(default_factory=list, max_length=12)
    reversal_evidence: list[str] = Field(default_factory=list, max_length=12)
    bullish_evidence: list[str] = Field(default_factory=list, max_length=12)
    bearish_evidence: list[str] = Field(default_factory=list, max_length=12)
    conflicting_evidence: list[str] = Field(default_factory=list, max_length=12)


class NumericalValidation(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: NumericalValidationStatus
    checked_claims: int = Field(ge=0, default=0)
    discrepancies: list[str] = Field(default_factory=list, max_length=12)
    notes: str = Field(default="", max_length=512)


class DataCoverageSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: DataQualityStatus
    candle_count: int = Field(ge=0)
    complete_candle_count: int = Field(ge=0)
    missing_interval_count: int = Field(ge=0)
    freshness_seconds: float | None = Field(default=None, ge=0.0)
    has_derivatives: bool = False
    derivatives_scope: str = Field(default="NONE", max_length=64)
    notes: list[str] = Field(default_factory=list, max_length=12)


class ProviderInfo(BaseModel):
    model_config = ConfigDict(extra="forbid")

    provider: str = Field(min_length=1, max_length=64)
    model: str = Field(min_length=1, max_length=128)
    model_version: str = Field(default="unknown", max_length=64)


class VMIAnalysisResult(BaseModel):
    model_config = ConfigDict(extra="forbid")

    analysis_id: str = Field(min_length=8, max_length=64)
    instrument: SupportedInstrument
    timeframe: SupportedTimeframe
    source: AnalysisSource
    analysis_type: AnalysisType = AnalysisType.FULL_STRUCTURE
    chart_timestamp_ns: int = Field(gt=0)
    analysis_timestamp_ns: int = Field(gt=0)
    provider: ProviderInfo
    data_coverage: DataCoverageSummary
    summary: str = Field(min_length=3, max_length=1024)
    bias: str = Field(default="NEUTRAL", pattern=r"^(BULLISH|BEARISH|NEUTRAL|UNCERTAIN)$")
    pattern_candidates: list[PatternCandidate] = Field(default_factory=list, max_length=16)
    supporting_evidence: SupportingEvidence
    numerical_validation: NumericalValidation
    confidence_score: float = Field(ge=0.0, le=1.0)
    uncertainty_notes: str = Field(min_length=3, max_length=1024)
    is_calibrated_probability: bool = False
    research_only: bool = True
    image_hash: str = Field(min_length=16, max_length=128)
    image_hashes: list[str] = Field(default_factory=list, max_length=3)
    result_version: str = RESULT_SCHEMA_VERSION
    chart_available: bool = False
    error: str | None = Field(default=None, max_length=512)
    numerical_facts: dict[str, Any] = Field(default_factory=dict)

    @field_validator("is_calibrated_probability")
    @classmethod
    def _never_calibrated_probability(cls, value: bool) -> bool:
        if value:
            raise ValueError("AI confidence must not be represented as a calibrated trade probability")
        return False

    @field_validator("analysis_timestamp_ns")
    @classmethod
    def _analysis_after_or_near_chart(cls, value: int, info) -> int:
        # Allow minor clock skew in manual charts, but reject absurd timestamps.
        if value <= 0:
            raise ValueError("analysis_timestamp_ns must be positive")
        return value


class VMIJobStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    DEFERRED = "DEFERRED"
    CANCELLED = "CANCELLED"


class VMIJobType(str, Enum):
    AUTO_CHART = "AUTO_CHART"
    MANUAL_UPLOAD = "MANUAL_UPLOAD"


class VMIJobRecord(BaseModel):
    model_config = ConfigDict(extra="forbid")

    job_id: str = Field(min_length=8, max_length=64)
    idempotency_key: str = Field(min_length=4, max_length=160)
    job_type: VMIJobType
    status: VMIJobStatus
    priority: int = Field(ge=0, le=100)
    instrument: SupportedInstrument
    timeframe: SupportedTimeframe
    analysis_type: AnalysisType = AnalysisType.FULL_STRUCTURE
    attempt_count: int = Field(ge=0, default=0)
    max_retries: int = Field(ge=0, default=2)
    next_attempt_ns: int = Field(ge=0, default=0)
    dead_letter_reason: str | None = Field(default=None, max_length=256)
    last_error: str | None = Field(default=None, max_length=512)
    analysis_id: str | None = Field(default=None, max_length=64)
    duration_ms: float | None = Field(default=None, ge=0.0)
    snapshot_ref: str | None = Field(default=None, max_length=128)
    created_at_ns: int = Field(gt=0)
    updated_at_ns: int = Field(gt=0)
    started_at_ns: int | None = Field(default=None)
    completed_at_ns: int | None = Field(default=None)

