"""External Vision AI provider abstraction with Gemini Vision, rate limiting,
circuit breaker, deduplication, and explicit error handling.

Never fabricates analysis on provider failure, timeout, or quota exhaustion.
"""
from __future__ import annotations

import asyncio
import base64
from collections import deque
from dataclasses import dataclass, field
import json
import random
import time
from typing import Any, Protocol, Sequence

import httpx

from app.vmi.contracts import AnalysisSource, AnalysisType, SupportedInstrument, SupportedTimeframe


class VisionProviderError(RuntimeError):
    """Base error for vision provider failures."""

    retryable: bool = True
    http_status: int | None = None

    def __init__(self, message: str, *, retryable: bool | None = None, http_status: int | None = None) -> None:
        super().__init__(message)
        if retryable is not None:
            self.retryable = retryable
        if http_status is not None:
            self.http_status = http_status


class ProviderTimeoutError(VisionProviderError):
    """Raised when vision inference exceeds the configured timeout."""

    retryable = True


class ProviderQuotaExceededError(VisionProviderError):
    """Raised when RPM/RPD quota or upstream 429 rate limit is exhausted."""

    retryable = True
    http_status = 429


class ProviderAuthError(VisionProviderError):
    """Raised on HTTP 401/403 authentication or authorization failure (non-retryable)."""

    retryable = False


class ProviderNetworkError(VisionProviderError):
    """Raised on DNS failure, connection reset, or network disconnect."""

    retryable = True


class ProviderMalformedResponseError(VisionProviderError):
    """Raised when the provider returns non-JSON, partial, or structurally invalid output."""

    retryable = False


class ProviderUnavailableError(VisionProviderError):
    """Raised when no vision provider is configured or reachable (e.g. HTTP 5xx)."""

    retryable = True


class CircuitBreakerOpenError(VisionProviderError):
    """Raised when the provider circuit breaker is open."""

    retryable = True


def _sanitize_error_text(text: str, secret: str = "") -> str:
    cleaned = str(text or "")
    if secret and len(secret) >= 4:
        cleaned = cleaned.replace(secret, "[REDACTED]")
    return cleaned[:512]


def _backoff_with_jitter(attempt: int, *, base: float = 0.4, cap: float = 8.0) -> float:
    exp = min(cap, base * (2 ** max(0, attempt)))
    return exp + random.uniform(0.0, min(0.5, exp * 0.35))


@dataclass(frozen=True, slots=True)
class VisionImageInput:
    data: bytes
    mime_type: str  # image/png | image/jpeg | image/webp
    sha256: str


@dataclass(frozen=True, slots=True)
class VisionAnalysisRequest:
    instrument: SupportedInstrument
    timeframe: SupportedTimeframe
    source: AnalysisSource
    analysis_type: AnalysisType
    candle_close_ns: int
    images: tuple[VisionImageInput, ...]
    data_status: str
    numerical_facts: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class VisionRawResponse:
    provider: str
    model: str
    model_version: str
    payload: dict[str, Any]
    latency_ms: float


class VisionProvider(Protocol):
    name: str
    model: str

    async def analyze(self, request: VisionAnalysisRequest) -> VisionRawResponse: ...


class QuotaRateLimiter:
    """Thread/async-safe sliding-window RPM and RPD limiter for free-tier protection."""

    def __init__(self, *, rpm_limit: int = 10, rpd_limit: int = 250) -> None:
        self.rpm_limit = max(1, int(rpm_limit))
        self.rpd_limit = max(1, int(rpd_limit))
        self._minute_stamps: deque[float] = deque()
        self._day_stamps: deque[float] = deque()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        now = time.monotonic()
        async with self._lock:
            while self._minute_stamps and now - self._minute_stamps[0] >= 60.0:
                self._minute_stamps.popleft()
            while self._day_stamps and now - self._day_stamps[0] >= 86400.0:
                self._day_stamps.popleft()
            if len(self._minute_stamps) >= self.rpm_limit:
                raise ProviderQuotaExceededError(
                    f"VMI per-minute quota limit reached ({self.rpm_limit} RPM)"
                )
            if len(self._day_stamps) >= self.rpd_limit:
                raise ProviderQuotaExceededError(
                    f"VMI daily quota limit reached ({self.rpd_limit} RPD)"
                )
            self._minute_stamps.append(now)
            self._day_stamps.append(now)

    def stats(self) -> dict[str, int]:
        now = time.monotonic()
        minute_used = sum(1 for t in self._minute_stamps if now - t < 60.0)
        day_used = sum(1 for t in self._day_stamps if now - t < 86400.0)
        return {
            "rpm_used": minute_used,
            "rpm_limit": self.rpm_limit,
            "rpd_used": day_used,
            "rpd_limit": self.rpd_limit,
        }


class CircuitBreaker:
    """Bounded consecutive-failure circuit breaker."""

    def __init__(self, *, failure_threshold: int = 3, cooldown_seconds: float = 120.0) -> None:
        self.failure_threshold = max(1, int(failure_threshold))
        self.cooldown_seconds = max(1.0, float(cooldown_seconds))
        self._failures = 0
        self._opened_at: float | None = None

    def check(self) -> None:
        if self._opened_at is not None:
            elapsed = time.monotonic() - self._opened_at
            if elapsed < self.cooldown_seconds:
                raise CircuitBreakerOpenError(
                    f"Vision provider circuit breaker open ({self.cooldown_seconds - elapsed:.0f}s remaining)"
                )
            # Half-open trial allowed
            self._opened_at = None

    def record_success(self) -> None:
        self._failures = 0
        self._opened_at = None

    def record_failure(self) -> None:
        self._failures += 1
        if self._failures >= self.failure_threshold:
            self._opened_at = time.monotonic()

    def state(self) -> dict[str, Any]:
        is_open = False
        remaining = 0.0
        if self._opened_at is not None:
            elapsed = time.monotonic() - self._opened_at
            if elapsed < self.cooldown_seconds:
                is_open = True
                remaining = round(self.cooldown_seconds - elapsed, 1)
        return {
            "state": "OPEN" if is_open else "CLOSED",
            "consecutive_failures": self._failures,
            "failure_threshold": self.failure_threshold,
            "cooldown_remaining_seconds": remaining,
        }


_SAFE_FACT_KEYS = frozenset({
    "status",
    "candle_count",
    "complete_candles",
    "missing_intervals",
    "last_close",
    "last_rsi14",
    "last_vwap",
    "bb_squeeze",
    "bb_expansion",
    "divergences",
    "local_pcr",
    "derivatives_scope",
    "pcr_scope",
    "atm_strike",
    "atm_window_pcr",
    "available_strikes_pcr",
    "full_chain_pcr",
    "atm_window_strikes_paired",
    "selected_expiry",
    "expiry_status",
    "call_oi_wall",
    "put_oi_wall",
    "futures_price",
    "futures_oi",
    "spot_futures_basis",
    "futures_confirmation",
    "iv_trend",
    "iv_expansion",
    "ce_pe_divergence",
    "oi_change",
    "volume_expansion",
    "market_structure",
    "pdh",
    "pdl",
    "pdc",
})


def _minimize_numerical_facts(facts: dict[str, Any] | None) -> dict[str, Any]:
    if not facts:
        return {}
    minimized: dict[str, Any] = {}
    for k, v in facts.items():
        if k not in _SAFE_FACT_KEYS:
            continue
        if isinstance(v, (int, float, bool)) or (isinstance(v, str) and len(v) <= 64):
            minimized[k] = v
        elif isinstance(v, list) and all(isinstance(x, str) and len(x) <= 64 for x in v[:12]):
            minimized[k] = v[:12]
    return minimized


def build_vision_prompt(req: VisionAnalysisRequest) -> str:
    facts_str = json.dumps(_minimize_numerical_facts(req.numerical_facts), sort_keys=True)
    mode_rule = (
        "This is an AUTO_GENERATED chart from recorded broker observations. Cross-reference visual structure with the supplied numerical_facts."
        if req.source == AnalysisSource.AUTO_GENERATED
        else "This is a MANUAL_VISUAL external screenshot. Do NOT invent exact OHLC, OI, RSI, or IV numbers that are not clearly legible; mark unverified metrics as VISUAL_ONLY."
    )
    return (
        f"You are an objective quantitative chart analyst for {req.instrument.value} ({req.timeframe.value}) "
        f"focusing on {req.analysis_type.value}. Data quality status: {req.data_status}.\n"
        f"{mode_rule}\n"
        f"Known numerical_facts: {facts_str}\n\n"
        "Identify ONLY visually supported patterns from: SIDEWAYS_CONSOLIDATION, BB_SQUEEZE, BB_EXPANSION, "
        "RSI_BULLISH_DIVERGENCE, RSI_BEARISH_DIVERGENCE, TREND_CONTINUATION, TREND_EXHAUSTION, "
        "DOUBLE_TOP, DOUBLE_BOTTOM, SUPPORT_REACTION, RESISTANCE_REACTION, BREAKOUT, RETEST, FALSE_BREAKOUT.\n"
        "Distinguish direct visual observations from interpretations and list missing data explicitly.\n"
        "Respond with a single JSON object matching this exact structure:\n"
        "{\n"
        '  "summary": "concise 1-2 sentence objective observation",\n'
        '  "bias": "BULLISH" | "BEARISH" | "NEUTRAL" | "UNCERTAIN",\n'
        '  "confidence_score": 0.0 to 1.0 (visual clarity only, NOT trade probability),\n'
        '  "uncertainty_notes": "explicit limitations, gaps, or conflicting signals",\n'
        '  "pattern_candidates": [\n'
        '    {"pattern": "...", "direction": "BULLISH"|"BEARISH"|"NEUTRAL", "confidence_score": 0.0-1.0, "region_label": "...", "evidence": "...", "uncertainty": "..."}\n'
        "  ],\n"
        '  "supporting_evidence": {\n'
        '    "trend_context": "concise trend/range context",\n'
        '    "price_structure": ["..."],\n'
        '    "support_resistance": ["..."],\n'
        '    "momentum_signals": ["..."],\n'
        '    "reversal_evidence": ["..."],\n'
        '    "bullish_evidence": ["..."],\n'
        '    "bearish_evidence": ["..."],\n'
        '    "conflicting_evidence": ["..."],\n'
        '    "derivatives_context": ["..."],\n'
        '    "data_limitations": ["..."]\n'
        "  }\n"
        "}\n"
    )


def _extract_json_object(raw_text: str) -> dict[str, Any]:
    text = (raw_text or "").strip()
    if text.startswith("```"):
        lines = text.splitlines()
        if lines and lines[0].startswith("```"):
            lines = lines[1:]
        if lines and lines[-1].strip() == "```":
            lines = lines[:-1]
        text = "\n".join(lines).strip()
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ProviderMalformedResponseError(f"Vision response is not valid JSON: {exc}") from exc
    if not isinstance(parsed, dict):
        raise ProviderMalformedResponseError("Vision response JSON root must be an object")
    return parsed


class GeminiVisionProvider:
    """Google Gemini Vision REST provider (server-side API key only)."""

    name = "gemini"

    def __init__(
        self,
        *,
        api_key: str,
        model: str = "gemini-2.5-flash",
        timeout_seconds: float = 20.0,
        max_retries: int = 2,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._api_key = (api_key or "").strip()
        self.model = (model or "gemini-2.5-flash").strip()
        self._timeout = max(1.0, float(timeout_seconds))
        self._max_retries = max(0, int(max_retries))
        self._transport = transport

    def is_configured(self) -> bool:
        return bool(self._api_key)

    async def validate_model_availability(self) -> dict[str, Any]:
        """Verify Gemini API key presence and model metadata without exposing credentials."""
        if not self._api_key:
            return {"configured": False, "available": False, "model": self.model, "reason": "GEMINI_API_KEY_NOT_SET"}
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{self.model}"
        headers = {"x-goog-api-key": self._api_key}
        try:
            async with httpx.AsyncClient(timeout=min(5.0, self._timeout), transport=self._transport) as client:
                resp = await client.get(url, headers=headers)
            if resp.status_code == 200:
                return {"configured": True, "available": True, "model": self.model, "reason": "OK"}
            return {
                "configured": True,
                "available": False,
                "model": self.model,
                "reason": f"HTTP_{resp.status_code}",
            }
        except httpx.HTTPError as exc:
            return {
                "configured": True,
                "available": False,
                "model": self.model,
                "reason": _sanitize_error_text(str(exc), self._api_key),
            }

    async def analyze(self, request: VisionAnalysisRequest) -> VisionRawResponse:
        if not self._api_key:
            raise ProviderAuthError("GEMINI_API_KEY is not configured")
        if not request.images:
            raise ValueError("At least one image is required")

        parts: list[dict[str, Any]] = [{"text": build_vision_prompt(request)}]
        for img in request.images:
            parts.append(
                {
                    "inline_data": {
                        "mime_type": img.mime_type,
                        "data": base64.b64encode(img.data).decode("ascii"),
                    }
                }
            )

        body = {
            "contents": [{"parts": parts}],
            "generationConfig": {
                "temperature": 0.1,
                "maxOutputTokens": 1200,
                "responseMimeType": "application/json",
            },
        }
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{self.model}:generateContent"
        headers = {"x-goog-api-key": self._api_key, "Content-Type": "application/json"}

        last_err: Exception | None = None
        for attempt in range(self._max_retries + 1):
            t0 = time.monotonic()
            try:
                async with httpx.AsyncClient(timeout=self._timeout, transport=self._transport) as client:
                    resp = await client.post(url, headers=headers, json=body)
            except asyncio.CancelledError:
                raise
            except httpx.TimeoutException as exc:
                last_err = ProviderTimeoutError(f"Gemini Vision timed out after {self._timeout}s")
                if attempt < self._max_retries:
                    await asyncio.sleep(_backoff_with_jitter(attempt, base=0.3))
                    continue
                raise last_err from exc
            except httpx.NetworkError as exc:
                safe_msg = _sanitize_error_text(str(exc), self._api_key)
                last_err = ProviderNetworkError(f"Gemini Vision network/DNS error: {safe_msg}")
                if attempt < self._max_retries:
                    await asyncio.sleep(_backoff_with_jitter(attempt, base=0.4))
                    continue
                raise last_err from exc
            except httpx.HTTPError as exc:
                safe_msg = _sanitize_error_text(str(exc), self._api_key)
                last_err = ProviderUnavailableError(f"Gemini Vision HTTP error: {safe_msg}")
                if attempt < self._max_retries:
                    await asyncio.sleep(_backoff_with_jitter(attempt, base=0.3))
                    continue
                raise last_err from exc

            latency_ms = round((time.monotonic() - t0) * 1000.0, 2)
            if resp.status_code in (401, 403):
                raise ProviderAuthError(
                    f"Gemini Vision authentication failed (HTTP {resp.status_code})",
                    http_status=resp.status_code,
                )
            if resp.status_code == 429:
                last_err = ProviderQuotaExceededError(
                    "Gemini Vision upstream quota/rate limit (HTTP 429)",
                    http_status=429,
                )
                if attempt < self._max_retries:
                    await asyncio.sleep(_backoff_with_jitter(attempt, base=0.5))
                    continue
                raise last_err
            if resp.status_code >= 500:
                last_err = ProviderUnavailableError(
                    f"Gemini Vision upstream error HTTP {resp.status_code}",
                    http_status=resp.status_code,
                )
                if attempt < self._max_retries:
                    await asyncio.sleep(_backoff_with_jitter(attempt, base=0.4))
                    continue
                raise last_err
            if resp.status_code >= 400:
                raise ProviderUnavailableError(
                    f"Gemini Vision rejected request (HTTP {resp.status_code})",
                    retryable=False,
                    http_status=resp.status_code,
                )

            try:
                data = resp.json()
                candidates = data.get("candidates") or []
                text = candidates[0]["content"]["parts"][0]["text"]
                model_version = str(data.get("modelVersion") or self.model)
            except (ValueError, KeyError, IndexError, TypeError) as exc:
                raise ProviderMalformedResponseError(f"Unexpected Gemini response envelope: {exc}") from exc

            payload = _extract_json_object(text)
            return VisionRawResponse(
                provider=self.name,
                model=self.model,
                model_version=model_version,
                payload=payload,
                latency_ms=latency_ms,
            )

        assert last_err is not None
        raise last_err


class OpenAICompatibleVisionProvider:
    """Optional configurable alternative vision provider (disabled unless configured)."""

    name = "alternative-vision"

    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        model: str,
        timeout_seconds: float = 20.0,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = (base_url or "").strip().rstrip("/")
        self._api_key = (api_key or "").strip()
        self.model = (model or "").strip()
        self._timeout = max(1.0, float(timeout_seconds))
        self._transport = transport

    async def analyze(self, request: VisionAnalysisRequest) -> VisionRawResponse:
        if not (self._base_url and self._api_key and self.model):
            raise ProviderUnavailableError("Alternative vision provider is not configured")

        content: list[dict[str, Any]] = [{"type": "text", "text": build_vision_prompt(request)}]
        for img in request.images:
            b64 = base64.b64encode(img.data).decode("ascii")
            content.append(
                {
                    "type": "image_url",
                    "image_url": {"url": f"data:{img.mime_type};base64,{b64}"},
                }
            )
        body = {
            "model": self.model,
            "messages": [{"role": "user", "content": content}],
            "temperature": 0.1,
            "response_format": {"type": "json_object"},
        }
        headers = {"Authorization": f"Bearer {self._api_key}", "Content-Type": "application/json"}
        t0 = time.monotonic()
        try:
            async with httpx.AsyncClient(timeout=self._timeout, transport=self._transport) as client:
                resp = await client.post(f"{self._base_url}/chat/completions", headers=headers, json=body)
        except httpx.TimeoutException as exc:
            raise ProviderTimeoutError(f"Alternative vision timed out after {self._timeout}s") from exc
        except httpx.HTTPError as exc:
            raise ProviderUnavailableError(f"Alternative vision HTTP error: {exc}") from exc

        latency_ms = round((time.monotonic() - t0) * 1000.0, 2)
        if resp.status_code == 429:
            raise ProviderQuotaExceededError("Alternative vision rate limit (HTTP 429)")
        if resp.status_code >= 400:
            raise ProviderUnavailableError(f"Alternative vision error HTTP {resp.status_code}")

        try:
            data = resp.json()
            text = data["choices"][0]["message"]["content"]
            model_version = str(data.get("model") or self.model)
        except (ValueError, KeyError, IndexError, TypeError) as exc:
            raise ProviderMalformedResponseError(f"Unexpected alternative provider response: {exc}") from exc

        return VisionRawResponse(
            provider=self.name,
            model=self.model,
            model_version=model_version,
            payload=_extract_json_object(text),
            latency_ms=latency_ms,
        )


class VisionProviderRouter:
    """Routes vision requests with rate limiting, circuit breaking, deduplication, and fallback."""

    def __init__(
        self,
        *,
        primary: VisionProvider,
        fallback: VisionProvider | None = None,
        rate_limiter: QuotaRateLimiter | None = None,
        circuit_breaker: CircuitBreaker | None = None,
        max_cache_entries: int = 128,
    ) -> None:
        self._primary = primary
        self._fallback = fallback
        self._limiter = rate_limiter or QuotaRateLimiter()
        self._breaker = circuit_breaker or CircuitBreaker()
        self._cache: dict[str, VisionRawResponse] = {}
        self._max_cache_entries = max(8, int(max_cache_entries))

    @staticmethod
    def dedup_key(req: VisionAnalysisRequest) -> str:
        hashes = ",".join(img.sha256 for img in req.images)
        return f"{req.instrument.value}:{req.timeframe.value}:{req.candle_close_ns}:{req.analysis_type.value}:{hashes}"

    async def analyze(self, req: VisionAnalysisRequest) -> tuple[VisionRawResponse, bool]:
        key = self.dedup_key(req)
        cached = self._cache.get(key)
        if cached is not None:
            return cached, True

        self._breaker.check()
        await self._limiter.acquire()

        try:
            res = await self._primary.analyze(req)
            self._breaker.record_success()
        except VisionProviderError as primary_err:
            self._breaker.record_failure()
            if self._fallback is not None:
                res = await self._fallback.analyze(req)
                self._breaker.record_success()
            else:
                raise primary_err

        if len(self._cache) >= self._max_cache_entries:
            oldest = next(iter(self._cache))
            self._cache.pop(oldest, None)
        self._cache[key] = res
        return res, False

    def health(self) -> dict[str, Any]:
        configured = bool(getattr(self._primary, "is_configured", lambda: True)())
        return {
            "primary_provider": self._primary.name,
            "primary_model": self._primary.model,
            "api_key_configured": configured,
            "gemini_configured": configured if self._primary.name == "gemini" else False,
            "fallback_configured": self._fallback is not None,
            "circuit_breaker": self._breaker.state(),
            "quota": self._limiter.stats(),
            "cache_entries": len(self._cache),
        }
