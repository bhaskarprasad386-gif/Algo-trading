"""Source-separated live Model IV lane over the isolated analytics service.

The refresh producer copies only the locked Shared Runner roster. The lane's
single background thread owns IPC; the solver runs exclusively in the separate
analytics service's child. Native scanner state and alert/order paths are never
mutated. One replaceable mailbox per stream and one in-flight request bound work.
"""
from __future__ import annotations

from app.market_data.shared_index_expiry import locked_option_expiry_type_allowed

from dataclasses import dataclass
from copy import deepcopy
from datetime import datetime, timezone
from math import isfinite
from os import geteuid
from threading import Event, Lock, Thread
from time import monotonic
from typing import Any
from pathlib import PurePosixPath

from app.market_data.shared_index_option_selection import LOCKED_OPTION_CONTRACT_COUNTS
from .engine import ScannerConfig, _expiry_years
from .iv_provenance import valid_native_iv
from app.analytics.forward_iv_research import reconcile_forward, AUTHORIZATION, MAX_AGE_NS
from .forward_observation import RollingRiskReversal, native_alignment

STREAMS = {"NIFTY_WEEKLY": ("NIFTY", "WEEKLY"), "BANKNIFTY_MONTHLY": ("BANKNIFTY", "MONTHLY")}
MODEL_SOURCE = "BLACK_SCHOLES_MODEL_IV"
ENGINE = "black-scholes-european-bisection-v1"


def _stamp(value, now_ns: int) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 0 < value <= now_ns


def _positive(value) -> bool:
    return isinstance(value, (float, int)) and not isinstance(value, bool) and isfinite(value) and value > 0


def _capture_digest(sample):
    value = getattr(sample, "native_iv_capture_digest", None)
    return value if isinstance(value, str) and len(value)==64 and all(c in "0123456789abcdef" for c in value) else None


def _identity(value) -> tuple[str, str, float, str, str]:
    return (str(value.underlying).upper(), str(value.expiry), float(value.strike),
            str(value.option_type).upper(), str(value.token or ""))


@dataclass(frozen=True)
class ModelRequest:
    stream: str
    roster: tuple
    key: tuple
    config: ScannerConfig
    now_ns: int
    spot_price: float
    spot_ns: int
    atm: float
    quotes_complete: bool
    contracts: tuple[dict, ...]
    display_rows: tuple[dict, ...]

    @property
    def pricing_key(self) -> tuple:
        # Native diagnostics can change without a new model pricing frame.
        return self.key[:-2]  # ignore research-depth and native-only revisions

    def payload(self) -> dict:
        payload = {"contracts": list(self.contracts), "risk_free_rate": self.config.risk_free_rate,
                   "dividend_yield": self.config.dividend_yield}
        # Called on the existing IPC worker, not the live refresh producer.
        # Common forward time uses the actual accepted spot reference clock.
        if self.quotes_complete:
            strikes = sorted({item[2] for item in self.roster})
            payload["forward_research"] = {
                "frame_ns": self.now_ns, "reference_ns": self.spot_ns,
                "spot": self.spot_price, "atm": self.atm,
                "years": _expiry_years(self.roster[0][1], datetime.fromtimestamp(self.spot_ns/1e9,tz=timezone.utc)),
                "strike_step": strikes[1]-strikes[0], "expected_contracts": len(self.roster),
                "roster": [{"strike": k, "option_type": side, "contract_id": token}
                           for _, _, k, side, token in self.roster]}
        return payload


def build_request(stream, config, universe, quotes, spot, now, now_ns, native_samples=()) -> ModelRequest:
    """Validate exact stream/roster and derive event-time ACT/365F premiums."""
    if STREAMS.get(stream) != (config.symbol, config.expiry_type):
        raise ValueError("unsupported model IV stream")
    if (universe is None or universe.underlying != config.symbol or not locked_option_expiry_type_allowed(config.symbol, universe.expiry_type)
            or now.tzinfo is None or _expiry_years(universe.expiry, now) is None):
        raise ValueError("selected expiry unavailable or closed")
    if not _positive(spot.price) or not _stamp(spot.timestamp_ns, now_ns):
        raise ValueError("invalid spot source observation")
    expected = LOCKED_OPTION_CONTRACT_COUNTS[config.symbol]
    if not _positive(universe.strike_step) or any(
        c.token is None or not str(c.token).strip() for c in universe.contracts
    ):
        raise ValueError("invalid option roster identity")
    roster = tuple(sorted((config.symbol, str(universe.expiry), float(c.strike),
                           str(c.option_type).upper(), str(c.token)) for c in universe.contracts))
    strikes = sorted({item[2] for item in roster})
    if (len(roster) != expected or len({item[4] for item in roster}) != expected
            or len({(item[2], item[3]) for item in roster}) != expected
            or len(strikes) * 2 != expected
            or any(not _positive(item[2]) or item[3] not in {"CE", "PE"} or not item[4] for item in roster)
            or any(abs((b-a)-float(universe.strike_step)) > 1e-8 for a, b in zip(strikes, strikes[1:]))):
        raise ValueError("incomplete or ambiguous locked option roster")
    active = set(roster)
    by_identity = {}
    for quote in quotes:
        identity = _identity(quote)
        if identity not in active or identity in by_identity:
            raise ValueError("foreign or duplicate option identity")
        by_identity[identity] = quote
    native = {}
    ambiguous_native = set()
    ambiguous_capture = set()
    for sample in native_samples:
        identity = _identity(sample)
        quote = by_identity.get(identity)
        # A broker comparison must be native AND refer to the exact quote
        # used for pricing; later observations from different frames cannot
        # displace a valid matching sample.
        if (identity not in active or quote is None
                or getattr(sample, "iv_input", None) != "BROKER_NATIVE"
                or sample.source_timestamp_ns != quote.timestamp_ns
                or not valid_native_iv(sample.iv, sample.iv_source, sample.iv_timestamp_ns, now_ns)):
            continue
        previous = native.get(identity)
        if previous is None or sample.iv_timestamp_ns > previous.iv_timestamp_ns:
            native[identity] = sample
            ambiguous_native.discard(identity)
            ambiguous_capture.discard(identity)
        elif sample.iv_timestamp_ns == previous.iv_timestamp_ns:
            if sample.iv != previous.iv:
                ambiguous_native.add(identity)
            if _capture_digest(sample) != _capture_digest(previous):
                ambiguous_capture.add(identity)
    atm = min(strikes, key=lambda strike: (abs(strike - spot.price), -strike))
    contracts, display, fingerprint, depth_fingerprint = [], [], [], []
    quote_count = 0
    for identity in roster:
        underlying, expiry, strike, side, token = identity
        quote = by_identity.get(identity)
        ts = getattr(quote, "timestamp_ns", None)
        valid_ts = _stamp(ts, now_ns)
        quote_count += int(valid_ts)
        bid, ask = getattr(quote, "bid", None), getattr(quote, "ask", None)
        # Deliberately no trade-price fallback: a crossed, wide or missing book
        # does not represent an executable two-sided model mark.
        premium = None
        if valid_ts and _positive(bid) and _positive(ask) and ask >= bid:
            mark = (bid + ask) / 2.0
            if isfinite(mark) and (ask-bid) / mark <= .08:
                premium = mark
        valuation_ns = max(ts, spot.timestamp_ns) if valid_ts else None
        years = _expiry_years(expiry, datetime.fromtimestamp(valuation_ns / 1e9, tz=timezone.utc)) if valuation_ns else None
        entry = {"underlying": underlying, "expiry": expiry, "strike": strike,
                 "option_type": side, "token": token, "source_timestamp_ns": ts if valid_ts else None,
                 "spot_timestamp_ns": spot.timestamp_ns, "valuation_timestamp_ns": valuation_ns,
                 "premium": premium, "model_iv": None, "model_status": "INVALID_MARK" if valid_ts else "MISSING_QUOTE",
                 "price_error": None, "broker_iv": None, "broker_iv_timestamp_ns": None,
                 "model_minus_broker_iv_points": None, "broker_iv_capture_digest": None}
        prior = native.get(identity)
        if prior is not None and valid_ts and identity not in ambiguous_native:
            entry["broker_iv"] = prior.iv
            entry["broker_iv_timestamp_ns"] = prior.iv_timestamp_ns
            if identity not in ambiguous_capture:
                entry["broker_iv_capture_digest"] = _capture_digest(prior)
        if premium is not None and years is not None:
            entry["model_status"] = "PENDING"
            contracts.append({"contract_id": token, "source_timestamp_ns": ts,
                              "option_type": side, "spot": float(spot.price), "strike": strike,
                              "years_to_expiry": years, "premium": premium,
                              "bid": float(bid), "ask": float(ask)})
        fingerprint.append((token, ts if valid_ts else None, premium))
        depth_fingerprint.append((bid,ask) if premium is not None else (None,None))
        display.append(entry)
    native_fingerprint = tuple((row["token"], row["broker_iv"], row["broker_iv_timestamp_ns"], row["broker_iv_capture_digest"]) for row in display)
    key = (roster, spot.timestamp_ns, float(spot.price), tuple(fingerprint),
           config.risk_free_rate, config.dividend_yield, tuple(depth_fingerprint), native_fingerprint)
    # A spot change during attachment must not silently choose an ATM near
    # the edge of an old roster. Wait for the shared roster's next handover.
    centered = atm == strikes[len(strikes)//2] == float(universe.atm_strike)
    return ModelRequest(stream, roster, key, config, now_ns, float(spot.price), spot.timestamp_ns,
                        atm, quote_count == expected and centered, tuple(contracts), tuple(display))


def _validate_result(request: ModelRequest, value: Any) -> dict[str, dict]:
    """Strictly reconcile every worker row with submitted identity and premium."""
    if (not isinstance(value, dict) or value.get("schema") != "analytics-model-iv-result-v1"
            or value.get("engine") != ENGINE or value.get("volatility_unit") != "annualized_decimal"
            or value.get("rate_convention") != "continuously_compounded"
            or value.get("dividend_yield_convention") != "continuous_yield"):
        raise ValueError("unexpected Model IV worker contract")
    results = value.get("results")
    if (not isinstance(results, list) or len(results) != len(request.contracts)
            or type(value.get("accepted")) is not int or value["accepted"] != len(results)):
        raise ValueError("incomplete Model IV result set")
    rows = {}
    succeeded = 0
    for row in results:
        if not isinstance(row, dict) or type(row.get("index")) is not int or not 0 <= row["index"] < len(results):
            raise ValueError("invalid Model IV result index")
        contract = request.contracts[row["index"]]
        token = contract["contract_id"]
        if (token in rows or row.get("contract_id") != token
                or type(row.get("source_timestamp_ns")) is not int or row["source_timestamp_ns"] != contract["source_timestamp_ns"]):
            raise ValueError("Model IV result identity mismatch")
        if row.get("status") == "invalid":
            rows[token] = {"model_status": "NO_SOLUTION"}
            continue
        iv, price, error, iterations = (row.get(k) for k in ("implied_volatility", "model_price", "absolute_price_error", "iterations"))
        if (row.get("status") != "ok" or row.get("option_type") != contract["option_type"]
                or not _positive(iv) or iv > 5 or not _positive(price)
                or isinstance(error, bool) or not isinstance(error, (int, float)) or not isfinite(error)
                or not 0 <= error <= 1e-6 or abs(price-contract["premium"]) > 1e-6
                or abs(abs(price-contract["premium"])-error) > 1e-8
                or type(iterations) is not int or not 1 <= iterations <= 160):
            raise ValueError("invalid Model IV numerical output")
        rows[token] = {"model_status": "VALID", "model_iv": round(iv*100, 6), "price_error": error,
                       "model_price": price, "iterations": iterations}
        succeeded += 1
    if (type(value.get("succeeded")) is not int or value["succeeded"] != succeeded
            or type(value.get("failed")) is not int or value["failed"] != len(results)-succeeded):
        raise ValueError("Model IV worker counts disagree")
    return rows


def _surface(request: ModelRequest, rows: list[dict], field: str, *, comparison_field: str | None = None) -> tuple[float | None, float | None, int]:
    by_key = {(row["strike"], row["option_type"]): row[field] for row in rows
              if row.get(field) is not None and (comparison_field is None or row.get(comparison_field) is not None)}
    strikes = sorted({item[2] for item in request.roster})
    atm_index = strikes.index(request.atm)
    call, put = by_key.get((request.atm, "CE")), by_key.get((request.atm, "PE"))
    if call is None or put is None:
        return None, None, 0
    spreads = []
    for offset in (0, 1, 2):
        if atm_index+offset >= len(strikes) or atm_index-offset < 0:
            continue
        ce = by_key.get((strikes[atm_index+offset], "CE"))
        pe = by_key.get((strikes[atm_index-offset], "PE"))
        if ce is not None and pe is not None:
            spreads.append(ce-pe)
    return (sum(spreads)/len(spreads) if len(spreads) >= 2 else None,
            call-put, len(spreads))


def _direction(value, config):
    return ("BULLISH" if value >= config.bullish_skew_threshold else
            "BEARISH" if value <= config.bearish_skew_threshold else None) if value is not None else None


class LiveModelIVLane:
    """Best-effort model analytics; no solver or IPC on the refresh producer."""
    def __init__(self, client=None, *, requested=True, configuration_reason=None, timeout_seconds=1.8):
        self.client = client
        self.requested = requested
        self.configured = client is not None and requested
        self.configuration_reason = configuration_reason
        self.timeout_seconds = timeout_seconds
        self._lock = Lock()
        self._wake = Event()
        self._stop = Event()
        self._thread = None
        self._generation = {key: 0 for key in STREAMS}
        self._pending = {}
        self._keys = {}
        self._rosters = {}
        self._atms = {}
        self._source_watermarks = {}
        self._baseline = {}
        self._forward_reference = {stream: RollingRiskReversal() for stream in STREAMS}
        self._results = {}
        # Bounded, process-local audit evidence only; never a readiness or
        # signal input. Retain the latest successful full result across new
        # frames and invalidations so a CALCULATING snapshot is not mistaken
        # for absence of any completed work on this stream.
        self._completion_evidence = {stream: {"completed": 0, "full_completed": 0,
            "last_full_result": None} for stream in STREAMS}
        # The refresh producer must never wait behind analytics/API work.
        # Per-stream deferred frames/invalidations are atomic dictionary writes
        # on CPython; only consumed under _lock. Latest work fences old data.
        self._deferred = {}
        self._retry_at = 0.0
        self._failure_streak = 0
        self._next_dispatch_at = 0.0
        self._stats = {"submitted": 0, "completed": 0, "superseded": 0, "failures": 0,
                       "refresh_contention_deferrals": 0, "transport_backoffs": 0}

    def start(self):
        if not self.configured:
            return
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            self._retry_at = self._next_dispatch_at = 0.0
            self._failure_streak = 0
            self._thread = Thread(target=self._run, name="iv-model-result-consumer", daemon=True)
            self._thread.start()

    def _invalidate_locked(self, stream, reason, *, keep_watermarks=False):
        self._generation[stream] += 1
        self._pending.pop(stream, None)
        self._keys.pop(stream, None)
        self._atms.pop(stream, None)
        if not keep_watermarks:
            self._rosters.pop(stream, None)
            self._source_watermarks.pop(stream, None)
        self._baseline.pop(stream, None)
        self._forward_reference[stream].reset()
        self._results[stream] = {"status": "WAITING", "reason": reason, "model_signal_ready": False, "metrics": []}

    @staticmethod
    def _source_stamps(request):
        stamps = {row["token"]: row["source_timestamp_ns"] for row in request.display_rows
                  if row["source_timestamp_ns"] is not None}
        stamps["__spot__"] = request.spot_ns
        return stamps

    def _drain_deferred_locked(self):
        for stream in STREAMS:
            deferred = self._deferred.pop(stream, None)
            if deferred is None:
                continue
            reason, keep_watermarks, request, sequence = deferred
            self._stats["refresh_contention_deferrals"] += 1
            # A contended *identical* frame need not re-solve or reset an
            # otherwise valid flip baseline. Explicit invalidation wins.
            duplicate = (reason == "MODEL_LANE_BUSY" and keep_watermarks
                         and request is not None and self._keys.get(stream) == request.key)
            if not duplicate:
                self._invalidate_locked(stream, reason, keep_watermarks=keep_watermarks)
            if sequence is not None:
                roster, stamps = sequence
                if self._rosters.get(stream) != roster:
                    self._rosters[stream] = roster
                    self._source_watermarks.pop(stream, None)
                watermarks = self._source_watermarks.setdefault(stream, {})
                for token, stamp in stamps.items():
                    watermarks[token] = max(stamp, watermarks.get(token, 0))
            if request is not None and not self._stop.is_set():
                self._admit_locked(stream, request)

    def invalidate(self, stream, reason):
        if not self.configured or stream not in STREAMS:
            return
        if not self._lock.acquire(blocking=False):
            self._deferred[stream] = (reason, False, None, None)
            self._wake.set()
            return
        try:
            self._drain_deferred_locked()
            self._invalidate_locked(stream, reason)
        finally:
            self._lock.release()

    def offer(self, stream, config, universe, quotes, spot, now, now_ns, native_samples=()):
        if not self.configured or self._stop.is_set() or stream not in STREAMS:
            return
        try:
            request = build_request(stream, config, universe, quotes, spot, now, now_ns, native_samples)
        except (ValueError, TypeError, AttributeError, OverflowError, OSError):
            self.invalidate(stream, "INVALID_MODEL_INPUT")
            return
        if not self._lock.acquire(blocking=False):
            # One replaceable deferred frame per stream, not a queue. Explicit
            # invalidation wins over the prior baseline even if a newer valid
            # frame arrives before the consumer can acquire the lock.
            preceding = self._deferred.get(stream)
            reason, keep = preceding[:2] if preceding is not None else ("MODEL_LANE_BUSY", True)
            sequence = preceding[3] if preceding is not None else None
            stamps = self._source_stamps(request)
            if sequence is not None:
                prev_roster, highwater = sequence
                if prev_roster != request.roster:
                    # A coalesced A->B->A transition must not recycle A's
                    # comparison or source baseline.
                    keep = False
                else:
                    if any(stamp < highwater.get(token, 0) for token, stamp in stamps.items()):
                        self._deferred[stream] = ("SOURCE_SEQUENCE_REGRESSION", keep, None, sequence)
                        self._wake.set()
                        return
                    stamps = {**highwater, **stamps}
            self._deferred[stream] = (reason, keep, request, (request.roster, stamps))
            self._wake.set()
            return
        try:
            self._drain_deferred_locked()
            if self._stop.is_set():
                return
            self._admit_locked(stream, request)
        finally:
            self._lock.release()

    def _admit_locked(self, stream, request):
        previous_roster = self._rosters.get(stream)
        if previous_roster != request.roster:
            self._baseline.pop(stream, None)
            self._forward_reference[stream].reset()
            self._source_watermarks.pop(stream, None)
        if self._atms.get(stream) != request.atm or not request.quotes_complete:
            self._baseline.pop(stream, None)
            self._forward_reference[stream].reset()
        watermarks = self._source_watermarks.setdefault(stream, {})
        stamps = self._source_stamps(request)
        if any(stamp < watermarks.get(token, 0) for token, stamp in stamps.items()):
            self._generation[stream] += 1
            self._pending.pop(stream, None)
            self._keys.pop(stream, None)
            self._baseline.pop(stream, None)
            self._forward_reference[stream].reset()
            self._results[stream] = {"status": "WAITING", "reason": "SOURCE_SEQUENCE_REGRESSION", "metrics": [], "model_signal_ready": False}
            return
        watermarks.update(stamps)
        current = self._results.get(stream, {})
        if self._keys.get(stream) == request.key and current.get("status") in {"CALCULATING", "LIVE", "PARTIAL", "NO_VALID_MARKS"}:
            return
        self._generation[stream] += 1
        generation = self._generation[stream]
        self._rosters[stream] = request.roster
        self._atms[stream] = request.atm
        self._keys[stream] = request.key
        if stream in self._pending:
            self._stats["superseded"] += 1
        # Old results may not authorize a signal for another source frame.
        self._results[stream] = {"status": "CALCULATING", "expiry": request.roster[0][1],
            "expected_contracts": len(request.roster), "model_signal_ready": False,
            "metrics": [], "spot_timestamp_ns": request.spot_ns, "atm_strike": request.atm}
        if not request.contracts:
            self._pending.pop(stream, None)
            self._baseline.pop(stream, None)
            self._forward_reference[stream].reset()
            self._results[stream] = {**self._results[stream], "status": "NO_VALID_MARKS", "metrics": list(request.display_rows)}
            return
        self._pending[stream] = (generation, request)
        self._wake.set()

    def _finish(self, generation, request, value=None, reason=None):
        try:
            validated = _validate_result(request, value) if reason is None else None
        except (ValueError, TypeError, OverflowError):
            validated, reason = None, "INVALID_WORKER_RESULT"
        if reason is None:
            metrics = []
            for item in request.display_rows:
                row = {**item, **validated.get(item["token"], {})}
                if row["model_iv"] is not None and row["broker_iv"] is not None:
                    row["model_minus_broker_iv_points"] = round(row["model_iv"] - row["broker_iv"], 4)
                # Preserve historical raw comparison fields. Independent REST
                # response clock is NOT an exchange IV observation time.
                capture, source = row["broker_iv_timestamp_ns"], row["source_timestamp_ns"]
                if capture is not None and source is not None:
                    row["native_iv_capture_age_ms"] = (request.now_ns-capture)/1e6
                    row["native_iv_capture_minus_quote_ms"] = (capture-source)/1e6
                    row["native_iv_quote_clock_status"] = (
                        "RESPONSE_CLOCK_NEAR_QUOTE" if request.now_ns-capture<=MAX_AGE_NS
                        and request.now_ns-source<=MAX_AGE_NS and abs(capture-source)<=MAX_AGE_NS
                        else "DISTANT_RESPONSE_OR_QUOTE_CLOCK")
                else:
                    row["native_iv_capture_age_ms"] = row["native_iv_capture_minus_quote_ms"] = None
                    row["native_iv_quote_clock_status"] = "UNAVAILABLE"
                metrics.append(row)
            model_skew, atm_diff, pairs = _surface(request, metrics, "model_iv")
            # Compare only the *same* matched pairs, not two independently
            # selected surfaces with missing contracts on different strikes.
            broker_skew, _, broker_pairs = _surface(request, metrics, "broker_iv", comparison_field="model_iv")
            comparable_model_skew, _, _ = _surface(request, metrics, "model_iv", comparison_field="broker_iv")
            signal_ready = request.quotes_complete and model_skew is not None and atm_diff is not None
            model_direction = _direction(model_skew, request.config) if signal_ready else None
            comparison_direction = _direction(comparable_model_skew, request.config)
            native_direction = _direction(broker_skew, request.config)
            # Reconcile optional worker output independently. No new solve,
            # transport or authorization on the refresh thread.
            try:
                forward = reconcile_forward(request.payload(), value.get("forward_research"))
                native_alignment(forward, metrics, request.now_ns)
            except (ArithmeticError, TypeError, ValueError, KeyError, AttributeError):
                forward = {"authorization": AUTHORIZATION, "status": "RESEARCH_RESULT_INVALID"}
        with self._lock:
            self._drain_deferred_locked()
            stream = request.stream
            if self._stop.is_set() or self._generation[stream] != generation:
                self._stats["superseded"] += 1
                return reason
            if reason is not None:
                self._stats["failures"] += 1
                self._baseline.pop(stream, None)
                self._forward_reference[stream].reset()
                self._results[stream] = {**self._results[stream], "status": "UNAVAILABLE",
                    "reason": reason, "model_signal_ready": False, "metrics": []}
                return reason
            prior = self._baseline.get(stream)
            flip_direction = None
            baseline_identity = (request.roster, request.atm, request.config.risk_free_rate,
                                 request.config.dividend_yield)
            if signal_ready:
                gap = request.config.min_flip_gap_iv_points
                if prior is not None and prior[0] == baseline_identity and prior[1] != request.pricing_key:
                    previous = prior[2]
                    flip_direction = "BULLISH" if previous <= -gap and atm_diff >= gap else "BEARISH" if previous >= gap and atm_diff <= -gap else None
                self._baseline[stream] = (baseline_identity, request.pricing_key, atm_diff)
            else:
                self._baseline.pop(stream, None)
            count = sum(row["model_iv"] is not None for row in metrics)
            agreement = "UNAVAILABLE"
            if signal_ready and broker_skew is not None:
                agreement = ("AGREE" if comparison_direction == native_direction and comparison_direction is not None
                             else "BOTH_NEUTRAL" if comparison_direction is None and native_direction is None
                             else "MIXED")
            # Only the generation-qualified completion can train the reference.
            # Constant-size (<=60 buckets), no filesystem/database access.
            try:
                forward["rolling_rr"] = self._forward_reference[stream].observe(forward, baseline_identity)
            except (ArithmeticError, TypeError, ValueError, OSError):
                self._forward_reference[stream].reset()
                forward = {"authorization": AUTHORIZATION, "status": "RESEARCH_RESULT_INVALID"}
            self._results[stream] = {
                "forward_research": forward,
                "status": "LIVE" if count == len(request.roster) else "PARTIAL" if count else "NO_VALID_MARKS",
                "expiry": request.roster[0][1], "expected_contracts": len(request.roster),
                "valid_contracts": count, "quotes_complete": request.quotes_complete, "model_signal_ready": signal_ready,
                "source_frame_ns": request.now_ns, "spot_timestamp_ns": request.spot_ns,
                "atm_strike": request.atm, "model_skew_points": round(model_skew, 4) if model_skew is not None else None,
                "model_skew_direction": model_direction, "model_flip_direction": flip_direction,
                "atm_iv_difference_points": round(atm_diff, 4) if atm_diff is not None else None,
                "matched_pairs": pairs, "broker_matched_pairs": broker_pairs,
                "broker_skew_points": round(broker_skew, 4) if broker_skew is not None else None,
                "comparison_model_skew_points": round(comparable_model_skew, 4) if comparable_model_skew is not None else None,
                "source_agreement": agreement, "metrics": metrics,
                "native_iv_clock_summary": {
                    "basis":"REST_RESPONSE_CLOCK_NOT_EXCHANGE_IV_TIME",
                    "near_quote_count":sum(r["native_iv_quote_clock_status"]=="RESPONSE_CLOCK_NEAR_QUOTE" for r in metrics),
                    "distant_clock_count":sum(r["native_iv_quote_clock_status"]=="DISTANT_RESPONSE_OR_QUOTE_CLOCK" for r in metrics),
                },
                "risk_free_rate": request.config.risk_free_rate, "dividend_yield": request.config.dividend_yield,
            }
            self._stats["completed"] += 1
            evidence = self._completion_evidence[stream]
            evidence["completed"] += 1
            if count == len(request.roster) and signal_ready:
                evidence["full_completed"] += 1
                evidence["last_full_result"] = {
                    "source_frame_ns": request.now_ns, "spot_timestamp_ns": request.spot_ns,
                    "expiry": request.roster[0][1], "atm_strike": request.atm,
                    "valid_contracts": count, "expected_contracts": len(request.roster),
                }

    def _record_outcome(self, reason):
        with self._lock:
            if reason is None:
                self._failure_streak = 0
                self._retry_at = 0.0
            else:
                self._baseline.clear()
                for reference in self._forward_reference.values():
                    reference.reset()
                # Both streams share this transport. A terminal transport/job
                # failure revokes previously published model readiness for the
                # other stream too, even if that stream's quotes did not change.
                # Preserve pending work and source watermarks; only invalidate
                # finished outputs so the next identical valid frame can retry.
                for stream, row in tuple(self._results.items()):
                    if row.get("status") in {"LIVE", "PARTIAL", "NO_VALID_MARKS"}:
                        self._keys.pop(stream, None)
                        self._results[stream] = {
                            **row, "status": "UNAVAILABLE",
                            "reason": "SHARED_ANALYTICS_FAILURE",
                            "model_signal_ready": False, "metrics": [],
                            "valid_contracts": 0, "matched_pairs": 0,
                            "broker_matched_pairs": 0,
                            "model_skew_points": None, "model_skew_direction": None,
                            "model_flip_direction": None, "atm_iv_difference_points": None,
                            "broker_skew_points": None, "comparison_model_skew_points": None,
                            "source_agreement": "UNAVAILABLE",
                            "forward_research": {"authorization": AUTHORIZATION, "status": "SHARED_ANALYTICS_FAILURE"},
                            "native_iv_clock_summary": None,
                        }
                self._failure_streak = min(self._failure_streak + 1, 6)
                # One global breaker because both streams share one service.
                # 0.5, 1, 2, 4, 8, 16s; monotonic, not a quote-age gate.
                self._retry_at = monotonic() + min(16.0, .5 * 2 ** (self._failure_streak - 1))
                self._stats["transport_backoffs"] += 1

    def _run(self):
        while not self._stop.is_set():
            with self._lock:
                self._drain_deferred_locked()
                delay = max(self._retry_at, self._next_dispatch_at) - monotonic()
                if delay <= 0 and self._pending:
                    stream = next(iter(self._pending))
                    generation, request = self._pending.pop(stream)
                else:
                    request = None
                    self._wake.clear()
            if request is None:
                if delay > 0:
                    self._stop.wait(min(.2, delay))
                else:
                    self._wake.wait(.2)
                continue
            reason = None
            try:
                self._next_dispatch_at = monotonic() + .25
                job_id = self.client.submit_with_result(request.payload())
                if not job_id:
                    reason = self._finish(generation, request, reason="ANALYTICS_ADMISSION_UNAVAILABLE")
                else:
                    with self._lock:
                        self._stats["submitted"] += 1
                    deadline = monotonic() + self.timeout_seconds
                    response = None
                    while not self._stop.is_set() and monotonic() < deadline:
                        # Superseded frames still own the accepted job until its
                        # terminal response or timeout. Do not orphan jobs on
                        # every tick; generation checks fence their publication.
                        response = self.client.request_result(job_id, timeout_seconds=.2)
                        if response and response.get("status") in {"READY", "FAILED", "REJECTED"}:
                            break
                        self._stop.wait(.075)
                    if response and response.get("status") == "READY":
                        reason = self._finish(generation, request, response.get("value"))
                    else:
                        status = response.get("status") if isinstance(response, dict) else None
                        failure_reason = {"FAILED": "ANALYTICS_JOB_FAILED", "REJECTED": "ANALYTICS_JOB_REJECTED"}.get(
                            status, "ANALYTICS_RESULT_TIMEOUT")
                        reason = self._finish(generation, request, reason=failure_reason)
            except Exception:
                reason = self._finish(generation, request, reason="ANALYTICS_TRANSPORT_ERROR")
            if not self._stop.is_set():
                self._record_outcome(reason)

    def stop(self):
        self._stop.set()
        self._wake.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=1.0)
            if thread.is_alive():
                raise RuntimeError("model IV IPC worker did not stop")
        with self._lock:
            self._thread = None
        for stream in STREAMS:
            self.invalidate(stream, "RUNTIME_STOPPED")

    def snapshot(self, *, compact=False):
        status = "DISABLED" if not self.requested else "CONFIG_REQUIRED" if not self.configured else "RUNNING" if self._thread and self._thread.is_alive() else "STOPPED"
        waiting = {"status": "WAITING", "metrics": [], "model_signal_ready": False}
        if self._lock.acquire(blocking=False):
            try:
                self._drain_deferred_locked()
                chains = {stream: dict(self._results.get(stream, waiting)) for stream in STREAMS}
                stats = dict(self._stats)
                completion_evidence = {stream: {**row, "last_full_result":
                    dict(row["last_full_result"]) if row["last_full_result"] is not None else None}
                    for stream, row in self._completion_evidence.items()}
                retry = max(0.0, self._retry_at - monotonic())
            finally:
                self._lock.release()
        else:
            # Readiness and API callers must not wait or show stale signals
            # while publication is busy. No native refresh dependency.
            chains = {stream: {**waiting, "reason": "MODEL_LANE_BUSY"} for stream in STREAMS}
            stats = dict(self._stats)
            completion_evidence = None  # audit snapshot unavailable under contention
            retry = max(0.0, self._retry_at - monotonic())
        for stream, row in chains.items():
            if stream in self._deferred:
                row.clear()
                row.update(waiting, reason="MODEL_LANE_BUSY")
            if retry and row.get("status") == "CALCULATING":
                row.update(status="BACKOFF", reason="ANALYTICS_RETRY_BACKOFF")
            # Even if the retry clock was sampled concurrently with a
            # publication, never render a model-ready chain during backoff.
            if retry and row.get("model_signal_ready"):
                row.update(status="BACKOFF", reason="ANALYTICS_RETRY_BACKOFF",
                           model_signal_ready=False, model_skew_direction=None,
                           model_flip_direction=None)
            if retry and "forward_research" in row:
                row["forward_research"] = {"authorization": AUTHORIZATION, "status": "ANALYTICS_RETRY_BACKOFF"}
            if isinstance(row.get("forward_research"), dict):
                row["forward_research"] = deepcopy({k:v for k,v in row["forward_research"].items()
                                                       if not compact or k!="wing_rows"})
            if compact:
                row.pop("metrics", None)
            else:
                row["metrics"] = [dict(item) for item in row.get("metrics", ())]
        return {"status": status, "requested": self.requested, "configured": self.configured,
            "reason": self.configuration_reason, "source": MODEL_SOURCE, "engine": ENGINE,
            "unit": "PERCENT", "mark_policy": "VALID_BID_ASK_MIDPOINT_ONLY",
            "time_convention": "ACT_365F_TO_15_30_IST_AT_SOURCE_FRAME",
            "authorizes_alerts": False, "orders_enabled": False, "chains": chains,
            "completion_evidence": completion_evidence,
            "completion_evidence_scope": "PROCESS_LIFETIME_HISTORICAL_NOT_CURRENT_READINESS",
            "circuit_state": "NOT_CONFIGURED" if not self.configured else "BACKOFF" if retry else "AVAILABLE", "retry_after_seconds": round(retry, 3),
            **stats}


def configured_model_iv_lane(settings) -> LiveModelIVLane:
    """Do not substitute an in-process solver when isolation is not configured."""
    if not settings.IV_MODEL_IV_ENABLED:
        return LiveModelIVLane(requested=False, configuration_reason="DISABLED_BY_CONFIG")
    uid = settings.IV_MODEL_IV_SERVER_UID
    path = str(settings.IV_MODEL_IV_SOCKET_PATH).strip()
    if type(uid) is not int or uid <= 0 or uid == geteuid() or not path.startswith("/") or PurePosixPath(path).as_posix() != path or ".." in PurePosixPath(path).parts:
        return LiveModelIVLane(configuration_reason="DEDICATED_ANALYTICS_SERVICE_UID_AND_SOCKET_REQUIRED")
    try:
        from app.analytics.unix_ipc import UnixAnalyticsClient
        return LiveModelIVLane(UnixAnalyticsClient(path, expected_server_uid=uid))
    except (RuntimeError, ValueError, OSError):
        return LiveModelIVLane(configuration_reason="ISOLATED_IPC_NOT_SUPPORTED")
