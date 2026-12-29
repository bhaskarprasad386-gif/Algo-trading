"""Causal, observation-only option microstructure and OI magnitude research.

Consumes the existing raw option roster on the advisory worker. No broker I/O,
exchange OI-clock inference, IV mark substitution, or signal/order authority.
Sampling cadence is the observed regular IV refresh, not every exchange tick.
"""
from __future__ import annotations

from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import date
from itertools import islice
from math import ceil, floor, isfinite
from statistics import median
from typing import Iterable

NS = 1_000_000_000
MINUTE = 60 * NS
BOOK_GAP_NS = 5 * NS  # existing 5s quote-age quality scale; advisory only
OI_GAP_NS = MINUTE    # existing OI observation coverage scale
VOLUME_REF_MIN = 12   # 12 disjoint observed ~10s reference intervals
OI_REF_MIN = 6        # 6 disjoint same-direction observed ~5m intervals
REFERENCE_PERCENTILE = .90  # research comparison, not an authorized threshold
AUTHORIZATION = "OBSERVATION_ONLY"


def _number(value, *, positive=False):
    if type(value) not in (int, float):
        return None
    try:
        value = float(value)
    except OverflowError:
        return None
    if not isfinite(value) or (positive and value <= 0):
        return None
    return value


def _quantity(value):
    return value if type(value) is int and 0 <= value <= 2**63-1 else None


def _percentile(values):
    ordered = sorted(values)
    return ordered[max(0, ceil(len(ordered)*REFERENCE_PERCENTILE)-1)]


def book_observation(bid, ask, bid_qty, ask_qty) -> dict:
    """Validated top-of-book pressure; prices remain independent of IV mark."""
    bid, ask = _number(bid, positive=True), _number(ask, positive=True)
    bq, aq = _number(bid_qty, positive=True), _number(ask_qty, positive=True)
    base = {"status": "INVALID_DEPTH", "midpoint": None,
            "microprice": None, "obi": None, "spread_bps": None,
            "microprice_offset_bps": None}
    if bid is None or ask is None or ask <= bid:
        return base
    middle = bid/2 + ask/2
    spread_bps = (ask-bid)/middle*10_000
    base.update(midpoint=middle, spread_bps=spread_bps)
    if bq is None or aq is None:
        return {**base, "status": "MISSING_OR_ONE_SIDED_QUANTITY"}
    # Match the existing mark's maximum spread quality convention. No new
    # authorization gate is introduced, and LTP never substitutes for depth.
    if spread_bps > 800:
        return {**base, "status": "WIDE_BOOK"}
    scale = max(bq, aq)
    weight = (bq/scale) / ((bq/scale)+(aq/scale))
    micro = bid+(ask-bid)*weight
    return {**base, "status": "VALID", "microprice": micro,
            "obi": 2*weight-1, "microprice_offset_bps": (micro-middle)/middle*10_000}


@dataclass(frozen=True, slots=True)
class _QuotePoint:
    source_ns: int
    fingerprint: tuple
    premium: float | None
    volume: int | None
    book: dict

    @classmethod
    def from_row(cls, row):
        prices = tuple(_number(getattr(row, name, None)) for name in ("bid", "ask", "bid_qty", "ask_qty"))
        premium = _number(getattr(row, "ltp", None), positive=True)
        depth_verified = getattr(row, "depth_same_level_verified", False) is True
        counter_verified = getattr(row, "day_volume_counter_verified", False) is True
        volume = _quantity(getattr(row, "volume", None)) if counter_verified else None
        book = book_observation(*prices) if depth_verified else {
            "status": "UNVERIFIED_SAME_LEVEL_DEPTH", "microprice": None, "obi": None}
        return cls(row.source_timestamp_ns, (*prices, premium, volume, depth_verified, counter_verified),
                   premium, volume, book)


@dataclass(frozen=True, slots=True)
class _VolumeSegment:
    start_ns: int
    end_ns: int
    volume_rate: float
    proxy_rate: float | None


def _volume_metrics(points: list[_QuotePoint]) -> dict | None:
    if len(points) < 2 or any(point.volume is None for point in points):
        return None
    increments = [b.volume-a.volume for a, b in zip(points, points[1:])]
    if any(x < 0 for x in increments):
        return None
    seconds = (points[-1].source_ns-points[0].source_ns)/NS
    if seconds <= 0:
        return None
    delta = sum(increments)
    proxy = None
    if all(change == 0 or b.premium is not None for change, b in zip(increments, points[1:])):
        try:
            proxy = sum(change*b.premium for change, b in zip(increments, points[1:]) if change)
        except OverflowError:
            proxy = None
        if proxy is not None and not isfinite(proxy):
            proxy = None
    return {"observed_volume_change": delta, "observed_volume_rate_per_second": delta/seconds,
            "elapsed_seconds": seconds, "baseline_source_ns": points[0].source_ns,
            "premium_activity_proxy": proxy,
            "premium_activity_proxy_rate": proxy/seconds if proxy is not None else None,
            "volume_units": "PROVIDER_UNVERIFIED", "volume_basis": "VERIFIED_RAW_DAY_COUNTER_MONOTONE_OBSERVATIONS",
            "turnover_inr": None,
            "turnover_status": "UNVERIFIED_VOLUME_UNITS_AND_EXECUTION_PRICES"}


@dataclass
class _QuoteSeries:
    points: deque = field(default_factory=lambda: deque(maxlen=128))
    references: deque = field(default_factory=lambda: deque(maxlen=60))
    reference_anchor_ns: int | None = None
    last_conflict_ns: int | None = None
    conflicts: int = 0

    def observe(self, point: _QuotePoint) -> str:
        if self.points:
            last = self.points[-1]
            if point.source_ns < last.source_ns:
                return "OUT_OF_ORDER"
            if point.source_ns == last.source_ns:
                if point.fingerprint != last.fingerprint:
                    self.last_conflict_ns = point.source_ns
                    self.conflicts += 1
                    self.reference_anchor_ns = None
                    # A same-clock contradiction invalidates any segment whose
                    # endpoint used that observation, even if already cached.
                    self.references = deque((ref for ref in self.references
                                             if ref.end_ns < point.source_ns), maxlen=60)
                return ("CONFLICTING_TIMESTAMP" if self.last_conflict_ns == point.source_ns
                        else "REPEATED_QUOTE")
            if (point.source_ns-last.source_ns > BOOK_GAP_NS
                    or point.volume is None or last.volume is None
                    or point.volume < last.volume):
                # Reset the reference anchor; never count a counter reset,
                # missing interval or unsampled gap as zero/extra turnover.
                self.reference_anchor_ns = None
        self.points.append(point)
        while self.points and point.source_ns-self.points[0].source_ns > 60*NS:
            self.points.popleft()
        if point.volume is not None:
            if self.reference_anchor_ns is None:
                self.reference_anchor_ns = point.source_ns
            elif point.source_ns-self.reference_anchor_ns >= 10*NS:
                segment = [p for p in self.points if p.source_ns >= self.reference_anchor_ns]
                metrics = (self._covered(segment, self.reference_anchor_ns)
                           and _volume_metrics(segment))
                if metrics and 10 <= metrics["elapsed_seconds"] <= 15:
                    self.references.append(_VolumeSegment(
                        segment[0].source_ns, point.source_ns,
                        metrics["observed_volume_rate_per_second"], metrics["premium_activity_proxy_rate"]))
                self.reference_anchor_ns = point.source_ns
        return "OBSERVED"

    def _covered(self, points, anchor):
        return bool(len(points) >= 2 and points[0].source_ns == anchor
                    and not any(b.source_ns-a.source_ns > BOOK_GAP_NS for a, b in zip(points, points[1:]))
                    and (self.last_conflict_ns is None or self.last_conflict_ns < anchor))

    def _window(self, seconds):
        if not self.points:
            return [], None
        cutoff = self.points[-1].source_ns-seconds*NS
        points = list(self.points)
        index = next((i for i in range(len(points)-1, -1, -1)
                      if points[i].source_ns <= cutoff), None)
        if index is None or cutoff-points[index].source_ns > BOOK_GAP_NS:
            return [], cutoff
        points = points[index:]
        if not self._covered(points, points[0].source_ns):
            return [], cutoff
        return points, cutoff

    def pressure(self, seconds):
        points, cutoff = self._window(seconds)
        unavailable = {"status": "INSUFFICIENT_DISTINCT_DEPTH_COVERAGE",
                       "time_weighted_obi": None, "positive_pressure_fraction": None,
                       "negative_pressure_fraction": None}
        if not points or any(p.book["status"] != "VALID" for p in points):
            return unavailable
        # Left-continuous held-depth approximation on observed source time.
        # Repeated quote snapshots add neither an observation nor a fake trade.
        weighted = positive = negative = 0
        for a,b in zip(points, points[1:]):
            elapsed = b.source_ns-max(a.source_ns, cutoff)
            obi = a.book["obi"]
            weighted += elapsed*obi
            positive += elapsed if obi > 0 else 0
            negative += elapsed if obi < 0 else 0
        duration = seconds*NS
        return {"status": "OBSERVED", "time_weighted_obi": weighted/duration,
                "positive_pressure_fraction": positive/duration,
                "negative_pressure_fraction": negative/duration,
                "distinct_quotes": len(points), "window_end_source_ns": points[-1].source_ns,
                "basis": "HELD_QUOTED_DEPTH_NOT_EXECUTED_FLOW"}

    def activity(self):
        points, _ = self._window(10)
        metrics = _volume_metrics(points)
        if metrics is None:
            return {"status": "INSUFFICIENT_MONOTONE_VOLUME_COVERAGE", "turnover_inr": None}
        # Entire reference interval must predate the candidate's earliest
        # source observation, so no current-window data can train its floor.
        refs = [ref for ref in self.references if ref.end_ns <= metrics["baseline_source_ns"]]
        output = {**metrics, "reference_count": len(refs), "authorization": AUTHORIZATION,
                  "reference_status": "WARMING", "volume_rate_ratio": None,
                  "reference_rate_p90": None, "reference_proxy_rate_p90": None}
        if len(refs) < VOLUME_REF_MIN:
            return {"status": "OBSERVED", **output}
        rates = [ref.volume_rate for ref in refs]
        mid = median(rates)
        proxies = [ref.proxy_rate for ref in refs if ref.proxy_rate is not None]
        floor = _percentile(rates)
        proxy_floor = _percentile(proxies) if len(proxies) >= VOLUME_REF_MIN else None
        ratio = metrics["observed_volume_rate_per_second"]/mid if mid > 0 else None
        output.update(volume_rate_ratio=ratio, reference_rate_p90=floor,
                      reference_proxy_rate_p90=proxy_floor,
                      reference_interval_end_ns=refs[-1].end_ns)
        if floor <= 0 or proxy_floor is None or proxy_floor <= 0 or ratio is None:
            output["reference_status"] = "INSUFFICIENT_NONZERO_REFERENCE"
        elif metrics["premium_activity_proxy_rate"] is None:
            output["reference_status"] = "PREMIUM_PROXY_UNAVAILABLE"
        else:
            output["reference_status"] = (
                "ABOVE_BOTH_RESEARCH_FLOORS"
                if metrics["observed_volume_rate_per_second"] > floor
                and metrics["premium_activity_proxy_rate"] > proxy_floor
                else "WITHIN_RESEARCH_REFERENCE")
        return {"status": "OBSERVED", **output}

    def snapshot(self, now_ns, observation_status):
        point = self.points[-1]
        current_valid = (observation_status not in {"OUT_OF_ORDER", "CONFLICTING_TIMESTAMP"}
                         and now_ns-point.source_ns <= BOOK_GAP_NS
                         and self.last_conflict_ns != point.source_ns)
        status = ("STALE_QUOTE" if now_ns-point.source_ns > BOOK_GAP_NS else observation_status)
        if not current_valid:
            return {"status": status, "source_timestamp_ns": point.source_ns, "book": None,
                    "pressure": {}, "volume_activity_10s": {"status": "UNAVAILABLE", "turnover_inr": None},
                    "quote_timestamp_conflicts": self.conflicts}
        return {"status": status, "source_timestamp_ns": point.source_ns,
                "quote_age_ms": (now_ns-point.source_ns)/1e6,
                "book": point.book, "pressure": {f"{s}s": self.pressure(s) for s in (5,15,30)},
                "volume_activity_10s": self.activity(), "quote_timestamp_conflicts": self.conflicts}


@dataclass(frozen=True, slots=True)
class _OIReference:
    end_ns: int
    direction: int
    absolute_rate: float
    relative_rate: float


@dataclass
class _OISeries:
    last_ns: int | None = None
    anchor: tuple[int, int] | None = None
    continuous_since_ns: int | None = None
    references: deque = field(default_factory=lambda: deque(maxlen=24))

    def observe(self, item):
        stamp, value = item.get("oi_observed_at_ns"), _quantity(item.get("current_oi"))
        if (item.get("observation_status") in {"CONFLICTING_TIMESTAMP", "OUT_OF_ORDER"}
                or type(stamp) is not int or value is None):
            self.anchor = self.continuous_since_ns = self.last_ns = None
            if item.get("observation_status") == "CONFLICTING_TIMESTAMP" and type(stamp) is int:
                self.references = deque((ref for ref in self.references if ref.end_ns < stamp), maxlen=24)
            return
        if self.last_ns == stamp:
            return
        if self.last_ns is None or not 0 < stamp-self.last_ns <= OI_GAP_NS:
            self.anchor, self.continuous_since_ns = (stamp, value), stamp
        self.last_ns = stamp
        if self.anchor is None:
            self.anchor, self.continuous_since_ns = (stamp, value), stamp
        anchor_ns, anchor_value = self.anchor
        elapsed_minutes = (stamp-anchor_ns)/MINUTE
        if elapsed_minutes >= 5:
            delta = value-anchor_value
            if 5 <= elapsed_minutes <= 6 and delta and anchor_value > 0:
                self.references.append(_OIReference(stamp, 1 if delta > 0 else -1,
                    abs(delta)/elapsed_minutes, 100*abs(delta)/anchor_value/elapsed_minutes))
            self.anchor = (stamp, value)

    def magnitude(self, item):
        window = item.get("windows", {}).get("5m", {})
        delta = window.get("change")
        elapsed = window.get("elapsed_minutes")
        baseline_ns = window.get("baseline_observed_at_ns")
        output = {"authorization": AUTHORIZATION, "status": "INSUFFICIENT_OBSERVED_OI",
                  "reference_count": 0, "observed_absolute_rate": None,
                  "oi_units": "PROVIDER_QUANTITY_UNVERIFIED",
                  "oi_timestamp_provenance": "QUOTE_CARRIED_NOT_EXCHANGE_OI_CLOCK",
                  "observed_relative_rate_pct_per_minute": None,
                  "reference_absolute_rate_p90": None, "reference_relative_rate_p90": None}
        if (type(delta) is not int or _number(elapsed, positive=True) is None
                or type(baseline_ns) is not int or self.continuous_since_ns is None
                or baseline_ns < self.continuous_since_ns):
            return output
        baseline_oi = item["current_oi"]-delta
        absolute = abs(delta)/elapsed
        relative = 100*abs(delta)/baseline_oi/elapsed if baseline_oi > 0 else None
        output.update(observed_absolute_rate=absolute, observed_relative_rate_pct_per_minute=relative,
                      direction="BUILDUP" if delta > 0 else "UNWINDING" if delta < 0 else "UNCHANGED",
                      reference_status="WARMING")
        if delta == 0:
            return {**output, "status": "NO_OBSERVED_CHANGE"}
        if relative is None:
            return {**output, "status": "ZERO_OI_BASELINE"}
        refs = [r for r in self.references if r.end_ns <= baseline_ns and r.direction == (1 if delta > 0 else -1)]
        output["reference_count"] = len(refs)
        if len(refs) < OI_REF_MIN:
            return {**output, "status": "WARMING"}
        absolute_floor = _percentile([r.absolute_rate for r in refs])
        relative_floor = _percentile([r.relative_rate for r in refs])
        output.update(reference_status="READY", reference_absolute_rate_p90=absolute_floor,
                      reference_relative_rate_p90=relative_floor,
                      reference_interval_end_ns=refs[-1].end_ns)
        return {**output, "status": "ABOVE_BOTH_RESEARCH_FLOORS"
                if absolute > absolute_floor and relative > relative_floor else "WITHIN_RESEARCH_REFERENCE"}


class QuantObservation:
    """Bounded current-roster research state, intentionally not checkpointed."""

    def __init__(self):
        self._day = {}
        self._quotes = {}
        self._oi = {}

    def reset(self, symbol):
        self._day.pop(symbol, None)
        self._quotes.pop(symbol, None)
        self._oi.pop(symbol, None)

    def observe(self, symbol: str, rows: Iterable, oi_result: dict, *, window, now_ns: int,
                gap: bool = False) -> dict:
        base = {"authorization": AUTHORIZATION, "reference_policy": "CAUSAL_DISJOINT_P90_RESEARCH",
                "sampling": "REGULAR_IV_REFRESH_OBSERVATIONS", "contracts": []}
        if (symbol not in {"NIFTY", "BANKNIFTY"} or window is None
                or not window[1] <= now_ns < window[2]):
            return {**base, "status": "OUTSIDE_SESSION"}
        day = window[0]
        if gap or self._day.get(symbol) != day:
            self.reset(symbol)
            self._day[symbol] = day
        quote_states = self._quotes.setdefault(symbol, {})
        oi_states = self._oi.setdefault(symbol, {})
        def identity(row):
            strike = _number(row.strike, positive=True)
            token = row.token
            if (not isinstance(token, str) or not 0 < len(token) <= 128
                    or row.underlying != symbol or row.option_type not in {"CE","PE"}
                    or strike is None or not isinstance(row.expiry, str)
                    or date.fromisoformat(row.expiry).isoformat() != row.expiry or row.expiry < day):
                raise ValueError("invalid option identity")
            return token, symbol, row.expiry, strike, row.option_type
        rows = tuple(islice(rows, 65))
        if len(rows) > 64:
            self.reset(symbol)
            return {**base, "status": "ROSTER_CAPACITY_EXCEEDED"}
        identified = []
        for row in rows:
            try:
                identified.append((identity(row), row))
            except (AttributeError, TypeError, ValueError, OverflowError):
                continue
        tokens = Counter(key[0] for key, _ in identified)
        legs = Counter(key[2:] for key, _ in identified)
        # Reject only the ambiguous or temporally invalid leg. A stale outer
        # strike at the open must not suppress valid pressure on the others.
        current = {key:row for key,row in identified
                   if tokens[key[0]] == legs[key[2:]] == 1
                   and type(row.source_timestamp_ns) is int
                   and window[1] <= row.source_timestamp_ns <= now_ns}
        if not current:
            self.reset(symbol)
            return {**base, "status": "INVALID_OR_AMBIGUOUS_ROSTER", "rejected_quotes": len(rows)}
        # Retired contracts cannot enter the live rankings or provide a stale
        # reference to a new expiry. New/returning identities warm up again.
        for states in (quote_states, oi_states):
            for key in tuple(states):
                if key not in current:
                    del states[key]
        oi_rows = {(str(item["token"]), symbol, item["expiry"], float(item["strike"]), item["option_type"]): item
                   for item in oi_result.get("contracts", ())}
        for key,row in current.items():
            series = quote_states.setdefault(key, _QuoteSeries())
            status = series.observe(_QuotePoint.from_row(row))
            pressure = series.snapshot(now_ns, status)
            oi = oi_rows.get(key)
            magnitude = {"authorization": AUTHORIZATION, "status": "OI_UNAVAILABLE"}
            if oi_result.get("status") == "OBSERVING" and oi is not None:
                oi_series = oi_states.setdefault(key, _OISeries())
                oi_series.observe(oi)
                magnitude = oi_series.magnitude(oi)
            else:
                oi_states.pop(key, None)
            base["contracts"].append({"token": key[0], "expiry": key[2], "strike": key[3],
                                      "option_type": key[4], "microstructure": pressure,
                                      "oi_magnitude_5m": magnitude})
        summary = {}
        for side in ("CE", "PE"):
            items = [item for item in base["contracts"] if item["option_type"] == side]
            summary[side] = {
                "valid_books": sum((item["microstructure"].get("book") or {}).get("status") == "VALID"
                                   for item in items),
                "oi_above_research_floors": [item["token"] for item in items
                    if item["oi_magnitude_5m"]["status"] == "ABOVE_BOTH_RESEARCH_FLOORS"],
                "activity_above_research_floors": [item["token"] for item in items
                    if item["microstructure"]["volume_activity_10s"].get("reference_status")
                       == "ABOVE_BOTH_RESEARCH_FLOORS"]}
        return {**base, "status": "OBSERVING" if len(current) == len(rows) else "PARTIAL_OBSERVATION",
                "observed_contracts": len(current), "rejected_quotes": len(rows)-len(current),
                "summary": summary, "observation_gap_reset": gap}



def atm_premium_scale(*, pair, bars, spot, spot_timestamp_ns, strike_step,
                      expiry, underlying, window, now_ns, fixed_limit_points) -> dict:
    """Describe current consolidation against the same-expiry ATM premium.

    This is a dimensionless current premium scale, not a volatility forecast,
    annualized IV or a calibrated 15-minute threshold. Do not backfill missing
    pairs with nearby strikes or use a previous-day/last-known option quote.
    """
    base = {"authorization": AUTHORIZATION, "status": "UNAVAILABLE",
            "atm_straddle_points": None, "range_to_straddle_pct": None,
            "basis": "CURRENT_ATM_PAIRED_MIDPOINT_PREMIUM_SCALE",
            "vix_subscription_added": False}
    if window is None or not window[1] <= now_ns < window[2]:
        return {**base, "status": "OUTSIDE_SESSION"}
    price, step = _number(spot, positive=True), _number(strike_step, positive=True)
    if (price is None or step is None or type(spot_timestamp_ns) is not int
            or not window[1] <= spot_timestamp_ns <= now_ns
            or now_ns-spot_timestamp_ns > BOOK_GAP_NS):
        return {**base, "status": "SPOT_UNAVAILABLE_OR_STALE"}
    expected_atm = floor(price/step+.5)*step
    base["atm_strike"] = expected_atm
    if pair is None or len(pair) != 2:
        return {**base, "status": "MISSING_EXACT_ATM_PAIR"}
    marks, stamps, tokens = [], [], set()
    for row, side in zip(pair, ("CE","PE")):
        if (row is None or row.underlying != underlying or row.expiry != expiry
                or row.option_type != side or row.strike != expected_atm or not row.token
                or row.token in tokens):
            return {**base, "status": "MISSING_EXACT_ATM_PAIR"}
        stamp = row.source_timestamp_ns
        if type(stamp) is not int or not window[1] <= stamp <= now_ns or now_ns-stamp > BOOK_GAP_NS:
            return {**base, "status": "STALE_ATM_PAIR"}
        bid, ask = _number(row.bid, positive=True), _number(row.ask, positive=True)
        if bid is None or ask is None or ask < bid:
            return {**base, "status": "INVALID_ATM_BOOK"}
        mark = bid/2+ask/2
        if (ask-bid)/mark > .08:
            return {**base, "status": "WIDE_ATM_BOOK"}
        marks.append(mark)
        stamps.append(stamp)
        tokens.add(row.token)
    straddle = sum(marks)
    if not isfinite(straddle) or straddle <= 0:
        return {**base, "status": "INVALID_ATM_PREMIUM"}
    limit = _number(fixed_limit_points, positive=True)
    straddle_pct = _number(100*(straddle/price))
    limit_pct = _number(100*(limit/straddle)) if limit is not None else None
    base.update(status="PREMIUM_SCALE_ONLY", atm_straddle_points=straddle,
                straddle_to_spot_pct=straddle_pct,
                fixed_range_limit_to_straddle_pct=limit_pct,
                ce_midpoint=marks[0], pe_midpoint=marks[1],
                pair_source_timestamps_ns=stamps, pair_source_skew_ms=abs(stamps[1]-stamps[0])/1e6,
                expiry=expiry, current_range_minutes=15)
    recent = tuple(bars[-15:])
    expected_last = now_ns//MINUTE*MINUTE-MINUTE
    if (len(recent) != 15 or recent[-1].timestamp_ns != expected_last
            or recent[0].timestamp_ns < window[1]
            or any(b.timestamp_ns-a.timestamp_ns != MINUTE for a,b in zip(recent,recent[1:]))):
        return {**base, "status": "WARMING_COMPLETED_SPOT_RANGE"}
    if any(not all(_number(v, positive=True) is not None for v in (b.open,b.high,b.low,b.close))
           or b.high < max(b.open,b.low,b.close) or b.low > min(b.open,b.high,b.close) for b in recent):
        return {**base, "status": "INVALID_COMPLETED_SPOT_RANGE"}
    points = max(b.high for b in recent)-min(b.low for b in recent)
    ratio = 100*points/straddle
    if not isfinite(ratio):
        return {**base, "status": "INVALID_COMPLETED_SPOT_RANGE"}
    return {**base, "status": "OBSERVED_PREMIUM_NORMALIZED_RANGE",
            "current_range_points": points, "range_to_straddle_pct": ratio,
            "range_start_ns": recent[0].timestamp_ns, "range_end_ns": recent[-1].timestamp_ns+MINUTE}
