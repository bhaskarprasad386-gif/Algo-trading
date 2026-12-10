"""Offline-only causal alert quality measurements on detached accepted tapes.

Not imported by the runtime worker. No prices from future frames enter the
scanner. Outcome windows are observation-count research labels, not entry,
tick-acceptance or expiry conditions. No execution/PNL simulation.
"""
from __future__ import annotations

from bisect import bisect_left
from collections import Counter
from dataclasses import dataclass, field
from math import isfinite

from app.scanner.vpt_x_reversal_engine import PATTERNS
from app.scanner.vptx_live_worker import LiveScanner, SYMBOLS, timestamp, valid_latest
from app.scanner.vptx_daily_research import (
    LABELS, label as classify_daily_context, GEOMETRY_LABELS, MONTH_LABELS,
    frozen_geometry, outcome_summary,
)
from app.scanner.vptx_daily_context import DailyContextReader, IST
from datetime import datetime
from app.scanner.vptx_daily_rejection import DailyRejection
from app.scanner.vptx_opportunity_shadow import OpportunityStudy
from app.scanner.vptx_microstructure_shadow import features as microstructure_features
from app.scanner.vptx_meta_shadow import multiscale
from app.scanner.vptx_context_shadow import contexts as market_contexts
from app.scanner.vptx_direct_shadow import DirectStudy
from app.scanner.vptx_early_entry import early_candidates
from app.scanner.vptx_live_worker import quote_valid, MIN_TICKS

DEFAULT_HORIZONS = (16, 32, 64)
MAX_HORIZON = 256
MAX_HORIZONS = 5
PRICE_R_BOUNDS = (-1, 0, .25, .5, 1, 2, 3, 5, 10)
MS_BOUNDS = (-60000, -1000, -1, 0, 100, 250, 500, 1000, 2000, 5000, 30000, 120000, 600000)
COUNT_BOUNDS = (0, 1, 2, 4, 8, 16, 32, 64, 128, 256, 512)
FRACTION_BOUNDS = (-1, 0, .25, .35, .6, .75, 1)
REGIMES = ("DIRECTIONAL", "CHOPPY", "MIXED", "LOW_ACTIVITY", "UNKNOWN")
PRESSURE_FIELDS = ("slow_flow_coverage", "fast_flow_coverage", "micro_flow_coverage",
                   "micro_signed_share", "adverse_impact_decay")

# All twelve symbol/pattern/side cohorts exist, even when they produced no
# alerts. No selecting only the attractive cohorts after observing outcomes.
COHORTS = tuple((s, p, d) for s in SYMBOLS for p in PATTERNS for d in ("BUY", "SELL"))


def validate_horizons(horizons):
    horizons = tuple(horizons)
    if (not 1 <= len(horizons) <= MAX_HORIZONS
            or any(type(h) is not int or not 1 <= h <= MAX_HORIZON for h in horizons)
            or horizons != tuple(sorted(set(horizons)))):
        raise ValueError("shadow horizons must be 1–5 distinct ascending integers in 1–256")
    return horizons


class Metric:
    """Fixed-memory signed distribution; no unbounded sample lists."""
    def __init__(self, bounds):
        self.bounds = bounds
        self.bins = [0] * (len(bounds) + 1)
        self.count = 0
        self.total = 0.0
        self.minimum = self.maximum = None

    def add(self, value):
        if not isfinite(value):
            raise ValueError("nonfinite shadow metric")
        self.bins[bisect_left(self.bounds, value)] += 1
        self.count += 1
        self.total += value
        self.minimum = value if self.minimum is None else min(self.minimum, value)
        self.maximum = value if self.maximum is None else max(self.maximum, value)

    def report(self):
        return {"count": self.count, "min": self.minimum, "max": self.maximum,
                "mean": round(self.total / self.count, 6) if self.count else None,
                "bucket_upper_bounds": [*self.bounds, None], "bucket_counts": self.bins[:]}


@dataclass
class Arm:
    anchor_key: str
    source_ms: int
    frame_ms: int
    frontier: int
    impulse: float
    extreme: float


def frozen_regime(candidate):
    regime = (candidate.get("anchor") or {}).get("regime")
    return regime if regime in REGIMES else "UNKNOWN"


class AlertEvidence:
    """Frozen calibration regime and causal pressure at actual alert time."""
    def __init__(self):
        self.regimes = Counter()
        self.metrics = {name: Metric(FRACTION_BOUNDS) for name in (*PRESSURE_FIELDS, "pivot_margin_units")}
        self.missing = Counter()

    def add(self, candidate):
        self.regimes[frozen_regime(candidate)] += 1
        anchor = candidate.get("anchor") or {}
        unit, margin = anchor.get("unit"), anchor.get("pivot_margin")
        pressure = candidate.get("pressure") or {}
        values = {name:pressure.get(name) for name in PRESSURE_FIELDS}
        values["pivot_margin_units"] = (margin/unit if margin is not None and unit and unit > 0 else None)
        for name,value in values.items():
            if type(value) in (int,float) and isfinite(value):
                self.metrics[name].add(value)
            else:
                self.missing[name] += 1

    def report(self):
        return {"frozen_regime_counts": dict(sorted(self.regimes.items())),
                "unavailable_evidence_counts": dict(sorted(self.missing.items())),
                "metrics": {name: metric.report() for name,metric in self.metrics.items()}}


@dataclass
class Entry:
    cohort: tuple
    price: float
    invalidation: float
    side: int
    risk: float
    horizons: set
    regime: str
    daily_label: str = "UNKNOWN"
    samples: int = 0
    mfe_r: float = 0.0
    mae_r: float = 0.0
    daily_geometry: str = "UNKNOWN"
    month_geometry: str = "UNKNOWN"


@dataclass
class HorizonStats:
    counts: Counter = field(default_factory=Counter)
    regime_outcomes: dict = field(default_factory=lambda: {regime: Counter() for regime in REGIMES})
    daily_outcomes: dict = field(default_factory=lambda: {name: Counter() for name in LABELS})
    geometry_outcomes: dict = field(default_factory=lambda: {name: Counter() for name in GEOMETRY_LABELS})
    month_outcomes: dict = field(default_factory=lambda: {name: Counter() for name in MONTH_LABELS})
    favorable_excursion: Metric = field(default_factory=lambda: Metric(PRICE_R_BOUNDS))
    adverse_excursion: Metric = field(default_factory=lambda: Metric(PRICE_R_BOUNDS))
    observations: Metric = field(default_factory=lambda: Metric(COUNT_BOUNDS))

    def report(self):
        resolved = self.counts["TARGET_FIRST"] + self.counts["INVALIDATION_FIRST"]
        # An unresolved window, rollover or right-censored outcome is not
        # a loss. Report denominators explicitly; no win-rate/PNL claims.
        evaluable = resolved + self.counts["NO_TOUCH_WITHIN_HORIZON"]
        return {"outcomes": dict(sorted(self.counts.items())), "first_touch_resolved": resolved,
                "evaluable_count": evaluable,
                "outcomes_by_frozen_regime": {k:dict(sorted(v.items())) for k,v in self.regime_outcomes.items()},
                "outcomes_by_daily_context": {k:dict(sorted(v.items())) for k,v in self.daily_outcomes.items()},
                "daily_context_comparison": {k:outcome_summary(v) for k,v in self.daily_outcomes.items()},
                "daily_geometry_comparison": {k:outcome_summary(v) for k,v in self.geometry_outcomes.items()},
                "monthly_geometry_comparison": {k:outcome_summary(v) for k,v in self.month_outcomes.items()},
                "censored_count": sum(n for status,n in self.counts.items() if status.startswith("CENSORED")),
                "target_first_fraction_of_evaluable": (
                    round(self.counts["TARGET_FIRST"]/evaluable, 6) if evaluable else None),
                "target_first_fraction_of_resolved": (
                    round(self.counts["TARGET_FIRST"]/resolved, 6) if resolved else None),
                "favorable_excursion_r": self.favorable_excursion.report(),
                "adverse_excursion_r": self.adverse_excursion.report(),
                "observations_to_resolution": self.observations.report()}


@dataclass
class CohortStats:
    horizons: dict
    counts: Counter = field(default_factory=Counter)
    prearm_outcomes: Counter = field(default_factory=Counter)
    qualification: Counter = field(default_factory=Counter)
    prearm_evidence: AlertEvidence = field(default_factory=AlertEvidence)
    entry_evidence: AlertEvidence = field(default_factory=AlertEvidence)
    prearm_delay: Metric = field(default_factory=lambda: Metric(MS_BOUNDS))
    entry_delay: Metric = field(default_factory=lambda: Metric(MS_BOUNDS))
    lead_source: Metric = field(default_factory=lambda: Metric(MS_BOUNDS))
    lead_frame: Metric = field(default_factory=lambda: Metric(MS_BOUNDS))
    lead_observations: Metric = field(default_factory=lambda: Metric(COUNT_BOUNDS))
    entry_extreme_units: Metric = field(default_factory=lambda: Metric(PRICE_R_BOUNDS))
    paired_entry_impulse_fraction: Metric = field(default_factory=lambda: Metric(PRICE_R_BOUNDS))

    def report(self):
        observed = sum(self.prearm_outcomes[k] for k in ("EARLY_ENTRY", "INVALIDATED", "MISSED"))
        return {"alerts": dict(sorted(self.counts.items())),
                "prearm_outcomes": dict(sorted(self.prearm_outcomes.items())),
                "qualification_observation_counts": dict(sorted(self.qualification.items())),
                "prearm_terminal_observed_count": observed,
                "prearm_censored_count": sum(n for status,n in self.prearm_outcomes.items() if status.startswith("CENSORED")),
                "paired_entry_fraction_of_observed_prearm_outcomes": (
                    round(self.prearm_outcomes["EARLY_ENTRY"]/observed, 6) if observed else None),
                "prearm_evidence": self.prearm_evidence.report(),
                "entry_evidence": self.entry_evidence.report(),
                "prearm_source_to_mailbox_ms": self.prearm_delay.report(),
                "entry_source_to_mailbox_ms": self.entry_delay.report(),
                "paired_prearm_to_entry_source_ms": self.lead_source.report(),
                "paired_prearm_to_entry_mailbox_ms": self.lead_frame.report(),
                "paired_prearm_to_entry_observations": self.lead_observations.report(),
                "entry_distance_from_frozen_extreme_units": self.entry_extreme_units.report(),
                "paired_entry_distance_fraction_of_arm_impulse": self.paired_entry_impulse_fraction.report(),
                "entry_outcomes_by_forward_observation_horizon": {str(h): v.report() for h,v in self.horizons.items()}}


class AlertStudy:
    def __init__(self, horizons=DEFAULT_HORIZONS):
        self.horizons = validate_horizons(horizons)
        self.stats = {key: CohortStats({h: HorizonStats() for h in self.horizons}) for key in COHORTS}
        self.arms = {}
        self.entries = {s: [] for s in SYMBOLS}
        self.frontiers = Counter()
        self.quality = {s: Counter() for s in SYMBOLS}
        self.peak_pending_entries = 0
        self.opportunity = OpportunityStudy(SYMBOLS, max(self.horizons))
        self.direct = DirectStudy(SYMBOLS, PATTERNS, self.horizons)

    def _finish_arm(self, key, outcome):
        self.stats[key].prearm_outcomes[outcome] += 1
        return self.arms.pop(key)

    def _finish_entry(self, entry, horizon, outcome):
        stats = self.stats[entry.cohort].horizons[horizon]
        stats.counts[outcome] += 1
        stats.regime_outcomes[entry.regime][outcome] += 1
        stats.daily_outcomes[entry.daily_label][outcome] += 1
        stats.geometry_outcomes[entry.daily_geometry][outcome] += 1
        stats.month_outcomes[entry.month_geometry][outcome] += 1
        # Censored samples are never mixed into complete outcome excursions.
        if not outcome.startswith("CENSORED"):
            stats.favorable_excursion.add(entry.mfe_r)
            stats.adverse_excursion.add(entry.mae_r)
            stats.observations.add(entry.samples)
        entry.horizons.remove(horizon)

    def censor(self, symbol, reason):
        self.opportunity.censor(symbol, reason)
        self.direct.censor(symbol, reason)
        for key in tuple(self.arms):
            if key[0] == symbol:
                self._finish_arm(key, "CENSORED_" + reason)
        for entry in self.entries[symbol]:
            for horizon in sorted(entry.horizons):
                self._finish_entry(entry, horizon, "CENSORED_" + reason)
        self.entries[symbol].clear()

    def observe(self, symbol, *, price, source_ms, frame_ms, candidates, alerts, uncertain=None, daily_view=None,
                microstructure=None, direct_candidates=(), quote_ok=False):
        """One newly seen forward futures observation, never a spot/revision.

        Advance existing outcome paths BEFORE creating alerts at this tick.
        Thus the entry tick cannot count as a successful future observation.
        """
        self.frontiers[symbol] += 1
        frontier = self.frontiers[symbol]
        self.quality[symbol]["forward_observations"] += 1
        if uncertain:
            # Can't establish first touch inside a frame containing price
            # coverage holes. Preserve emitted counts but censor outcomes.
            self.censor(symbol, uncertain)
        else:
            active = []
            for entry in self.entries[symbol]:
                entry.samples += 1
                move = entry.side*(price-entry.price)/entry.risk
                entry.mfe_r = max(entry.mfe_r, move)
                entry.mae_r = max(entry.mae_r, -move)
                touched = ("INVALIDATION_FIRST" if entry.side*(price-entry.invalidation) <= 0 else
                           "TARGET_FIRST" if move >= 1 else None)
                for horizon in sorted(entry.horizons):
                    if touched or entry.samples >= horizon:
                        self._finish_entry(entry, horizon, touched or "NO_TOUCH_WITHIN_HORIZON")
                if entry.horizons:
                    active.append(entry)
            self.entries[symbol] = active

        self.opportunity.observe(symbol, price, source_ms, candidates, alerts, uncertain, microstructure)
        self.direct.observe(symbol, price, direct_candidates, alerts,
                            self.opportunity.context[symbol].memory, quote_ok, uncertain,
                            daily_view=daily_view, microstructure=microstructure)
        by_key = {(symbol,c["pattern"],c["direction"]): c for c in candidates}
        alert_by_key = {(symbol,e["pattern"],e["direction"]): e for e in alerts}
        if not uncertain:
            for key,c in by_key.items():
                q=self.stats[key].qualification
                q["observations"]+=1
                for reason in set(c.get("arm_blockers",())):
                    q["arm:"+reason]+=1
                for reason in set(c.get("entry_blockers",())):
                    q["entry:"+reason]+=1
                if c.get("warning_delivery_reason"):
                    q["warning:"+c["warning_delivery_reason"]]+=1
                q["direct_ready"]+=int(bool(c.get("direct_entry_ready")))
                q["pattern_direct_ready"]+=int(bool(c.get("pattern_direct_ready")))
                if c.get("direct_entry_ready") and c["status"]!="TRIGGERED":
                    q["direct_ready_without_live_entry"]+=1
                if c.get("lifecycle_reason"):
                    q["lifecycle:"+c["lifecycle_reason"]]+=1
        for status, label in (("ARMED","prearm"), ("TRIGGERED","early_entry")):
            matching = [(key,e) for key,e in alert_by_key.items() if e["status"] == status]
            self.quality[symbol][label+"_pattern_transitions"] += len(matching)
            self.quality[symbol][label+"_grouped_transitions"] += len({
                e.get("group_id", key) for key,e in matching})
        # Resolve the *observed* PRE-ARM lifecycle only; missed/no-chase is
        # distinct from structural invalidation, not a generic false alert.
        for key in tuple(self.arms):
            if key[0] != symbol:
                continue
            c = by_key.get(key)
            anchor = c.get("anchor") if c else None
            if not anchor or anchor.get("armed_event_key") != self.arms[key].anchor_key:
                self._finish_arm(key, "CENSORED_SETUP_CHANGED")
            elif c["status"] in {"INVALIDATED", "MISSED"}:
                self._finish_arm(key, c["status"])
            elif c["status"] == "TRIGGERED" and key not in alert_by_key:
                # A trigger without its actual transition event cannot be
                # claimed as an observed paired alert.
                self._finish_arm(key, "CENSORED_TRANSITION_NOT_OBSERVED")

        for key, event in alert_by_key.items():
            stats = self.stats[key]
            status = event["status"]
            stats.counts[status] += 1
            c = by_key[key]
            anchor = c["anchor"]
            delay = frame_ms - source_ms
            if status == "ARMED":
                stats.prearm_delay.add(delay)
                stats.prearm_evidence.add(c)
                if key in self.arms:
                    self._finish_arm(key, "CENSORED_SETUP_CHANGED")
                if uncertain:
                    stats.prearm_outcomes["CENSORED_" + uncertain] += 1
                else:
                    self.arms[key] = Arm(anchor["armed_event_key"], source_ms, frame_ms,
                                         frontier, c["impulse"], anchor["extreme_price"])
                continue
            if status != "TRIGGERED":
                raise ValueError("unexpected shadow transition")
            stats.entry_delay.add(delay)
            stats.entry_evidence.add(c)
            side = 1 if key[2] == "BUY" else -1
            extreme_distance = side*(price-anchor["extreme_price"])
            stats.entry_extreme_units.add(extreme_distance/anchor["unit"])
            arm = self.arms.get(key)
            if arm and arm.anchor_key == anchor["armed_event_key"]:
                self._finish_arm(key, "EARLY_ENTRY")
                stats.counts["PAIRED_ENTRY"] += 1
                stats.lead_source.add(source_ms-arm.source_ms)
                stats.lead_frame.add(frame_ms-arm.frame_ms)
                stats.lead_observations.add(frontier-arm.frontier)
                if arm.impulse > 0:
                    stats.paired_entry_impulse_fraction.add(side*(price-arm.extreme)/arm.impulse)
            else:
                # Includes bootstrap PRE-ARM (not an emitted alert) and
                # setups whose earlier alert cannot be established.
                stats.counts["ENTRY_WITHOUT_OBSERVED_PREARM"] += 1
            invalidation = anchor["invalidation_price"]
            risk = side*(price-invalidation)
            prior_geometry,month_geometry=frozen_geometry(None if uncertain else daily_view,key[2])
            if uncertain or not isfinite(risk) or risk <= 0:
                reason = uncertain or "INVALID_RISK_UNIT"
                for h in self.horizons:
                    stats.horizons[h].counts["CENSORED_" + reason] += 1
                    stats.horizons[h].regime_outcomes[frozen_regime(c)]["CENSORED_" + reason] += 1
                    stats.horizons[h].daily_outcomes["UNKNOWN" if uncertain else classify_daily_context(daily_view,key[2])]["CENSORED_" + reason] += 1
                    stats.horizons[h].geometry_outcomes[prior_geometry]["CENSORED_" + reason] += 1
                    stats.horizons[h].month_outcomes[month_geometry]["CENSORED_" + reason] += 1
            else:
                self.entries[symbol].append(Entry(key, price, invalidation, side, risk,
                                                  set(self.horizons), frozen_regime(c), classify_daily_context(daily_view,key[2]),
                                                  daily_geometry=prior_geometry,month_geometry=month_geometry))
        self.peak_pending_entries = max(self.peak_pending_entries, sum(map(len, self.entries.values())))
        # At most six entry transitions per symbol/observation, regardless of
        # corpus length. Multiple overlapping outcomes are independent.
        if len(self.entries[symbol]) > 6*max(self.horizons):
            raise ValueError("shadow pending bound violated")

    def report(self):
        """Finalize the detached corpus; unfinished paths are right-censored."""
        for symbol in SYMBOLS:
            self.censor(symbol, "CAPTURE_ENDED")
        for stats in self.stats.values():
            if sum(stats.prearm_outcomes.values()) != stats.counts["ARMED"]:
                raise ValueError("shadow PRE-ARM outcome accounting mismatch")
            if any(sum(v.counts.values()) != stats.counts["TRIGGERED"] for v in stats.horizons.values()):
                raise ValueError("shadow EARLY ENTRY outcome accounting mismatch")
            if any(sum(sum(c.values()) for c in v.daily_outcomes.values()) != stats.counts["TRIGGERED"] for v in stats.horizons.values()):
                raise ValueError("daily context outcome accounting mismatch")
            for horizon in stats.horizons.values():
                for group in (horizon.geometry_outcomes,horizon.month_outcomes):
                    combined=Counter()
                    for counts in group.values():
                        combined.update(counts)
                    if combined!=horizon.counts:
                        raise ValueError("daily geometry outcome accounting mismatch")
        return {"research_only": True, "target_first_definition": "first subsequent forward futures price at +1 frozen invalidation-distance unit",
                "horizons_forward_observations": list(self.horizons),
                "timing_clock": "mailbox published_at_ms, not actual VPS worker/Telegram delivery time",
                "no_trade_execution_or_pnl": True, "thresholds_changed": False,
                "qualification_definition": "Forward observation counts, not distinct signals or missed trade outcomes.",
                "correlated_pattern_alerts_not_independent_samples": True,
                "peak_pending_entry_paths": self.peak_pending_entries,
                "anticipatory_opportunity_study": self.opportunity.report(),
                "direct_entry_study": self.direct.report(),
                "quality": {s: dict(self.quality[s]) for s in SYMBOLS},
                "cohorts": [{"underlying": s, "pattern": p, "direction": d, **self.stats[(s,p,d)].report()}
                            for s,p,d in COHORTS]}


class ShadowScanner(LiveScanner):
    """Read-only instrumentation around the same live calculation path.

    Buffered per-symbol per-frame observations are only committed to the
    study after a successful symbol calculation. No change in engine output.
    The observer records actual new transition events before the 128-event
    result ring can evict them; this is not proof of Telegram delivery.
    """
    def __init__(self, horizons=DEFAULT_HORIZONS, *, daily_snapshot=None):
        super().__init__()
        self.study = AlertStudy(horizons)
        self.daily_reader = DailyContextReader(loader=lambda path,day: daily_snapshot if daily_snapshot and daily_snapshot["for_session"]==day.isoformat() else None) if daily_snapshot else None
        self.daily_rejection = DailyRejection()
        self.daily_previous = {}
        self.daily_date = None
        self._batch = {s: [] for s in SYMBOLS}

    def _calculate(self, symbol, fut_tape, spot_tape, now_ms, *, transition, notify=True):
        cursor = self.notification_sequence
        result = super()._calculate(symbol, fut_tape, spot_tape, now_ms, transition=transition, notify=notify)
        if notify and transition:
            last = fut_tape.rows[-1]
            # Keep only scalar provenance needed by the study, not all
            # pressure/layer structures for each event in a captured batch.
            alerts = [e for e in self.notification_events if e["ordinal"] > cursor]
            alert_keys = {(e["pattern"],e["direction"]) for e in alerts}
            candidates = []
            for c in result["candidates"]:
                anchor = c.get("anchor")
                evidence = (c.get("pressure") or {}) if (c["pattern"],c["direction"]) in alert_keys else {}
                candidates.append({**{k:c[k] for k in ("pattern","direction","status","impulse")},
                                   "anchor": {**{k:anchor[k] for k in ("armed_event_key","extreme_price","unit","invalidation_price")},
                                              "pivot_margin": anchor.get("pivot_margin"),
                                              "regime": (anchor.get("calibration") or {}).get("regime")}
                                   if anchor else None,
                                   "pressure": {k:evidence.get(k) for k in PRESSURE_FIELDS} if evidence else None,
                                   "opportunity_pressure": {k:(c.get("pressure") or {}).get(k, False)
                                       for k in ("absorption","failed_continuation","micro_flow_coverage",
                                                 "micro_signed_share","latest_favorable_volume","latest_adverse_volume")},
                                   "opportunity_components": {k:(c.get("components") or {}).get(k,0)
                                       for k in ("pattern_geometry","adverse_impulse")},
                                   "opportunity_anchor": {k:(anchor if c["status"]=="ARMED" and anchor else c).get(k)
                                       for k in ("invalidation_price","entry_limit","micro_pivot","unit","pivot_margin")},
                                   "arm_blockers": c.get("arm_blockers", []),
                                   "entry_blockers": c.get("entry_blockers", []),
                                   "warning_delivery_reason": c.get("warning_delivery_reason"),
                                   "direct_entry_ready": c.get("direct_entry_ready",False),
                                   "pattern_direct_ready": (c.get("pattern_geometry_shadow") or {}).get("direct_entry_ready",False),
                                   "lifecycle_reason":c.get("lifecycle_reason")})
            microstructure = microstructure_features(fut_tape.rows, fut_tape.intervals)
            structure = multiscale(fut_tape.rows)
            context = market_contexts(fut_tape.rows, spot_tape.rows if spot_tape is not None else (), fut_tape.intervals)
            for direction, evidence in microstructure.items():
                evidence["structure"] = structure.get(direction)
                evidence["market_context"] = context.get(direction)
            self._batch[symbol].append({"price": last["price"], "source_ms": timestamp(last),
                                        "frame_ms": now_ms, "candidates": candidates, "alerts": alerts,
                                        "microstructure": microstructure,
                                        # Detached only: recalculate raw geometry before live
                                        # lifecycle substitution of frozen PRE-ARM boundaries.
                                        "direct_candidates": (early_candidates(fut_tape.intervals)
                                                              if len(fut_tape.intervals) >= MIN_TICKS else []),
                                        "quote_ok": quote_valid(last)})
        elif notify:
            self.study.quality[symbol]["historical_revisions_not_outcome_samples"] += 1
        return result

    def step(self, frame, now_ms):
        self._batch = {s: [] for s in SYMBOLS}
        epochs = dict(self.epoch)
        old_generation = self.recovery.generation
        prior_cursors = set(self.recovery.cursors)
        partial = {s: self.recovery.stats[(s,"future")]["partial_price"] for s in SYMBOLS}
        spot_partial = {s: self.recovery.stats[(s,"index")]["partial_price"] for s in SYMBOLS}
        local_day = datetime.fromtimestamp(now_ms/1000,IST).date()
        if local_day != self.daily_date:
            self.daily_previous.clear()
            self.daily_rejection = DailyRejection()
            self.daily_date = local_day
        result = super().step(frame, now_ms)
        if self.daily_reader is not None:
            for item in result["symbols"]:
                symbol = item["underlying"]
                if (old_generation != self.recovery.generation or epochs.get(symbol) != self.epoch.get(symbol)
                    or item["status"] not in {"LIVE","WARMING_UP"} or self.input_status != "OK"
                    or (symbol,"index") in self.recovery.gap_lanes
                    or self.recovery.stats[(symbol,"index")]["partial_price"] > spot_partial[symbol]
                    or not frame.get("arrivals",{}).get(symbol,{}).get("index")):
                    self.daily_previous.pop(symbol,None)
                    self.daily_rejection.reset(symbol)
        for item in result["symbols"]:
            symbol = item["underlying"]
            quality = self.study.quality[symbol]
            if old_generation is not None and old_generation != self.recovery.generation:
                self.study.censor(symbol, "GENERATION_CHANGED")
                quality["generation_boundaries"] += 1
            elif epochs.get(symbol) is not None and epochs.get(symbol) != self.epoch.get(symbol):
                self.study.censor(symbol, "CONTRACT_OR_SESSION_CHANGED")
                quality["contract_session_boundaries"] += 1
            if item["status"] == "DEGRADED":
                quality["degraded_frames"] += 1
                self.study.censor(symbol, "CALCULATION_OR_TRANSPORT_FAULT")
                continue
            if self.input_status == "DISABLED" or not self.epoch.get(symbol):
                self.study.censor(symbol, "FUTURES_UNAVAILABLE")
                continue
            if (symbol, "future") in self.recovery.gap_lanes:
                quality["future_gap_frames"] += 1
                self.study.censor(symbol, "ACCEPTED_ORDINAL_GAP")
            uncertain = None
            arrivals = self.arrival_events.get((symbol,"future"))
            if (self.recovery.stats[(symbol,"future")]["partial_price"] > partial[symbol]
                    or any(not valid_latest(row) for row in arrivals or ())):
                quality["partial_price_frames"] += 1
                uncertain = "PARTIAL_PRICE_FRAME"
            if (not frame.get("arrivals", {}).get(symbol, {}).get("future")
                    or (epochs.get(symbol) == self.epoch.get(symbol)
                        and ((symbol,"future") not in prior_cursors
                             or (arrivals is None and self._batch[symbol])))):
                quality["untracked_future_frames"] += 1
                uncertain = "UNTRACKED_FUTURE_FRAME"
            if uncertain:
                self.study.censor(symbol, uncertain)
            # A spot gap is not a futures outcome gap. It merely removes
            # cross-market evidence for the affected batch, preserving all
            # price/volume/OI research and forward outcome accounting.
            spot_arrivals = self.arrival_events.get((symbol,"index"))
            spot_uncertain = ((symbol,"index") in self.recovery.gap_lanes
                or self.recovery.stats[(symbol,"index")]["partial_price"] > spot_partial[symbol]
                or any(not valid_latest(r) for r in spot_arrivals or ())
                or not frame.get("arrivals", {}).get(symbol, {}).get("index"))
            for observation in self._batch[symbol]:
                if spot_uncertain:
                    for evidence in observation["microstructure"].values():
                        context = evidence.get("market_context")
                        if context:
                            context["cross"] = {"quality":"UNVERIFIED_SPOT_ARRIVAL_COVERAGE"}
                            context["relation"] = "UNKNOWN"
                self.study.observe(symbol, **observation, uncertain=uncertain,
                                   daily_view=None if spot_uncertain else self.daily_previous.get(symbol))
        # Use only prior completed frame context for entry labels: never
        # borrow a spot observation from later in the current frame.
        if self.daily_reader is not None:
            for item in result["symbols"]:
                symbol=item["underlying"]
                tapes=self.seen.get(symbol)
                spot=tapes[1].rows[-1] if tapes and tapes[1] and tapes[1].rows else None
                continuous=(item.get("feed_connected") and self.input_status=="OK" and
                            (symbol,"index") not in self.recovery.gap_lanes and
                            self.recovery.stats[(symbol,"index")]["partial_price"] == spot_partial[symbol] and
                            bool(frame.get("arrivals",{}).get(symbol,{}).get("index")) and
                            item["status"] in {"LIVE","WARMING_UP"})
                view=self.daily_reader.view(now_ms,symbol,spot if continuous else None)
                rejection=self.daily_rejection.observe(symbol,view,spot,generation=self.recovery.generation,continuous=continuous)
                self.daily_previous[symbol]={**view,"rejection":rejection}
        self._batch = {s: [] for s in SYMBOLS}
        return result
