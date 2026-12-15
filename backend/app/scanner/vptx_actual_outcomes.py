"""Detached actual-policy first-touch replay, never imported by live services."""
from collections import Counter, defaultdict
from hashlib import sha256
import json
from pathlib import Path
from math import isfinite

from app.scanner.vptx_live_worker import LiveScanner, SYMBOLS, observation_key, timestamp, valid_latest
from app.scanner.vptx_live_advanced import source_day
from app.scanner.vptx_live_mailbox import MAX_FEED_BYTES
from app.scanner.vptx_replay import MAX_CORPUS_BYTES, MAX_FRAMES, validate_frame, _reject_constant

from app.scanner.vptx_arbitration_research import arbitrate, record_decision, assert_accounting
from app.scanner.vptx_episode_research import EpisodeGate
from app.scanner.vptx_rsi_quality_research import POLICY as RSI_POLICY, RSIQualityMixin
from app.scanner.vptx_combined_research import POLICY as COMBINED_POLICY, combined_candidates, combined_entry_reason
from app.scanner.vptx_spot_led_research import POLICY as SPOT_POLICY
from app.scanner.vptx_retest_research import POLICY as RETEST_POLICY, RetestMixin, frozen_retest

HORIZONS = (16, 32, 64)


class ObserverScanner(RSIQualityMixin,RetestMixin,LiveScanner):
    """Observe the actual notification transition before the bounded ring rotates."""
    def __init__(self, enabled, *, research_policy=None, futures_intelligence=False):
        super().__init__(advanced_entry=enabled, futures_intelligence=futures_intelligence)
        self.rsi_quality_enabled = research_policy == RSI_POLICY
        self.retest_enabled = research_policy in (RETEST_POLICY,COMBINED_POLICY)
        self.spot_led = research_policy in (SPOT_POLICY,COMBINED_POLICY)
        if research_policy == COMBINED_POLICY:
            self._entry_candidates = combined_candidates
            self._armed_entry_reason = combined_entry_reason
        elif self.spot_led:
            from app.scanner.vptx_spot_led_research import armed_entry_reason
            self._armed_entry_reason = armed_entry_reason
        elif research_policy is not None and not self.retest_enabled and not self.rsi_quality_enabled:
            from app.scanner.vptx_adaptive_research import research_candidates
            self._entry_candidates = lambda ticks: research_candidates(ticks, research_policy)
            from app.scanner.vptx_quote_research import POLICY, quote_armed_entry_reason
            if research_policy == POLICY:
                self._armed_entry_reason = quote_armed_entry_reason
        self.batch = {s: [] for s in SYMBOLS}

    def _spot_quality(self,symbol,frame):
        lane=(symbol,"index")
        if lane in self.recovery.gap_lanes:
            return "ACCEPTED_SPOT_GAP"
        if not frame.get("arrivals",{}).get(symbol,{}).get("index"):
            return "SPOT_ARRIVALS_UNAVAILABLE"
        before=getattr(self,"_spot_stats_before",{}).get(symbol)
        after=self.recovery.stats[lane]
        if (before is not None and any(after[k]!=before[k] for k in
                ("partial_price","calculation_failed","identity_fenced","missed"))):
            return "UNVERIFIED_SPOT_ARRIVALS"
        if any(not valid_latest(r) for r in self.arrival_events.get(lane) or ()):
            return "UNVERIFIED_SPOT_ARRIVALS"
        return None

    def _calculate(self, symbol, fut_tape, spot_tape, now_ms, *, transition, notify=True):
        cursor = self.notification_sequence
        if self.spot_led and transition and notify:
            from app.scanner.vptx_spot_led_research import annotate
            evaluate = self._entry_candidates
            previous = self.__dict__.get("_entry_candidates")
            frame=getattr(self,"_research_frame",{})
            spot_rows=() if self._spot_quality(symbol,frame) else spot_tape.rows
            self._entry_candidates = lambda ticks: annotate(
                evaluate(ticks),ticks,fut_tape.rows,spot_rows)
            try:
                result = super()._calculate(symbol,fut_tape,spot_tape,now_ms,
                                            transition=transition,notify=notify)
            finally:
                if previous is None:
                    del self._entry_candidates
                else:
                    self._entry_candidates = previous
        else:
            result = super()._calculate(symbol, fut_tape, spot_tape, now_ms,
                                        transition=transition, notify=notify)
        if transition and notify:
            row = fut_tape.rows[-1]
            by_id = {c["signal_id"]: c for c in result["candidates"]}
            entries = []
            for e in self.notification_events:
                if e["ordinal"] <= cursor or e["status"] != "TRIGGERED":
                    continue
                candidate = by_id[e["signal_id"]]
                route = ("ADVANCED_DIRECT" if candidate["lifecycle_reason"] == "ADVANCED_DIRECT_ENTRY"
                         else "QUOTE_ANTICIPATION_RESEARCH" if candidate["lifecycle_reason"] == "QUOTE_ANTICIPATION_RESEARCH"
                         else "SPOT_LED_TRANSFER_RESEARCH" if candidate["lifecycle_reason"] == "SPOT_LED_TRANSFER_RESEARCH"
                         else "COMMON_FUTURES_CONTROL_SHIFT" if candidate["lifecycle_reason"] == "COMMON_FUTURES_CONTROL_SHIFT"
                         else "BASELINE_ARMED")
                frozen=((candidate.get("anchor") or {}).get("calibration") or {}).get("corridor_research")
                if frozen and frozen["status"]=="EXTENDED_PREARM":
                    route="ADAPTIVE_CORRIDOR_RESEARCH"
                retest=frozen_retest(candidate)
                if retest:
                    route="STRUCTURAL_RETEST_RESEARCH"
                entries.append({**e, "route": route,
                                "entry_reason":candidate["lifecycle_reason"] or "BASELINE_ARMED",
                                **({"reversal_quality":candidate["reversal_quality"]} if self.rsi_quality_enabled else {}),
                                **({"frozen_retest":retest} if retest else {}),
                                **({"frozen_corridor":frozen} if frozen else {}),
                                **({"spot_led_transfer":candidate["spot_led_transfer"]}
                                   if candidate["lifecycle_reason"]=="SPOT_LED_TRANSFER_RESEARCH" else {})})
            self.batch[symbol].append((observation_key(row), timestamp(row), row["price"], entries))
        return result

    def frame(self, frame):
        self.batch = {s: [] for s in SYMBOLS}
        old_epoch = dict(self.epoch)
        old_generation = self.recovery.generation
        old_stats = {s: dict(self.recovery.stats[(s, "future")]) for s in SYMBOLS}
        old_revisions = dict(self.revisions)
        self._spot_stats_before={s:dict(self.recovery.stats[(s,"index")]) for s in SYMBOLS}
        self._research_frame=frame
        try:
            result = self.step(frame, frame["published_at_ms"])
        finally:
            self._research_frame={}
        reasons = {}
        for item in result["symbols"]:
            s = item["underlying"]
            before = old_stats[s]
            after = self.recovery.stats[(s, "future")]
            if self.input_status != "OK" or item["status"] not in {"LIVE", "WARMING_UP"}:
                reasons[s] = "TRANSPORT_OR_CALCULATION"
            elif old_generation is not None and old_generation != self.recovery.generation:
                reasons[s] = "GENERATION_CHANGED"
            elif s in old_epoch and old_epoch[s] != self.epoch.get(s):
                reasons[s] = "CONTRACT_OR_SESSION_CHANGED"
            elif (s, "future") in self.recovery.gap_lanes:
                reasons[s] = "ACCEPTED_GAP"
            elif (not frame.get("arrivals", {}).get(s, {}).get("future") or
                  any(after[k] != before[k] for k in ("partial_price", "calculation_failed", "identity_fenced")) or
                  any(not valid_latest(r) for r in self.arrival_events.get((s, "future")) or ())):
                reasons[s] = "UNVERIFIED_ARRIVALS"
            elif self.revisions[s] != old_revisions[s]:
                reasons[s] = "SOURCE_REVISION"
            elif self.spot_led and (spot_reason:=self._spot_quality(s,frame)):
                reasons[s]=spot_reason
        return self.batch, reasons


class OutcomeStudy:
    """Frozen entry/stop, 1R barrier; no simulated fills or P&L."""
    def __init__(self):
        self.active = {s: [] for s in SYMBOLS}
        self.leads = {s: [] for s in SYMBOLS}
        self.day = {}
        self.last_stamp = {}
        self.stats = defaultdict(Counter)
        self.lead_stats = Counter()
        self.quality = {s: Counter() for s in SYMBOLS}

    def _finish(self, item, horizon, outcome):
        c = self.stats[item["cohort"], horizon]
        c[outcome] += 1
        if not outcome.startswith("CENSORED_"):
            c["mfe_r_sum"] += item["mfe"]
            c["mae_r_sum"] += item["mae"]
            c["terminal_r_sum"] += item["last_r"]
            c["observed_outcomes"] += 1

    def censor(self, symbol, reason):
        self.quality[symbol][reason] += 1
        for item in self.active[symbol]:
            for h in item["remaining"]:
                self._finish(item, h, "CENSORED_" + reason)
        self.active[symbol].clear()
        self.lead_stats["CENSORED_" + reason] += len(self.leads[symbol])
        self.leads[symbol].clear()

    def observe(self, symbol, stamp, price, baseline, enabled, uncertain=None):
        day = source_day(stamp)
        if symbol in self.day and self.day[symbol] != day:
            self.censor(symbol, "SOURCE_DAY_CHANGED")
        self.day[symbol] = day
        if stamp < self.last_stamp.get(symbol, stamp):
            self.censor(symbol, "SOURCE_CLOCK_REGRESSION")
            uncertain = uncertain or "SOURCE_CLOCK_REGRESSION"
        self.last_stamp[symbol] = stamp
        # Advance existing paths first; entry observation cannot resolve itself.
        survivors = []
        for item in self.active[symbol]:
            r = item["side"] * (price-item["entry"]) / item["risk"]
            item["samples"] += 1
            item["mfe"] = max(item["mfe"], r)
            item["mae"] = max(item["mae"], -r)
            item["last_r"] = r
            outcome = "INVALIDATION_FIRST" if r <= -1 else "TARGET_FIRST" if r >= 1 else None
            for h in tuple(item["remaining"]):
                if outcome or item["samples"] >= h:
                    self._finish(item, h, outcome or "NO_TOUCH")
                    item["remaining"].remove(h)
            if item["remaining"]:
                survivors.append(item)
        self.active[symbol] = survivors
        base_keys = Counter((e["pattern"], e["direction"]) for e in baseline)
        # Reserve same-observation matches before associating older entries.
        # A baseline transition can never be counted twice or manufacture lead.
        same_keys = Counter()
        for e in enabled:
            key = (e["pattern"], e["direction"])
            if e["route"] == "ADVANCED_DIRECT" and base_keys[key]:
                base_keys[key] -= 1
                same_keys[key] += 1
        leads = []
        for item in self.leads[symbol]:
            item["samples"] += 1
            key = item["key"]
            if item["side"] * (price-item["stop"]) <= 0:
                self.lead_stats["INVALIDATED_BEFORE_MATCH"] += 1
            elif base_keys[key]:
                base_keys[key] -= 1
                self.lead_stats["LATER_BASELINE_MATCH"] += 1
                self.lead_stats["lead_observations_sum"] += item["samples"]
                self.lead_stats["lead_source_ms_sum"] += stamp-item["stamp"]
            elif item["samples"] >= max(HORIZONS):
                self.lead_stats["NO_BASELINE_MATCH"] += 1
            else:
                leads.append(item)
        self.leads[symbol] = leads
        for policy, entries in (("BASELINE_OFF", baseline), ("ADVANCED_ON", enabled)):
            for e in entries:
                side = 1 if e["direction"] == "BUY" else -1
                entry, stop = e["reference_price"], e["invalidation_price"]
                risk = side*(entry-stop)
                cohort = (policy, symbol, e["pattern"], e["direction"], e["route"])
                for h in HORIZONS:
                    self.stats[cohort,h]["entries"] += 1
                reason = uncertain or ("INVALID_GEOMETRY" if not isfinite(risk) or risk <= 0 else None)
                if reason:
                    for h in HORIZONS:
                        self.stats[cohort,h]["CENSORED_"+reason] += 1
                else:
                    self.active[symbol].append({"cohort":cohort,"side":side,"entry":entry,
                        "risk":risk,"samples":0,"mfe":0.0,"mae":0.0,"last_r":0.0,
                        "remaining":list(HORIZONS)})
                if policy == "ADVANCED_ON" and e["route"] == "ADVANCED_DIRECT":
                    self.lead_stats["direct_entries"] += 1
                    key = (e["pattern"],e["direction"])
                    if reason:
                        self.lead_stats["CENSORED_"+reason] += 1
                    elif same_keys[key]:
                        same_keys[key] -= 1
                        self.lead_stats["SAME_OBSERVATION_BASELINE"] += 1
                    else:
                        self.leads[symbol].append({"key":key,"side":side,"stop":stop,
                                                   "stamp":stamp,"samples":0})

    def report(self):
        for symbol in SYMBOLS:
            self.censor(symbol, "END_OF_CORPUS")
        cohorts = []
        for (cohort,h),c in sorted(self.stats.items()):
            policy,symbol,pattern,direction,route = cohort
            resolved = c["TARGET_FIRST"] + c["INVALIDATION_FIRST"]
            censored = sum(v for k,v in c.items() if k.startswith("CENSORED_"))
            observed = resolved + c["NO_TOUCH"]
            if c["entries"] != observed+censored or c["observed_outcomes"] != observed:
                raise ValueError("outcome accounting mismatch")
            cohorts.append({"policy":policy,"underlying":symbol,"pattern":pattern,"direction":direction,
                "route":route,"horizon":h,"entries":c["entries"],"target_first":c["TARGET_FIRST"],
                "invalidation_first":c["INVALIDATION_FIRST"],"no_touch":c["NO_TOUCH"],
                "censored":censored,"censor_reasons":{k:v for k,v in c.items() if k.startswith("CENSORED_")},
                "target_fraction_resolved":c["TARGET_FIRST"]/resolved if resolved else None,
                **{f"mean_{name}_r":c[f"{name}_r_sum"]/observed if observed else None
                   for name in ("mfe","mae","terminal")}})
        lead = dict(self.lead_stats)
        n = self.lead_stats["LATER_BASELINE_MATCH"]
        partition = sum(v for k,v in lead.items() if k.startswith("CENSORED_") or k in (
            "LATER_BASELINE_MATCH","SAME_OBSERVATION_BASELINE","NO_BASELINE_MATCH","INVALIDATED_BEFORE_MATCH"))
        if partition != self.lead_stats["direct_entries"]:
            raise ValueError("lead accounting mismatch")
        lead["mean_matched_lead_observations"] = self.lead_stats["lead_observations_sum"]/n if n else None
        lead["mean_matched_lead_source_ms"] = self.lead_stats["lead_source_ms_sum"]/n if n else None
        return {"cohorts":cohorts,"lead":lead,"quality":{s:dict(v) for s,v in self.quality.items()}}


def replay_outcomes(path, expected_sha256, source_kind, *, research_policy=None, compare_futures_intelligence=False):
    if source_kind not in {"synthetic","captured_accepted_mailbox"}:
        raise ValueError("invalid corpus kind")
    path = Path(path)
    if path.stat().st_size > MAX_CORPUS_BYTES:
        raise ValueError("corpus too large")
    if len(expected_sha256)!=64 or any(c not in "0123456789abcdef" for c in expected_sha256.lower()):
        raise ValueError("expected SHA-256 required")
    if research_policy is not None:
        from app.scanner.vptx_adaptive_research import POLICIES
        if research_policy not in (*POLICIES,SPOT_POLICY,RETEST_POLICY,COMBINED_POLICY,RSI_POLICY):
            raise ValueError("unknown VPT-X research policy")
    if compare_futures_intelligence and research_policy is not None:
        raise ValueError("futures comparison must isolate one policy change")
    # Keep the advanced-entry flag equal on both sides for RSI only.
    base = ObserverScanner(research_policy == RSI_POLICY)
    enabled = ObserverScanner(research_policy in (None,RSI_POLICY) and not compare_futures_intelligence,
                              research_policy=research_policy, futures_intelligence=compare_futures_intelligence)
    differences = Counter({"same_observation": 0, "baseline_only": 0, "variant_only": 0})
    study = OutcomeStudy()
    unified = OutcomeStudy()
    episode_study = OutcomeStudy()
    episode_gates={p:EpisodeGate() for p in ("BASELINE_OFF","ADVANCED_ON")}
    decisions = {n:Counter() for n in ("BASELINE_OFF","ADVANCED_ON")}
    direction_pairs = Counter()
    digest = sha256()
    frames = size = 0
    counts = Counter({"baseline_entries":0,"enabled_entries":0,"paired_forward_observations":0})
    verified={s:Counter() for s in SYMBOLS}
    last_source={}
    source_days={s:set() for s in SYMBOLS}
    with path.open("rb") as stream:
        while line := stream.readline(MAX_FEED_BYTES+2):
            frames += 1
            size += len(line)
            if frames>MAX_FRAMES or size>MAX_CORPUS_BYTES or len(line)>MAX_FEED_BYTES+1:
                raise ValueError("corpus limit exceeded")
            digest.update(line)
            frame = validate_frame(json.loads(line, parse_constant=_reject_constant))
            left, lr = base.frame(frame)
            right, rr = enabled.frame(frame)
            for s in SYMBOLS:
                uncertain = lr.get(s) or rr.get(s)
                if uncertain:
                    study.censor(s, uncertain)
                    unified.censor(s, uncertain)
                    episode_study.censor(s, uncertain)
                    for gate in episode_gates.values(): gate.reset(s,uncertain)
                if [x[:3] for x in left[s]] != [x[:3] for x in right[s]]:
                    raise ValueError("paired observation divergence")
                for a,b in zip(left[s],right[s]):
                    event_key,stamp,price,entries = a
                    event_uncertain=uncertain
                    if stamp<last_source.get(s,stamp):
                        event_uncertain=event_uncertain or "SOURCE_CLOCK_REGRESSION"
                    last_source[s]=stamp
                    verified[s]["total"]+=1
                    if event_uncertain:
                        verified[s]["uncertain"]+=1
                        verified[s]["reason:"+event_uncertain]+=1
                    else:
                        verified[s]["verified"]+=1
                        source_days[s].add(str(source_day(stamp)))
                    counts["baseline_entries"] += len(entries)
                    counts["enabled_entries"] += len(b[3])
                    if (research_policy is not None or compare_futures_intelligence) and not event_uncertain:
                        left_keys = Counter((e["pattern"], e["direction"]) for e in entries)
                        right_keys = Counter((e["pattern"], e["direction"]) for e in b[3])
                        differences["same_observation"] += sum((left_keys & right_keys).values())
                        differences["baseline_only"] += sum((left_keys - right_keys).values())
                        differences["variant_only"] += sum((right_keys - left_keys).values())
                    study.observe(s,stamp,price,entries,b[3],event_uncertain)
                    dl,dr=arbitrate(entries,price),arbitrate(b[3],price)
                    record_decision(decisions["BASELINE_OFF"],dl,event_uncertain)
                    record_decision(decisions["ADVANCED_ON"],dr,event_uncertain)
                    ls,rs=dl["selected"],dr["selected"]
                    if not event_uncertain:
                        direction_pairs[(ls or {}).get("direction","ABSTAIN")+"->"+
                                        (rs or {}).get("direction","ABSTAIN")]+=1
                    unified.observe(s,stamp,price,[ls] if ls else [],[rs] if rs else [],event_uncertain)
                    el=episode_gates["BASELINE_OFF"].observe(s,event_key,stamp,price,ls,event_uncertain)
                    er=episode_gates["ADVANCED_ON"].observe(s,event_key,stamp,price,rs,event_uncertain)
                    episode_study.observe(s,stamp,price,[el] if el else [],[er] if er else [],event_uncertain)
                    counts["paired_forward_observations"] += 1
    if not frames or digest.hexdigest()!=expected_sha256.lower():
        raise ValueError("empty or mismatched corpus")
    result = study.report()
    grouped = unified.report()
    episode_report=episode_study.report()
    episode_counts={p:g.report() for p,g in episode_gates.items()}
    for p,c in episode_counts.items():
        if c["event_selected"]!=decisions[p]["selected_entries"]:
            raise ValueError("episode/event accounting mismatch")
        for h in HORIZONS:
            if sum(x["entries"] for x in episode_report["cohorts"] if x["policy"]==p and x["horizon"]==h)!=c["admitted"]:
                raise ValueError("episode outcome accounting mismatch")
    result["structural_episode_study"]={"counts":episode_counts,"cohorts":episode_report["cohorts"],
        "quality":episode_report["quality"],"raw_event_report_preserved":True,
        "production_alert_policy_changed":False}
    for policy,counter in decisions.items():
        assert_accounting(counter)
        for h in HORIZONS:
            if sum(c["entries"] for c in grouped["cohorts"] if c["policy"]==policy and c["horizon"]==h)!=counter["selected_entries"]:
                raise ValueError("unified outcome accounting mismatch")
    result["unified_arbitration"]={"cohorts":grouped["cohorts"],"quality":grouped["quality"],
        "counts":{p:dict(c) for p,c in decisions.items()},
        "direction_pairs_on_verified_frames":dict(direction_pairs),
        "representative_rule":"fixed SWING_EXHAUSTION then COMPRESSION_REVERSAL then V_REVERSAL",
        "conflict_policy":"same-event opposite-direction abstention",
        "cross_event_overlap_resolved":False,"raw_detector_outcomes_preserved":True}
    for policy,key in (("BASELINE_OFF","baseline_entries"),("ADVANCED_ON","enabled_entries")):
        if any(sum(c["entries"] for c in result["cohorts"] if c["policy"]==policy and c["horizon"]==h)
               !=counts[key] for h in HORIZONS):
            raise ValueError("entry accounting mismatch")
    if research_policy is not None:
        for cohort in result["cohorts"]:
            cohort["policy"] = "BASELINE" if cohort["policy"] == "BASELINE_OFF" else research_policy.upper()
        grouped=result["unified_arbitration"]
        for cohort in grouped["cohorts"]:
            cohort["policy"]="BASELINE" if cohort["policy"]=="BASELINE_OFF" else research_policy.upper()
        grouped["counts"]={"BASELINE":grouped["counts"]["BASELINE_OFF"],
                            research_policy.upper():grouped["counts"]["ADVANCED_ON"]}
        ep=result["structural_episode_study"]
        for cohort in ep["cohorts"]:
            cohort["policy"]="BASELINE" if cohort["policy"]=="BASELINE_OFF" else research_policy.upper()
        ep["counts"]={"BASELINE":ep["counts"]["BASELINE_OFF"],research_policy.upper():ep["counts"]["ADVANCED_ON"]}
        result.pop("lead", None)  # advanced-direct lead is not applicable
        result["research_policy"] = research_policy
        if research_policy==COMBINED_POLICY:
            result["combined_spot_context_enabled"]=True
            result["combined_frozen_scale_agreement_required"]=True
        result["entry_comparison_on_verified_frames"] = dict(differences)
        result["advanced_entry_enabled"] = research_policy == RSI_POLICY
        if research_policy==RSI_POLICY:
            result["rsi_confirmation"]={"buy_min":60,"sell_max":40,"period":14,"bar_seconds":60,
                "both_comparison_engines_advanced_enabled":True,"no_live_policy_change":True,
                "existing_advanced_episode_retirement_unchanged":True}
    if compare_futures_intelligence:
        # All cohorts use the historical internal policy labels. Expose their
        # exact meaning without changing accounting or claiming direct-entry lead.
        result["policy_labels"] = {"BASELINE_OFF":"FUTURES_INTELLIGENCE_OFF",
                                   "ADVANCED_ON":"FUTURES_INTELLIGENCE_ON"}
        result["entry_comparison_on_verified_frames"] = dict(differences)
        result["comparison"] = "FUTURES_INTELLIGENCE_OFF_VS_ON"
        result["advanced_entry_enabled"] = False
        result.pop("lead",None)
    blockers=["INDEPENDENT_PROVENANCE_NOT_VERIFIED","NO_PREDECLARED_MARKET_ACCEPTANCE_THRESHOLDS"]
    if source_kind=="synthetic":
        blockers.append("SYNTHETIC_CORPUS")
    for s in SYMBOLS:
        if not verified[s]["verified"]:
            blockers.append(s+":NO_VERIFIED_FORWARD_OBSERVATIONS")
        if verified[s]["uncertain"]:
            blockers.append(s+":UNCERTAIN_FORWARD_OBSERVATIONS")
    if not counts["baseline_entries"] or not counts["enabled_entries"]:
        blockers.append("INSUFFICIENT_ENTRY_COMPARISON")
    result["market_acceptance"]={"status":"NOT_CERTIFIED","blockers":blockers,
        "by_symbol":{s:{**dict(verified[s]),"verified":verified[s]["verified"],
                        "uncertain":verified[s]["uncertain"],"source_days":sorted(source_days[s])}
                     for s in SYMBOLS},
        "corpus_kind_is_self_declared":True,"automatic_promotion":False}
    return {**result, "frames":frames,"sha256":digest.hexdigest(),"source_kind":source_kind,
            **dict(counts),"horizons":list(HORIZONS),"target_definition":"1R from observed entry using frozen invalidation",
            "lead_definition": (None if research_policy is not None or compare_futures_intelligence else "one-to-one later same-pattern/direction baseline association within 64 forward observations before invalidation; not proof of same reversal"),
            "baseline_definition":("corrected default with advanced direct enabled; daily context/checkpoint absent" if research_policy==RSI_POLICY else "consolidated corrected default (adverse excursion + bounded spread)"),
            "daily_context_replayed":False,"checkpoint_replayed":False,"production_accuracy_certified":False,
            "correlated_outcomes_not_independent":True,"provenance_independently_verified":False,
            "orders_enabled":False,"external_notifications_sent":False}
