"""Detached one-attempt retest study after an observed no-chase miss."""
from app.scanner.vptx_live_worker import LiveScanner
from app.scanner.vptx_entry_evidence import finite

POLICY = "structural_retest"


def frozen_retest(candidate):
    return ((candidate.get("anchor") or {}).get("calibration") or {}).get("retest_research")


class RetestMixin:
    """Bounded state per symbol/pattern/side; never imported by live service.

    The baseline remains an alternative for independently distinct setups.
    A retest may relax only the requirement that the new extreme be a full
    unit from the old extreme, never the requirement for a fresh pivot,
    measured absorption, actual re-arm or later actual control transfer.
    """
    retest_enabled = False

    def reset(self, symbol, reason="SYMBOL_RESET"):
        if self.retest_enabled:
            for key in tuple(getattr(self,"_retests",{})):
                if key[0]==symbol:
                    self._retests.pop(key,None)
        return super().reset(symbol,reason)

    def _distinct_rearm(self,candidate,retired):
        if super()._distinct_rearm(candidate,retired):
            return True
        evidence=(candidate.get("calibration") or {}).get("retest_research")
        return bool(self.retest_enabled and retired and evidence and
                    evidence["old_arm_signal_id"]==retired.get("arm_signal_id"))

    def _retest_candidate(self,c,track,side,event_key,entry_evidence):
        old=track["anchor"]
        unit=max(c["unit"],old["unit"])
        current=side*c["price"]
        old_limit=side*old["entry_limit"]
        old_stop=side*old["invalidation_price"]
        old_floor=side*old["extreme_price"]
        # Price invalidation and exhaustion cap the episode; no elapsed-time
        # rejection. The old risk budget remains a strict outer boundary.
        if current<=old_stop or max(current,track["peak"])>old_limit+4*old["unit"]:
            return c,"RETIRED_PRICE_BOUNDARY",True
        track["peak"]=max(track["peak"],current)
        if not entry_evidence:
            return c,"QUOTE_UNAVAILABLE",False
        if track["peak"]-current>=unit and current<=old_limit:
            if track["trough"] is None or current<track["trough"]:
                track["trough"]=current
                track["retest_event"]=event_key
                return c,"PULLBACK_OBSERVED",False
        if track["trough"] is None or event_key==track["retest_event"]:
            return c,"WAIT_PULLBACK",False
        if super()._distinct_rearm(c,old):
            return c,"BASELINE_DISTINCT_STRUCTURE",False
        pressure=c.get("pressure") or {}
        if (not c["setup_ready"] or c["control_shift"] or
                pressure.get("absorption") is not True or pressure.get("failed_continuation") is not True):
            return c,"RENEWED_SETUP_UNAVAILABLE",False
        floor,pivot,limit,stop=(side*c[k] for k in
                ("extreme_price","micro_pivot","entry_limit","invalidation_price"))
        limit=min(limit,old_limit)
        margin=c.get("pivot_margin",.25*c["unit"])
        # A new observed bounce out of the retest low and a materially new
        # favorable pivot; preserve the old stop floor and outer no-chase.
        if not (old_floor<=floor<=current and abs(floor-track["trough"])<=unit
                and .25*unit<=current-track["trough"]<=1.5*unit
                and pivot-side*old["micro_pivot"]>=unit
                and old_stop<=stop<current<=limit
                and current<=pivot+margin<limit):
            return c,"FRESH_ANCHOR_UNAVAILABLE",False
        meta={"old_arm_signal_id":old["arm_signal_id"],
              "miss_event":track["miss_event"],"retest_event":track["retest_event"],
              "new_arm_event":event_key,"old_limit":old["entry_limit"],
              "old_stop":old["invalidation_price"],"retest_price":side*track["trough"],
              "observed_peak":side*track["peak"]}
        return ({**c,"entry_limit":side*limit,
                 "calibration":{**(c.get("calibration") or {}),"retest_research":meta}},
                "NEW_RETEST_SETUP",False)

    def _lifecycle(self,symbol,candidate,now_ms,stamp,*,event_key=None,
                   transition=True,entry_evidence=True,notify=True):
        if not self.retest_enabled:
            return super()._lifecycle(symbol,candidate,now_ms,stamp,event_key=event_key,
                transition=transition,entry_evidence=entry_evidence,notify=notify)
        if not hasattr(self,"_retests"):
            self._retests={}
        key=(symbol,candidate["pattern"],candidate["direction"])
        prior=self.states.get(symbol,{}).get(key[1:])
        event_key=stamp if event_key is None else event_key
        side=1 if candidate["direction"]=="BUY" else -1
        track=self._retests.get(key)
        reason=None
        if track:
            retired=(prior.get("retired_anchor") or prior.get("anchor")) if prior else None
            if not retired or retired.get("arm_signal_id")!=track["anchor"]["arm_signal_id"]:
                self._retests.pop(key,None)
                track=None
            elif transition and event_key!=track["last_event"]:
                track["last_event"]=event_key
                candidate,reason,done=self._retest_candidate(candidate,track,side,event_key,entry_evidence)
                if done:
                    self._retests.pop(key,None)
        out=super()._lifecycle(symbol,candidate,now_ms,stamp,event_key=event_key,
            transition=transition,entry_evidence=entry_evidence,notify=notify)
        if transition and out["status"]=="ARMED" and (not prior or prior["status"]!="ARMED"):
            self._retests.pop(key,None)
        if (transition and prior and prior["status"]=="ARMED" and prior.get("entry_at_ms") is None
                and out["status"]=="MISSED" and out["lifecycle_reason"]=="NO_CHASE_BOUNDARY"
                and event_key!=prior["anchor"]["armed_event_key"] and not frozen_retest(prior)):
            anchor=prior["anchor"]
            if anchor.get("arm_signal_id") and finite(anchor["unit"]) and anchor["unit"]>0:
                self._retests[key]={"anchor":dict(anchor),"miss_event":event_key,
                    "last_event":event_key,"peak":side*candidate["price"],"trough":None,
                    "retest_event":None}
                reason="MISSED_EPISODE_OBSERVED"
        if reason:
            out["retest_diagnostic"]=reason
        return out


class RetestScanner(RetestMixin,LiveScanner):
    retest_enabled=True
