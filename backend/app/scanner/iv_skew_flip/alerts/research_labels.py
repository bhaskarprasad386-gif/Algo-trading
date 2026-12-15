"""Offline-only explicit directional outcome label policy.

Thresholds are supplied by research, not calibrated defaults or live gates.
An observed early adverse barrier is a failure even if price later recovers.
Strong favorable movement is a separate target, never a substitute for safety.
"""
from math import isfinite
import json
from pathlib import Path

SYMBOLS = ("NIFTY", "BANKNIFTY")
MAX_BYTES = 8192


def load_label_policy(path):
    def reject(value):
        raise ValueError("nonfinite label JSON: "+value)
    with Path(path).open("rb") as source:
        raw = source.read(MAX_BYTES+1)
    if len(raw)>MAX_BYTES:
        raise ValueError("label policy byte limit")
    return json.loads(raw,parse_constant=reject)


class DirectionalLabelPolicy:
    def __init__(self, raw):
        if (not isinstance(raw,dict) or set(raw)!={"contract","indices"}
                or raw["contract"]!="iv-directional-risk-policy-v1"
                or not isinstance(raw["indices"],dict) or set(raw["indices"])!=set(SYMBOLS)):
            raise ValueError("invalid directional label policy")
        self.indices={}
        for symbol, spec in raw["indices"].items():
            if (not isinstance(spec,dict) or set(spec)!={
                "early_horizon","strong_horizon","adverse_bps","favorable_bps","strong_bps"}):
                raise ValueError("invalid directional label fields")
            early,strong=spec["early_horizon"],spec["strong_horizon"]
            if (type(early) is not int or type(strong) is not int
                    or early not in (1,3,5,15) or strong not in (5,15,30) or early>=strong):
                raise ValueError("invalid directional label horizons")
            if any(type(spec[k]) not in (int,float) or not isfinite(spec[k])
                   or not 0<spec[k]<=1000 for k in ("adverse_bps","favorable_bps","strong_bps")):
                raise ValueError("invalid directional label barriers")
            if spec["strong_bps"]<=spec["favorable_bps"]:
                raise ValueError("strong barrier must exceed favorable barrier")
            self.indices[symbol]=dict(spec)

    def manifest(self):
        return {"contract":"iv-directional-risk-policy-v1",
                "indices":{k:dict(v) for k,v in self.indices.items()}}

    def start(self,symbol):
        return DirectionalOutcome(self.indices[symbol])


class DirectionalOutcome:
    def __init__(self,spec):
        self.spec=spec
        self.observed=0
        self.early_adverse=None
        self.early_favorable=None
        self.strong=None
        self.last_source=0

    def observe(self, *, signed_bps, source_ns):
        if (type(source_ns) is not int or source_ns<=self.last_source
                or type(signed_bps) not in (int,float) or not isfinite(signed_bps)):
            raise ValueError("invalid directional outcome observation")
        self.last_source=source_ns
        self.observed+=1
        n=self.observed
        evidence={"observation":n,"source_ns":source_ns,"signed_move_bps":signed_bps}
        if n<=self.spec["early_horizon"]:
            if self.early_adverse is None and signed_bps<=-self.spec["adverse_bps"]:
                self.early_adverse=dict(evidence)
            if self.early_favorable is None and signed_bps>=self.spec["favorable_bps"]:
                self.early_favorable=dict(evidence)
        if n<=self.spec["strong_horizon"] and self.strong is None and signed_bps>=self.spec["strong_bps"]:
            self.strong=dict(evidence)

    def result(self):
        early_complete=self.observed>=self.spec["early_horizon"]
        strong_complete=self.observed>=self.spec["strong_horizon"]
        # Positive hits are conclusive when observed; absence is known only
        # with a complete horizon. An incomplete tail is not a safe negative.
        adverse=True if self.early_adverse else False if early_complete else None
        strong=True if self.strong else False if strong_complete else None
        if self.early_adverse and self.early_favorable:
            order=("ADVERSE_FIRST" if self.early_adverse["observation"]<self.early_favorable["observation"]
                   else "FAVORABLE_FIRST")
        elif self.early_adverse:
            order="ADVERSE_FIRST"
        elif self.early_favorable:
            order="FAVORABLE_FIRST"
        elif early_complete:
            order="NO_BARRIER"
        else:
            order="CENSORED"
        if adverse is True:
            quality="EARLY_ADVERSE"
        elif adverse is None:
            quality="CENSORED"
        elif self.early_favorable:
            quality="EARLY_FAVORABLE"
        else:
            quality="NO_EARLY_BARRIER"
        return {"early_adverse_target":adverse,"strong_move_target":strong,
                "early_quality":quality,"early_barrier_order":order,
                "early_horizon_complete":early_complete,"strong_horizon_complete":strong_complete,
                "first_adverse_hit":self.early_adverse,"first_favorable_hit":self.early_favorable,
                "first_strong_hit":self.strong}
