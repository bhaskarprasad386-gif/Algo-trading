"""Small deterministic projection of an original accepted IV outbox payload.

Only offline callers use this. Delivery and lifecycle mutations are excluded;
event ID is checked separately, and no raw notification metadata is exported.
"""
from datetime import date
from math import isfinite

SYMBOLS=("NIFTY","BANKNIFTY")
STRATEGIES=("IV_VOLUME_MOMENTUM","OI_WALL_REJECTION")
IDENTITY=("underlying","strategy","direction","expiry","strike","observed_at_ns")
VALUES=("option_type","state","spot","premium","iv_change_points","volume_ratio","reason")
FIELDS=(*IDENTITY,*VALUES)
CONTRACT="iv-accepted-publication-evidence-v1"


def projection(payload):
    if not isinstance(payload,dict) or not set(FIELDS)<=set(payload):
        raise ValueError("missing original publication fields")
    p={k:payload[k] for k in FIELDS}
    def number(v):
        return type(v) in (int,float) and isfinite(v)
    if (p["underlying"] not in SYMBOLS or p["strategy"] not in STRATEGIES
            or p["direction"] not in ("BULLISH","BEARISH") or p["option_type"] not in ("CE","PE")
            or p["state"]!="EARLY_ENTRY" or not isinstance(p["expiry"],str)
            or date.fromisoformat(p["expiry"]).isoformat()!=p["expiry"]
            or type(p["observed_at_ns"]) is not int or not 0<p["observed_at_ns"]<2**63
            or any(not number(p[k]) or p[k]<=0 for k in ("strike","spot"))
            or any(p[k] is not None and not number(p[k]) for k in ("premium","iv_change_points","volume_ratio"))
            or not isinstance(p["reason"],str) or len(p["reason"])>4096):
        raise ValueError("invalid original publication values")
    # Canonicalize SQLite REAL vs JSON integer representations; no rounding.
    for key in ("strike","spot","premium","iv_change_points","volume_ratio"):
        if p[key] is not None:
            p[key]=float(p[key])
    return p


def from_payload(payload):
    return {"contract":CONTRACT,"values":projection(payload)}


def validate(evidence, row):
    if (not isinstance(evidence,dict) or set(evidence)!={"contract","values"}
            or evidence["contract"]!=CONTRACT or not isinstance(evidence["values"],dict)
            or set(evidence["values"])!=set(FIELDS)):
        raise ValueError("unsupported accepted publication evidence")
    p=projection(evidence["values"])
    if any(row[k]!=p[k] for k in (*IDENTITY,"spot")):
        raise ValueError("publication evidence differs from accepted event")
    return p
