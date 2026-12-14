"""Offline research feature contract; never imported on the live tick path.

Point-in-time captured shadow context is validated before replay. Features
are whitelisted independently of outcome labels. Missing means missing.
Accepted-alert sampling cannot estimate recall of rejected/missed setups.
"""
from math import isfinite
from datetime import date

NS=10**9
DIRECTIONS={"LONG_BUILD_UP","SHORT_COVERING","SHORT_BUILD_UP","LONG_UNWINDING","PRICE_FLAT"}


def _number(value):
    return value if type(value) in (int,float) and isfinite(value) else None


def _mapping(value):
    return value if isinstance(value,dict) else {}


def captured_futures_context(raw, *, underlying, now_ns, day):
    if raw is None:
        return None
    if not isinstance(raw,dict) or raw.get("mode")!="SHADOW_ONLY" or raw.get("signals_allowed") is not False:
        raise ValueError("invalid captured futures context")
    latest=raw.get("latest")
    if latest is None:
        # Missing-context reason is evidence, not a reconstructed observation.
        if raw.get("positioning") is not None or raw.get("basis_change_points") is not None or raw.get("evidence") is not None:
            raise ValueError("captured futures evidence without source")
        # The current quote can carry real volume/depth with missing OI.
        # Preserve bounded raw flow for the same decision function used live.
        # That function recomputes consensus and validates every source point.
        if raw.get("status") == "FUTURES_OI_UNAVAILABLE" and "market_flow" in raw:
            if (raw.get("underlying") != underlying or raw.get("session_date") != day
                    or not isinstance(raw.get("future_token"), str) or not raw["future_token"]
                    or not isinstance(raw.get("future_expiry"), str)
                    or date.fromisoformat(raw["future_expiry"]).isoformat() != raw["future_expiry"]):
                raise ValueError("captured futures identity mismatch")
            return {k:raw[k] for k in ("mode","signals_allowed","status","positioning",
                    "basis_change_points","underlying","session_date","future_token",
                    "future_expiry","market_flow")}
        return {"mode":"SHADOW_ONLY","signals_allowed":False,"status":str(raw.get("status"))[:100],
                "positioning":None,"basis_change_points":None}
    if (raw.get("underlying")!=underlying or raw.get("session_date")!=day
            or raw.get("oi_timestamp_provenance")!="QUOTE_SOURCE_ONLY"
            or not isinstance(raw.get("future_token"),str) or not raw["future_token"]):
        raise ValueError("captured futures identity mismatch")
    expiry=raw.get("future_expiry")
    if not isinstance(expiry,str) or date.fromisoformat(expiry).isoformat()!=expiry:
        raise ValueError("invalid captured futures expiry")
    def point(p):
        if not isinstance(p,dict):
            raise ValueError("invalid captured futures point")
        stamp=p.get("future_timestamp_ns")
        price=_number(p.get("future_price"))
        oi=p.get("oi")
        if (type(stamp) is not int or not 0<stamp<=now_ns or price is None or price<=0
                or type(oi) is not int or oi<=0):
            raise ValueError("invalid or future captured futures observation")
        spot,spot_stamp,basis=p.get("spot_price"),p.get("spot_timestamp_ns"),p.get("basis_points")
        if spot is None and spot_stamp is None and basis is None:
            pass
        elif (_number(spot) is None or spot<=0 or type(spot_stamp) is not int
                or not 0<spot_stamp<=now_ns or _number(basis) is None
                or abs(basis-(price-spot))>1e-7):
            raise ValueError("invalid captured futures basis")
        return p
    latest=point(latest)
    evidence=raw.get("evidence")
    if evidence is None:
        if raw.get("positioning") is not None or raw.get("basis_change_points") is not None:
            raise ValueError("captured futures evidence missing")
    else:
        evidence=_mapping(evidence)
        before,after=point(evidence.get("from")),point(evidence.get("to"))
        if not before["future_timestamp_ns"]<after["future_timestamp_ns"]<=latest["future_timestamp_ns"]:
            raise ValueError("captured futures evidence order")
        dp=after["future_price"]-before["future_price"]
        do=after["oi"]-before["oi"]
        if not do or evidence.get("future_price_change")!=dp or evidence.get("oi_change")!=do:
            raise ValueError("captured futures change mismatch")
        side=("LONG_BUILD_UP" if do>0 else "SHORT_COVERING") if dp>0 else (
             ("SHORT_BUILD_UP" if do>0 else "LONG_UNWINDING") if dp<0 else "PRICE_FLAT")
        delta=None
        if (before["basis_points"] is not None and after["basis_points"] is not None
                and after["spot_timestamp_ns"]>before["spot_timestamp_ns"]):
            delta=after["basis_points"]-before["basis_points"]
        if (raw.get("positioning")!=side or evidence.get("positioning")!=side
                or evidence.get("basis_change_points")!=delta or raw.get("basis_change_points")!=delta):
            raise ValueError("captured futures derived feature mismatch")
    return raw


def accepted_signal_features(saved):
    """Only values known at alert admission; outcome fields never accessed."""
    meta=_mapping(saved.get("metadata"))
    checks=_mapping(meta.get("checks"))
    structure=_mapping(meta.get("market_structure"))
    regime=_mapping(structure.get("regime"))
    shadow=_mapping(meta.get("futures_positioning_shadow"))
    evidence=_mapping(shadow.get("evidence"))
    prior_oi=_number(_mapping(checks.get("oi_falling")).get("previous"))
    live_oi=_number(_mapping(checks.get("oi_falling")).get("live"))
    spot=_number(saved.get("spot"))
    strike=_number(saved.get("strike"))
    normalizer=spot if spot is not None and spot>0 else None
    def bps(value):
        value=_number(value)
        return value/normalizer*10000 if value is not None and normalizer else None
    return {
        "strategy":saved.get("strategy"),"direction":saved.get("direction"),
        "iv_change_points":_number(saved.get("iv_change_points")),
        "volume_ratio":_number(saved.get("volume_ratio")),
        "strike_distance_bps":bps(strike-spot) if strike is not None and normalizer else None,
        "option_oi_change_pct":100*(live_oi-prior_oi)/prior_oi if live_oi is not None and prior_oi and prior_oi>0 else None,
        "regime":regime.get("label"),
        "regime_efficiency":_number(regime.get("efficiency")),
        "support_distance_bps":bps(_mapping(structure.get("support")).get("distance_points")),
        "resistance_distance_bps":bps(_mapping(structure.get("resistance")).get("distance_points")),
        "futures_positioning":shadow.get("positioning"),
        "futures_evidence_status":shadow.get("status"),
        "basis_change_bps":bps(shadow.get("basis_change_points")),
        "futures_price_change_bps":bps(evidence.get("future_price_change")),
        "futures_oi_change":_number(evidence.get("oi_change")),
        "futures_alignment":_mapping(meta.get("futures_directional_alignment")).get("label"),
    }
