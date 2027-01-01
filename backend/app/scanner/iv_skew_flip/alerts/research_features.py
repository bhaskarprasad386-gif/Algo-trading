"""Offline research feature contract; never imported on the live tick path.

Point-in-time captured shadow context is validated before replay. Features
are whitelisted independently of outcome labels. Missing means missing.
Accepted-alert sampling cannot estimate recall of rejected/missed setups.
"""
from math import isfinite

NS=10**9
DIRECTIONS={"LONG_BUILD_UP","SHORT_COVERING","SHORT_BUILD_UP","LONG_UNWINDING","PRICE_FLAT"}


def _number(value):
    return value if type(value) in (int,float) and isfinite(value) else None


def _mapping(value):
    return value if isinstance(value,dict) else {}


def captured_futures_context(raw, *, underlying, now_ns, day):
    # Compatibility for replay callers. The compact exporter loads this
    # feature whitelist with runpy and must never import the app package.
    # Resolve the shared context validator only when actually called.
    from app.backtesting.iv_tape_context import captured_futures_context as validate
    return validate(raw, underlying=underlying, now_ns=now_ns, day=day)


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

