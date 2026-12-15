"""Detached sparse-activity scale study; no production policy import."""
from statistics import median
from app.scanner.vptx_adaptive_geometry import calibrate_geometry
from app.scanner.vptx_early_entry import early_candidates, SLOW_TICKS, FAST_TICKS

POLICY = "sparse_calibration"
REFERENCE_COUNT = 60
MIN_REFERENCE_MOVES = 12
MIN_LOCAL_MOVES = 6


def sparse_geometry(slow, price, reference):
    """Bound sparse local noise against a disjoint, earlier observed block.

    All price observations still enter normal pattern and pressure calculations.
    Retain the default scale when local evidence is sufficient or the earlier
    reference cannot be supported. This is a predeclared research hypothesis,
    not a production-calibrated parameter.
    """
    base = calibrate_geometry(slow, price)
    reference = reference[-REFERENCE_COUNT:]
    steps = [abs(b["price"]-a["price"]) for a,b in zip(reference,reference[1:])]
    moves = [v for v in steps if v > 1e-9]
    meta = {"policy":POLICY, "reference_intervals":len(steps),
            "reference_moves":len(moves), "original_unit":base["unit"],
            "original_price_noise":base["price_noise_unit"]}
    def unchanged(reason):
        return {**base,"sparse_research":{**meta,"status":reason}}
    if base["movement_intervals"] >= MIN_LOCAL_MOVES:
        return unchanged("LOCAL_EVIDENCE_SUFFICIENT")
    if len(reference)<REFERENCE_COUNT or len(moves)<MIN_REFERENCE_MOVES:
        return unchanged("REFERENCE_INSUFFICIENT")
    floor=max(.05,price*.000005)
    ref=max(floor,median(moves))
    # Do not use the current fast window or any future observation.
    lower=max(floor,.5*ref)
    upper=max(lower,2*ref)
    raw=base["price_noise_unit"]
    noise=min(upper,max(lower,raw))
    spread=base["typical_spread"]
    cap=2*noise
    effective=min(spread,cap)
    unit=max(noise,effective)
    if noise == raw:
        return unchanged("WITHIN_REFERENCE_BAND")
    # Preserve default path/dispersion dimensionless factors to isolate
    # the change to structural scale. No alternative transfer or chase.
    return {**base,"unit":unit,"price_noise_unit":noise,
            "spread_geometry_cap":cap,"effective_geometry_spread":effective,
            "spread_geometry_capped":spread>cap,
            "pivot_margin":base["pivot_margin"]/base["unit"]*unit,
            "invalidation_buffer":base["invalidation_buffer"]/base["unit"]*unit,
            "sparse_research":{**meta,"status":"BOUNDED_HIGH" if raw>upper else "BOUNDED_LOW",
                "reference_noise":ref,"lower_noise":lower,"upper_noise":upper,
                "adjusted_unit":unit}}


def sparse_candidates(ticks):
    # Same prefix, same short-window pattern and pressure logic. The prior
    # block is strictly disjoint from the local slow and fast windows.
    reference=ticks[-(REFERENCE_COUNT+SLOW_TICKS+FAST_TICKS):-(SLOW_TICKS+FAST_TICKS)]
    return early_candidates(ticks,calibrator=lambda slow,price:sparse_geometry(slow,price,reference))
