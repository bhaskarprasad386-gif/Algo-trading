"""Detached research policies; no live service imports or runtime toggles."""
from app.scanner.vptx_early_entry import early_candidates, FAST_TICKS, MICRO_TICKS
from app.scanner.vptx_pressure import flow_window
from app.scanner.vptx_adaptive_geometry import calibrate_geometry

from app.scanner.vptx_quote_research import POLICY, quote_anticipation
from app.scanner.vptx_corridor_research import POLICY as CORRIDOR_POLICY, annotate as annotate_corridor

from app.scanner.vptx_sparse_research import POLICY as SPARSE_POLICY, sparse_candidates

POLICIES = (SPARSE_POLICY, "adaptive_flow", "multiscale_swing", "gradual_exhaustion", "independent_geometry", POLICY, CORRIDOR_POLICY)
LONG_SLOW = 90
LONG_FAST = 12
LONG_CONTEXT = 150


def adaptive_micro_count(ticks, *, short=MICRO_TICKS, maximum=FAST_TICKS):
    """Expand only for insufficient classified coverage, not weak direction.

    No skipping quiet intervals, no fabricated trades, no searching for a
    desired side. The live pressure evaluator still requires actual latest
    favorable volume and forward price movement, even after expansion.
    """
    if len(ticks) < maximum:
        return short
    local = flow_window(ticks[-short:], 1)
    if local["qualified"]:
        return short
    latest = ticks[-1]
    if latest["buy_volume"] + latest["sell_volume"] <= 0:
        return short
    return maximum if flow_window(ticks[-maximum:], 1)["qualified"] else short


def gradual_exhaustion(slow, side, unit):
    """Three disjoint prior blocks: real adverse trend, then deceleration.

    Only price/flow evidence qualifies. This is an alternate swing geometry,
    not an entry trigger; existing absorption, transfer and no-chase still
    apply. Thresholds are predeclared research hypotheses.
    """
    if len(slow) < LONG_SLOW or unit <= 0:
        return False
    blocks = [slow[-LONG_SLOW+i:-LONG_SLOW+i+30] if i < 60 else slow[-30:]
              for i in (0, 30, 60)]
    progress = []
    for i, block in enumerate(blocks):
        flow = flow_window(block, side)
        if not flow["qualified"] or flow["share"] > -.25:
            return False
        prices = [side*t["price"] for t in block]
        move = prices[0] - prices[-1]
        path = sum(abs(b-a) for a,b in zip(prices, prices[1:]))
        if move < 0 or (i < 2 and (path <= 0 or move/path < .5)):
            return False
        progress.append(move)
    first, middle, terminal = progress
    return (first >= 3*unit and middle >= 2*unit and
            terminal <= .5*min(first, middle))


def independent_geometry(c):
    """Use each pattern's pre-existing causal shadow anchor at pre-arm.

    Preserve common flow and impulse requirements, original proximity scale
    and frozen no-chase corridor. Do not count overlapping patterns as votes.
    """
    g = c["pattern_geometry_shadow"]
    side = 1 if c["direction"] == "BUY" else -1
    unit, margin = c["unit"], c["pivot_margin"]
    extreme = g["invalidation"] + side*c["calibration"]["invalidation_buffer"]
    price, pivot, limit, stop = c["price"], g["pivot"], g["entry_limit"], g["invalidation"]
    near = 0 <= side*(price-extreme) <= 1.5*unit
    feasible = side*(limit-pivot) > margin and side*(limit-price) >= 0 and side*(price-stop) > 0
    blockers = [b for b in c["arm_blockers"] if b not in {"ENTRY_BUDGET","EXTREME_PROXIMITY"}]
    if not near:
        blockers.append("EXTREME_PROXIMITY")
    if not feasible:
        blockers.append("ENTRY_BUDGET")
    components = {**c["components"], "near_extreme": 15 if near else 0}
    evidence = [x for x in c["evidence"] if x not in {"NEAR_EXTREME","NO_QUALIFIED_PRE_ARM"}]
    if near:
        evidence.append("NEAR_EXTREME")
    if blockers:
        evidence.append("NO_QUALIFIED_PRE_ARM")
    diagnostic=c.get("entry_geometry")
    diagnostic = ({**diagnostic,"available_room_points":side*(limit-pivot)-margin,
                   "trigger_boundary":pivot+side*margin,"no_chase_boundary":limit,
                   "feasible":side*(limit-pivot)>margin} if diagnostic is not None else None)
    return {**c, **({"entry_geometry":diagnostic} if diagnostic is not None else {}),
            "micro_pivot":pivot, "extreme_price":extreme,
            "entry_limit":limit, "invalidation_price":stop,
            "setup_ready":not blockers, "arm_blockers":blockers,
            "components":components, "score":sum(components.values()), "evidence":evidence}


def research_candidates(ticks, policy, *, calibrator=calibrate_geometry):
    if policy not in POLICIES:
        raise ValueError("unknown VPT-X research policy")
    if policy == SPARSE_POLICY:
        return sparse_candidates(ticks)
    if policy == "adaptive_flow":
        return early_candidates(ticks, micro_ticks=adaptive_micro_count(ticks), calibrator=calibrator)
    baseline = early_candidates(ticks, calibrator=calibrator)
    if policy == CORRIDOR_POLICY:
        return annotate_corridor(baseline,ticks)
    if policy == POLICY:
        views = {side:quote_anticipation(ticks,side,baseline[0]["unit"])
                 for side in (1,-1)} if baseline else {}
        return [{**c, "quote_anticipation":views[1 if c["direction"]=="BUY" else -1]}
                for c in baseline]
    if policy == "independent_geometry":
        return [independent_geometry(c) for c in baseline]
    if len(ticks) < LONG_SLOW + LONG_FAST:
        return baseline
    # Compare a dedicated wider swing route, not a vote from correlated
    # detectors. Compression and V keep their exact baseline policy.
    alternate = early_candidates(ticks, context_ticks=LONG_CONTEXT,
                                 slow_ticks=LONG_SLOW, fast_ticks=LONG_FAST,
                                 micro_ticks=MICRO_TICKS, calibrator=calibrator,
                                 swing_geometry=gradual_exhaustion if policy == "gradual_exhaustion" else None)
    swings = {c["direction"]: c for c in alternate if c["pattern"] == "SWING_EXHAUSTION"}
    return [swings[c["direction"]] if c["pattern"] == "SWING_EXHAUSTION" else c
            for c in baseline]
