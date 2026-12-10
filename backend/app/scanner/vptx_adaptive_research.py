"""Detached research policies; no live service imports or runtime toggles."""
from app.scanner.vptx_early_entry import early_candidates, FAST_TICKS, MICRO_TICKS
from app.scanner.vptx_pressure import flow_window

POLICIES = ("adaptive_flow", "multiscale_swing")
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


def research_candidates(ticks, policy):
    if policy not in POLICIES:
        raise ValueError("unknown VPT-X research policy")
    if policy == "adaptive_flow":
        return early_candidates(ticks, micro_ticks=adaptive_micro_count(ticks))
    baseline = early_candidates(ticks)
    if len(ticks) < LONG_SLOW + LONG_FAST:
        return baseline
    # Compare a dedicated wider swing route, not a vote from correlated
    # detectors. Compression and V keep their exact baseline policy.
    alternate = early_candidates(ticks, context_ticks=LONG_CONTEXT,
                                 slow_ticks=LONG_SLOW, fast_ticks=LONG_FAST,
                                 micro_ticks=MICRO_TICKS)
    swings = {c["direction"]: c for c in alternate if c["pattern"] == "SWING_EXHAUSTION"}
    return [swings[c["direction"]] if c["pattern"] == "SWING_EXHAUSTION" else c
            for c in baseline]
