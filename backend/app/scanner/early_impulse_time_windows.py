"""Legacy elapsed-time selection and read-only latest-mode coverage diagnostics."""
from __future__ import annotations

from collections.abc import Mapping, Sequence

from app.scanner.early_impulse_synchronized_snapshot import TimedQuote

NS = 1_000_000_000
EVALUATION_INTERVAL_NS = 100_000_000
HORIZONS = (30, 60, 180)
# At most one aligned frame per evaluation interval, plus an anchor and
# synchronization/gap tolerance. Never retain a full trading session.
MAX_ALIGNED_FRAMES = (HORIZONS[-1] * NS + 5 * NS) // EVALUATION_INTERVAL_NS + 2
Frame = Mapping[str, TimedQuote]


def elapsed_ns(first: Frame, last: Frame) -> int:
    """Conservative coverage: every role must span the horizon on BOTH clocks."""
    return min(
        min(last[key].timestamp_ns - first[key].timestamp_ns,
            (last[key].exchange_timestamp_ns or 0) - (first[key].exchange_timestamp_ns or 0))
        for key in last
    )


def windows(frames: Sequence[Frame], *, max_anchor_age_ns: int,
            spot_key: str, future_key: str) -> tuple[dict[int, Sequence[Frame]], dict]:
    """Select the newest causal anchor at/before each horizon; no interpolation.

    An anchor more than one valid frame interval older than the target does not
    establish coverage. The caller owns continuity and lifecycle fences.
    """
    selected: dict[int, Sequence[Frame]] = {}
    diagnostics = {}
    if not frames:
        return selected, {str(h): {"ready": False, "coverage_seconds": 0.0,
                                  "samples": 0} for h in HORIZONS}
    last = frames[-1]
    coverage = max(0, elapsed_ns(frames[0], last))
    for horizon in HORIZONS:
        target = horizon * NS
        # All role timestamps are nondecreasing; coverage is monotone
        # with anchor index. Binary search avoids scanning all 180s at 10Hz.
        low, high = 0, len(frames)
        while low < high:
            mid = (low + high) // 2
            if elapsed_ns(frames[mid], last) >= target:
                low = mid + 1
            else:
                high = mid
        anchor = low - 1 if low else None
        sample_count = 0 if anchor is None else len(frames) - anchor
        span = 0 if anchor is None else elapsed_ns(frames[anchor], last)
        ready = anchor is not None and sample_count >= 3 and span <= target + max_anchor_age_ns
        diagnostic = {"ready": ready, "coverage_seconds": round(min(coverage, target) / NS, 3),
                      "samples": sample_count if ready else 0}
        if ready:
            group = frames[anchor:]
            selected[horizon] = group
            first = group[0]
            diagnostic.update({
                "span_seconds": round(span / NS, 3),
                "spot_move_bps": round((last[spot_key].price / first[spot_key].price - 1) * 10000, 4),
                "basis_change": round((last[future_key].price - last[spot_key].price)
                                      - (first[future_key].price - first[spot_key].price), 4),
            })
        diagnostics[str(horizon)] = diagnostic
    return selected, diagnostics


def observation_coverage(histories: Mapping[str, Sequence[TimedQuote]],
                         required: Sequence[str]) -> dict:
    """Read-only span of actual per-role observations; never selects score inputs."""
    available = bool(required) and all(histories.get(key) for key in required)
    span = min((histories[key][-1].timestamp_ns - histories[key][0].timestamp_ns
                for key in required), default=0) if available else 0
    samples = min((len(histories[key]) for key in required), default=0) if available else 0
    return {str(h): {"ready": span >= h * NS, "coverage_seconds": round(min(span, h * NS) / NS, 3),
                     "span_seconds": round(span / NS, 3), "samples": samples}
            for h in HORIZONS}
