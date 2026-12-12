"""Offline independent observed-price move inventory, not a live signal rule."""
from bisect import bisect_left, bisect_right
from collections import Counter
from math import isfinite

NS = 1_000_000_000
SYMBOLS = ("NIFTY", "BANKNIFTY")
WINDOW_NS = 60 * NS
MAX_GAP_NS = 5 * NS
DIRECTIONS = ("BULLISH", "BEARISH")


def validate_move_bps(value):
    if type(value) not in (int, float) or not isfinite(value) or not 0 < value <= 1000:
        raise ValueError("move audit barrier must be positive finite bps, at most 1000")
    return float(value)


def observed_move_audit(spot_tapes, accepted, *, barrier_bps):
    """Enumerate nonoverlapping observed windows before matching alerts.

    A crossing is a sampled displacement from the window's first spot,
    not an inferred move onset. Compare actual replay decision clocks to
    the observed source crossing; neither exchange aggressor identity nor
    Telegram delivery is established. Missing coverage censors a window.
    """
    barrier_bps = validate_move_bps(barrier_bps)
    by_key = {(symbol, side): [] for symbol in SYMBOLS for side in DIRECTIONS}
    for event in accepted:
        by_key[(event["underlying"], event["direction"])].append(event)
    for events in by_key.values():
        events.sort(key=lambda event: (event["decision_ns"], event["event_id"]))
    clocks = {key: [event["decision_ns"] for event in events]
              for key, events in by_key.items()}
    summaries = {}
    moves = []
    for symbol in SYMBOLS:
        tape = spot_tapes[symbol]
        stamps = [stamp for stamp, _ in tape]
        counts = Counter(windows=0, covered_windows=0, censored_windows=0,
                         no_crossing_windows=0, observed_crossings=0,
                         before_crossing=0, at_crossing=0, after_crossing=0,
                         no_matched_alert=0)
        censored = Counter()
        start = 0
        while start < len(tape):
            anchor_ns, anchor_price = tape[start]
            end_ns = anchor_ns + WINDOW_NS
            end = bisect_right(stamps, end_ns, lo=start+1)
            boundary = bisect_left(stamps, end_ns, lo=start+1)
            counts["windows"] += 1
            # Check the bracket around the endpoint and every observed
            # inter-sample gap. Never invent a close or fill missing ticks.
            reason = None
            if boundary >= len(tape):
                reason = "SESSION_OR_TAPE_TAIL"
            elif any(stamps[i]-stamps[i-1] > MAX_GAP_NS
                     for i in range(start+1, boundary+1)):
                reason = "OBSERVATION_GAP"
            if reason is not None:
                counts["censored_windows"] += 1
                censored[reason] += 1
                start = end
                continue
            counts["covered_windows"] += 1
            crossings = {}
            for stamp, price in tape[start+1:end]:
                move_bps = (price-anchor_price)*10000/anchor_price
                side = ("BULLISH" if move_bps >= barrier_bps else
                        "BEARISH" if move_bps <= -barrier_bps else None)
                if side is not None and side not in crossings:
                    crossings[side] = (stamp, price, move_bps)
            if not crossings:
                counts["no_crossing_windows"] += 1
            for side, (cross_ns, price, signed_bps) in crossings.items():
                key = (symbol, side)
                times = clocks[key]
                lo = bisect_left(times, anchor_ns)
                hi = bisect_right(times, end_ns, lo=lo)
                match = by_key[key][lo] if lo < hi else None
                decision = match["decision_ns"] if match else None
                label = ("no_matched_alert" if decision is None else
                         "before_crossing" if decision < cross_ns else
                         "at_crossing" if decision == cross_ns else "after_crossing")
                counts["observed_crossings"] += 1
                counts[label] += 1
                moves.append({"underlying": symbol, "direction": side,
                              "window_start_ns": anchor_ns, "window_end_ns": end_ns,
                              "anchor_spot": anchor_price, "crossing_source_ns": cross_ns,
                              "crossing_spot": price, "crossing_move_bps": round(signed_bps, 8),
                              "matching_status": label.upper(),
                              "matched_event_id": match["event_id"] if match else None,
                              "matched_decision_ns": decision,
                              "lead_seconds_to_observed_crossing":
                                  (cross_ns-decision)/NS if decision is not None else None,
                              "same_direction_alert_count": hi-lo})
            start = end
        summaries[symbol] = {**dict(counts), "censored_reasons": dict(censored)}
    return {"contract": "iv-observed-move-audit-v1",
            "policy": {"barrier_bps": barrier_bps, "window_seconds": WINDOW_NS/NS,
                       "max_observation_gap_seconds": MAX_GAP_NS/NS,
                       "anchor": "FIRST_OBSERVED_SPOT_NONOVERLAPPING_WINDOWS",
                       "match": "FIRST_SAME_DIRECTION_ACCEPTED_DECISION_INSIDE_WINDOW"},
            "scope": "SUPPLIED_EVALUATOR_SPOT_OBSERVATIONS_ONLY",
            "move_onset_measured": False, "true_missed_move_rate_certified": False,
            "live_accuracy_certified": False, "indices": summaries, "moves": moves}
