"""Opt-in VPT-X use of common futures pressure. No trade or broker I/O."""
from dataclasses import asdict
from datetime import datetime
from zoneinfo import ZoneInfo

from .common_futures_evidence import LaneIdentity, Observation
from .common_futures_pressure import FuturesPressureLane, Pressure

IST = ZoneInfo("Asia/Kolkata")


class ReversalPressure:
    """One bounded pressure lane per index; source/identity fencing remains local."""
    __slots__ = ("lane", "identity", "sequence")

    def __init__(self):
        self.lane = self.identity = None
        self.sequence = 0

    def observe(self, symbol, generation, row, spot=None):
        source = row.get("timestamp_ns")
        if type(source) is not int or not 0 < source < 10**19:
            self.lane = self.identity = None
            return None
        try:
            day = datetime.fromtimestamp(source // 10**9, IST).date().isoformat()
            identity = LaneIdentity(symbol, row.get("key"), row.get("expiry"),
                                    row.get("session"), str(generation), day)
        except (TypeError, ValueError, OverflowError, OSError):
            self.lane = self.identity = None
            return None
        if identity != self.identity:
            self.identity = identity
            self.lane = FuturesPressureLane(identity)
            self.sequence = 0
        self.sequence += 1
        # Only spot already observed at or before this futures event. The
        # caller passes the current working spot tape, not a completed frame.
        ss = spot.get("timestamp_ns") if spot else None
        causal = (type(ss) is int and 0 < ss <= source and
                  type(spot.get("received_ns")) is int and
                  type(row.get("received_ns")) is int and
                  0 < spot["received_ns"] <= row["received_ns"] and
                  datetime.fromtimestamp(ss // 10**9, IST).date().isoformat() == day)
        return self.lane.observe(Observation(
            identity, self.sequence, source, row.get("price"), row.get("volume"),
            row.get("oi"), row.get("bid"), row.get("ask"), row.get("bid_qty"),
            row.get("ask_qty"), spot.get("price") if causal else None,
            ss if causal else None))


def apply_reversal_pressure(candidate, pressure):
    """Add narrow, explicit alternative evidence, not a global score boost.

    A new pre-arm still requires all original geometric/adverse/near/budget
    conditions. Only a missing absorption condition can be substituted by
    the current volume-backed absorption and opposite-side refill proxy.
    A confirmed common control shift can support an existing armed pivot
    crossing, never create a direct entry or bypass its no-chase boundary.
    Current persistent opposing pressure vetoes new entry/arm; existing
    active/invalidation lifecycle still runs. Missing evidence is neutral.
    """
    if not isinstance(pressure, Pressure):
        candidate["futures_pressure_decision"] = {"status": "UNAVAILABLE"}
        return True
    direction = {"BUY": "BULLISH", "SELL": "BEARISH"}.get(candidate.get("direction"))
    if direction is None:
        return True
    persistent = pressure.status == "PERSISTENT" and pressure.persistence >= 2
    opposed = persistent and pressure.direction is not None and pressure.direction != direction
    aligned = persistent and pressure.direction == direction
    relation = "OPPOSED" if opposed else "ALIGNED" if aligned else "NEUTRAL"
    blockers = candidate.get("arm_blockers", [])
    components = candidate.get("components", {})
    absorption = (pressure.absorption_proxy == direction and
                  pressure.refill_support == direction and
                  pressure.spread_expansion is not True and
                  pressure.evidence.volume_delta is not None and
                  pressure.evidence.volume_delta > 0)
    alternative_arm = bool(not opposed and not candidate.get("control_shift")
                           and set(blockers) == {"ABSORPTION"} and absorption)
    alternative_shift = bool(aligned and pressure.control_shift == direction
                             and components.get("pattern_geometry", 0) > 0
                             and components.get("adverse_impulse", 0) > 0)
    candidate["futures_pressure_decision"] = {
        "status": relation, "alternative_absorption": alternative_arm,
        "alternative_control_shift": alternative_shift,
        "oi_positioning": pressure.evidence.positioning,
        "evidence": asdict(pressure),
    }
    if alternative_arm:
        candidate["setup_ready"] = True
        candidate["arm_blockers"] = []
        # Score components remain explicit and bounded, no double counting.
        updated = {**components, "impact_decay": 20}
        candidate["components"] = updated
        candidate["score"] = sum(updated.values())
        candidate["evidence"] = [v for v in candidate.get("evidence", [])
                                 if v != "NO_QUALIFIED_PRE_ARM"] + ["COMMON_ABSORPTION_PROXY"]
    # This field is used only by the already-armed branch in the lifecycle.
    candidate["common_control_shift"] = alternative_shift
    return not opposed
