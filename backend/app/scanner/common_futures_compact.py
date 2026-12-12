"""Adapt compact canonical Shared Runner rows into one local pressure lane."""
from datetime import datetime
from zoneinfo import ZoneInfo

from .common_futures_evidence import LaneIdentity, Observation
from .common_futures_pressure import FuturesPressureLane

IST = ZoneInfo("Asia/Kolkata")


class CompactFuturesPressure:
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

