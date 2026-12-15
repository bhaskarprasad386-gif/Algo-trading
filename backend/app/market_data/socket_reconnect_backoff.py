"""Per-group recovery pacing. Caller owns the manager state lock.

No broker calls, worker, sleeps, exchange timestamps, or tick filtering.
"""
from dataclasses import dataclass


@dataclass
class Failure:
    generation: int
    count: int
    deadline: float
    reason: str
    stable_since: float | None = None
    last_delivery: float | None = None


class SocketReconnectBackoff:
    def __init__(self, enabled=False):
        self.enabled = enabled
        self.groups = {}
        self.deferred = 0
        self.resets = 0

    def failed(self, group, generation, now, reason):
        if not self.enabled or generation is None:
            return
        previous = self.groups.get(group)
        if previous is not None and generation <= previous.generation:
            return
        count = min(6, previous.count + 1 if previous else 1)
        # Preserve immediate first recovery, pace repeated short-lived generations.
        delay = 0 if count == 1 else min(60, 5 * 2 ** (count - 2))
        self.groups[group] = Failure(generation, count, now + delay, reason)

    def remaining(self, group, now):
        state = self.groups.get(group)
        return max(0.0, state.deadline - now) if state else 0.0

    def blocked(self, group, now):
        if self.remaining(group, now) > 0:
            self.deferred += 1
            return True
        return False

    def delivered(self, group, generation, now):
        state = self.groups.get(group)
        if state is None or generation is None or generation <= state.generation:
            return
        # A single delivered tick is not proof a flapping transport recovered.
        # This is an operational delivery clock only, not a source-time gate.
        if state.last_delivery is None or now - state.last_delivery > 15:
            state.stable_since = now
        state.last_delivery = now
        if now - state.stable_since >= 30:
            self.groups.pop(group, None)
            self.resets += 1

    def retain(self, desired):
        for group in self.groups.keys() - desired:
            self.groups.pop(group, None)

    def snapshot(self, now):
        return {"enabled": self.enabled, "deferred_admissions": self.deferred,
                "stable_delivery_resets": self.resets,
                "groups": {f"{g.mode}:{g.shard}": {
                    "last_failed_generation": s.generation,
                    "failure_streak": s.count,
                    "remaining_seconds": round(self.remaining(g, now), 3),
                    "last_failure_reason": s.reason,
                    "stable_delivery_seconds": round(s.last_delivery - s.stable_since, 3)
                        if s.last_delivery is not None and s.stable_since is not None else 0,
                } for g, s in self.groups.items()}}
