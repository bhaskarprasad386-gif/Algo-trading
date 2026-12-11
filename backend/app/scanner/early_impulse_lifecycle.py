"""Observation-driven, bounded scanner-only impulse publication state.

No wall-clock, tick-age, timers, broker I/O, orders or new market subscriptions.
All feature evaluations still run. Only entry publication is gated.
"""
from math import isfinite


class ImpulseLifecycle:
    """One state per underlying, retained across same-spot ATM/consumer rebinding."""

    def __init__(self):
        self.identity = None
        self.active = None
        self.terminal = None
        self.candidate = None
        self.price = None
        self.serial = 0
        self.ready = False
        self.reason = "WAITING_FOR_OBSERVATION"
        self.boundary = False
        self.admitted = 0
        self.suppressed = 0
        self.targets = 0
        self.invalidations = 0

    def reset_session(self):
        self.__init__()

    def bind(self, identity):
        if identity != self.identity:
            self.reset_session()
            self.identity = identity
        else:
            self.fence()

    def fence(self):
        # No crossing is inferred during a disconnected interval. Preserve the
        # active reference levels, but discard candidate confirmation evidence.
        self.candidate = None
        self.ready = False
        self.reason = "AWAITING_POST_BOUNDARY_OBSERVATION"
        self.price = None
        if self.active is not None:
            self.boundary = True

    def observe_spot(self, price):
        if type(price) not in (float, int) or not isfinite(price) or price <= 0:
            return
        price = float(price)
        if price == self.price:
            return
        self.price = price
        self.serial += 1
        if self.active is not None:
            a = self.active
            sign = 1 if a["direction"] == "BUY" else -1
            stop = sign * (price-a["invalidation"]) <= 0
            target = sign * (price-a["target_1"]) >= 0
            if stop or target:
                kind = "INVALIDATION_OBSERVED" if stop else "TARGET_OBSERVED"
                self.invalidations += int(stop)
                self.targets += int(target)
                self.terminal = {"kind": kind, "direction": a["direction"],
                                 "exit_reference": price, "extreme": price,
                                 "risk": a["risk"], "boundary_uncertain": self.boundary,
                                 "rearmed": False}
                self.active = None
                self.candidate = None
                self.ready = False
                self.boundary = False
                self.reason = "STRUCTURAL_REARM_REQUIRED"
                # Crossing observation may not also originate a new alert.
                self.terminal["serial"] = self.serial
        elif self.terminal is not None and self.terminal["kind"] == "TARGET_OBSERVED":
            t = self.terminal
            sign = 1 if t["direction"] == "BUY" else -1
            if sign * (price-t["extreme"]) > 0:
                t["extreme"] = price
            if sign * (t["extreme"]-price) >= .25*t["risk"]:
                t["rearmed"] = True

    def evaluate(self, result):
        self.ready = False
        if self.active is not None:
            self.reason = "ACTIVE_IMPULSE"
            self.candidate = None
        elif self.price is None or not result.get("eligible"):
            self.reason = "CANDIDATE_NOT_ELIGIBLE"
            self.candidate = None
        else:
            d = result.get("direction")
            if d not in {"BUY", "SELL"} or result.get("entry") != self.price:
                self.reason = "REFERENCE_MISMATCH"
                self.candidate = None
                return False
            sign = 1 if d == "BUY" else -1
            t = self.terminal
            rearmed = (t is None or (self.serial > t["serial"] and (
                t["rearmed"] if t["kind"] == "TARGET_OBSERVED"
                else sign*(self.price-t["exit_reference"]) >= .25*t["risk"])))
            if not rearmed:
                self.reason = "STRUCTURAL_REARM_REQUIRED"
                self.candidate = None
            elif self.candidate is None or self.candidate["direction"] != d:
                self.candidate = {"direction": d, "price": self.price, "serial": self.serial}
                self.reason = "AWAITING_DIRECTION_CONFIRMATION"
            elif self.serial <= self.candidate["serial"]:
                self.reason = "AWAITING_DISTINCT_SPOT"
            else:
                move = sign*(self.price-self.candidate["price"])
                # Minimum 0.2 basis point directional movement, not a time gate.
                threshold = max(.05, self.candidate["price"]*.00002)
                if move < 0:
                    self.candidate = {"direction": d, "price": self.price, "serial": self.serial}
                    self.reason = "DIRECTION_CONFIRMATION_RESET"
                elif move >= threshold:
                    self.ready = True
                    self.reason = "ENTRY_READY"
                else:
                    self.reason = "AWAITING_DIRECTIONAL_MOVE"
        if result.get("eligible") and not self.ready:
            self.suppressed += 1
        return self.ready

    def admitted_signal(self, result):
        # Called only after the existing owner fence and signal store admit.
        entry, stop, target = (float(result[k]) for k in ("entry", "invalidation", "target_1"))
        self.active = {"direction": result["direction"], "entry": entry,
                       "invalidation": stop, "target_1": target, "risk": abs(entry-stop)}
        self.admitted += 1
        self.terminal = None
        self.candidate = None
        self.ready = False
        self.boundary = False
        self.reason = "ACTIVE_IMPULSE"

    def snapshot(self):
        return {"policy": "OBSERVATION_IMPULSE_V1", "status": self.reason,
                "active": dict(self.active) if self.active else None,
                "last_terminal": dict(self.terminal) if self.terminal else None,
                "candidate_direction": self.candidate["direction"] if self.candidate else None,
                "boundary_uncertain": self.boundary, "admitted": self.admitted,
                "suppressed_evaluations": self.suppressed,
                "target_observations": self.targets, "invalidation_observations": self.invalidations}
