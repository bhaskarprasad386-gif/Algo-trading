"""Observation-driven, bounded scanner-only impulse publication state.

No wall-clock, tick-age, timers, broker I/O, orders or new market subscriptions.
All feature evaluations still run. Only entry publication is gated.
"""
from math import isfinite
from collections import Counter, deque

# Provisional observation/structure thresholds; no elapsed-time admission gate.
EXHAUSTION_CONFIRMATIONS = 3
EXHAUSTION_GIVEBACK_R = 0.5
EXHAUSTION_MIN_SCORE = 65
POLICY = "OBSERVATION_IMPULSE_V2"


class ImpulseLifecycle:
    """One state per underlying, retained across same-spot ATM/consumer rebinding."""

    def __init__(self, confirmation_only=False):
        self._confirmation_only = confirmation_only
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
        self.exhaustions = 0
        self.uncertain_terminals = 0
        self.exhaustion_streak = 0
        self.exhaustion_serial = None
        self.suppression_reasons = Counter()
        self.closed_history = deque(maxlen=16)
        self.warning_episode = None

    def reset_session(self):
        self.__init__(confirmation_only=self._confirmation_only)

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
        self.exhaustion_streak = 0
        self.exhaustion_serial = None
        if self.active is not None:
            self.boundary = True

    def _finish(self, kind, price):
        a = self.active
        self.targets += int(kind == "TARGET_OBSERVED")
        self.invalidations += int(kind == "INVALIDATION_OBSERVED")
        self.exhaustions += int(kind == "EXHAUSTION_OBSERVED")
        self.uncertain_terminals += int(self.boundary)
        sign = 1 if a["direction"] == "BUY" else -1
        self.terminal = {"kind": kind, "direction": a["direction"],
                         "entry": a["entry"], "invalidation": a["invalidation"],
                         "target_1": a["target_1"], "entry_score": a["entry_score"],
                         "exit_reference": price, "extreme": price,
                         "risk": a["risk"], "boundary_uncertain": self.boundary,
                         "observed_mfe_r": a["observed_mfe_r"],
                         "observed_mae_r": a["observed_mae_r"],
                         "observed_exit_r": sign*(price-a["entry"])/a["risk"],
                         "distinct_price_changes": a["distinct_price_changes"],
                         "rearmed": False, "serial": self.serial}
        # Keep immutable outcome evidence; re-arm only mutates the live terminal.
        self.closed_history.append(dict(self.terminal))
        self.active = None
        self.candidate = None
        self.ready = False
        self.boundary = False
        self.exhaustion_streak = 0
        self.exhaustion_serial = None
        self.reason = "STRUCTURAL_REARM_REQUIRED"

    def observe_spot(self, price):
        if type(price) not in (float, int) or not isfinite(price) or price <= 0:
            return
        price = float(price)
        if price == self.price:
            return
        self.price = price
        self.serial += 1
        if self.warning_episode is not None:
            lo, hi = self.warning_episode["bounds"]
            if price <= lo or price >= hi:
                self.warning_episode = None
        if self.active is not None:
            a = self.active
            sign = 1 if a["direction"] == "BUY" else -1
            move_r = sign*(price-a["entry"])/a["risk"]
            a["observed_mfe_r"] = max(a["observed_mfe_r"], move_r)
            a["observed_mae_r"] = max(a["observed_mae_r"], -move_r)
            a["distinct_price_changes"] += 1
            a["current_move_r"] = move_r
            stop = sign * (price-a["invalidation"]) <= 0
            target = sign * (price-a["target_1"]) >= 0
            if stop or target:
                self._finish("INVALIDATION_OBSERVED" if stop else "TARGET_OBSERVED", price)
        elif self.terminal is not None and self.terminal["kind"] == "TARGET_OBSERVED":
            t = self.terminal
            sign = 1 if t["direction"] == "BUY" else -1
            if sign * (price-t["extreme"]) > 0:
                t["extreme"] = price
            if sign * (t["extreme"]-price) >= (1.0 if self._confirmation_only else .25)*t["risk"]:
                t["rearmed"] = True

    def _observe_exhaustion(self, result):
        # At most one vote per distinct changed spot price. Future/option-only
        # updates never multiply the evidence. A missing/invalid feature set
        # cannot close an impulse on the basis of score alone.
        a = self.active
        if self.price is None or self.serial == self.exhaustion_serial:
            return
        self.exhaustion_serial = self.serial
        opposing = "SELL" if a["direction"] == "BUY" else "BUY"
        if self._confirmation_only:
            from .early_impulse_confirmation import is_confirmed
            credible = result.get("direction") == opposing and is_confirmed(result)
        else:
            directions = result.get("features", {}).get("engine_directions", {})
            score = result.get("score")
            gates = result.get("gates", {})
            credible = (gates.get("data_valid") is True and gates.get("spread_ok") is True
                        and result.get("direction") == opposing
                        and type(score) in (int, float) and isfinite(score) and score >= EXHAUSTION_MIN_SCORE
                        and sum(directions.get(k) == opposing for k in (
                            "absorption", "synthetic_spot", "failed_auction", "market_impact", "cross_instrument")) >= 3
                        and any(directions.get(k) == opposing for k in ("absorption", "failed_auction")))
        move = a["current_move_r"]
        # Require a real price deterioration as well as opposing structure.
        # A monotonic continuation or stationary quote cannot cause exhaustion.
        deteriorated = (move <= -EXHAUSTION_GIVEBACK_R or (
            a["observed_mfe_r"] >= EXHAUSTION_GIVEBACK_R
            and a["observed_mfe_r"] - move >= EXHAUSTION_GIVEBACK_R))
        # A rebind clears confirmation streak, but earlier observed excursions
        # remain labeled incomplete across the boundary.
        self.exhaustion_streak = self.exhaustion_streak + 1 if credible and deteriorated else 0
        if self.exhaustion_streak >= EXHAUSTION_CONFIRMATIONS:
            self._finish("EXHAUSTION_OBSERVED", self.price)

    def evaluate(self, result):
        self.ready = False
        confirmed=True
        if self._confirmation_only:
            from .early_impulse_confirmation import is_confirmed
            sequence=result.get("pressure_sequence")
            confirmed=is_confirmed(result) and type(sequence) is int and sequence>0
        if self.active is not None:
            self.reason = "ACTIVE_IMPULSE"
            self.candidate = None
            self._observe_exhaustion(result)
            if self.active is not None and self.exhaustion_streak:
                self.reason = "EXHAUSTION_CONFIRMING"
        elif self.price is None or not result.get("eligible") or not confirmed:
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
            if self._confirmation_only and t is not None:
                noise = result.get("noise_floor") or t["risk"]
                if d != t["direction"]:
                    rearmed = self.serial > t["serial"] and sign*(self.price-t["invalidation"]) >= noise
                elif t["kind"] != "TARGET_OBSERVED":
                    rearmed = self.serial > t["serial"] and sign*(self.price-t["exit_reference"]) >= max(noise,t["risk"])
            if not rearmed:
                self.reason = "STRUCTURAL_REARM_REQUIRED"
                self.candidate = None
            elif self.candidate is None or self.candidate["direction"] != d:
                self.candidate = {"direction": d, "price": self.price, "serial": self.serial}
                if self._confirmation_only:
                    self.candidate["pressure_sequence"] = result.get("pressure_sequence")
                self.reason = "AWAITING_DIRECTION_CONFIRMATION"
            elif self.serial <= self.candidate["serial"]:
                self.reason = "AWAITING_DISTINCT_SPOT"
            else:
                move = sign*(self.price-self.candidate["price"])
                # Minimum 0.2 basis point directional movement, not a time gate.
                threshold = (result["noise_floor"]*.5 if self._confirmation_only
                             else max(.05, self.candidate["price"]*.00002))
                if move < 0:
                    self.candidate = {"direction": d, "price": self.price, "serial": self.serial}
                    if self._confirmation_only:
                        self.candidate["pressure_sequence"] = result.get("pressure_sequence")
                    self.reason = "DIRECTION_CONFIRMATION_RESET"
                elif self._confirmation_only and move > result["noise_floor"]:
                    # The original release moved too far while confirmation was
                    # pending. Never convert that jump into an immediate entry.
                    self.candidate = None
                    self.reason = "RELEASE_EXTENDED_RESET"
                elif (move >= threshold and self._confirmation_only
                      and (type(result.get("pressure_sequence")) is not int
                           or type(self.candidate.get("pressure_sequence")) is not int
                           or result["pressure_sequence"] <= self.candidate["pressure_sequence"])):
                    self.reason = "AWAITING_DISTINCT_FUTURES"
                elif move >= threshold:
                    self.ready = True
                    self.reason = "ENTRY_READY"
                else:
                    self.reason = "AWAITING_DIRECTIONAL_MOVE"
        if result.get("eligible") and not self.ready:
            self.suppressed += 1
            self.suppression_reasons[self.reason] += 1
        return self.ready

    def admit_warning(self, result):
        """One non-entry warning per observed structural corridor.

        Caller must hold the existing owner and local admission fences. A
        reconnect or duplicate evaluation does not rearm a warning.
        """
        if (self._confirmation_only or self.active is not None or self.ready or self.candidate is None
                or self.reason != "AWAITING_DIRECTION_CONFIRMATION"
                or not result.get("eligible") or self.warning_episode is not None
                or result.get("direction") != self.candidate["direction"]):
            return False
        entry, stop, target = (result.get(k) for k in ("entry", "invalidation", "target_1"))
        if not all(type(v) in (int,float) and isfinite(v) and v > 0 for v in (entry,stop,target)):
            return False
        side = 1 if result["direction"] == "BUY" else -1
        if not side*(entry-stop) > 0 or not side*(target-entry) > 0:
            return False
        self.warning_episode = {"bounds": tuple(sorted((stop,target)))}
        return True

    def admitted_signal(self, result):
        # Called only after the existing owner fence and signal store admit.
        entry, stop, target = (float(result[k]) for k in ("entry", "invalidation", "target_1"))
        self.active = {"direction": result["direction"], "entry": entry,
                       "invalidation": stop, "target_1": target, "risk": abs(entry-stop),
                       "entry_score": result.get("score"), "entry_grade": result.get("grade"),
                       "observed_mfe_r": 0.0, "observed_mae_r": 0.0,
                       "current_move_r": 0.0, "distinct_price_changes": 0}
        self.exhaustion_streak = 0
        # Admission spot cannot also be a confirming exhaustion observation.
        self.exhaustion_serial = self.serial
        self.admitted += 1
        self.terminal = None
        self.candidate = None
        self.ready = False
        self.boundary = False
        self.reason = "ACTIVE_IMPULSE"

    def snapshot(self):
        return {"policy": "CONFIRMATION_ONLY_V1" if self._confirmation_only else POLICY, "status": self.reason,
                "active": dict(self.active) if self.active else None,
                "last_terminal": dict(self.terminal) if self.terminal else None,
                "candidate_direction": self.candidate["direction"] if self.candidate else None,
                "boundary_uncertain": self.boundary, "admitted": self.admitted,
                "suppressed_evaluations": self.suppressed,
                "target_observations": self.targets, "invalidation_observations": self.invalidations,
                "exhaustion_observations": self.exhaustions,
                "exhaustion_confirmation_count": self.exhaustion_streak,
                "uncertain_terminal_observations": self.uncertain_terminals,
                "suppression_reasons": dict(self.suppression_reasons),
                "recent_outcomes": [dict(x) for x in self.closed_history]}
