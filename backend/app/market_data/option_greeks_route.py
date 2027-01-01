"""Endpoint-local route failure admission. No broker, network or auth locks."""
from datetime import date
from threading import Lock
from time import monotonic
import re

_MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN",
           "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")
ROUTE_ERROR = "OptionGreeksRouteUnavailable"
ROUTE_COOLDOWN = "OptionGreeksRouteCooldown"


def normalize_expiry(value: str) -> str:
    """Validate the documented DDMMMYYYY request without a locale dependency."""
    value = str(value or "").strip().upper()
    match = re.fullmatch(r"([0-9]{2})([A-Z]{3})([0-9]{4})", value)
    if not match or match[2] not in _MONTHS:
        raise ValueError("option Greeks expiry must be DDMMMYYYY")
    date(int(match[3]), _MONTHS.index(match[2]) + 1, int(match[1]))
    return value


def route_rejected(value) -> bool:
    """Recognize the gateway's specific route rejection, even without status."""
    if isinstance(value, dict):
        return (value.get("status") is not True
                and "no route matched with those values" in str(value.get("message", "")).lower())
    if "no route matched with those values" in str(getattr(value, "message", value)).lower():
        return True
    # SDK versions differ: a non-JSON HTTP 404 may become an exception.
    response = getattr(value, "response", None)
    return getattr(response, "status_code", None) == 404


class OptionGreeksRouteGate:
    """Shared across Greeks only; one recovery probe, bounded cooldown.

    A broker business response proves route reachability, not IV availability.
    A transport/auth failure during a probe does not prove recovery.
    """
    def __init__(self, *, clock=monotonic):
        self._clock = clock
        self._lock = Lock()
        self._epoch = 0
        self._until = None
        self._probe = False
        self._delay = 60.0
        self._rejections = 0
        self._suppressed = 0
        self._recoveries = 0

    def admit(self):
        with self._lock:
            if self._until is not None:
                if self._clock() < self._until or self._probe:
                    self._suppressed += 1
                    return None
                self._probe = True
            return self._epoch

    def finish(self, ticket, outcome):
        with self._lock:
            if ticket != self._epoch:
                return
            if outcome == "route_rejected":
                self._rejections += 1
            if outcome == "route_rejected" or (self._probe and outcome != "response"):
                self._epoch += 1
                self._until = self._clock() + self._delay
                self._delay = min(300.0, self._delay * 2)
                self._probe = False
            elif self._probe and outcome == "response":
                self._epoch += 1
                self._until = None
                self._probe = False
                self._delay = 60.0
                self._recoveries += 1

    def snapshot(self):
        with self._lock:
            return {
                "state": "HALF_OPEN" if self._probe else "OPEN" if self._until is not None else "CLOSED",
                "cooldown_remaining_seconds": max(0.0, self._until - self._clock()) if self._until is not None else 0.0,
                "route_rejections": self._rejections,
                "suppressed": self._suppressed,
                "route_recoveries": self._recoveries,
            }


shared_option_greeks_route_gate = OptionGreeksRouteGate()
