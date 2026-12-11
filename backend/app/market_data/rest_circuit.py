"""Bounded REST transport failure admission; never touches WebSocket/auth locks."""
from threading import Lock
import time

from requests.exceptions import ConnectionError as RequestsConnectionError, Timeout
from app.core.exceptions import TradingAppException


def network_failure(exc):
    # Do not interpret business rejects, invalid credentials or arbitrary
    # exception messages as network outages.
    return isinstance(exc, (RequestsConnectionError, Timeout, ConnectionError, TimeoutError))


class RestCircuit:
    def __init__(self, *, clock=time.monotonic):
        self._clock = clock
        self._lock = Lock()
        self._epoch = 0
        self._failures = 0
        self._open_until = None
        self._probe = False
        self._delay = 10.0
        self._opened = 0
        self._suppressed = 0
        self._recovered = 0

    def admit(self):
        with self._lock:
            if self._open_until is not None:
                if self._clock() < self._open_until or self._probe:
                    self._suppressed += 1
                    raise TradingAppException("MarketDataCircuitOpen",
                        "Angel One REST network recovery cooldown", 503)
                self._probe = True
            return self._epoch

    def _open(self):
        self._epoch += 1
        self._open_until = self._clock() + self._delay
        self._delay = min(60.0, self._delay * 2)
        self._probe = False
        self._opened += 1

    def finish(self, ticket, outcome):
        with self._lock:
            # Late completions from calls admitted before an outage cannot
            # close a newer circuit or accidentally release its probe.
            if ticket != self._epoch:
                return
            if self._probe:
                if outcome == "response":
                    self._epoch += 1
                    self._open_until = None
                    self._probe = False
                    self._failures = 0
                    self._delay = 10.0
                    self._recovered += 1
                else:
                    self._open()
            elif outcome == "network":
                self._failures += 1
                if self._failures >= 2:
                    self._open()
            elif outcome == "response":
                self._failures = 0

    def snapshot(self):
        with self._lock:
            return {"state": ("HALF_OPEN" if self._probe else
                              "OPEN" if self._open_until is not None else "CLOSED"),
                    "cooldown_remaining_seconds": round(max(0.0, self._open_until - self._clock()), 3)
                        if self._open_until is not None else 0.0,
                    "consecutive_network_failures": self._failures,
                    "opened": self._opened, "suppressed": self._suppressed,
                    "recovered": self._recovered}


# Production MarketDataClient instances share one Angel auth singleton and
# one REST destination. No request waits for a probe or holds this lock over I/O.
shared_market_rest_circuit = RestCircuit()
