"""Read-only scanner health notifications, independent of quote-age eligibility."""
from datetime import datetime
from zoneinfo import ZoneInfo
from threading import RLock
from time import monotonic

INDICES = ("NIFTY", "BANKNIFTY")


class EarlyImpulseHealth:
    """Bounded per-index transition monitor; no trading or broker side effects.

    Durations debounce health notifications only. A valid delayed tick is
    never rejected or suppressed by this monitor.
    """
    def __init__(self, offer, *, clock=monotonic, startup_grace=60.0,
                 stall_seconds=60.0, confirm_seconds=90.0,
                 warning_cooldown_seconds=900.0, recovery_confirm_seconds=120.0):
        self.offer = offer
        self.clock = clock
        self.startup_grace = startup_grace
        self.stall_seconds = stall_seconds
        self.confirm_seconds = confirm_seconds
        self.warning_cooldown_seconds = warning_cooldown_seconds
        self.recovery_confirm_seconds = recovery_confirm_seconds
        self._lock = RLock()
        self._opened = None
        self._states = {}

    def observe(self, indices, *, market_open):
        now = self.clock()
        with self._lock:
            if not market_open:
                self._opened = None
                self._states.clear()
                return
            if self._opened is None:
                self._opened = now
            for index in INDICES:
                row = indices.get(index, {})
                if not isinstance(row, dict):
                    row = {}
                count = row.get("aligned_evaluations")
                if type(count) is not int or count < 0:
                    count = None
                inputs = row.get("evaluations")
                if type(inputs) is not int or inputs < 0:
                    inputs = None
                state = self._states.setdefault(index, {
                    "count": count, "last_progress": now, "seen_progress": False,
                    "input_count": inputs, "input_at_progress": inputs, "last_input": now,
                    "candidate": None, "candidate_since": now, "reported": None,
                    "last_warning_at": None, "warning_started_at": None,
                })
                if inputs is not None:
                    if state["input_count"] is not None and inputs > state["input_count"]:
                        state["last_input"] = now
                    elif state["input_count"] is None or inputs < state["input_count"]:
                        state["last_input"] = now
                        state["input_at_progress"] = inputs
                    state["input_count"] = inputs
                if count is not None:
                    if state["count"] is not None and count > state["count"]:
                        state["last_progress"] = now
                        state["seen_progress"] = True
                        state["input_at_progress"] = inputs
                    elif state["count"] is None or count < state["count"]:
                        state["last_progress"] = now
                        state["seen_progress"] = False
                        state["input_at_progress"] = inputs
                    state["count"] = count
                inputs_advancing = (
                    inputs is None
                    or state["input_at_progress"] is None
                    or inputs > state["input_at_progress"]
                )
                if not row:
                    condition = "STATUS_UNAVAILABLE"
                elif row.get("order_routing_enabled") is not False:
                    condition = "SAFETY_STATE_UNVERIFIED"
                elif row.get("scanner_active") is not True:
                    condition = "CONSUMER_NOT_RUNNING"
                elif row.get("feed_connected") is not True:
                    condition = "CORE_DATA_MISSING"
                elif count is None:
                    condition = "EVALUATION_STATUS_UNAVAILABLE"
                elif inputs_advancing and now - state["last_progress"] >= self.stall_seconds:
                    condition = "NO_CALCULATION_PROGRESS"
                elif not isinstance(row.get("current_evaluation"), dict):
                    condition = "CALCULATION_RESULT_UNAVAILABLE"
                elif row.get("confirmation_only_enabled") is True and row.get("prior_structure_available") is False:
                    condition = "PRIOR_STRUCTURE_UNAVAILABLE"
                elif not state["seen_progress"]:
                    condition = "STARTING"
                else:
                    condition = "HEALTHY"
                if condition != state["candidate"]:
                    state["candidate"] = condition
                    state["candidate_since"] = now
                # Health state is always evaluated; only Telegram notification is throttled.
                if condition == "STARTING":
                    continue
                if condition != "HEALTHY" and now - self._opened < self.startup_grace:
                    continue
                stable_for = now - state["candidate_since"]
                previous = state["reported"]
                if condition == "HEALTHY":
                    # Do not emit startup "I AM WORKING" or short-flap recovery messages.
                    if previous is None or previous == "HEALTHY":
                        continue
                    outage_started = state["warning_started_at"]
                    if (stable_for < self.recovery_confirm_seconds or
                            outage_started is None or
                            now - outage_started < self.recovery_confirm_seconds):
                        continue
                    kind = "RECOVERED"
                else:
                    if stable_for < self.confirm_seconds:
                        continue
                    if condition == previous:
                        continue
                    last_warning = state["last_warning_at"]
                    if (last_warning is not None and
                            now - last_warning < self.warning_cooldown_seconds):
                        continue
                    kind = "HEALTH WARNING"
                # Static reasons only; never forward raw broker or HTTP errors.
                message = (
                    f"EARLY IMPULSE PRO | {index}\n{kind}\n"
                    f"Health: {condition}\n"
                    f"Calculation evaluations: {count if count is not None else 'UNKNOWN'}\n"
                    f"Observed: {datetime.now(ZoneInfo('Asia/Kolkata')).isoformat(timespec='seconds')}\n"
                    "Market session at observation: OPEN\n"
                    "Quote age is information only. No order placed."
                )
                if self.offer(message):
                    state["reported"] = condition
                    if condition != "HEALTHY":
                        state["last_warning_at"] = now
                        state["warning_started_at"] = state["candidate_since"]
                    else:
                        state["warning_started_at"] = None

    def snapshot(self):
        with self._lock:
            return {
                "market_open": self._opened is not None,
                "indices": {index: {
                    "status": self._states.get(index, {}).get("candidate") or "NO_LIVE_TICKS",
                    "last_queued": self._states.get(index, {}).get("reported"),
                } for index in INDICES},
            }
