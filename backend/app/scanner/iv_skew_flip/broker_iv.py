"""Bounded Angel One broker-native IV cache for the live IV signal path.

REST work runs only on this dedicated worker. Shared WebSocket callbacks never
call this module. Greeks timestamps are local response-capture times because
Angel One's Option Greeks response has no exchange event timestamp.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from threading import Event, RLock, Thread
from time import monotonic, monotonic_ns, time_ns
from uuid import uuid4
from typing import Any, Callable

from app.market_data.client import MarketDataClient
from app.market_data.option_greeks_route import ROUTE_ERROR, ROUTE_COOLDOWN, route_rejected
from .angelone_option_snapshot import _number, _rows, _validated_greeks_by_key
from .nse_fno_session import NSEFnoSessionPolicy, same_ist_session

LIVE_SIGNAL_POLICY = "LIVE_SIGNAL"
RESEARCH_POLICY = "RESEARCH"


@dataclass(frozen=True)
class BrokerIVValue:
    underlying: str
    expiry: str
    strike: float
    option_type: str
    token: str
    value: float
    captured_at_ns: int
    source: str = "ANGEL_ONE"
    change_points: float | None = None
    interval_seconds: float | None = None
    capture_digest: str | None = None


class AngelOneBrokerIVCache:
    """One REST worker, one request cadence per selected index/expiry."""

    def __init__(
        self, *, client: Any | None = None, interval_seconds: float = 30.0,
        max_age_seconds: float = 90.0, clock_ns: Callable[[], int] = time_ns,
        capture_sink: Callable[..., str] | None = None,
        max_momentum_interval_seconds: float = 120.0,
        session_policy: NSEFnoSessionPolicy | None = None,
        enforce_live_max_age: bool = False,
    ) -> None:
        if interval_seconds < 15.0 or interval_seconds > 120.0:
            raise ValueError("broker IV cadence must be between 15 and 120 seconds")
        if max_age_seconds < interval_seconds or max_age_seconds > 180.0:
            raise ValueError("broker IV freshness must cover cadence and remain <=180 seconds")
        if max_momentum_interval_seconds < interval_seconds:
            raise ValueError("momentum comparison window must cover broker IV cadence")
        self.client = client or MarketDataClient()
        self.interval_seconds = float(interval_seconds)
        self.max_age_ns = int(max_age_seconds * 1_000_000_000)
        self.max_momentum_interval_ns = int(max_momentum_interval_seconds * 1_000_000_000)
        self.clock_ns = clock_ns
        self._session_policy = session_policy
        self.enforce_live_max_age = bool(enforce_live_max_age)
        self._lock = RLock()
        self._stop = Event()
        self._scheduler_wakeup = Event()
        self._thread: Thread | None = None
        self._universes: dict[str, Any] = {}
        self._roster_generation: dict[str, int] = {}
        self._cache: dict[tuple[str, str, float, str, str], BrokerIVValue] = {}
        self._last_fetch: dict[tuple[str, str], float] = {}
        # At most one not-yet-started reservation per stream. Only a
        # preflight cancellation may refund it; an issued request never can.
        self._pending_reservations: dict[str, tuple] = {}
        self._status: dict[str, dict[str, Any]] = {}
        # Optional historical evidence only; never required for live IV.
        self._capture_sink = capture_sink
        self._capture_session = uuid4().hex if capture_sink is not None else None
        self._capture_sequence = 0
        self._capture_saved = 0
        self._capture_failed = 0
        self._last_capture_digest = None
        self._diagnostics_counters: dict[str, int] = {
            "age_rejected": 0,
            "live_session_rejected": 0,
            "cross_session_comparisons_rejected": 0,
            "excessive_interval_comparisons_rejected": 0,
            "broker_no_data": 0,
            "broker_route_unavailable": 0,
            "broker_route_cooldown": 0,
            "auth_failures": 0,
            "network_errors": 0,
            "partial_chain": 0,
            "capture_persistence_failures": 0,
            "outside_session_polls_suspended": 0,
            "calendar_unverified_suspensions": 0,
        }

    @staticmethod
    def _failure_details(exc: Exception) -> dict[str, str]:
        """Classify broker no-data separately from transport/auth failures."""
        name = str(getattr(exc, "name", type(exc).__name__))[:80]
        message = str(getattr(exc, "message", str(exc)))[:240]
        # The REST client wraps transport failures in TradingAppException.
        # Inspect bounded explicit causes without exposing their raw messages.
        parts = [name, message]
        cause = exc.__cause__
        visited = {id(exc)}
        for _ in range(8):
            if cause is None or id(cause) in visited:
                break
            visited.add(id(cause))
            parts.extend((type(cause).__name__, str(cause)[:512]))
            cause = cause.__cause__
        combined = " ".join(parts).lower()
        if name == ROUTE_COOLDOWN:
            category = "BROKER_IV_ROUTE_COOLDOWN"
            message = "Angel One Option Greeks route recovery cooldown"
        elif name == ROUTE_ERROR or route_rejected(exc) or "no route matched with those values" in combined:
            category = "BROKER_IV_ROUTE_UNAVAILABLE"
            message = "Angel One Option Greeks gateway route unavailable"
        elif "ab9019" in combined or "no data available" in combined:
            category = "BROKER_NO_DATA"
        elif any(term in combined for term in ("timeout", "timed out", "connection", "dns", "name resolution", "nameresolution", "gaierror", "network")):
            category = "NETWORK_ERROR"
        elif any(term in combined for term in ("token", "session", "jwt", "unauthorized", "authentication")):
            category = "AUTH_ERROR"
        else:
            category = "BROKER_OR_PARSER_ERROR"
        return {
            "error_category": category,
            "broker_error_code": "AB9019" if "ab9019" in combined else "",
            "error_name": name,
            "error_message": message,
        }

    def set_universe(self, stream_id: str, universe: Any) -> None:
        if universe is None or not getattr(universe, "contracts", None):
            raise ValueError("resolved option universe is required")
        key = str(stream_id).strip().upper()
        if key not in {"NIFTY_WEEKLY", "BANKNIFTY_MONTHLY"}:
            raise ValueError("only NIFTY Weekly and BANKNIFTY Monthly IV universes are supported")
        with self._lock:
            previous_universe = self._universes.get(key)
            if previous_universe == universe:
                return
            self._roster_generation[key] = self._roster_generation.get(key, 0) + 1
            self._universes[key] = universe
            if previous_universe is not None and previous_universe.expiry != universe.expiry:
                self._last_fetch.pop((str(previous_universe.underlying).upper(), str(previous_universe.expiry)), None)
            # Expiry rotation and same-expiry strike/token rotation both
            # invalidate contracts outside the exact active universe. Without
            # this, diagnostics can count fresh Greeks for contracts that the
            # sampler no longer owns after an ATM/universe refresh.
            active_keys = {
                (
                    str(universe.underlying).upper(), str(universe.expiry),
                    float(contract.strike), str(contract.option_type).upper(),
                    str(contract.token),
                )
                for contract in universe.contracts
            }
            self._cache = {
                cache_key: value for cache_key, value in self._cache.items()
                if (
                    value.underlying != str(universe.underlying).upper()
                    or cache_key in active_keys
                )
            }
            previous_keys = {
                (
                    str(universe.underlying).upper(), str(previous_universe.expiry),
                    float(contract.strike), str(contract.option_type).upper(),
                    str(contract.token),
                )
                for contract in previous_universe.contracts
            } if previous_universe is not None else set()
            if previous_universe is None or previous_keys != active_keys:
                retained = [
                    value for cache_key, value in self._cache.items()
                    if cache_key in active_keys
                ]
                fresh_count = sum(
                    0 <= self.clock_ns() - value.captured_at_ns <= self.max_age_ns
                    for value in retained
                )
                self._status[key] = {
                    "status": "LIVE" if fresh_count == len(active_keys) else ("PARTIAL" if fresh_count else "WAITING"),
                    "source": "ANGEL_ONE",
                    "underlying": str(universe.underlying).upper(),
                    "expiry": str(universe.expiry),
                    "captured_at_ns": max((value.captured_at_ns for value in retained), default=None),
                    "request_in_flight": False,
                    "expected_contracts": len(active_keys),
                    "fresh_contracts": fresh_count,
                    "missing_contracts": len(active_keys) - fresh_count,
                    "error": None,
                }
            elif previous_universe != universe:
                # The old in-flight request is fenced by the universe check.
                self._status[key]["request_in_flight"] = False
            # Roster changes recompute deadlines, never bypass an existing
            # same-expiry request reservation.
            self._scheduler_wakeup.set()

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            self._scheduler_wakeup.clear()
            self._thread = Thread(target=self._run, name="iv-angelone-greeks-rest", daemon=True)
            self._thread.start()

    def _fetch(self, stream_id: str, universe: Any, generation: int | None = None) -> None:
        key = (str(universe.underlying).upper(), str(universe.expiry))
        attempted_at = self.clock_ns()
        request_started = monotonic_ns()
        with self._lock:
            current_generation = self._roster_generation.get(stream_id)
            if generation is None:
                generation = current_generation
            pending = self._pending_reservations.get(stream_id)
            reserved = pending is not None and pending[:2] == (key, generation)
            if (self._stop.is_set() or self._universes.get(stream_id) != universe
                    or generation != current_generation):
                if reserved:
                    self._pending_reservations.pop(stream_id, None)
                    _, _, reservation_time, prior_time = pending
                    active = self._universes.get(stream_id)
                    # Refund only the exact unused reservation, and only
                    # for the still-selected index/expiry. Never resurrect
                    # an expiry's removed budget or overwrite a newer one.
                    if (not self._stop.is_set() and active is not None
                            and (str(active.underlying).upper(), str(active.expiry)) == key
                            and self._last_fetch.get(key) == reservation_time):
                        if prior_time is None:
                            self._last_fetch.pop(key, None)
                        else:
                            self._last_fetch[key] = prior_time
                return
            if reserved:
                self._pending_reservations.pop(stream_id, None)
            previous_status = dict(self._status.get(stream_id, {}))
            self._status[stream_id] = {
                **previous_status,
                # Keep the last completed outcome visible during a retry.
                "request_in_flight": True,
                "underlying": key[0],
                "expiry": key[1],
                "last_attempt_at_ns": attempted_at,
                "expected_contracts": len(universe.contracts),
            }
        try:
            from datetime import datetime
            expiry = datetime.strptime(str(universe.expiry), "%Y-%m-%d").strftime("%d%b%Y").upper()
            response = self.client.option_greeks(universe.underlying, expiry)
            rows = _rows(response.get("data") if isinstance(response, dict) else None)
            expected = {
                (round(float(c.strike), 4), str(c.option_type).upper()): c
                for c in universe.contracts
            }
            staged: dict[tuple[str, str, float, str, str], BrokerIVValue] = {}
            captured = self.clock_ns()
            for identity, row in _validated_greeks_by_key(rows, universe).items():
                # The common parser has already validated the broker's
                # percentage points, identity and duplicate consistency.
                raw_iv = _number(row.get("impliedVolatility"))
                contract = expected[identity]
                value = BrokerIVValue(
                    underlying=str(universe.underlying).upper(),
                    expiry=str(universe.expiry),
                    strike=float(contract.strike),
                    option_type=str(contract.option_type).upper(),
                    token=str(contract.token),
                    value=raw_iv / 100.0,
                    captured_at_ns=captured,
                )
                cache_key = (value.underlying, value.expiry, value.strike, value.option_type, value.token)
                staged[cache_key] = value
            capture = None
            with self._lock:
                current = self._universes.get(stream_id)
                if (
                    self._stop.is_set() or current is None
                    or current != universe
                    or self._roster_generation.get(stream_id) != generation
                    or str(current.underlying).upper() != key[0]
                    or str(current.expiry) != key[1]
                ):
                    return
                # Replace the current expiry snapshot atomically. Never retain
                # missing contracts from a prior REST response as current data.
                previous = dict(self._cache)
                self._cache = {
                    cache_key: value for cache_key, value in self._cache.items()
                    if not (value.underlying == key[0] and value.expiry == key[1])
                }
                for cache_key, value in tuple(staged.items()):
                    prior = previous.get(cache_key)
                    if prior is not None and captured > prior.captured_at_ns:
                        interval_ns = captured - prior.captured_at_ns
                        interval_s = round(interval_ns / 1_000_000_000, 3)
                        if (not same_ist_session(prior.captured_at_ns, captured)
                                or (self._session_policy is not None
                                    and (not self._session_policy.evaluate(prior.captured_at_ns).is_open
                                         or not self._session_policy.evaluate(captured).is_open))):
                            self._diagnostics_counters["cross_session_comparisons_rejected"] += 1
                            staged[cache_key] = replace(value, change_points=None, interval_seconds=interval_s)
                        elif interval_ns > self.max_momentum_interval_ns:
                            self._diagnostics_counters["excessive_interval_comparisons_rejected"] += 1
                            staged[cache_key] = replace(value, change_points=None, interval_seconds=interval_s)
                        else:
                            staged[cache_key] = replace(
                                value,
                                change_points=round((value.value - prior.value) * 100.0, 4),
                                interval_seconds=interval_s,
                            )
                if staged and len(staged) != len(expected):
                    self._diagnostics_counters["partial_chain"] += 1
                self._cache.update(staged)
                self._status[stream_id] = {
                    "status": ("LIVE" if len(staged) == len(expected)
                               else "PARTIAL" if staged else "ERROR"),
                    "source": "ANGEL_ONE",
                    "underlying": key[0],
                    "expiry": key[1],
                    "captured_at_ns": captured if staged else None,
                    "request_started_ns": attempted_at,
                    "response_received_ns": captured,
                    "broker_source_time_verified": False,
                    "capture_timestamp_provenance": "LOCAL_REST_RESPONSE_CAPTURE_NOT_EXCHANGE_TIME",
                    "last_success_at_ns": captured if staged else previous_status.get("last_success_at_ns"),
                    "last_attempt_at_ns": attempted_at,
                    "last_completed_at_ns": captured,
                    "last_request_duration_ms": round(max(0, monotonic_ns()-request_started)/1e6, 3),
                    "scheduler_due_lateness_ms": previous_status.get("scheduler_due_lateness_ms"),
                    "scheduler_reservations": previous_status.get("scheduler_reservations", 0),
                    "capture_interval_ms": (round((captured-previous_status["last_success_at_ns"])/1e6, 3)
                        if staged and type(previous_status.get("last_success_at_ns")) is int
                        and captured >= previous_status["last_success_at_ns"] else None),
                    "request_in_flight": False,
                    "consecutive_failures": 0 if staged else int(previous_status.get("consecutive_failures", 0)) + 1,
                    "response_rows": len(rows),
                    "capture_persistence_status": "PENDING" if self._capture_sink is not None else "NOT_CONFIGURED",
                    "last_durable_capture_at_ns": previous_status.get("last_durable_capture_at_ns"),
                    "last_durable_capture_digest": previous_status.get("last_durable_capture_digest"),
                    "expected_contracts": len(expected),
                    "fresh_contracts": len(staged),
                    "missing_contracts": len(expected) - len(staged),
                    "error": None if staged else "NoUsableBrokerIV",
                    "error_category": "INCOMPLETE_BROKER_CHAIN" if len(staged) != len(expected) else None,
                    "broker_error_code": None,
                    "error_name": None,
                    "error_message": None,
                }
                if self._capture_sink is not None:
                    self._capture_sequence += 1
                    self._status[stream_id]["capture_attempt_sequence"] = self._capture_sequence
                    # Immutable values from this exact accepted response, not
                    # a later cache snapshot that could mix roster generations.
                    capture = (self._capture_session, self._capture_sequence,
                               stream_id, generation, universe, attempted_at,
                               captured, tuple(staged.values()))
            if capture is not None:
                self._persist_capture(capture)
        except Exception as exc:
            details = self._failure_details(exc)
            with self._lock:
                if details["error_category"] == "BROKER_NO_DATA":
                    self._diagnostics_counters["broker_no_data"] += 1
                elif details["error_category"] == "BROKER_IV_ROUTE_UNAVAILABLE":
                    self._diagnostics_counters["broker_route_unavailable"] += 1
                elif details["error_category"] == "BROKER_IV_ROUTE_COOLDOWN":
                    self._diagnostics_counters["broker_route_cooldown"] += 1
                elif details["error_category"] == "AUTH_ERROR":
                    self._diagnostics_counters["auth_failures"] += 1
                elif details["error_category"] == "NETWORK_ERROR":
                    self._diagnostics_counters["network_errors"] += 1
                if (self._stop.is_set() or self._universes.get(stream_id) != universe
                        or self._roster_generation.get(stream_id) != generation):
                    return
                current = self._status.get(stream_id, previous_status)
                self._status[stream_id] = {
                    **current,
                    "status": "ERROR",
                    "source": "ANGEL_ONE",
                    "underlying": key[0],
                    "expiry": key[1],
                    "expected_contracts": len(universe.contracts),
                    "fresh_contracts": 0,
                    "error": type(exc).__name__,
                    "last_completed_at_ns": self.clock_ns(),
                    "last_request_duration_ms": round(max(0, monotonic_ns()-request_started)/1e6, 3),
                    "request_in_flight": False,
                    "consecutive_failures": int(previous_status.get("consecutive_failures", 0)) + 1,
                    **details,
                }

    def _persist_capture(self, capture) -> None:
        # Only the existing REST worker invokes this; no shared-feed or cache
        # lock is held during disk I/O. Live cache publication already occurred.
        try:
            digest = self._capture_sink(*capture)
            if (not isinstance(digest, str) or len(digest) != 64
                    or any(c not in "0123456789abcdef" for c in digest)):
                raise ValueError("invalid native capture receipt")
        except Exception:
            with self._lock:
                self._capture_failed += 1
                self._diagnostics_counters["capture_persistence_failures"] += 1
                self._mark_capture_outcome_locked(capture, None)
            return
        with self._lock:
            self._capture_saved += 1
            self._last_capture_digest = digest
            self._mark_capture_outcome_locked(capture, digest)
            # Attach only to the exact still-current immutable value, not a
            # newer capture with equal timestamps/prices or a retired token.
            # A sampler reading before durable publication sees no receipt.
            for value in capture[-1]:
                key = (value.underlying, value.expiry, value.strike, value.option_type, value.token)
                if self._cache.get(key) is value:
                    self._cache[key] = replace(value, capture_digest=digest)

    def _mark_capture_outcome_locked(self, capture, digest: str | None) -> None:
        # Report receipt health per active chain. A late disk completion
        # must not change a rotated roster or unrelated response's status.
        _, sequence, stream_id, generation, universe, _, captured_at_ns, _ = capture
        status = self._status.get(stream_id)
        if (self._stop.is_set() or self._roster_generation.get(stream_id) != generation
                or self._universes.get(stream_id) != universe or status is None
                or status.get("response_received_ns") != captured_at_ns
                or status.get("capture_attempt_sequence") != sequence):
            return
        status["capture_persistence_status"] = "SAVED" if digest is not None else "FAILED"
        if digest is not None:
            status["last_durable_capture_at_ns"] = captured_at_ns
            status["last_durable_capture_digest"] = digest

    def _reserve_next_request(self):
        """Select one due request using its actual monotonic start reservation.

        One worker remains the sole REST owner. Oldest due work wins, even
        when a previous index request consumed most of the cadence interval.
        No fixed polling, parallel HTTP, or catch-up bursts per expiry.
        """
        with self._lock:
            self._scheduler_wakeup.clear()
            if self._stop.is_set():
                return None, None
            if self._session_policy is not None:
                now_ns = self.clock_ns()
                decision = self._session_policy.evaluate(now_ns)
                if not decision.is_open:
                    self._diagnostics_counters["outside_session_polls_suspended"] += 1
                    if not decision.calendar_verified:
                        self._diagnostics_counters["calendar_unverified_suspensions"] += 1
                    for sid in self._universes:
                        st = self._status.setdefault(sid, {})
                        st["polling_suspended"] = True
                        st["session_reason"] = decision.reason
                        st["calendar_verified"] = decision.calendar_verified
                    if decision.next_open_ns is not None and decision.next_open_ns > now_ns:
                        delay = min(60.0, max(0.5, (decision.next_open_ns - now_ns) / 1_000_000_000))
                    else:
                        delay = 60.0
                    return None, delay
                for sid in self._universes:
                    st = self._status.setdefault(sid, {})
                    st["polling_suspended"] = False
                    st["session_reason"] = decision.reason
                    st["calendar_verified"] = decision.calendar_verified
            now = monotonic()
            choices = []
            for stream_id, universe in self._universes.items():
                key = (str(universe.underlying).upper(), str(universe.expiry))
                last = self._last_fetch.get(key)
                due = float("-inf") if last is None else last + self.interval_seconds
                choices.append((due, stream_id, universe, key))
            if not choices:
                return None, None
            due, stream_id, universe, key = min(choices, key=lambda item: (item[0], item[1]))
            if due > now:
                return None, due-now
            previous_reservation = self._last_fetch.get(key)
            self._last_fetch[key] = now
            status = self._status.setdefault(stream_id, {})
            # The initial request has no prior cadence deadline. A finite
            # deadline measures local scheduler lateness, not exchange IV age.
            status["scheduler_due_lateness_ms"] = (
                round(max(0.0, now-due)*1000, 3) if due != float("-inf") else None)
            status["scheduler_reservations"] = status.get("scheduler_reservations", 0)+1
            generation = self._roster_generation[stream_id]
            self._pending_reservations[stream_id] = (key, generation, now, previous_reservation)
            return (stream_id, universe, generation), 0.0

    def _run(self) -> None:
        while not self._stop.is_set():
            request, delay = self._reserve_next_request()
            if self._stop.is_set():
                break
            if request is not None:
                self._fetch(*request)
            else:
                # Clear occurs under the same lock as roster publication.
                # A changed roster or stop therefore cannot lose a wakeup.
                self._scheduler_wakeup.wait(delay)

    @staticmethod
    def _without_broker_iv(quote: Any) -> Any:
        """Preserve the WS quote but clear all unverified incoming IV metadata."""
        fields = {
            "broker_iv": None,
            "iv_source": None,
            "iv_timestamp_ns": None,
            "broker_iv_change_points": None,
            "broker_iv_interval_seconds": None,
            "native_iv_capture_digest": None,
        }
        if not any(getattr(quote, field, None) is not None for field in fields):
            return quote
        return replace(quote, **fields)

    def _live_session_eligible(self, captured_at_ns: int, now_ns: int, current_session) -> bool:
        if self._session_policy is None:
            return True
        if not current_session.is_open or not same_ist_session(captured_at_ns, now_ns):
            return False
        return self._session_policy.evaluate(captured_at_ns).is_open

    def enrich(
        self,
        stream_id: str,
        quotes: tuple[Any, ...],
        now_ns: int | None = None,
        *,
        enforce_max_age: bool | None = None,
    ) -> tuple[Any, ...] | None:
        from dataclasses import replace
        gate_age = self.enforce_live_max_age if enforce_max_age is None else bool(enforce_max_age)
        now = self.clock_ns() if now_ns is None else now_ns
        current_session = self._session_policy.evaluate(now) if gate_age and self._session_policy is not None else None
        with self._lock:
            universe = self._universes.get(str(stream_id).upper())
            cache = dict(self._cache)
        if universe is None:
            return None
        expected = {
            (str(universe.underlying).upper(), str(universe.expiry), float(c.strike),
             str(c.option_type).upper(), str(c.token))
            for c in universe.contracts
        }
        enriched = []
        for quote in quotes:
            key = (quote.underlying.upper(), quote.expiry, float(quote.strike),
                   quote.option_type.upper(), str(quote.token or ""))
            item = cache.get(key)
            if item is None or now < item.captured_at_ns:
                return None
            if gate_age and now - item.captured_at_ns > self.max_age_ns:
                with self._lock:
                    self._diagnostics_counters["age_rejected"] += 1
                return None
            if gate_age and not self._live_session_eligible(item.captured_at_ns, now, current_session):
                with self._lock:
                    self._diagnostics_counters["live_session_rejected"] += 1
                return None
            enriched.append(replace(
                quote, broker_iv=item.value, iv_source=item.source,
                iv_timestamp_ns=item.captured_at_ns,
                broker_iv_change_points=item.change_points,
                broker_iv_interval_seconds=item.interval_seconds,
                native_iv_capture_digest=item.capture_digest,
            ))
        if len(enriched) != len(expected) or {
            (q.underlying.upper(), q.expiry, float(q.strike), q.option_type.upper(), str(q.token or ""))
            for q in enriched
        } != expected:
            return None
        return tuple(enriched)

    def enrich_available(
        self,
        stream_id: str,
        quotes: tuple[Any, ...],
        now_ns: int | None = None,
        *,
        policy: str | None = None,
    ) -> tuple[Any, ...]:
        """Attach broker IV values according to explicit freshness policy.

        LIVE_SIGNAL (or enforce_live_max_age=True) enforces self.max_age_ns so
        stale local captures never authorize live signals. RESEARCH preserves
        age-neutral historical IV.
        """
        from dataclasses import replace
        effective_policy = (
            policy if policy is not None
            else (LIVE_SIGNAL_POLICY if self.enforce_live_max_age else RESEARCH_POLICY)
        )
        if effective_policy not in {LIVE_SIGNAL_POLICY, RESEARCH_POLICY}:
            raise ValueError(f"unsupported IV enrichment policy: {effective_policy}")
        now = self.clock_ns() if now_ns is None else now_ns
        live = effective_policy == LIVE_SIGNAL_POLICY
        current_session = self._session_policy.evaluate(now) if live and self._session_policy is not None else None
        # A caller may pass an already enriched quote. If its cache lookup
        # fails, the old IV must not bypass live age/session/roster gates.
        fallback = self._without_broker_iv if live else lambda quote: quote
        key = str(stream_id).strip().upper()
        with self._lock:
            universe = self._universes.get(key)
            cache = dict(self._cache)
        if universe is None:
            return tuple(fallback(quote) for quote in quotes)
        expected = {
            (str(universe.underlying).upper(), str(universe.expiry), float(contract.strike),
             str(contract.option_type).upper(), str(contract.token))
            for contract in universe.contracts
        }
        enriched = []
        stale_rejected = 0
        session_rejected = 0
        for quote in quotes:
            identity = (quote.underlying.upper(), quote.expiry, float(quote.strike),
                        quote.option_type.upper(), str(quote.token or ""))
            item = cache.get(identity)
            if identity not in expected or item is None:
                enriched.append(fallback(quote))
                continue
            age_ns = now - item.captured_at_ns
            if age_ns < 0:
                enriched.append(fallback(quote))
                continue
            if live and age_ns > self.max_age_ns:
                stale_rejected += 1
                enriched.append(fallback(quote))
                continue
            if live and not self._live_session_eligible(item.captured_at_ns, now, current_session):
                session_rejected += 1
                enriched.append(fallback(quote))
                continue
            enriched.append(replace(
                quote, broker_iv=item.value, iv_source=item.source,
                iv_timestamp_ns=item.captured_at_ns,
                broker_iv_change_points=item.change_points,
                broker_iv_interval_seconds=item.interval_seconds,
                native_iv_capture_digest=item.capture_digest,
            ))
        if stale_rejected or session_rejected:
            with self._lock:
                self._diagnostics_counters["age_rejected"] += stale_rejected
                self._diagnostics_counters["live_session_rejected"] += session_rejected
        return tuple(enriched)

    def enrich_research(self, stream_id: str, quotes: tuple[Any, ...], now_ns: int | None = None) -> tuple[Any, ...]:
        """Explicit age-neutral enrichment for historical/research consumers."""
        return self.enrich_available(stream_id, quotes, now_ns=now_ns, policy=RESEARCH_POLICY)

    def research_values(self, stream_id: str, *, now_ns: int) -> tuple[BrokerIVValue, ...]:
        """Read one accepted native response for research; never schedule REST.

        No age-only rejection. Response time is local capture, not exchange
        time. Missing, failed or mixed-response data are not affirmative evidence.
        """
        key = str(stream_id).strip().upper()
        if type(now_ns) is not int or now_ns <= 0:
            return ()
        with self._lock:
            universe = self._universes.get(key)
            status = self._status.get(key, {})
            captured = status.get("captured_at_ns")
            if (universe is None or self._stop.is_set()
                    or status.get("status") not in ("LIVE","PARTIAL")
                    or type(captured) is not int or not 0 < captured <= now_ns):
                return ()
            expected = {(str(universe.underlying).upper(),str(universe.expiry),
                         float(c.strike),str(c.option_type).upper(),str(c.token))
                        for c in universe.contracts}
            return tuple(value for identity,value in self._cache.items()
                         if identity in expected and value.captured_at_ns == captured)

    def snapshot(self) -> dict[str, Any]:
        now = self.clock_ns()
        with self._lock:
            statuses = {key: dict(value) for key, value in self._status.items()}
            universes = dict(self._universes)
            cache = tuple(self._cache.values())
            alive = self._thread is not None and self._thread.is_alive()
            capture_status = {"configured": self._capture_sink is not None,
                              "attempted": self._capture_sequence,
                              "saved": self._capture_saved, "failed": self._capture_failed,
                              "last_digest": self._last_capture_digest}
            counters = dict(self._diagnostics_counters)
        route_gate = getattr(self.client, "option_greeks_route_gate", None)
        route_status = route_gate.snapshot() if route_gate is not None else None
        session_decision = self._session_policy.evaluate(now) if self._session_policy is not None else None
        fresh = sum(0 <= now - item.captured_at_ns <= self.max_age_ns for item in cache)
        for stream_id, status in statuses.items():
            underlying = str(status.get("underlying") or "").upper()
            expiry = str(status.get("expiry") or "")
            # Older status records may not carry identity; infer it only from
            # the cache entries that belong to this stream's active universe.
            universe = universes.get(stream_id)
            if universe is not None:
                underlying, expiry = str(universe.underlying).upper(), str(universe.expiry)
            chain_items = [item for item in cache if item.underlying == underlying and item.expiry == expiry]
            fresh_items = [item for item in chain_items if 0 <= now - item.captured_at_ns <= self.max_age_ns]
            available_items = [item for item in chain_items if 0 <= item.captured_at_ns <= now]
            expected = int(status.get("expected_contracts") or (len(universe.contracts) if universe is not None else 0))
            previous_status = str(status.get("status") or "WAITING").upper()
            captured_at = status.get("captured_at_ns")
            age_ms = round((now - int(captured_at)) / 1_000_000, 2) if isinstance(captured_at, int) and now >= captured_at else None
            status["fresh_contracts"] = len(fresh_items)
            # Keep quote-age coverage distinct from actionable live IV and
            # durable receipt coverage. Closed-market cached values are still
            # useful for display, but must not imply a live-ready chain.
            status["live_eligible_contracts"] = sum(
                self._live_session_eligible(item.captured_at_ns, now, session_decision)
                for item in fresh_items
            )
            status["capture_receipt_contracts"] = sum(
                item.capture_digest is not None for item in available_items
            )
            status["available_contracts"] = len(available_items)
            status["missing_contracts"] = max(0, expected - len(available_items))
            status["age_ms"] = age_ms
            attempt = status.get("last_attempt_at_ns")
            status["in_flight_age_ms"] = (round((now-attempt)/1e6, 3)
                if status.get("request_in_flight") and type(attempt) is int and 0 < attempt <= now else None)
            status["capture_timestamp_provenance"] = "LOCAL_REST_RESPONSE_CAPTURE_NOT_EXCHANGE_TIME"
            status["broker_source_time_verified"] = False
            # Explicitly separate current broker response availability from
            # retained accepted captures (whose existing age policy is unchanged).
            if status.get("error_category") in ("BROKER_IV_ROUTE_UNAVAILABLE", "BROKER_IV_ROUTE_COOLDOWN"):
                status["broker_iv_availability"] = "BROKER_IV_UNAVAILABLE"
            elif previous_status == "ERROR":
                status["broker_iv_availability"] = "BROKER_IV_UNAVAILABLE"
            elif previous_status in ("LIVE", "PARTIAL"):
                status["broker_iv_availability"] = "CAPTURE_AVAILABLE" if available_items else "WAITING"
            else:
                status["broker_iv_availability"] = "WAITING"
            if previous_status == "ERROR":
                status["status"] = "DEGRADED" if fresh_items else "ERROR"
            elif not available_items:
                status["status"] = "WAITING"
            elif expected > 0 and len(available_items) >= expected:
                status["status"] = "LAST_KNOWN" if len(fresh_items) < len(available_items) else "LIVE"
            else:
                status["status"] = "PARTIAL" if fresh_items else "PARTIAL_LAST_KNOWN"
        return {
            "status": "RUNNING" if alive else "STOPPED",
            "source": "ANGEL_ONE_OPTION_GREEKS",
            "cadence_seconds": self.interval_seconds,
            "scheduler_policy": "MONOTONIC_DEADLINE_OLDEST_DUE_SERIAL",
            "max_age_seconds": self.max_age_ns / 1_000_000_000,
            "max_momentum_interval_seconds": self.max_momentum_interval_ns / 1_000_000_000,
            "broker_origin_freshness_verified": False,
            "calendar_verified": session_decision.calendar_verified if session_decision is not None else None,
            "session_reason": session_decision.reason if session_decision is not None else None,
            "fresh_cached_contracts": fresh,
            "chains": statuses,
            "rest_calls_from_websocket_callback": 0,
            "historical_capture": capture_status,
            "diagnostics": counters,
            "option_greeks_route": route_status,
        }

    def stop(self, timeout_seconds: float = 3.0) -> None:
        self._stop.set()
        self._scheduler_wakeup.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=max(0.0, timeout_seconds))
        if thread is not None and thread.is_alive():
            raise RuntimeError("Angel One broker-IV worker did not stop within deadline")
        with self._lock:
            self._thread = None
            self._cache.clear()
            self._universes.clear()
            self._roster_generation.clear()
            self._last_fetch.clear()
            self._pending_reservations.clear()
            for status in self._status.values():
                status["request_in_flight"] = False
