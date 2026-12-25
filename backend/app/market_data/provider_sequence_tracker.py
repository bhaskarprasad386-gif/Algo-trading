"""Provider-sequence integrity diagnostics; never invent sequence numbers."""
from __future__ import annotations

from collections import OrderedDict
from datetime import date, datetime
from threading import RLock
from typing import Any
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


def _exchange_day(exchange_timestamp_ns: int | None) -> date | None:
    if isinstance(exchange_timestamp_ns, bool) or not isinstance(exchange_timestamp_ns, int) or exchange_timestamp_ns <= 0:
        return None
    try:
        return datetime.fromtimestamp(exchange_timestamp_ns / 1_000_000_000, IST).date()
    except (ValueError, OverflowError, OSError):
        return None


class ProviderSequenceTracker:
    """Track provider sequence continuity independently for each instrument/session.

    A later contiguous sequence proves only that delivery continuity resumed. It
    does not recover or validate the missing observations from an earlier gap.
    """

    def __init__(self, *, max_instruments: int = 2048) -> None:
        if isinstance(max_instruments, bool) or not isinstance(max_instruments, int) or max_instruments < 1:
            raise ValueError("max_instruments must be a positive integer")
        self._max_instruments = max_instruments
        self._instrument_lru: OrderedDict[str, None] = OrderedDict()
        self._lock = RLock()
        self._last: dict[tuple[str, str], int] = {}
        self._last_exchange_day: dict[tuple[str, str], date] = {}
        self._metrics = {
            "observations": 0, "sequence_unavailable": 0, "gap_unverifiable": 0,
            "gaps": 0, "missing_sequence_count": 0, "duplicates": 0,
            "out_of_order": 0, "session_resets": 0, "instrument_evictions": 0,
        }
        self._sessions: dict[str, str] = {}
        self._last_gap: dict[str, dict[str, Any]] = {}
        self._unrecovered_gap_sessions: dict[str, str] = {}
        self._latest_by_instrument: dict[str, dict[str, Any]] = {}

    def _record_status(self, key: str, status: str, **details: Any) -> dict[str, Any]:
        result = {"status": status, **details}
        self._latest_by_instrument[key] = dict(result)
        return result

    def is_nonadvancing_sequence(
        self,
        instrument_key: str,
        session_id: str | None,
        sequence: int | None,
        *,
        exchange_timestamp_ns: int | None = None,
    ) -> bool:
        """Check whether a frame is already at/below the current provider cursor.

        Used only on a full event queue so a duplicate/out-of-order observation
        cannot itself trigger overflow, while a rejected new sequence never
        advances the ingress tracker. A legitimate next-session sequence reset
        is advancing and returns False.
        """
        if not session_id or isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0:
            return False
        exchange_day = _exchange_day(exchange_timestamp_ns)
        with self._lock:
            identity = (str(instrument_key), str(session_id))
            previous = self._last.get(identity)
            if previous is None:
                return False
            last_day = self._last_exchange_day.get(identity)
            if exchange_day is not None and last_day is not None:
                if exchange_day < last_day:
                    return True
                if exchange_day > last_day and sequence < previous:
                    return False
            return sequence <= previous

    def observe(
        self,
        instrument_key: str,
        session_id: str | None,
        sequence: int | None,
        *,
        exchange_timestamp_ns: int | None = None,
    ) -> dict[str, Any]:
        key = str(instrument_key or "")
        session = str(session_id or "")
        if not key:
            return {"status": "UNTRACKED"}
        exchange_day = _exchange_day(exchange_timestamp_ns)
        with self._lock:
            self._metrics["observations"] += 1
            self._instrument_lru[key] = None
            self._instrument_lru.move_to_end(key)
            if len(self._instrument_lru) > self._max_instruments:
                retired, _ = self._instrument_lru.popitem(last=False)
                old_session = self._sessions.pop(retired, None)
                if old_session is not None:
                    self._last.pop((retired, old_session), None)
                    self._last_exchange_day.pop((retired, old_session), None)
                self._last_gap.pop(retired, None)
                self._unrecovered_gap_sessions.pop(retired, None)
                self._latest_by_instrument.pop(retired, None)
                self._metrics["instrument_evictions"] += 1
            if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0 or not session:
                self._metrics["sequence_unavailable"] += 1
                self._metrics["gap_unverifiable"] += 1
                reason = (
                    "PROVIDER_SESSION_ID_UNAVAILABLE" if not session
                    else "PROVIDER_SEQUENCE_UNAVAILABLE"
                )
                return self._record_status(
                    key, "GAP_UNVERIFIABLE", session_id=session or None,
                    reason=reason, gap_inference="UNAVAILABLE_NO_SEQUENCE_IDENTITY",
                )

            previous_session = self._sessions.get(key)
            if previous_session is not None and previous_session != session:
                self._metrics["session_resets"] += 1
                # The transport fences retired socket generations before this
                # tracker. Retain only the current sequence cursor per key.
                self._last.pop((key, previous_session), None)
                self._last_exchange_day.pop((key, previous_session), None)
                self._unrecovered_gap_sessions.pop(key, None)
            self._sessions[key] = session
            identity = (key, session)
            previous = self._last.get(identity)
            last_day = self._last_exchange_day.get(identity)
            if previous is None:
                self._last[identity] = sequence
                if exchange_day is not None:
                    self._last_exchange_day[identity] = exchange_day
                return self._record_status(
                    key, "BASELINE", session_id=session, previous=None, current=sequence,
                    unrecovered_gap=False,
                )
            if exchange_day is not None and last_day is not None:
                if exchange_day < last_day:
                    self._metrics["out_of_order"] += 1
                    return self._record_status(
                        key, "OUT_OF_ORDER", session_id=session, previous=previous, current=sequence,
                        reason="LATE_PREVIOUS_SESSION_PACKET",
                        unrecovered_gap=self._unrecovered_gap_sessions.get(key) == session,
                    )
                if exchange_day > last_day and sequence < previous:
                    self._metrics["session_resets"] += 1
                    self._unrecovered_gap_sessions.pop(key, None)
                    self._last[identity] = sequence
                    self._last_exchange_day[identity] = exchange_day
                    return self._record_status(
                        key, "BASELINE", session_id=session, previous=None, current=sequence,
                        reset_reason="EXCHANGE_SESSION_ROLLOVER",
                        previous_session_day=last_day.isoformat(),
                        session_day=exchange_day.isoformat(),
                        unrecovered_gap=False,
                    )
            if sequence == previous:
                self._metrics["duplicates"] += 1
                return self._record_status(
                    key, "DUPLICATE", session_id=session, previous=previous, current=sequence,
                    unrecovered_gap=self._unrecovered_gap_sessions.get(key) == session,
                )
            if sequence < previous:
                self._metrics["out_of_order"] += 1
                return self._record_status(
                    key, "OUT_OF_ORDER", session_id=session, previous=previous, current=sequence,
                    # Historical gaps from an earlier provider session must
                    # not contaminate the current session's continuity state.
                    unrecovered_gap=self._unrecovered_gap_sessions.get(key) == session,
                )

            gap = sequence - previous - 1
            self._last[identity] = sequence
            if exchange_day is not None and (last_day is None or exchange_day > last_day):
                self._last_exchange_day[identity] = exchange_day
            if gap:
                self._metrics["gaps"] += 1
                self._metrics["missing_sequence_count"] += gap
                gap_record = {
                    "session_id": session, "previous": previous, "current": sequence,
                    "missing_count": gap,
                    "recovery": "SEPARATE_SUPERVISOR_SNAPSHOT_RESUBSCRIBE; NO_TICK_REPLAY",
                    "unrecovered": True,
                }
                self._last_gap[key] = gap_record
                self._unrecovered_gap_sessions[key] = session
                return self._record_status(key, "GAP", **gap_record)

            unrecovered_gap = self._unrecovered_gap_sessions.get(key) == session
            return self._record_status(
                key,
                "CONTIGUOUS_AFTER_GAP_UNRECOVERED" if unrecovered_gap else "CONTIGUOUS",
                session_id=session, previous=previous, current=sequence,
                unrecovered_gap=unrecovered_gap,
            )

    def _capture_snapshot(self) -> dict[str, Any]:
        # Status/gap dictionaries are replaced or removed, never mutated
        # after publication. Private shallow capture is safe across updates;
        # never expose it to callers without detaching the nested mappings.
        with self._lock:
            return {
                **self._metrics,
                "tracked_instruments": len(self._instrument_lru),
                "tracked_session_cursors": len(self._last),
                "max_tracked_instruments": self._max_instruments,
                "last_gaps_by_instrument": dict(self._last_gap),
                "latest_by_instrument": dict(self._latest_by_instrument),
                "recovery_policy": "SEPARATE_BOUNDED_SNAPSHOT_RESUBSCRIBE_SUPERVISOR; NO_HISTORICAL_TICK_REPLAY",
            }


    @staticmethod
    def _detach_snapshot(captured: dict[str, Any]) -> dict[str, Any]:
        return {
            **captured,
            "last_gaps_by_instrument": {
                key: dict(value) for key, value in captured["last_gaps_by_instrument"].items()
            },
            "latest_by_instrument": {
                key: dict(value) for key, value in captured["latest_by_instrument"].items()
            },
        }

    def snapshot(self) -> dict[str, Any]:
        return self._detach_snapshot(self._capture_snapshot())
