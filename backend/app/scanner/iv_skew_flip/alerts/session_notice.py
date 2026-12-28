"""Market-session readiness proof and durable Telegram health notices.

The refresh path makes a small in-memory proof from existing input objects.
Only the existing Telegram worker performs DB operations or Telegram I/O.
"""
from __future__ import annotations

from app.market_data.shared_index_expiry import locked_option_expiry_type_allowed

from datetime import datetime, time
from math import isfinite
import json
from threading import Lock
from time import monotonic_ns
from typing import Callable
import uuid
from zoneinfo import ZoneInfo

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError

from app.backtesting.nse_2026_holidays import (
    NSE_EQUITY_TRADING_HOLIDAYS_2026, NSE_FNO_TRADING_HOLIDAYS_2026,
)
from app.core.live_exchange_calendar import nfo_scanner_is_open
from app.models.iv_session_notice import IVSessionNotice
from ..iv_provenance import valid_native_iv
from .notifications import delivery_outcome, retry_delay_ns

SCANNER_NAME = "Volatility Pulse Pro"
IST = ZoneInfo("Asia/Kolkata")
STREAMS = {"NIFTY_WEEKLY": ("NIFTY", "WEEKLY", 26), "BANKNIFTY_MONTHLY": ("BANKNIFTY", "MONTHLY", 22)}
TERMINAL = frozenset(("SENT", "FAILED", "UNCERTAIN"))


def session_window(now: datetime) -> tuple[str, int, int] | None:
    """Normal exchange session; holidays/weekends cannot produce a LIVE notice."""
    if (now.tzinfo is None or not nfo_scanner_is_open(now)
            or now.astimezone(IST).date() in (NSE_EQUITY_TRADING_HOLIDAYS_2026 | NSE_FNO_TRADING_HOLIDAYS_2026)
            or now.astimezone(IST).time() >= time(15, 30)):
        return None
    local = now.astimezone(IST)
    day = local.date()
    return (day.isoformat(),
            int(datetime.combine(day, time(9, 15), IST).timestamp()) * 1_000_000_000,
            int(datetime.combine(day, time(15, 30), IST).timestamp()) * 1_000_000_000)


def _stamp(value, start, now_ns):
    return type(value) is int and start <= value <= now_ns


def _identity(row):
    return (str(row.token), str(row.underlying), str(row.expiry),
            float(row.strike), str(row.option_type).upper())


def readiness_proof(stream, window, now_ns, universe, spot, quotes, sampler_snapshot, evaluated):
    """Require a completed evaluation, real O(48) same-session input evidence.

    Session membership is not a max-age filter: a quote observed at any earlier
    point of today's session is accepted. Entry rules and their thresholds are
    untouched. A LIVE notice confirms the pipeline, not a qualified trade.
    """
    if window is None:
        return None, "MARKET_CLOSED"
    day, start, end = window
    if not start <= now_ns < end or stream not in STREAMS:
        return None, "OUTSIDE_SESSION"
    symbol, expiry_type, count = STREAMS[stream]
    if (not isinstance(evaluated, dict) or evaluated.get("evaluated_at_ns") != now_ns
            or evaluated.get("underlying") != symbol or "completed_option_contracts" not in evaluated
            or sampler_snapshot.get("status") != "LIVE"):
        return None, "WAITING_FOR_ALERT_EVALUATION"
    if not _stamp(getattr(spot, "timestamp_ns", None), start, now_ns):
        return None, "WAITING_FOR_SESSION_SPOT"
    if (universe is None or universe.underlying != symbol or not locked_option_expiry_type_allowed(symbol, universe.expiry_type)
            or len(universe.contracts) != count or len(quotes) != count
            or evaluated.get("expiry") != universe.expiry):
        return None, "WAITING_FOR_LOCKED_ROSTER"
    try:
        expected = {(str(c.token), symbol, str(universe.expiry), float(c.strike),
                     str(c.option_type).upper()) for c in universe.contracts}
        actual = {_identity(q) for q in quotes}
        if (len(expected) != count or len({row[0] for row in expected}) != count
                or len({(row[3], row[4]) for row in expected}) != count
                or actual != expected or len(actual) != count):
            return None, "WAITING_FOR_EXACT_ROSTER"
        if any(not _stamp(q.timestamp_ns, start, now_ns) for q in quotes):
            return None, "WAITING_FOR_SESSION_QUOTES"
        native = set()
        for row in sampler_snapshot.get("live_samples", ()):
            identity = _identity(row)
            if (identity in expected and row.iv_input == "BROKER_NATIVE"
                    and _stamp(row.source_timestamp_ns, start, now_ns)
                    and _stamp(row.iv_timestamp_ns, start, now_ns)
                    and valid_native_iv(row.iv, row.iv_source, row.iv_timestamp_ns, now_ns)):
                native.add((identity[3], identity[4]))
        strikes = sorted({row[3] for row in expected})
        if (len(strikes) * 2 != count or not isfinite(float(spot.price)) or spot.price <= 0
                or any(not isfinite(strike) or strike <= 0 for strike in strikes)
                or {(row[3], row[4]) for row in expected} != {(strike, side) for strike in strikes for side in ("CE", "PE")}
                or not isfinite(float(universe.strike_step)) or universe.strike_step <= 0
                or any(abs((b-a)-universe.strike_step) > 1e-8 for a, b in zip(strikes, strikes[1:]))):
            return None, "INVALID_ROSTER_OR_SPOT"
        atm = min(strikes, key=lambda strike: (abs(strike - spot.price), -strike))
        idx = strikes.index(atm)
        if (atm != float(universe.atm_strike) or idx != len(strikes)//2
                or (atm, "CE") not in native or (atm, "PE") not in native):
            return None, "WAITING_FOR_CURRENT_ATM_NATIVE_IV"
        pairs = sum((strikes[idx+i], "CE") in native and (strikes[idx-i], "PE") in native
                    for i in (0, 1, 2))
        if pairs < 2:
            return None, "WAITING_FOR_NATIVE_IV_PAIRS"
    except (AttributeError, TypeError, ValueError, OverflowError):
        return None, "INVALID_READINESS_INPUT"
    return {
        "kind": "SESSION_LIVE", "stream": stream, "underlying": symbol, "expiry_type": universe.expiry_type,
        "session_date": day, "expiry": str(universe.expiry), "expected_contracts": count,
        "quote_contracts": count, "native_iv_contracts": len(native), "matched_pairs": pairs,
        "atm_strike": atm, "spot": float(spot.price), "observed_at_ns": now_ns,
        "spot_timestamp_ns": spot.timestamp_ns, "oldest_quote_ns": min(q.timestamp_ns for q in quotes),
        "alert_state": str(evaluated.get("state") or "WATCH"),
        "completed_spot_bars": int(evaluated.get("completed_spot_bars") or 0),
        "roster_tokens": sorted(row[0] for row in expected),
    }, "READY"


class SessionNoticeWorker:
    """One durable notification per stream and exchange date; same Telegram thread.

    Claims/finalizations are conditional DB updates, no DB transaction survives
    HTTP I/O. An expired or ambiguous dispatch is terminal UNCERTAIN, never replayed.
    The tiny cache is scoped to today's two stream keys; no constant DB polling.
    """

    def __init__(self, session_factory, *, max_attempts=6, lease_seconds=45):
        self.session_factory = session_factory
        self.max_attempts = max_attempts
        self.lease_ns = lease_seconds * 1_000_000_000
        self._lock = Lock()
        self._day = None
        self._status = {}
        self._due = {}

    def snapshot(self):
        with self._lock:
            return {"session_date": self._day, "by_stream": {key: dict(row) for key, row in self._status.items()}}

    def _remember(self, stream, status, due=0, error="", attempts=0):
        with self._lock:
            self._status[stream] = {"status": status, "last_error": error or None, "attempts": attempts}
            self._due[stream] = due
        return {"processed": True, "stream": stream, "status": status, "error": error or None, "next_attempt_ns": due}

    def process_one(self, *, now_ns, window, proofs, configured, sender, authorize: Callable):
        if window is None:
            return {"processed": False}
        day, start, end = window
        if not start <= now_ns < end:
            return {"processed": False}
        with self._lock:
            if self._day != day:
                self._day, self._status, self._due = day, {}, {}
            stream = next((key for key in STREAMS
                           if key in proofs and proofs[key].get("session_date") == day
                           and self._status.get(key, {}).get("status") not in TERMINAL
                           and self._due.get(key, 0) <= now_ns), None)
        if stream is None:
            return {"processed": False}
        proof = proofs[stream]
        claim_started_ns = monotonic_ns()
        row_key = (day, stream)
        token = uuid.uuid4().hex
        with self.session_factory() as session:
            try:
                with session.begin():
                    if session.get_bind().dialect.name == "sqlite":
                        conn = session.connection()
                        raw = getattr(conn.connection, "driver_connection", conn.connection)
                        if not getattr(raw, "in_transaction", False):
                            conn.exec_driver_sql("BEGIN IMMEDIATE")
                    row = session.get(IVSessionNotice, row_key)
                    if row is None:
                        row = IVSessionNotice(session_date=day, stream=stream, status="PENDING",
                            next_attempt_ns=now_ns, attempts=0, observed_at_ns=proof["observed_at_ns"],
                            payload_json=json.dumps(proof, allow_nan=False), last_error="")
                        session.add(row)
                        session.flush()
                    if row.status in TERMINAL:
                        return self._remember(stream, row.status, error=row.last_error, attempts=row.attempts)
                    if row.status == "IN_FLIGHT":
                        if row.lease_until_ns is not None and row.lease_until_ns > now_ns:
                            return self._remember(stream, "IN_FLIGHT", row.lease_until_ns, attempts=row.attempts)
                        changed = session.execute(update(IVSessionNotice).where(
                            IVSessionNotice.session_date == day, IVSessionNotice.stream == stream,
                            IVSessionNotice.status == "IN_FLIGHT",
                            IVSessionNotice.lease_token == row.lease_token,
                        ).values(status="UNCERTAIN", lease_token=None, lease_until_ns=None,
                                 last_error="DELIVERY_OUTCOME_UNKNOWN_AFTER_EXPIRED_LEASE")).rowcount
                        if changed:
                            attempts = row.attempts
                            session.commit()
                            return self._remember(stream, "UNCERTAIN", error="DELIVERY_OUTCOME_UNKNOWN_AFTER_EXPIRED_LEASE", attempts=attempts)
                        return {"processed": False}
                    if row.next_attempt_ns > now_ns:
                        return self._remember(stream, row.status, row.next_attempt_ns, row.last_error, row.attempts)
                    if not configured or sender is None:
                        # Missing credentials do not consume actual send attempts.
                        due = now_ns + 60_000_000_000
                        changed = session.execute(update(IVSessionNotice).where(
                            IVSessionNotice.session_date == day, IVSessionNotice.stream == stream,
                            IVSessionNotice.status.in_(("PENDING", "RETRY", "WAITING_CONFIG")),
                            IVSessionNotice.next_attempt_ns <= now_ns,
                        ).values(status="WAITING_CONFIG", next_attempt_ns=due,
                                 last_error="TELEGRAM_CONFIGURATION_MISSING")).rowcount
                        if changed:
                            attempts = row.attempts
                            session.commit()
                            return self._remember(stream, "WAITING_CONFIG", due, "TELEGRAM_CONFIGURATION_MISSING", attempts)
                        return {"processed": False}
                    claim = session.execute(update(IVSessionNotice).where(
                        IVSessionNotice.session_date == day, IVSessionNotice.stream == stream,
                        IVSessionNotice.status.in_(("PENDING", "RETRY", "WAITING_CONFIG")),
                        IVSessionNotice.next_attempt_ns <= now_ns,
                    ).values(status="IN_FLIGHT", lease_token=token, lease_until_ns=now_ns+self.lease_ns,
                             attempts=IVSessionNotice.attempts+1,
                             observed_at_ns=proof["observed_at_ns"], payload_json=json.dumps(proof, allow_nan=False))
                      .returning(IVSessionNotice.attempts)).scalar_one_or_none()
                    if claim is None:
                        return {"processed": False}
            except IntegrityError:
                # Concurrent daily insert: unique primary key wins; retry a later cycle.
                return {"processed": False}
        # Recheck actual runtime/session/roster after the durable claim.
        try:
            latest = authorize(stream, proof)
        except Exception:
            # Nothing was dispatched; retry without consuming a send attempt.
            latest = None
        if latest is not None:
            with self.session_factory() as session:
                row = session.get(IVSessionNotice, row_key)
                dispatch_ns = now_ns + max(0, monotonic_ns() - claim_started_ns)
                if row is None or row.status != "IN_FLIGHT" or row.lease_token != token:
                    return self._remember(stream, "LEASE_LOST", now_ns+self.lease_ns)
                if (row.lease_until_ns is None or row.lease_until_ns <= dispatch_ns
                        or not start <= dispatch_ns < end):
                    latest = None
        if latest is None:
            status, error, retry_after = "RETRY", "READINESS_CHANGED_BEFORE_DISPATCH", None
            attempts = claim-1
        else:
            status, error, retry_after = delivery_outcome(sender, latest)
            attempts = claim
        due = now_ns
        if status == "RETRY":
            if attempts >= self.max_attempts:
                status = "FAILED"
            else:
                due += retry_delay_ns(max(1, attempts), 5_000_000_000, retry_after)
        with self.session_factory() as session:
            with session.begin():
                values = dict(status=status, last_error=error, attempts=attempts, next_attempt_ns=due,
                              lease_token=None, lease_until_ns=None)
                if latest is not None:
                    values.update(observed_at_ns=latest["observed_at_ns"], payload_json=json.dumps(latest, allow_nan=False))
                changed = session.execute(update(IVSessionNotice).where(
                    IVSessionNotice.session_date == day, IVSessionNotice.stream == stream,
                    IVSessionNotice.status == "IN_FLIGHT", IVSessionNotice.lease_token == token,
                ).values(**values)).rowcount
        if not changed:
            return self._remember(stream, "LEASE_LOST", now_ns+self.lease_ns)
        if error == "TELEGRAM_RATE_LIMITED":
            due = max(due, now_ns+retry_delay_ns(1, 5_000_000_000, retry_after))
        return self._remember(stream, status, due, error, attempts)

