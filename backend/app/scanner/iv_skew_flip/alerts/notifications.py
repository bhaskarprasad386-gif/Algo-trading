"""Lease-based notification outbox worker; transport is injected and credentials stay external."""
from __future__ import annotations

import json
import math
import uuid
from datetime import datetime
from time import monotonic_ns
from zoneinfo import ZoneInfo
from typing import Any, Callable

from sqlalchemy import and_, or_, select, update

from app.models.iv_early_entry_alert import IVEarlyEntryAlertEvent
from app.models.iv_early_entry_notification import IVEarlyEntryNotificationOutbox


class AmbiguousDeliveryError(RuntimeError):
    """Transport failed after a send may have reached the remote provider."""


class TelegramRateLimitError(RuntimeError):
    """Telegram returned HTTP 429 with an optional Retry-After delay."""

    def __init__(self, retry_after_seconds: float | None = None) -> None:
        super().__init__("TELEGRAM_RATE_LIMITED")
        self.retry_after_seconds = retry_after_seconds


class TelegramRejectedError(RuntimeError):
    """Telegram definitively rejected a message; retrying cannot fix it."""


def delivery_outcome(sender, payload):
    """Use identical provider outcome semantics for trade and session notices."""
    try:
        sender(payload)
        return "SENT", "", None
    except TelegramRateLimitError as exc:
        return "RETRY", "TELEGRAM_RATE_LIMITED", exc.retry_after_seconds
    except AmbiguousDeliveryError:
        return "UNCERTAIN", "DELIVERY_OUTCOME_UNKNOWN_AFTER_TRANSPORT_FAILURE", None
    except TelegramRejectedError:
        return "FAILED", "TELEGRAM_API_REJECTED", None
    except Exception as exc:
        return "RETRY", f"TELEGRAM_TRANSIENT_{type(exc).__name__}", None


def retry_delay_ns(attempts, base_retry_ns, retry_after_seconds):
    delay = base_retry_ns * (2 ** min(max(0, attempts - 1), 8))
    # Malformed/non-finite provider hints must not strand an IN_FLIGHT lease.
    if (isinstance(retry_after_seconds, (int, float)) and not isinstance(retry_after_seconds, bool)
            and math.isfinite(retry_after_seconds) and retry_after_seconds >= 0):
        # Over a year is beyond any useful retry horizon for session alerts.
        delay = max(delay, int(min(retry_after_seconds, 31_536_000) * 1_000_000_000))
    return delay


def _session_expiry_reason(event, now_ns):
    """Do not dispatch prior-session or expired-contract alerts after restart.

    This is a date/identity guard, never a max-age threshold within the session.
    Runtime opt-in preserves compatibility for explicit offline replay fixtures.
    """
    from .store import AlertCooldownStore
    from app.core.live_exchange_calendar import exchange_is_open
    try:
        ist = ZoneInfo("Asia/Kolkata")
        local = datetime.fromtimestamp(now_ns / 1e9, ist)
        today = local.date()
        observed = datetime.fromtimestamp(event.observed_at_ns / 1e9, ist).date()
        expiry = AlertCooldownStore._parse_expiry_day(event.expiry)
    except (TypeError, ValueError, OverflowError, OSError):
        return "INVALID_ALERT_SESSION"
    if event.observed_at_ns > now_ns or observed > today:
        return "FUTURE_ALERT_TIMESTAMP"
    if observed < today:
        return "PRIOR_SESSION_ALERT"
    if expiry is None:
        return "INVALID_EXPIRY_FORMAT"
    if expiry < today:
        return "OPTION_EXPIRY_PASSED"
    if not exchange_is_open("NFO", local) or (local.hour, local.minute) >= (15, 30):
        return "MARKET_SESSION_CLOSED"
    # Current option/spot market observations must belong to the alert's
    # session. Historical baselines and delayed OI are intentionally exempt.
    try:
        metadata = json.loads(event.metadata_json or "{}")
        checks = metadata.get("checks", {})
        clocks = checks.get("change_timestamps_ns", {})
        if not isinstance(clocks, dict):
            return "INVALID_ALERT_SOURCE_CLOCKS"
        for key in ("ce_quote", "pe_quote", "target_quote", "ce_spot", "pe_spot",
                    "target_spot", "entry_quote", "entry_spot"):
            if key in clocks:
                stamp = clocks[key]
                if type(stamp) is not int or not 0 < stamp <= now_ns:
                    return "INVALID_ALERT_SOURCE_CLOCKS"
                if datetime.fromtimestamp(stamp / 1e9, ist).date() != today:
                    return "PRIOR_SESSION_SOURCE"
    except (AttributeError, TypeError, ValueError, OverflowError, OSError):
        return "INVALID_ALERT_SOURCE_CLOCKS"
    return None


class TelegramOutboxWorker:
    def __init__(
        self, session_factory: Any, *, max_attempts: int = 6,
        lease_seconds: int = 45, base_retry_seconds: int = 5,
        config_retry_seconds: int = 60, enforce_session_identity: bool = False,
    ) -> None:
        if (max_attempts < 1 or lease_seconds < 1 or base_retry_seconds < 1
                or config_retry_seconds < 1):
            raise ValueError("retry and lease settings must be positive")
        self.session_factory = session_factory
        self.max_attempts = max_attempts
        self.lease_ns = lease_seconds * 1_000_000_000
        self.base_retry_ns = base_retry_seconds * 1_000_000_000
        self.config_retry_ns = config_retry_seconds * 1_000_000_000
        self.enforce_session_identity = enforce_session_identity

    def process_one(
        self, *, now_ns: int, sender: Callable[[dict[str, Any]], Any] | None,
        configured: bool,
    ) -> dict[str, Any]:
        """Claim one due message. If config is absent, never attempt network delivery."""
        claim_started_ns = monotonic_ns()
        outbox = IVEarlyEntryNotificationOutbox
        stale_due = and_(
            outbox.status == "IN_FLIGHT",
            outbox.next_attempt_ns <= now_ns,
            outbox.lease_until_ns.is_not(None),
            outbox.lease_until_ns <= now_ns,
        )
        pending_due = and_(
            outbox.status.in_(("PENDING", "RETRY", "WAITING_CONFIG")),
            outbox.next_attempt_ns <= now_ns,
            or_(outbox.lease_until_ns.is_(None), outbox.lease_until_ns <= now_ns),
        )
        # Empty polls previously issued two UPDATEs, acquiring SQLite's writer
        # lock even with no work. Probe in a separate read transaction: never
        # upgrade a read snapshot to a writer (SQLITE_BUSY_SNAPSHOT).
        # The conditional writes below remain the sole claim authority. A row
        # committed after an empty probe is picked up by the wakeup/fallback.
        probe = self.session_factory()
        try:
            if probe.execute(select(outbox.id).where(
                    or_(stale_due, pending_due)).limit(1)).first() is None:
                return {"processed": False, "reason": "NO_DUE_NOTIFICATION"}
        finally:
            probe.close()

        session = self.session_factory()
        claimed_id = None
        claim_token = None
        try:
            with session.begin():
                # Recover expired IN_FLIGHT sends first. This is a single
                # conditional UPDATE with a scalar subquery, so the state
                # transition is atomic even on SQLite (where FOR UPDATE is
                # ignored). A send whose outcome is unknown is never replayed.
                stale_id = (
                    select(outbox.id)
                    .where(stale_due)
                    .order_by(outbox.next_attempt_ns.asc(), outbox.id.asc())
                    .limit(1)
                    .scalar_subquery()
                )
                stale_result = session.execute(
                    update(outbox)
                    .where(
                        outbox.id == stale_id,
                        outbox.status == "IN_FLIGHT",
                        outbox.lease_until_ns <= now_ns,
                    )
                    .values(
                        status="UNCERTAIN",
                        lease_until_ns=None,
                        lease_token=None,
                        last_error="DELIVERY_OUTCOME_UNKNOWN_AFTER_EXPIRED_LEASE",
                    )
                    .returning(outbox.id, outbox.event_id)
                ).first()
                if stale_result is not None:
                    stale_event = session.get(IVEarlyEntryAlertEvent, stale_result.event_id)
                    if stale_event is not None:
                        stale_event.delivery_status = "UNCERTAIN"
                    return {
                        "processed": True, "status": "UNCERTAIN",
                        "outbox_id": stale_result.id, "event_id": stale_result.event_id,
                        "underlying": stale_event.underlying if stale_event is not None else None,
                        "error": "DELIVERY_OUTCOME_UNKNOWN_AFTER_EXPIRED_LEASE",
                    }

                # Claim exactly one due row with one database-side UPDATE.
                # Two workers may evaluate this statement concurrently, but
                # only one can change the selected row from a due state to
                # IN_FLIGHT and receive its ID from RETURNING.
                claim_token = uuid.uuid4().hex
                candidate_id = (
                    select(outbox.id)
                    .where(pending_due)
                    .order_by(outbox.next_attempt_ns.asc(), outbox.id.asc())
                    .limit(1)
                    .scalar_subquery()
                )
                claimed_id = session.execute(
                    update(outbox)
                    .where(
                        outbox.id == candidate_id,
                        outbox.status.in_(("PENDING", "RETRY", "WAITING_CONFIG")),
                        outbox.next_attempt_ns <= now_ns,
                        or_(
                            outbox.lease_until_ns.is_(None),
                            outbox.lease_until_ns <= now_ns,
                        ),
                    )
                    .values(
                        status="IN_FLIGHT",
                        lease_until_ns=now_ns + self.lease_ns,
                        lease_token=claim_token,
                        attempts=outbox.attempts + 1,
                    )
                    .returning(outbox.id)
                ).scalar_one_or_none()

                if claimed_id is None:
                    return {"processed": False, "reason": "NO_DUE_NOTIFICATION"}

                row = session.get(IVEarlyEntryNotificationOutbox, claimed_id)
                event = session.get(IVEarlyEntryAlertEvent, row.event_id)
                session_reason = (_session_expiry_reason(event, now_ns)
                                  if event is not None and self.enforce_session_identity else None)
                if event is None or event.state != "EARLY_ENTRY" or session_reason:
                    row.status = "SKIPPED"
                    row.lease_until_ns = None
                    row.lease_token = None
                    row.last_error = session_reason or "ALERT_NO_LONGER_ACTIVE"
                    if event is not None:
                        if session_reason and event.state == "EARLY_ENTRY":
                            event.state = "EXPIRED"
                            event.reason = session_reason
                        event.delivery_status = "SKIPPED"
                    return {
                        "processed": True, "status": "SKIPPED",
                        "outbox_id": row.id, "event_id": row.event_id,
                        "underlying": event.underlying if event is not None else None, "error": row.last_error,
                    }
                if not configured or sender is None:
                    row.status = "WAITING_CONFIG"
                    row.attempts -= 1  # no Telegram POST was attempted
                    row.lease_until_ns = None
                    row.lease_token = None
                    row.next_attempt_ns = now_ns + self.config_retry_ns
                    row.last_error = "TELEGRAM_CONFIGURATION_MISSING"
                    event.delivery_status = "WAITING_CONFIG"
                    return {
                        "processed": True, "status": "WAITING_CONFIG",
                        "outbox_id": row.id, "event_id": row.event_id,
                        "underlying": event.underlying if event is not None else None, "error": row.last_error,
                    }
                try:
                    payload = json.loads(row.payload_json)
                    if (not isinstance(payload, dict) or type(payload.get("event_id")) is not int
                            or payload["event_id"] != row.event_id
                            or payload.get("underlying") != event.underlying
                            or payload.get("expiry") != event.expiry
                            or payload.get("strategy") != event.strategy
                            or payload.get("direction") != event.direction
                            or payload.get("strike") != event.strike
                            or payload.get("option_type") != event.option_type):
                        raise ValueError("outbox payload identity mismatch")
                except (ValueError, TypeError):
                    row.status = "FAILED"
                    row.lease_until_ns = None
                    row.lease_token = None
                    row.last_error = "INVALID_NOTIFICATION_PAYLOAD"
                    event.delivery_status = "FAILED"
                    return {"processed": True, "status": "FAILED", "outbox_id": row.id,
                            "event_id": row.event_id, "underlying": event.underlying, "error": row.last_error}
        finally:
            session.close()

        # Revalidate immediately before the external side effect. The first
        # transaction claims the durable lease; this second transaction is
        # the dispatch authorization point. If lifecycle invalidation won the
        # race before this check, suppress the Telegram send.
        session = self.session_factory()
        try:
            with session.begin():
                if session.get_bind().dialect.name == "sqlite":
                    conn = session.connection()
                    raw = getattr(conn.connection, "driver_connection", conn.connection)
                    if not getattr(raw, "in_transaction", False):
                        conn.exec_driver_sql("BEGIN IMMEDIATE")
                row = (session.query(IVEarlyEntryNotificationOutbox)
                       .filter(IVEarlyEntryNotificationOutbox.id == claimed_id)
                       .with_for_update().one_or_none())
                if (row is None or row.status != "IN_FLIGHT"
                        or row.lease_token != claim_token):
                    return {"processed": True, "status": "LEASE_LOST", "outbox_id": claimed_id, "underlying": payload.get("underlying"), "event_id": payload.get("event_id")}
                dispatch_now_ns = now_ns + max(0, monotonic_ns() - claim_started_ns)
                if row.lease_until_ns is None or row.lease_until_ns <= dispatch_now_ns:
                    # No POST has been started. Do not let an expired owner send.
                    row.status = "RETRY"
                    row.attempts = max(0, row.attempts - 1)
                    row.next_attempt_ns = dispatch_now_ns
                    row.lease_until_ns = None
                    row.lease_token = None
                    row.last_error = "LEASE_EXPIRED_BEFORE_DISPATCH"
                    return {"processed": True, "status": "RETRY", "outbox_id": claimed_id,
                            "underlying": payload.get("underlying"), "event_id": payload.get("event_id"),
                            "error": row.last_error}
                event = (session.query(IVEarlyEntryAlertEvent)
                         .filter(IVEarlyEntryAlertEvent.id == row.event_id)
                         .with_for_update().one_or_none())
                session_reason = (_session_expiry_reason(event, dispatch_now_ns)
                                  if event is not None and self.enforce_session_identity else None)
                if event is None or event.state != "EARLY_ENTRY" or session_reason:
                    row.status = "SKIPPED"
                    row.lease_until_ns = None
                    row.lease_token = None
                    row.last_error = session_reason or "ALERT_NO_LONGER_ACTIVE_BEFORE_DISPATCH"
                    if event is not None:
                        if session_reason and event.state == "EARLY_ENTRY":
                            event.state = "EXPIRED"
                            event.reason = session_reason
                        event.delivery_status = "SKIPPED"
                    return {"processed": True, "status": "SKIPPED", "outbox_id": claimed_id, "event_id": row.event_id, "underlying": event.underlying if event is not None else payload.get("underlying"), "error": row.last_error}
        finally:
            session.close()

        # A lifecycle change after dispatch authorization cannot retract an
        # HTTP request already being issued; the database check above defines
        # the ordering boundary and minimizes that unavoidable network race.
        send_started_ns = monotonic_ns()
        final_status, error, retry_after_seconds = delivery_outcome(sender, payload)
        send_finished_ns = monotonic_ns()
        observed = payload.get("observed_at_ns")
        delivery_timing = {
            "claim_to_dispatch_ms": round(max(0, send_started_ns-claim_started_ns)/1e6, 3),
            "http_attempt_duration_ms": round(max(0, send_finished_ns-send_started_ns)/1e6, 3),
            "observation_to_dispatch_ms": (
                round((now_ns+max(0,send_started_ns-claim_started_ns)-observed)/1e6, 3)
                if type(observed) is int and 0 < observed <= now_ns else None),
            "observation_to_response_ms": (
                round((now_ns+max(0,send_finished_ns-claim_started_ns)-observed)/1e6, 3)
                if type(observed) is int and 0 < observed <= now_ns else None),
        }

        session = self.session_factory()
        try:
            with session.begin():
                if session.get_bind().dialect.name == "sqlite":
                    conn = session.connection()
                    raw = getattr(conn.connection, "driver_connection", conn.connection)
                    if not getattr(raw, "in_transaction", False):
                        conn.exec_driver_sql("BEGIN IMMEDIATE")
                row = session.get(IVEarlyEntryNotificationOutbox, claimed_id)
                if (row is None or row.status != "IN_FLIGHT"
                        or row.lease_token != claim_token):
                    return {"processed": True, "status": "LEASE_LOST", "outbox_id": claimed_id, "underlying": payload.get("underlying"), "event_id": payload.get("event_id")}
                persisted_status = final_status
                next_attempt_ns = row.next_attempt_ns
                if final_status == "RETRY":
                    if row.attempts >= self.max_attempts:
                        persisted_status = "FAILED"
                    else:
                        delay = retry_delay_ns(row.attempts, self.base_retry_ns, retry_after_seconds)
                        next_attempt_ns = now_ns + delay
                # A Python read/check alone is not a lease fence. Another
                # worker can expire the claim between that read and commit.
                # CAS at the actual DB mutation is the authoritative fence.
                changed = session.execute(update(IVEarlyEntryNotificationOutbox).where(
                    IVEarlyEntryNotificationOutbox.id == claimed_id,
                    IVEarlyEntryNotificationOutbox.status == "IN_FLIGHT",
                    IVEarlyEntryNotificationOutbox.lease_token == claim_token,
                ).values(status=persisted_status, lease_until_ns=None, lease_token=None,
                         last_error=error, next_attempt_ns=next_attempt_ns)
                  .returning(IVEarlyEntryNotificationOutbox.event_id)).scalar_one_or_none()
                if changed is None:
                    return {"processed": True, "status": "LEASE_LOST", "outbox_id": claimed_id,
                            "underlying": payload.get("underlying"), "event_id": payload.get("event_id")}
                event = session.get(IVEarlyEntryAlertEvent, changed)
                if event is not None:
                    event.delivery_status = persisted_status
            # Even a terminal rate-limited row must respect provider backoff
            # for other queued alerts sharing this bot/chat.
            if error == "TELEGRAM_RATE_LIMITED":
                next_attempt_ns = max(next_attempt_ns, now_ns + retry_delay_ns(1, self.base_retry_ns, retry_after_seconds))
            return {"processed": True, "status": persisted_status, "outbox_id": claimed_id,
                    "underlying": payload.get("underlying"), "event_id": payload.get("event_id"),
                    "error": error or None, "next_attempt_ns": next_attempt_ns,
                    "delivery_timing": delivery_timing}
        finally:
            session.close()


__all__ = ["AmbiguousDeliveryError", "TelegramRateLimitError", "TelegramRejectedError", "TelegramOutboxWorker"]

