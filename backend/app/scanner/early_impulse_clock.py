"""Read-only clock classifications, separate from provider-session provenance."""
from __future__ import annotations

from app.scanner.early_impulse_time_windows import NS

CLOCK_STATUSES = ("fresh", "receive_missing", "receive_outside", "exchange_missing",
                  "exchange_lag", "exchange_future")
ROLES = ("spot", "future", "cross", "option")
ROLE_CLOCK_COUNTERS = (*CLOCK_STATUSES, "records", "identity_rejected", "pre_floor",
                       "owner_retired", "session_changes_on_invalid_source",
                       "source_lag_at_ingress", "source_future_at_ingress", "ingress_wall_missing")


def valid_clock(value: int | None) -> bool:
    return type(value) is int and value > 0


def receive_status(received_ns: int | None, now_ns: int, max_age_ns: int) -> str:
    if not valid_clock(received_ns):
        return "receive_missing"
    if not 0 <= now_ns - received_ns <= max_age_ns:
        return "receive_outside"
    return "fresh"


def exchange_status(exchange_ns: int | None, now_wall_ns: int, max_age_ns: int) -> str:
    if not valid_clock(exchange_ns):
        return "exchange_missing"
    age = now_wall_ns - exchange_ns
    if age > max_age_ns:
        return "exchange_lag"
    if age < -NS:
        return "exchange_future"
    return "fresh"
