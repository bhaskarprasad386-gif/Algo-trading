"""Fail-closed market-session finalization evidence for historical archives.

This module only evaluates a supplied observation manifest. It does not fetch
market data, mark an archive for deletion, or modify a live scanner.
"""
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")


def _instant(value):
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise ValueError("timezone-aware datetime required")
    return value.astimezone(timezone.utc)


def assess_session_finalization(session_day, observations, now, *,
                                quiet_minutes=30, close_hour=15, close_minute=30):
    """Return a conservative readiness verdict for a single NSE session.

    observations: rows with sequence, observed_at, ingested_at.
    An empty manifest is never considered complete. Callers must independently
    validate archive checksums and the source's expected sequence coverage.
    """
    if type(quiet_minutes) is not int or quiet_minutes < 1:
        raise ValueError("invalid quiet interval")
    if not 0 <= close_hour <= 23 or not 0 <= close_minute <= 59:
        raise ValueError("invalid close time")
    if not hasattr(session_day, "year") or isinstance(session_day, datetime):
        raise ValueError("session_day must be a date")
    current = _instant(now)
    close = datetime(session_day.year, session_day.month, session_day.day,
                     close_hour, close_minute, tzinfo=IST).astimezone(timezone.utc)
    if current < close + timedelta(minutes=quiet_minutes):
        return {"state": "MARKET_CLOSE_WAIT", "deletion_allowed": False}
    if not observations:
        return {"state": "OBSERVATIONS_MISSING", "deletion_allowed": False}
    seen = set()
    latest_ingest = None
    late_count = 0
    for row in observations:
        seq = row["sequence"]
        if type(seq) is not int or seq < 0 or seq in seen:
            raise ValueError("invalid or duplicate sequence")
        seen.add(seq)
        observed = _instant(row["observed_at"])
        ingested = _instant(row["ingested_at"])
        if ingested < observed or ingested > current:
            raise ValueError("invalid ingestion chronology")
        if observed.astimezone(IST).date() != session_day:
            raise ValueError("cross-session observation")
        if ingested > close:
            late_count += 1
        latest_ingest = max(latest_ingest, ingested) if latest_ingest else ingested
    if current < latest_ingest + timedelta(minutes=quiet_minutes):
        return {"state": "LATE_OBSERVATION_QUIET_WAIT", "late_count": late_count,
                "deletion_allowed": False}
    return {"state": "SESSION_QUIET_FOR_REVIEW", "observation_count": len(seen),
            "late_count": late_count, "max_sequence": max(seen),
            "coverage_verified": False, "deletion_allowed": False}
