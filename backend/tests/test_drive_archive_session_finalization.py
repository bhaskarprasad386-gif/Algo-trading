from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from app.market_data.drive_archive_session_finalization import assess_session_finalization as assess

IST = ZoneInfo("Asia/Kolkata")
DAY = date(2026, 12, 15)


def at(hour, minute):
    return datetime(2026, 12, 15, hour, minute, tzinfo=IST)


def row(seq, observed, ingested):
    return {"sequence": seq, "observed_at": observed, "ingested_at": ingested}


def test_waits_until_market_close_and_quiet_period():
    obs = [row(1, at(15, 20), at(15, 20))]
    assert assess(DAY, obs, at(15, 40))["state"] == "MARKET_CLOSE_WAIT"
    assert assess(DAY, obs, at(16, 5))["state"] == "SESSION_QUIET_FOR_REVIEW"


def test_delayed_observation_resets_quiet_interval():
    obs = [row(1, at(15, 20), at(16, 2))]
    result = assess(DAY, obs, at(16, 10))
    assert result["state"] == "LATE_OBSERVATION_QUIET_WAIT"
    assert result["late_count"] == 1
    assert assess(DAY, obs, at(16, 40))["state"] == "SESSION_QUIET_FOR_REVIEW"


def test_empty_manifest_never_finalizes():
    assert assess(DAY, [], at(17, 0))["state"] == "OBSERVATIONS_MISSING"


def test_duplicate_and_cross_session_rejected():
    obs = [row(1, at(15, 0), at(15, 0))]
    with pytest.raises(ValueError, match="duplicate"):
        assess(DAY, obs + obs, at(17, 0))
    with pytest.raises(ValueError, match="cross-session"):
        assess(DAY, [row(1, at(15, 0) - timedelta(days=1), at(15, 0))], at(17, 0))


def test_no_deletion_authority():
    result = assess(DAY, [row(1, at(15, 0), at(15, 1))], at(17, 0))
    assert result["coverage_verified"] is False
    assert result["deletion_allowed"] is False
