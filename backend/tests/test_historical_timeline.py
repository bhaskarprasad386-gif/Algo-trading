"""Historical timeline selection tests."""
import pytest

from app.backtesting.historical_timeline import (
    SessionSource, TimelineError, plan_timeline,
)


def src(day, origin="drive", verified=True, complete=True):
    return SessionSource(day, origin, verified, complete)


def test_all_days_through_latest_available():
    plan = plan_timeline([
        src("2026-12-16"), src("2026-12-17", "local"),
        src("2026-12-18", "local"),
    ])
    assert [x.session for x in plan.sessions] == [
        "2026-12-16", "2026-12-17", "2026-12-18"]
    assert plan.latest_verified == "2026-12-18"
    assert plan.runnable


def test_local_verified_copy_preferred_over_drive():
    plan = plan_timeline([src("2026-12-16"), src("2026-12-16", "local")])
    assert len(plan.sessions) == 1
    assert plan.sessions[0].source == "local"


def test_bad_local_falls_back_to_verified_drive():
    plan = plan_timeline([
        src("2026-12-16", "local", verified=False),
        src("2026-12-16", "drive"),
    ])
    assert plan.sessions[0].source == "drive"


def test_missing_verification_exposed_not_silently_skipped():
    plan = plan_timeline([
        src("2026-12-16"), src("2026-12-17", verified=False),
        src("2026-12-18", "local"),
    ])
    assert [x.session for x in plan.excluded] == ["2026-12-17"]
    assert not plan.runnable
    with pytest.raises(TimelineError):
        plan_timeline([
            src("2026-12-16"), src("2026-12-17", verified=False)
        ], require_contiguous_inventory=True)


def test_range_filter_and_latest():
    plan = plan_timeline([
        src("2026-12-15"), src("2026-12-16"), src("2026-12-17"),
    ], start="2026-12-16")
    assert [x.session for x in plan.sessions] == ["2026-12-16", "2026-12-17"]


def test_invalid_calendar_date_rejected():
    with pytest.raises(TimelineError):
        plan_timeline([src("2026-02-30")])


def test_empty_inventory_is_not_runnable():
    plan = plan_timeline([])
    assert plan.latest_verified is None
    assert not plan.runnable
