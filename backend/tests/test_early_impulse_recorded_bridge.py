"""Fail-closed recorded Early Impulse segment validation."""
import pytest

from app.backtesting.early_impulse_recorded_bridge import (
    EarlyImpulseSegment, replay_recorded_early_impulse_segment,
)


def segment(**changes):
    values = dict(underlying="NIFTY",
                  roles={"spot-id": "spot", "future-id": "future",
                         "cross-id": "cross"})
    values.update(changes)
    return EarlyImpulseSegment(**values)


def test_unverified_archive_never_invokes_runner():
    with pytest.raises(ValueError, match="verified"):
        replay_recorded_early_impulse_segment(
            (), segment(), verified_archive=False)


def test_missing_role_rejected_before_runner_import():
    with pytest.raises(ValueError, match="three canonical"):
        replay_recorded_early_impulse_segment(
            (), segment(roles={"spot-id": "spot"}), verified_archive=True)


def test_confirmation_requires_pinned_structure():
    with pytest.raises(ValueError, match="structure context"):
        replay_recorded_early_impulse_segment(
            (), segment(confirmation_only=True), verified_archive=True)


@pytest.mark.parametrize("limit", [0, -1, True, 1.5])
def test_invalid_limit_rejected(limit):
    with pytest.raises(ValueError, match="record limit"):
        replay_recorded_early_impulse_segment(
            (), segment(), verified_archive=True, max_records=limit)
