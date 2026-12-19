"""Replay capability fail-closed tests."""
from app.backtesting.replay_capabilities import ReplayCapability, check_replay_capability


def capability(parity=False, multi=True):
    return ReplayCapability(
        "early-impulse-pro",
        frozenset({"spot", "futures", "oi", "bid", "ask"}),
        frozenset({"arrival_sequence", "provider_session"}),
        multi, parity,
    )


def test_missing_market_fields_blocks_replay():
    result = check_replay_capability(
        capability(True), available_fields=frozenset({"spot", "futures"}),
        available_provenance=frozenset({"arrival_sequence", "provider_session"}),
        multi_session=True)
    assert not result.eligible
    assert "oi" in result.missing_fields


def test_missing_causal_provenance_blocks_replay():
    result = check_replay_capability(
        capability(True),
        available_fields=capability().required_fields,
        available_provenance=frozenset({"arrival_sequence"}),
        multi_session=True)
    assert not result.eligible
    assert result.missing_provenance == ("provider_session",)


def test_unverified_parity_not_marked_complete():
    result = check_replay_capability(
        capability(False), available_fields=capability().required_fields,
        available_provenance=capability().required_provenance,
        multi_session=True)
    assert not result.eligible
    assert "production logic parity not verified" in result.reasons


def test_multi_session_requires_explicit_support():
    result = check_replay_capability(
        capability(True, False), available_fields=capability().required_fields,
        available_provenance=capability().required_provenance,
        multi_session=True)
    assert not result.eligible


def test_complete_verified_capability_eligible():
    result = check_replay_capability(
        capability(True), available_fields=capability().required_fields,
        available_provenance=capability().required_provenance,
        multi_session=True)
    assert result.eligible


def test_malformed_capability_flags_are_rejected():
    from dataclasses import replace
    import pytest

    with pytest.raises(ValueError, match="capability flags"):
        check_replay_capability(
            replace(capability(True), production_parity_verified="yes"),
            available_fields=capability().required_fields,
            available_provenance=capability().required_provenance,
            multi_session=True,
        )


def test_untyped_field_declarations_are_rejected():
    import pytest

    malformed = ReplayCapability(
        "early-impulse-pro", {"spot"}, frozenset({"arrival_sequence"}),
        True, True,
    )
    with pytest.raises(TypeError, match="required fields"):
        check_replay_capability(
            malformed, available_fields=frozenset({"spot"}),
            available_provenance=frozenset({"arrival_sequence"}),
            multi_session=True,
        )


def test_truthy_non_boolean_request_flag_is_rejected():
    import pytest

    with pytest.raises(ValueError, match="eligibility flags"):
        check_replay_capability(
            capability(True), available_fields=capability().required_fields,
            available_provenance=capability().required_provenance,
            multi_session="true",
        )
