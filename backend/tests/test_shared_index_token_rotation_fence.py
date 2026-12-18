from app.market_data.shared_index_token_observation import fence_token_coverage_snapshot


def test_rotation_suppresses_false_missing_token_claims():
    before = {"groups": {"options": {"keys": [{"token": "1"}]}}}
    after = {"groups": {"options": {"keys": [{"token": "2"}]}}}
    output = fence_token_coverage_snapshot(
        {"groups": {"options": {"not_observed_tokens": ["1"]}}},
        generation_unchanged=True, initial_roster=before, current_roster=after,
    )
    assert output["status"] == "RUNNER_TRANSITION"
    assert output["snapshot_consistent"] is False
    assert output["groups"] == {}


def test_unchanged_roster_retains_diagnostics():
    roster = {"groups": {"options": {"keys": [{"token": "1"}]}}}
    output = fence_token_coverage_snapshot(
        {"groups": {"options": {"observed_count": 1}}},
        generation_unchanged=True, initial_roster=roster, current_roster=roster,
    )
    assert output["status"] == "OBSERVED"
    assert output["groups"]["options"]["observed_count"] == 1


def test_generation_change_suppresses_diagnostics():
    roster = {"groups": {}}
    output = fence_token_coverage_snapshot(
        {"groups": {"spot": {"not_observed_tokens": ["9"]}}},
        generation_unchanged=False, initial_roster=roster, current_roster=roster,
    )
    assert output["groups"] == {}
