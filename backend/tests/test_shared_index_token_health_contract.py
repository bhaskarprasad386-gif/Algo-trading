from app.market_data.shared_index_token_observation import reconcile_observed_token_identities


def test_token_coverage_does_not_confuse_inactive_with_missing_quotes():
    snapshot = {"groups": {
        "spot": {"active": False, "keys": []},
        "options": {"active": True, "keys": [{"token": "101"}, {"token": "102"}]},
        "futures": {"active": True, "keys": [{"token": "201"}]},
    }}
    result = reconcile_observed_token_identities(snapshot, [{"token": "101"}, {"token": "201"}])
    assert result["groups"]["spot"]["status"] == "INACTIVE"
    assert result["groups"]["options"]["not_observed_tokens"] == ["102"]
    assert result["groups"]["futures"]["status"] == "ALL_DESIRED_TOKENS_OBSERVED"
    assert result["broker_acknowledgement_verified"] is False


def test_token_coverage_ignores_unrelated_observed_tokens():
    snapshot = {"groups": {
        "options": {"active": True, "keys": [{"token": "777"}]},
    }}
    result = reconcile_observed_token_identities(snapshot, [{"token": "999"}])
    assert result["groups"]["options"]["observed_count"] == 0
    assert result["groups"]["options"]["not_observed_tokens"] == ["777"]
