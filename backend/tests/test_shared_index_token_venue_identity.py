from app.market_data.shared_index_token_observation import reconcile_observed_token_identities


def test_same_token_different_venue_is_not_observed():
    snapshot = {"groups": {
        "options": {"active": True, "keys": [
            {"exchange": "NFO", "segment": "NFO", "token": "123"}]},
    }}
    observed = [{"exchange": "NSE", "segment": "NSE", "token": "123"}]
    result = reconcile_observed_token_identities(snapshot, observed)
    assert result["groups"]["options"]["observed_count"] == 0
    assert result["groups"]["options"]["not_observed_keys"] == [
        {"exchange": "NFO", "segment": "NFO", "token": "123"}
    ]


def test_venue_identity_case_normalization():
    snapshot = {"groups": {"futures": {"active": True, "keys": [
        {"exchange": "NFO", "segment": "NFO", "token": "456"}]}}}
    observed = [{"exchange": "nfo", "segment": "nfo", "token": "456"}]
    result = reconcile_observed_token_identities(snapshot, observed)
    assert result["groups"]["futures"]["observed_count"] == 1
