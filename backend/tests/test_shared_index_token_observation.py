from app.market_data.shared_index_token_observation import reconcile_observed_token_identities


def test_desired_vs_observed_does_not_claim_broker_ack():
    lifecycle = {"groups": {
        "options": {"active": True, "keys": [{"token": "11"}, {"token": "12"}]},
        "futures": {"active": True, "keys": [{"token": "13"}]},
    }}
    result = reconcile_observed_token_identities(lifecycle, [{"token": "11"}])
    assert result["groups"]["options"]["not_observed_tokens"] == ["12"]
    assert result["groups"]["futures"]["status"] == "OBSERVATIONS_INCOMPLETE"
    assert result["broker_acknowledgement_verified"] is False
