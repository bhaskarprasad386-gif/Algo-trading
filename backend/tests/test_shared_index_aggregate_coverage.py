from app.market_data.shared_index_aggregate_coverage import assess_feed_coverage


def test_aggregate_separates_partial_freshness_from_missing_observations():
    lifecycle = {"spot_active": True, "futures_active": True,
                 "options_active": True, "options_instruments": 48}
    groups = {
        "BANKNIFTY:option": {"count": 22, "fresh_count": 4},
        "NIFTY:option": {"count": 9, "fresh_count": 0},
        "BANKNIFTY:future": {"count": 1, "fresh_count": 0},
    }
    result = assess_feed_coverage(lifecycle, groups)
    assert result["groups"]["BANKNIFTY:option"]["status"] == "QUOTE_AGE_PARTIAL"
    assert result["groups"]["NIFTY:option"]["status"] == "OBSERVATION_INCOMPLETE"
    assert result["groups"]["BANKNIFTY:future"]["status"] == "QUOTE_AGE_PARTIAL"
    assert result["subscription_identity_verified"] is False


def test_no_observation_does_not_claim_unsubscribed():
    result = assess_feed_coverage({"options_active": True}, {})
    assert result["groups"]["NIFTY:option"]["status"] == "NO_OBSERVED_QUOTE"
    assert result["reason"] == "AGGREGATE_ONLY_PER_TOKEN_ROSTER_REQUIRED"
