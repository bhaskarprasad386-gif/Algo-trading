import pytest

from app.scanner.early_impulse_option_context import build_option_pair_context

from app.scanner.early_impulse_engine import (
    _evaluate_absorption_engine,
    _evaluate_cross_instrument_engine,
    _evaluate_failed_auction_engine,
    _evaluate_market_impact_engine,
    _evaluate_synthetic_spot_engine,
    evaluate_early_impulse,
    evaluate_market_features,
)


def _valid_snapshot(**overrides):
    data = {
        "direction": "BUY",
        "engines": {"absorption": 1, "synthetic_spot": 1, "failed_auction": 1, "market_impact": 1, "cross_instrument": 1},
        "data_valid": True, "spread_ok": True, "entry_not_extended": True,
        "invalidation_defined": True, "no_strong_opposite": True,
    }
    data.update(overrides)
    return data


def test_full_quality_snapshot_is_eligible_a_grade():
    result = evaluate_early_impulse(_valid_snapshot())
    assert result["score"] == 100 and result["grade"] == "A"
    assert result["eligible"] is True and result["order_routing_enabled"] is False


def test_missing_mandatory_gate_rejects_even_high_score():
    result = evaluate_early_impulse(_valid_snapshot(spread_ok=False))
    assert result["score"] == 100 and not result["eligible"]
    assert "SPREAD_OK" in result["rejection_reasons"]


def test_neutral_direction_cannot_be_trade_eligible():
    result = evaluate_early_impulse(_valid_snapshot(direction="NEUTRAL"))
    assert not result["eligible"]
    assert "NO_DIRECTION" in result["rejection_reasons"]


def test_invalid_engine_value_scores_zero():
    result = evaluate_early_impulse(_valid_snapshot(engines={"absorption": 5}))
    assert result["components"]["absorption"] == 0 and not result["eligible"]


def test_low_score_is_rejected():
    result = evaluate_early_impulse(_valid_snapshot(engines={key: .5 for key in (
        "absorption", "synthetic_spot", "failed_auction", "market_impact", "cross_instrument")}))
    assert result["score"] == 50 and result["grade"] == "REJECT" and not result["eligible"]


def test_market_features_calculate_directional_buy_candidate_from_quotes():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04, 100.06, 100.08],
        "volumes": [10, 15, 20, 25, 30],
        "bid": 100.07, "ask": 100.08, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.08, "quote_age_seconds": 0.1, "feed_authenticated": True,
        "future_prices": [100.1, 100.12, 100.14], "spot_prices": [100.0, 100.02, 100.04],
        "cross_prices": [200, 200.2, 200.4], "reference_high": 100.05, "reference_low": 99.9,
    })
    assert result["direction"] == "BUY"
    assert set(result["components"]) == {"absorption", "synthetic_spot", "failed_auction", "market_impact", "cross_instrument"}
    assert result["features"]["spread_pct"] is not None
    assert result["order_routing_enabled"] is False


def test_stale_or_unauthenticated_quote_cannot_qualify():
    result = evaluate_market_features({
        "prices": [100, 100.1, 100.2], "bid": 100.19, "ask": 100.2,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.2,
        "quote_age_seconds": 20, "feed_authenticated": False,
    })
    assert not result["eligible"]
    assert result["data_valid"] is False
    assert result["entry"] is None


def test_missing_quote_depth_and_cross_confirmation_fail_closed():
    result = evaluate_market_features({
        "prices": [100, 99.9, 99.8], "current_price": 99.8,
        "quote_age_seconds": 0.5, "feed_authenticated": True,
    })
    assert result["direction"] in {"BUY", "SELL", "NEUTRAL"}
    assert not result["eligible"]
    assert result["features"]["spread_pct"] is None


def test_non_finite_engine_input_never_scores():
    result = evaluate_early_impulse(_valid_snapshot(engines={"absorption": float("nan")}))
    assert result["components"]["absorption"] == 0
    assert not result["eligible"]

def test_shared_runner_feed_ready_is_valid_without_authentication_claim():
    result = evaluate_market_features({
        "prices": [100, 100.1, 100.2],
        "bid": 100.19, "ask": 100.2, "bid_qty": 100, "ask_qty": 50,
        "current_price": 100.2, "quote_age_seconds": 0.1,
        "feed_ready": True,
    })
    assert result["data_valid"] is True



def _option_quote(side, *, received=1_000_000_000, bid_qty=None, ask_qty=None):
    if bid_qty is None:
        bid_qty = 900 if side == "CE" else 100
    if ask_qty is None:
        ask_qty = 100 if side == "CE" else 900
    return {
        "underlying": "NIFTY", "strike": 26000, "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "option_type": side, "ltp": 100, "bid": 99.9, "ask": 100.1,
        "bid_qty": bid_qty, "ask_qty": ask_qty,
        "received_at_monotonic_ns": received,
        "exchange_timestamp_ns": 1_000_000_000,
    }


def test_fresh_matching_atm_ce_pe_pair_contributes_option_confirmation():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04, 100.06, 100.08],
        "volumes": [10, 15, 20, 25, 30],
        "bid": 100.07, "ask": 100.08, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.08, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.1, 100.12, 100.14], "spot_prices": [100.0, 100.02, 100.04],
        "cross_prices": [200, 200.2, 200.4],
        "option_quotes": [_option_quote("CE"), _option_quote("PE")],
        "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })
    assert result["features"]["option_pair_available"] is True
    assert result["features"]["option_confirmation"] == "BUY"
    assert result["features"]["option_pair_spread_ok"] is True


def test_multiple_complete_option_pairs_are_rejected_as_ambiguous():
    first_ce = _option_quote("CE")
    first_pe = _option_quote("PE")
    second_ce = {**_option_quote("CE", received=1_050_000_000), "strike": 26100}
    second_pe = {**_option_quote("PE", received=1_050_000_000), "strike": 26100}
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": [first_ce, first_pe, second_ce, second_pe],
        "option_now_received_ns": 1_100_000_000,
        "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })
    assert result["features"]["option_pair_available"] is False
    assert result["features"]["option_pair_frame_aligned"] is None
    assert result["features"]["option_confirmation"] == "UNAVAILABLE"
    assert result["features"]["option_pair_context"]["available"] is False
    assert result["features"]["option_pair_context"]["status"] == "OPTION_PAIR_AMBIGUOUS"


def test_option_pair_with_temporally_skewed_legs_is_rejected():
    ce = _option_quote("CE", received=1_000_000_000)
    pe = {**_option_quote("PE", received=1_600_000_001),
          "exchange_timestamp_ns": 1_600_000_001}
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": [ce, pe], "option_now_received_ns": 1_700_000_000, "option_now_exchange_ns": 1_700_000_000,
        "option_max_age_seconds": 2, "option_max_skew_ms": 500,
    })
    assert result["features"]["option_pair_available"] is False
    assert result["features"]["option_confirmation"] == "UNAVAILABLE"
    assert result["features"]["option_depth_imbalance"] is None


def test_option_pair_requires_complementary_ce_pe_depth_for_direction():
    base = {
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000, "option_max_age_seconds": 2,
        "option_max_skew_ms": 500,
    }
    both_bid_heavy = evaluate_market_features({
        **base,
        "option_quotes": [
            _option_quote("CE", bid_qty=900, ask_qty=100),
            _option_quote("PE", bid_qty=900, ask_qty=100),
        ],
    })
    assert both_bid_heavy["features"]["option_pair_available"] is True
    assert both_bid_heavy["features"]["option_confirmation"] == "UNAVAILABLE"
    assert both_bid_heavy["features"]["option_depth_imbalance"] is None

    bearish = evaluate_market_features({
        **base,
        "option_quotes": [
            _option_quote("CE", bid_qty=100, ask_qty=900),
            _option_quote("PE", bid_qty=900, ask_qty=100),
        ],
    })
    assert bearish["features"]["option_confirmation"] == "SELL"
    assert bearish["features"]["option_depth_imbalance"] < 0


def test_option_confirmation_fails_closed_without_matching_fresh_pair():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": [_option_quote("CE")],
        "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })
    assert result["features"]["option_pair_available"] is False
    assert result["features"]["option_confirmation"] == "UNAVAILABLE"



def test_option_flow_deltas_are_reported_only_when_both_sides_have_valid_deltas():
    quotes = [
        {**_option_quote("CE"), "volume_delta": 12, "oi_delta": 5},
        {**_option_quote("PE"), "volume_delta": 8, "oi_delta": 3},
    ]
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": quotes, "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })
    assert result["features"]["option_volume_delta"] == 20
    assert result["features"]["option_oi_delta"] == 8
    assert result["features"]["option_flow"] == "NET_OI_INCREASE"


def test_option_flow_is_unavailable_after_cumulative_counter_reset():
    quotes = [
        {**_option_quote("CE"), "volume_delta": None, "oi_delta": None},
        {**_option_quote("PE"), "volume_delta": 8, "oi_delta": 3},
    ]
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": quotes, "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })
    assert result["features"]["option_volume_delta"] is None
    assert result["features"]["option_flow"] == "UNAVAILABLE"



def test_stale_option_leg_makes_pair_unavailable_without_confirmation():
    now = 10_000_000_000
    for stale_side in ("CE", "PE"):
        quotes = [
            _option_quote("CE", received=now - (3_000_000_000 if stale_side == "CE" else 0)),
            _option_quote("PE", received=now - (3_000_000_000 if stale_side == "PE" else 0)),
        ]
        result = evaluate_market_features({
            "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
            "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
            "quote_age_seconds": 0.1, "feed_ready": True,
            "option_quotes": quotes, "option_now_received_ns": now, "option_now_exchange_ns": now,
            "option_max_age_seconds": 2,
        })
        assert result["features"]["option_pair_available"] is False
        assert result["features"]["option_confirmation"] == "UNAVAILABLE"
        assert result["features"]["option_depth_imbalance"] is None


def test_option_pair_from_different_expiries_is_not_combined():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": [
            _option_quote("CE"),
            {**_option_quote("PE"), "expiry": "2026-12-10"},
        ],
        "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })
    assert result["features"]["option_pair_available"] is False
    assert result["features"]["option_confirmation"] == "UNAVAILABLE"



def test_two_or_more_opposing_directional_votes_fail_closed():
    # Rising spot/impact/absorption versus falling synchronized future and cross.
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04, 100.06],
        "volumes": [10, 20, 30, 40],
        "bid": 100.05, "ask": 100.06, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.06, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.10, 100.02, 99.96, 99.90],
        "spot_prices": [100.00, 100.02, 100.04, 100.06],
        "cross_prices": [200.0, 199.8, 199.6, 199.4],
    })
    assert result["direction"] == "NEUTRAL"
    assert result["gates"]["no_strong_opposite"] is False
    assert result["entry"] is None
    assert result["features"]["directional_vote_counts"]["buy"] >= 2
    assert result["features"]["directional_vote_counts"]["sell"] >= 2


def test_cross_instrument_conflict_is_explicitly_reported():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 1000, "ask_qty": 100, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "cross_prices": [200, 199.8, 199.6],
    })
    assert result["features"]["cross_direction"] == "SELL"
    assert result["features"]["cross_direction_conflict"] is True



def test_absorption_is_neutral_when_depth_is_missing_or_invalid():
    base = {
        "prices": [100, 100.02, 100.04, 100.06],
        "current_price": 100.06, "bid": 100.05, "ask": 100.06,
        "quote_age_seconds": 0.1, "feed_ready": True,
    }
    for depth in (
        {},
        {"bid_qty": -1, "ask_qty": 10},
        {"bid_qty": 0, "ask_qty": 0},
        {"bid_qty": float("nan"), "ask_qty": 10},
    ):
        result = evaluate_market_features({**base, **depth})
        assert result["features"]["depth_valid"] is False
        assert result["components"]["absorption"] == 0
        assert result["features"]["depth_imbalance"] == 0


def test_market_impact_requires_complete_volume_series():
    base = {
        "prices": [100, 100.02, 100.04, 100.06],
        "current_price": 100.06, "bid": 100.05, "ask": 100.06,
        "bid_qty": 1000, "ask_qty": 100, "quote_age_seconds": 0.1,
        "feed_ready": True,
    }
    for volumes in ([10, None, 20, 30], [10, 20], [10, -1, 20, 30]):
        result = evaluate_market_features({**base, "volumes": volumes})
        assert result["features"]["volume_series_valid"] is False
        assert result["components"]["market_impact"] == 0


def test_market_impact_accepts_complete_nonnegative_volume_series():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04, 100.06],
        "volumes": [10, 20, 30, 40],
        "current_price": 100.06, "bid": 100.05, "ask": 100.06,
        "bid_qty": 1000, "ask_qty": 100, "quote_age_seconds": 0.1,
        "feed_ready": True,
    })
    assert result["features"]["volume_series_valid"] is True
    assert result["components"]["market_impact"] > 0


def test_invalid_price_sample_invalidates_entire_primary_series_without_compression():
    base = {
        "prices": [100, None, 100.04],
        "volumes": [10, 20, 30],
        "bid": 100.03, "ask": 100.04, "bid_qty": 1000, "ask_qty": 100,
        "current_price": 100.04, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100, 100.02, 100.04],
        "spot_prices": [100, 100.02, 100.04],
        "cross_prices": [200, 200.1, 200.2],
    }
    result = evaluate_market_features(base)
    assert result["features"]["price_series_valid"] is False
    assert result["features"]["volume_series_valid"] is False
    assert result["data_valid"] is False
    assert result["direction"] == "NEUTRAL"
    assert result["components"]["absorption"] == 0
    assert result["entry"] is None


def test_price_series_rejects_boolean_nan_and_nonpositive_samples():
    for prices in ([100, True, 101], [100, float("nan"), 101], [100, 0, 101], [100, -1, 101]):
        result = evaluate_market_features({
            "prices": prices, "bid": 100, "ask": 101, "bid_qty": 10,
            "ask_qty": 10, "current_price": 101, "quote_age_seconds": 0.1,
            "feed_ready": True,
        })
        assert result["features"]["price_series_valid"] is False
        assert result["data_valid"] is False
        assert result["direction"] == "NEUTRAL"


def test_future_spot_series_must_have_equal_complete_lengths():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.1, 100.12, 100.14, 100.16],
        "spot_prices": [100.0, 100.02, 100.04],
    })
    assert result["features"]["future_spot_series_valid"] is False
    assert result["features"]["basis_change"] == 0
    assert result["components"]["synthetic_spot"] == 0


def test_invalid_cross_price_sample_does_not_create_direction_from_compressed_series():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 1000, "ask_qty": 100, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "cross_prices": [200, None, 199.6],
    })
    assert result["features"]["cross_series_valid"] is False
    assert result["features"]["cross_direction"] == "NEUTRAL"
    assert result["components"]["cross_instrument"] == 0

def test_option_pair_from_different_expiry_types_is_not_combined():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": [
            _option_quote("CE"),
            {**_option_quote("PE"), "expiry_type": "MONTHLY"},
        ],
        "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })
    assert result["features"]["option_pair_available"] is False
    assert result["features"]["option_confirmation"] == "UNAVAILABLE"


def test_market_impact_direction_requires_complete_positive_volume_evidence():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04, 100.06],
        "current_price": 100.06, "bid": 100.05, "ask": 100.06,
        "quote_age_seconds": 0.1, "feed_ready": True,
    })
    assert result["features"]["volume_series_valid"] is False
    assert result["features"]["directional_vote_counts"] == {"buy": 0, "sell": 0}
    assert result["direction"] == "NEUTRAL"


def test_nonpositive_or_invalid_current_price_fails_closed():
    base = {
        "prices": [100, 100.02, 100.04, 100.06],
        "volumes": [10, 20, 30, 40],
        "bid": 100.05, "ask": 100.06, "bid_qty": 1000, "ask_qty": 100,
        "quote_age_seconds": 0.1, "feed_ready": True,
    }
    for current in (0, -1, float("nan"), True):
        result = evaluate_market_features({**base, "current_price": current})
        assert result["data_valid"] is False
        assert result["gates"]["spread_ok"] is False
        assert result["entry"] is None


def test_option_spread_cannot_create_market_impact_without_underlying_volume():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04, 100.06],
        "bid": 100.05, "ask": 100.06, "bid_qty": 1000, "ask_qty": 100,
        "current_price": 100.06, "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": [_option_quote("CE"), _option_quote("PE")],
        "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })
    assert result["features"]["option_pair_spread_ok"] is True
    assert result["features"]["volume_series_valid"] is False
    assert result["components"]["market_impact"] == 0



def test_zero_distance_invalidation_rejects_buy_and_sell_setups():
    base = {
        "prices": [100.0, 100.0, 100.0],
        "volumes": [10, 10, 10],
        "bid": 99.99, "ask": 100.01,
        "current_price": 100.0, "quote_age_seconds": 0.1,
        "feed_ready": True,
    }
    for direction, depth in (
        ("BUY", {"bid_qty": 1000, "ask_qty": 0}),
        ("SELL", {"bid_qty": 0, "ask_qty": 1000}),
    ):
        result = evaluate_market_features({**base, **depth})
        assert result["direction"] == direction
        assert result["data_valid"] is True
        assert result["gates"]["invalidation_defined"] is False
        assert result["entry"] is None
        assert result["invalidation"] is None
        assert result["risk_distance"] is None


def test_wide_option_spread_and_zero_depth_cannot_confirm_direction():
    base = {
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000, "option_max_age_seconds": 2,
        "option_max_skew_ms": 500,
    }
    wide = evaluate_market_features({
        **base,
        "option_quotes": [
            {**_option_quote("CE"), "bid": 98.0, "ask": 100.0},
            {**_option_quote("PE"), "bid": 98.0, "ask": 100.0},
        ],
    })
    assert wide["features"]["option_pair_available"] is True
    assert wide["features"]["option_pair_spread_ok"] is False
    assert wide["features"]["option_confirmation"] == "UNAVAILABLE"

    zero_depth = evaluate_market_features({
        **base,
        "option_quotes": [
            _option_quote("CE", bid_qty=0, ask_qty=0),
            _option_quote("PE", bid_qty=0, ask_qty=0),
        ],
    })
    assert zero_depth["features"]["option_pair_available"] is False
    assert zero_depth["features"]["option_confirmation"] == "UNAVAILABLE"
    assert zero_depth["features"]["option_depth_imbalance"] is None


def test_contradictory_option_confirmation_cannot_change_underlying_score_or_direction():
    base = {
        "prices": [100, 100.02, 100.04, 100.06],
        "volumes": [10, 20, 30, 40],
        "bid": 100.05, "ask": 100.06, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.06, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.1, 100.12, 100.14],
        "spot_prices": [100.0, 100.02, 100.04],
        "cross_prices": [200, 200.2, 200.4],
    }
    without_options = evaluate_market_features(base)
    contradictory = evaluate_market_features({
        **base,
        "option_quotes": [
            _option_quote("CE", bid_qty=100, ask_qty=900),
            _option_quote("PE", bid_qty=900, ask_qty=100),
        ],
        "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
        "option_max_skew_ms": 500,
    })
    assert without_options["direction"] == "BUY"
    assert contradictory["features"]["option_confirmation"] == "SELL"
    assert contradictory["direction"] == without_options["direction"]
    assert contradictory["score"] == without_options["score"]
    assert contradictory["components"] == without_options["components"]


def test_option_flow_deltas_never_create_direction_or_score():
    base = {
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2, "option_max_skew_ms": 500,
    }
    pair_without_flow = [_option_quote("CE"), _option_quote("PE")]
    pair_with_flow = [
        {**_option_quote("CE"), "volume_delta": 5000, "oi_delta": 9000},
        {**_option_quote("PE"), "volume_delta": 4000, "oi_delta": 8000},
    ]
    without_flow = evaluate_market_features({**base, "option_quotes": pair_without_flow})
    with_flow = evaluate_market_features({**base, "option_quotes": pair_with_flow})
    assert with_flow["features"]["option_flow"] == "NET_OI_INCREASE"
    assert with_flow["direction"] == without_flow["direction"]
    assert with_flow["score"] == without_flow["score"]
    assert with_flow["components"] == without_flow["components"]


def test_explicit_zero_option_age_limit_does_not_fall_back_to_default():
    quotes = [_option_quote("CE"), _option_quote("PE")]
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": quotes, "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 0,
    })
    assert result["features"]["option_pair_available"] is False
    assert result["features"]["option_confirmation"] == "UNAVAILABLE"


def test_negative_option_limits_fail_closed_instead_of_using_permissive_defaults():
    quotes = [_option_quote("CE"), _option_quote("PE")]
    base = {
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": quotes, "option_now_received_ns": 1_100_000_000, "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2, "option_max_skew_ms": 500,
    }
    for limits in (
        {"option_max_age_seconds": -1},
        {"option_max_skew_ms": -1},
    ):
        result = evaluate_market_features({**base, **limits})
        assert result["features"]["option_pair_available"] is False
        assert result["features"]["option_confirmation"] == "UNAVAILABLE"



def test_live_option_pair_must_align_with_the_synchronized_underlying_frame():
    now = 1_100_000_000
    base = {
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": [_option_quote("CE"), _option_quote("PE")],
        "option_now_received_ns": now, "option_now_exchange_ns": now,
        "option_max_age_seconds": 2, "option_max_skew_ms": 500,
    }

    aligned = evaluate_market_features({
        **base, "option_frame_received_ns": now,
    })
    assert aligned["features"]["option_pair_available"] is True
    assert aligned["features"]["option_frame_alignment_checked"] is True
    assert aligned["features"]["option_pair_frame_aligned"] is True

    # Both legs remain fresh and mutually synchronized, but belong to a
    # different frame. The live evaluator must not attach them to this frame.
    misaligned = evaluate_market_features({
        **base, "option_frame_received_ns": now + 750_000_000,
    })
    assert misaligned["features"]["option_pair_available"] is False
    assert misaligned["features"]["option_confirmation"] == "UNAVAILABLE"
    assert misaligned["features"]["option_pair_frame_aligned"] is False


def test_invalid_live_option_frame_timestamp_fails_closed():
    now = 1_100_000_000
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": [_option_quote("CE"), _option_quote("PE")],
        "option_now_received_ns": now, "option_now_exchange_ns": now,
        "option_max_age_seconds": 2, "option_max_skew_ms": 500,
        "option_frame_received_ns": True,
    })
    assert result["features"]["option_pair_available"] is False
    assert result["features"]["option_confirmation"] == "UNAVAILABLE"
    assert result["features"]["option_pair_frame_aligned"] is False


@pytest.mark.parametrize(
    "changes",
    [
        {"bid": None},
        {"ask": None},
        {"bid": 0},
        {"ask": -1},
        {"bid": 101, "ask": 100},
        {"bid_qty": None},
        {"ask_qty": None},
        {"bid_qty": 0, "ask_qty": 0},
    ],
)
def test_engine_rejects_option_pair_with_incomplete_or_invalid_top_of_book(changes):
    ce = {**_option_quote("CE"), **changes}
    pe = _option_quote("PE")
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04],
        "bid": 100.03, "ask": 100.04, "bid_qty": 100, "ask_qty": 50,
        "current_price": 100.04, "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": [ce, pe],
        "option_now_received_ns": 1_100_000_000,
        "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })

    assert result["features"]["option_pair_available"] is False
    assert result["features"]["option_confirmation"] == "UNAVAILABLE"


def test_engine_rejects_duplicate_ce_or_pe_rows_instead_of_using_last_row():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04],
        "bid": 100.03, "ask": 100.04, "bid_qty": 100, "ask_qty": 50,
        "current_price": 100.04, "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": [
            _option_quote("CE"),
            _option_quote("CE", bid_qty=100, ask_qty=900),
            _option_quote("PE"),
        ],
        "option_now_received_ns": 1_100_000_000,
        "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })

    assert result["features"]["option_pair_available"] is False
    assert result["features"]["option_confirmation"] == "UNAVAILABLE"


@pytest.mark.parametrize("invalid_pair_last", [False, True])
def test_invalidated_pair_cannot_win_or_poison_another_valid_pair(invalid_pair_last):
    base = {
        "prices": [100, 100.02, 100.04, 100.06],
        "volumes": [10, 20, 30, 40],
        "bid": 100.05, "ask": 100.06, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.06, "quote_age_seconds": 0.1, "feed_ready": True,
        "option_now_received_ns": 1_200_000_000,
        "option_now_exchange_ns": 1_200_000_000,
        "option_max_age_seconds": 2,
        "option_max_skew_ms": 500,
    }

    # The newer 26100 pair would incorrectly win if its later invalid refresh
    # did not invalidate that exact pair key. The older 26000 pair is valid BUY.
    invalid_ce = {
        **_option_quote("CE", received=1_100_000_000, bid_qty=100, ask_qty=900),
        "strike": 26100,
    }
    invalid_pe = {
        **_option_quote("PE", received=1_100_000_000, bid_qty=900, ask_qty=100),
        "strike": 26100,
    }
    invalid_refresh = {**invalid_ce, "bid": None, "received_at_monotonic_ns": 1_150_000_000,
                       "exchange_timestamp_ns": 1_150_000_000}
    valid_ce = {**_option_quote("CE", received=1_000_000_000), "strike": 26000}
    valid_pe = {**_option_quote("PE", received=1_000_000_000), "strike": 26000}

    invalid_rows = [invalid_ce, invalid_pe, invalid_refresh]
    valid_rows = [valid_ce, valid_pe]
    rows = valid_rows + invalid_rows if invalid_pair_last else invalid_rows + valid_rows

    result = evaluate_market_features({**base, "option_quotes": rows})

    assert result["features"]["option_pair_available"] is True
    assert result["features"]["option_confirmation"] == "BUY"


def test_option_rejection_diagnostics_are_exposed_without_affecting_signal():
    base = {
        "prices": [100, 100.02, 100.04, 100.06],
        "volumes": [10, 20, 30, 40],
        "bid": 100.05, "ask": 100.06, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.06, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.1, 100.12, 100.14],
        "spot_prices": [100.0, 100.02, 100.04],
        "cross_prices": [200, 200.2, 200.4],
    }
    without_diagnostics = evaluate_market_features(base)
    with_diagnostics = evaluate_market_features({
        **base,
        "option_rejection_reasons": {
            "CE": "MISSING_BID",
            "pair": "OPTION_PAIR_FRAME_MISALIGNED",
        },
    })
    assert with_diagnostics["features"]["option_confirmation"] == "UNAVAILABLE"
    assert with_diagnostics["features"]["option_rejection_reasons"] == {
        "CE": "MISSING_BID",
        "pair": "OPTION_PAIR_FRAME_MISALIGNED",
    }
    assert with_diagnostics["direction"] == without_diagnostics["direction"]
    assert with_diagnostics["score"] == without_diagnostics["score"]
    assert with_diagnostics["components"] == without_diagnostics["components"]
    assert with_diagnostics["eligible"] == without_diagnostics["eligible"]


def test_invalidated_option_pair_cannot_leak_derived_confirmation_or_flow_metrics():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04, 100.06, 100.08],
        "volumes": [10, 15, 20, 25, 30],
        "bid": 100.07, "ask": 100.08, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.08, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.1, 100.12, 100.14],
        "spot_prices": [100.0, 100.02, 100.04],
        "cross_prices": [200, 200.2, 200.4],
        # Pair was atomically retired by the live runner after an invalid leg.
        "option_quotes": [],
        "option_now_received_ns": 2_000_000_000,
        "option_now_exchange_ns": 2_000_000_000,
        "option_frame_received_ns": 1_900_000_000,
        "option_rejection_reasons": {
            "CE": "PAIR_RESET_AFTER_PE_INVALIDATION",
            "PE": "CROSSED_BOOK",
        },
    })

    features = result["features"]
    assert features["option_pair_available"] is False
    assert features["option_pair_frame_alignment_checked"] is True
    assert features["option_pair_frame_aligned"] is False
    assert features["option_confirmation"] == "UNAVAILABLE"
    assert features["option_depth_imbalance"] is None
    assert features["option_volume_delta"] is None
    assert features["option_oi_delta"] is None
    assert features["option_flow"] == "UNAVAILABLE"
    assert features["option_rejection_reasons"]["PE"] == "CROSSED_BOOK"


def test_same_immutable_option_pair_context_is_exposed_to_all_five_engines():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04, 100.06, 100.08],
        "volumes": [10, 15, 20, 25, 30],
        "bid": 100.07, "ask": 100.08, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.08, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.1, 100.12, 100.14],
        "spot_prices": [100.0, 100.02, 100.04],
        "cross_prices": [200, 200.2, 200.4],
        "option_quotes": [_option_quote("CE"), _option_quote("PE")],
        "option_now_received_ns": 1_100_000_000,
        "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })
    contexts = result["features"]["engine_option_contexts"]
    assert set(contexts) == {
        "absorption", "synthetic_spot", "failed_auction",
        "market_impact", "cross_instrument",
    }
    assert all(context["available"] is True for context in contexts.values())
    assert len({(
        context["underlying"], context["strike"], context["expiry"],
        context["expiry_type"], context["ce_received_ns"],
        context["pe_received_ns"],
    ) for context in contexts.values()}) == 1
    assert result["features"]["option_pair_context"]["status"] == "VALID"


def test_unavailable_option_context_is_shared_without_fabricating_engine_inputs():
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
    })
    contexts = result["features"]["engine_option_contexts"]
    assert len(contexts) == 5
    assert all(context["available"] is False for context in contexts.values())
    assert all(context["status"] == "OPTION_PAIR_UNAVAILABLE" for context in contexts.values())
    assert result["features"]["option_pair_available"] is False



def test_extracted_absorption_evaluator_is_deterministic_and_fails_closed():
    args = ([100.0, 100.1, 100.2], True, 80.0, 20.0)
    first = _evaluate_absorption_engine(*args)
    assert _evaluate_absorption_engine(*args) == first
    assert first[0] > 0 and first[1] == "BUY" and first[3] is True
    invalid = _evaluate_absorption_engine([100.0, 100.1], False, None, None)
    assert invalid[:4] == (0.0, "NEUTRAL", 0.0, False)


def test_extracted_synthetic_spot_evaluator_requires_aligned_series():
    valid = _evaluate_synthetic_spot_engine(
        [101.0, 101.3], [100.0, 100.2], True, True,
    )
    assert valid[0] is True and valid[3] > 0
    invalid = _evaluate_synthetic_spot_engine(
        [101.0, 101.3], [100.0], True, True,
    )
    assert invalid == (False, 0.0, "NEUTRAL", 0.0)


def test_extracted_failed_auction_evaluator_requires_explicit_levels():
    assert _evaluate_failed_auction_engine([100.0, 101.2, 100.8], None, 99.0) == ("NEUTRAL", 0.0)
    direction, confidence = _evaluate_failed_auction_engine(
        [100.0, 101.2, 100.8], 101.0, 99.0,
    )
    assert direction == "SELL" and confidence > 0


def test_extracted_market_impact_evaluator_requires_complete_volume_series():
    valid = _evaluate_market_impact_engine(
        [100.0, 100.2, 100.4], True, [10.0, 20.0, 30.0],
    )
    assert valid[0] is True and valid[2] == "BUY" and valid[3] > 0
    invalid = _evaluate_market_impact_engine(
        [100.0, 100.2, 100.4], True, [10.0, None, 30.0],
    )
    assert invalid == (False, 0.0, "NEUTRAL", 0.0)


def test_extracted_cross_instrument_evaluator_penalizes_direction_conflict():
    aligned = _evaluate_cross_instrument_engine([200.0, 200.2], "BUY")
    opposed = _evaluate_cross_instrument_engine([200.0, 199.8], "BUY")
    assert aligned[1] == "BUY" and aligned[3] is False
    assert opposed[1] == "SELL" and opposed[3] is True
    assert opposed[2] < aligned[2]



def test_option_context_cannot_change_non_option_engine_components():
    base = {
        "prices": [100, 100.02, 100.04, 100.06, 100.08],
        "volumes": [10, 15, 20, 25, 30],
        "bid": 100.07, "ask": 100.08, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.08, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.1, 100.12, 100.14],
        "spot_prices": [100.0, 100.02, 100.04],
        "cross_prices": [200.0, 200.2, 200.4],
        "reference_high": 101.0, "reference_low": 99.0,
    }
    without_options = evaluate_market_features(base)
    with_options = evaluate_market_features({
        **base,
        "option_quotes": [_option_quote("CE"), _option_quote("PE")],
        "option_now_received_ns": 1_100_000_000,
        "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
    })

    for engine in ("synthetic_spot", "failed_auction", "cross_instrument"):
        assert with_options["components"][engine] == without_options["components"][engine]
    assert with_options["direction"] == without_options["direction"]
    assert with_options["features"]["engine_option_contexts"]["synthetic_spot"]["available"] is True
    assert with_options["features"]["engine_option_contexts"]["failed_auction"]["available"] is True
    assert with_options["features"]["engine_option_contexts"]["cross_instrument"]["available"] is True


@pytest.mark.parametrize("invalid_case", ["stale", "frame_misaligned", "wrong_underlying", "leg_skew"])
def test_rejected_option_context_cannot_change_underlying_signal(invalid_case):
    base = {
        "prices": [100, 100.02, 100.04, 100.06, 100.08],
        "volumes": [10, 15, 20, 25, 30],
        "bid": 100.07, "ask": 100.08, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.08, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.1, 100.12, 100.14],
        "spot_prices": [100.0, 100.02, 100.04],
        "cross_prices": [200.0, 200.2, 200.4],
        "reference_high": 101.0, "reference_low": 99.0,
    }
    without_options = evaluate_market_features(base)
    now_ns = 1_100_000_000
    ce = _option_quote("CE")
    pe = _option_quote("PE")
    option_frame = {}

    if invalid_case == "stale":
        now_ns = 4_000_000_000
    elif invalid_case == "frame_misaligned":
        option_frame["option_frame_received_ns"] = now_ns + 750_000_000
    elif invalid_case == "wrong_underlying":
        ce = {**ce, "underlying": "BANKNIFTY"}
        pe = {**pe, "underlying": "BANKNIFTY"}
    elif invalid_case == "leg_skew":
        pe = {
            **pe,
            "received_at_monotonic_ns": 1_600_000_001,
            "exchange_timestamp_ns": 1_600_000_001,
        }
        now_ns = 1_700_000_000

    with_rejected_options = evaluate_market_features({
        **base,
        **option_frame,
        "option_quotes": [ce, pe],
        "option_underlying": "NIFTY",
        "option_now_received_ns": now_ns,
        "option_now_exchange_ns": now_ns,
        "option_max_age_seconds": 2,
        "option_max_skew_ms": 500,
    })

    assert with_rejected_options["features"]["option_pair_available"] is False
    assert with_rejected_options["features"]["option_confirmation"] == "UNAVAILABLE"
    assert with_rejected_options["components"] == without_options["components"]
    assert with_rejected_options["direction"] == without_options["direction"]
    assert with_rejected_options["score"] == without_options["score"]
    assert with_rejected_options["eligible"] == without_options["eligible"]


def test_aligned_option_confirmation_only_corroborates_absorption_and_market_impact():
    base = {
        "prices": [100, 100.02, 100.04, 100.06, 100.08],
        "volumes": [10, 15, 20, 25, 30],
        "bid": 100.07, "ask": 100.08, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.08, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.1, 100.12, 100.14],
        "spot_prices": [100.0, 100.02, 100.04],
        "cross_prices": [200.0, 200.2, 200.4],
        "reference_high": 101.0, "reference_low": 99.0,
    }
    without_options = evaluate_market_features(base)
    with_aligned_options = evaluate_market_features({
        **base,
        "option_quotes": [_option_quote("CE"), _option_quote("PE")],
        "option_now_received_ns": 1_100_000_000,
        "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
        "option_max_skew_ms": 500,
    })

    assert without_options["direction"] == "BUY"
    assert with_aligned_options["features"]["option_pair_available"] is True
    assert with_aligned_options["features"]["option_confirmation"] == "BUY"
    assert with_aligned_options["direction"] == without_options["direction"]
    for engine in ("synthetic_spot", "failed_auction", "cross_instrument"):
        assert with_aligned_options["components"][engine] == without_options["components"][engine]


def test_bullish_option_pair_cannot_create_direction_from_neutral_underlying():
    base = {
        "prices": [100.0, 100.0, 100.0],
        "volumes": [10, 10, 10],
        "bid": 99.99, "ask": 100.0, "bid_qty": 100, "ask_qty": 100,
        "current_price": 100.0, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.0, 100.0, 100.0],
        "spot_prices": [100.0, 100.0, 100.0],
        "cross_prices": [200.0, 200.0, 200.0],
        "option_now_received_ns": 1_100_000_000,
        "option_now_exchange_ns": 1_100_000_000,
        "option_max_age_seconds": 2,
        "option_max_skew_ms": 500,
    }
    without_options = evaluate_market_features(base)
    with_bullish_options = evaluate_market_features({
        **base,
        "option_quotes": [
            _option_quote("CE", bid_qty=900, ask_qty=100),
            _option_quote("PE", bid_qty=100, ask_qty=900),
        ],
    })

    assert without_options["direction"] == "NEUTRAL"
    assert with_bullish_options["features"]["option_pair_available"] is True
    assert with_bullish_options["features"]["option_confirmation"] == "BUY"
    assert with_bullish_options["direction"] == "NEUTRAL"
    assert with_bullish_options["components"] == without_options["components"]
    assert with_bullish_options["score"] == without_options["score"]
    assert with_bullish_options["eligible"] is False
    assert with_bullish_options["entry"] is None



def test_negative_open_interest_delta_reaches_option_flow_features_as_unwinding():
    quotes = [
        {**_option_quote("CE"), "volume_delta": 14, "oi_delta": -9},
        {**_option_quote("PE"), "volume_delta": 11, "oi_delta": -4},
    ]
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": quotes, "option_now_received_ns": 1_100_000_000,
        "option_now_exchange_ns": 1_100_000_000, "option_max_age_seconds": 2,
    })

    assert result["features"]["option_pair_available"] is True
    assert result["features"]["option_volume_delta"] == 25
    assert result["features"]["option_oi_delta"] == -13
    assert result["features"]["option_flow"] == "NET_OI_DECREASE"


def test_net_open_interest_flow_keeps_positive_and_negative_legs_signed():
    quotes = [
        {**_option_quote("CE"), "volume_delta": 10, "oi_delta": 8},
        {**_option_quote("PE"), "volume_delta": 10, "oi_delta": -15},
    ]
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04], "bid": 100.03, "ask": 100.04,
        "bid_qty": 100, "ask_qty": 50, "current_price": 100.04,
        "quote_age_seconds": 0.1, "feed_ready": True,
        "option_quotes": quotes, "option_now_received_ns": 1_100_000_000,
        "option_now_exchange_ns": 1_100_000_000, "option_max_age_seconds": 2,
    })

    assert result["features"]["option_oi_delta"] == -7
    assert result["features"]["option_flow"] == "NET_OI_DECREASE"


def test_banknifty_monthly_pair_context_is_preserved_for_all_five_engines():
    """BANKNIFTY monthly option metadata must survive the shared context boundary."""
    bank_ce = {
        **_option_quote("CE", received=2_000_000_000),
        "underlying": "BANKNIFTY",
        "strike": 59000,
        "expiry": "2026-12-31",
        "expiry_type": "MONTHLY",
        "exchange_timestamp_ns": 2_000_000_000,
    }
    bank_pe = {
        **_option_quote("PE", received=2_000_000_000),
        "underlying": "BANKNIFTY",
        "strike": 59000,
        "expiry": "2026-12-31",
        "expiry_type": "MONTHLY",
        "exchange_timestamp_ns": 2_000_000_000,
    }
    result = evaluate_market_features({
        "prices": [100, 100.02, 100.04, 100.06, 100.08],
        "volumes": [10, 15, 20, 25, 30],
        "bid": 100.07, "ask": 100.08, "bid_qty": 1200, "ask_qty": 300,
        "current_price": 100.08, "quote_age_seconds": 0.1, "feed_ready": True,
        "future_prices": [100.1, 100.12, 100.14],
        "spot_prices": [100.0, 100.02, 100.04],
        "cross_prices": [200, 200.2, 200.4],
        "option_quotes": [bank_ce, bank_pe],
        "option_underlying": "BANKNIFTY",
        "option_now_received_ns": 2_100_000_000,
        "option_now_exchange_ns": 2_100_000_000,
        "option_max_age_seconds": 2,
        "option_max_skew_ms": 500,
    })

    context = result["features"]["option_pair_context"]
    assert context["available"] is True
    assert context["underlying"] == "BANKNIFTY"
    assert context["strike"] == 59000
    assert context["expiry"] == "2026-12-31"
    assert context["expiry_type"] == "MONTHLY"
    assert all(
        item["underlying"] == "BANKNIFTY"
        and item["expiry_type"] == "MONTHLY"
        for item in result["features"]["engine_option_contexts"].values()
    )



def _context_pair():
    base = {
        "underlying": "NIFTY", "strike": 26000.0,
        "expiry": "2026-12-03", "expiry_type": "WEEKLY",
        "received_at_monotonic_ns": 1_000_000_000,
        "exchange_timestamp_ns": 1_000_000_000,
    }
    return {
        "CE": {**base, "option_type": "CE", "ltp": 100.0},
        "PE": {**base, "option_type": "PE", "ltp": 110.0},
    }


def test_option_pair_context_is_deeply_read_only_and_copies_source_quotes():
    pair = _context_pair()
    pair["CE"]["depth"] = {"bids": [{"price": 99.5, "quantity": 10}]}
    context = build_option_pair_context(pair, frame_received_ns=1_000_000_000)

    assert context.available is True
    assert context.quotes["CE"]["ltp"] == 100.0
    pair["CE"]["ltp"] = 999.0
    pair["CE"]["depth"]["bids"][0]["price"] = 1.0
    assert context.quotes["CE"]["ltp"] == 100.0
    assert context.quotes["CE"]["depth"]["bids"][0]["price"] == 99.5
    with pytest.raises(TypeError):
        context.quotes["CE"]["ltp"] = 101.0
    with pytest.raises(TypeError):
        context.quotes["CE"] = {}
    with pytest.raises(TypeError):
        context.quotes["CE"]["depth"]["bids"][0]["price"] = 101.0
    with pytest.raises(AttributeError):
        context.quotes["CE"]["depth"]["bids"].append({"price": 99.0})


@pytest.mark.parametrize(
    ("mutate", "expected_status"),
    [
        (lambda pair: pair["CE"].update(strike=True), "OPTION_PAIR_IDENTITY_MISMATCH"),
        (lambda pair: pair["PE"].update(expiry="2026-12-10"), "OPTION_PAIR_IDENTITY_MISMATCH"),
        (lambda pair: pair["CE"].update(underlying="SENSEX"), "OPTION_PAIR_IDENTITY_MISMATCH"),
        (lambda pair: pair["CE"].update(received_at_monotonic_ns=True), "OPTION_PAIR_INVALID_TIMESTAMP"),
        (lambda pair: pair["PE"].update(exchange_timestamp_ns=0), "OPTION_PAIR_INVALID_TIMESTAMP"),
    ],
)
def test_option_pair_context_rejects_malformed_identity_and_timestamps(mutate, expected_status):
    pair = _context_pair()
    mutate(pair)
    context = build_option_pair_context(pair, frame_received_ns=1_000_000_000)

    assert context.available is False
    assert context.status == expected_status
    assert context.quotes is None


@pytest.mark.parametrize("frame_timestamp", [0, True, 1.0, "1000"])
def test_option_pair_context_requires_valid_frame_timestamp(frame_timestamp):
    context = build_option_pair_context(
        _context_pair(), frame_received_ns=frame_timestamp,
    )

    assert context.available is False
    assert context.status == "OPTION_PAIR_INVALID_FRAME_TIMESTAMP"
    assert context.quotes is None



def test_option_pair_context_allows_absent_frame_for_standalone_evaluation():
    context = build_option_pair_context(_context_pair(), frame_received_ns=None)

    assert context.available is True
    assert context.frame_received_ns is None
