from app.market_data.shared_index_coverage_diagnostics import diagnose_contract_coverage


def test_coverage_separates_missing_subscription_from_aged_quote():
    expected = [
        {"token": "1", "underlying": "NIFTY", "option_type": "CE", "expiry": "2026-12-22"},
        {"token": "2", "underlying": "NIFTY", "option_type": "PE", "expiry": "2026-12-22"},
        {"token": "3", "underlying": "BANKNIFTY", "instrument_type": "future"},
    ]
    result = diagnose_contract_coverage(
        expected, ["1", "2"],
        [{"token": "1", "option_type": "CE", "expiry": "2026-12-22", "age_seconds": 12},
         {"token": "2", "option_type": "PE", "expiry": "2026-12-22", "age_seconds": 2}],
    )
    assert result["reason_counts"] == {"QUOTE_AGED": 1, "OK": 1, "NOT_SUBSCRIBED": 1}
    assert result["observed"] == 2
    assert result["policy"] == "DIAGNOSTIC_ONLY_NO_SIGNAL_AGE_GATE"


def test_coverage_identifies_wrong_expiry_and_missing_tick():
    expected = [{"token": "11", "expiry": "2026-12-29"}, {"token": "12"}]
    result = diagnose_contract_coverage(
        expected, ["11", "12"],
        [{"token": "11", "expiry": "2027-01-26", "age_seconds": 1}],
    )
    assert [x["reason"] for x in result["contracts"]] == [
        "WRONG_EXPIRY", "SUBSCRIBED_NO_TICK",
    ]


def test_coverage_rejects_duplicate_roster():
    import pytest
    with pytest.raises(ValueError):
        diagnose_contract_coverage([{"token": "1"}, {"token": "1"}], [], [])
