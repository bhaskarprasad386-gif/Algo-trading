from app.scanner.vptx_quote_pressure_research import analyze_quote_pressure


def rows():
    return [{"source_timestamp_ns": 1797555600000000000+i,
             "underlying": "NIFTY", "session_date": "2026-12-18",
             "contract_id": "NIFTY_DEC", "bid": 25000, "ask": 25001, "bid_qty": 100+i*10,
             "ask_qty": 100-i*10} for i in range(3)]


def test_quote_imbalance_not_aggressor_proof():
    result = analyze_quote_pressure(rows())
    assert result["status"] == "OBSERVED"
    assert result["visible_imbalance_last"] > result["visible_imbalance_first"]
    assert result["aggressor_side_verified"] is False
    assert result["signal"] is None
    assert result["actionable"] is False


def test_cross_underlying_fails_closed():
    data = rows()
    data[-1]["underlying"] = "BANKNIFTY"
    assert analyze_quote_pressure(data)["reason"] == "MIXED_INSTRUMENT_OR_SESSION"


def test_ns_precision_and_invalid_book():
    data = rows()
    data[1]["source_timestamp_ns"] = float(data[1]["source_timestamp_ns"])
    assert analyze_quote_pressure(data)["reason"] == "INVALID_SOURCE_TIMESTAMPS"
    data = rows()
    data[-1]["ask"] = 24999
    assert analyze_quote_pressure(data)["reason"] == "INVALID_BOOK_VALUES"


def test_no_inferred_depth_on_empty_book():
    data = rows()
    for row in data:
        row["bid_qty"] = row["ask_qty"] = 0
    assert analyze_quote_pressure(data)["reason"] == "ZERO_VISIBLE_DEPTH"



def test_missing_and_mixed_contracts_are_not_observed():
    data = rows()
    data[0].pop("contract_id")
    assert analyze_quote_pressure(data)["reason"] == "QUOTE_CONTRACT_ID_MISSING"
    data = rows()
    data[-1]["contract_id"] = "NIFTY_JAN"
    assert analyze_quote_pressure(data)["reason"] == "MIXED_QUOTE_CONTRACTS"
