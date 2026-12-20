from app.scanner.vptx_futures_context_research import compare_futures_context


def _row(ts, future, spot, oi, contract="NIFTY_FUT", session="2026-12-18"):
    return {"source_timestamp_ns": ts, "futures_price": future,
            "spot_price": spot, "futures_oi": oi, "contract_id": contract,
            "session_date": session}


def test_observed_oi_and_basis_are_descriptive_only():
    result = compare_futures_context([
        _row(1000000000, 25010, 25000, 1000),
        _row(2000000000, 25020, 25005, 1020)])
    assert result["status"] == "OBSERVED"
    assert result["futures_oi_change"] == 20
    assert result["basis_change_points"] == 5
    assert result["actionable"] is False


def test_mixed_contract_is_rejected():
    result = compare_futures_context([
        _row(1000000000, 25010, 25000, 1000),
        _row(2000000000, 25020, 25005, 1020, contract="NEXT_MONTH")])
    assert result["reason"] == "MIXED_CONTRACT_OR_SESSION"


def test_out_of_order_timestamp_is_rejected():
    result = compare_futures_context([
        _row(2000000000, 25010, 25000, 1000),
        _row(1000000000, 25020, 25005, 1020)])
    assert result["reason"] == "NON_MONOTONIC_SOURCE_TIMESTAMPS"


def test_missing_oi_fails_closed():
    result = compare_futures_context([
        _row(1000000000, 25010, 25000, 1000),
        _row(2000000000, 25020, 25005, None)])
    assert result["status"] == "INSUFFICIENT_DATA"


def test_unchanged_oi_is_not_positioning_proof():
    result = compare_futures_context([
        _row(1000000000, 25010, 25000, 1000),
        _row(2000000000, 25020, 25005, 1000)])
    assert result["oi_unchanged"] is True
    assert result["interpretation"] == "DESCRIPTIVE_ONLY_NOT_POSITIONING_PROOF"


def test_distinct_nanosecond_timestamps_do_not_collapse_to_float():
    from app.scanner.vptx_futures_context_research import compare_futures_context
    base = 1797555600000000000
    rows = [
        {"source_timestamp_ns": base+i, "futures_price": 25010+i,
         "spot_price": 25000+i, "futures_oi": 1000+i,
         "contract_id": "NIFTY_DEC", "session_date": "2026-12-18"}
        for i in (0, 1)]
    result = compare_futures_context(rows)
    assert result["status"] == "OBSERVED"
    assert result["source_end_ns"] - result["source_start_ns"] == 1


def test_float_nanosecond_timestamps_rejected():
    from app.scanner.vptx_futures_context_research import compare_futures_context
    rows = [
        {"source_timestamp_ns": float(1797555600000000000+i),
         "futures_price": 25010, "spot_price": 25000,
         "futures_oi": 1000, "contract_id": "NIFTY_DEC",
         "session_date": "2026-12-18"} for i in (0, 1000)]
    assert compare_futures_context(rows)["reason"] == "NON_MONOTONIC_SOURCE_TIMESTAMPS"
