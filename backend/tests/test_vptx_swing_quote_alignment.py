from app.scanner.vptx_swing_quote_alignment import align_swing_quotes

PRICES = [10,11,12,13,12,11,10,9,10,11,12,13,14,13,12,11,10,9,
          10,11,12,13,14,15,14,13,12,11]


def spot():
    return [{"source_timestamp_ns": (i+1)*1_000_000_000,
             "underlying": "NIFTY", "session_date": "2026-12-18",
             "price": p, "buy_volume": 10, "sell_volume": 10,
             "volume_delta": 20} for i,p in enumerate(PRICES)]


def quotes():
    return [{"source_timestamp_ns": (i+1)*1_000_000_000,
             "underlying": "NIFTY", "session_date": "2026-12-18",
             "contract_id": "NIFTY_DEC", "bid": 100, "ask": 101, "bid_qty": 100+i,
             "ask_qty": 100} for i in range(len(PRICES))]


def test_join_is_descriptive_and_never_actionable():
    result = align_swing_quotes(spot(), quotes())
    assert result["actionable"] is False
    assert result["signal"] is None
    assert result["aggressor_side_verified"] is False
    assert result["divergence_required"] is False
    assert result["backtest_executed"] is False


def test_reject_future_quote():
    q = quotes()
    q[-1]["source_timestamp_ns"] += 1_000_000_000
    assert align_swing_quotes(spot(), q)["reason"] == "QUOTES_AHEAD_OF_SPOT_FRONTIER"


def test_cross_index_fails_closed():
    q = quotes()
    q[3]["underlying"] = "BANKNIFTY"
    assert align_swing_quotes(spot(), q)["reason"] == "INSTRUMENT_OR_SESSION_MISMATCH"


def test_no_fill_on_sparse_quote_coverage():
    result = align_swing_quotes(spot(), quotes()[:2])
    assert result["status"] == "PARTIAL_OR_INSUFFICIENT"


def test_reject_float_ns_timestamp():
    q = quotes()
    q[2]["source_timestamp_ns"] = float(q[2]["source_timestamp_ns"])
    assert align_swing_quotes(spot(), q)["reason"] == "INVALID_EXACT_TIMESTAMPS"


def test_two_clustered_quotes_do_not_qualify_long_swing(monkeypatch):
    import app.scanner.vptx_swing_quote_alignment as module
    s = spot()
    # Inject already-confirmed synthetic swing geometry to isolate coverage rule.
    leg = {"previous": {"start_index": 0, "end_index": 10},
           "current": {"start_index": 12, "end_index": 24}}
    monkeypatch.setattr(module, "analyze_swing_geometry", lambda *a, **k: {
        "high": {"status": "OBSERVED", **leg},
        "low": {"status": "OBSERVED", **leg}})
    q = [quotes()[i] for i in (0, 1, 12, 13)]
    result = module.align_swing_quotes(s, q)
    assert result["status"] == "PARTIAL_OR_INSUFFICIENT"
    assert result["high"]["legs"]["previous"]["reason"] == "QUOTE_TIME_SPAN_COVERAGE_LOW"
    assert result["high"]["legs"]["previous"]["quote_span_fraction"] < 0.5


def test_quote_coverage_threshold_validation():
    import pytest
    with pytest.raises(ValueError):
        align_swing_quotes(spot(), quotes(), min_quote_span_fraction=float("nan"))



def test_spot_price_geometry_needs_no_fabricated_volume():
    s = spot()
    for row in s:
        for key in ("buy_volume", "sell_volume", "volume_delta"):
            row.pop(key)
    result = align_swing_quotes(s, quotes())
    assert result["high"]["status"] == "OBSERVED"
    assert result["aggressor_side_verified"] is False


def test_full_span_but_internal_quote_hole_is_not_coverage(monkeypatch):
    import app.scanner.vptx_swing_quote_alignment as module
    legs = {"previous": {"start_index": 0, "end_index": 10}, "current": {"start_index": 12, "end_index": 24}}
    monkeypatch.setattr(module, "analyze_swing_geometry", lambda *a, **k: {side: {"status": "OBSERVED", **legs} for side in ("high", "low")})
    q = [quotes()[i] for i in (0, 10, 12, 24)]
    result = module.align_swing_quotes(spot(), q)
    leg = result["high"]["legs"]["previous"]
    assert leg["quote_span_fraction"] == 1
    assert leg["reason"] == "QUOTE_INTERNAL_OR_EDGE_GAP_TOO_LARGE"


def test_cross_contract_across_legs_is_rejected():
    q = quotes()
    q[-1]["contract_id"] = "NIFTY_JAN"
    assert align_swing_quotes(spot(), q)["reason"] == "MIXED_QUOTE_CONTRACTS"
