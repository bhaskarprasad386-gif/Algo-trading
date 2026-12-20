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
             "bid": 100, "ask": 101, "bid_qty": 100+i,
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
