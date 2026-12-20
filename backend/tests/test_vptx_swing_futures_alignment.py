from app.scanner.vptx_swing_futures_alignment import align_swing_futures


SESSION = "2026-12-18"


def _spot(prices):
    return [{"source_timestamp_ns": (i + 1) * 1000000000,
             "session_date": SESSION, "price": p,
             "buy_volume": 10, "sell_volume": 10, "volume_delta": 20}
            for i, p in enumerate(prices)]


def _futures(n):
    return [{"source_timestamp_ns": (i + 1) * 1000000000,
             "session_date": SESSION, "contract_id": "NIFTY_CURRENT",
             "futures_price": 25000 + i, "spot_price": 24990 + i,
             "futures_oi": 1000 + i}
            for i in range(n)]


def test_rejects_future_data_after_spot_frontier():
    spot = _spot([10, 11, 12, 13, 12, 11, 10, 9, 10, 11, 12, 13])
    result = align_swing_futures(spot, _futures(len(spot) + 1),
                                 session_date=SESSION)
    assert result["reason"] == "FUTURES_AHEAD_OF_SPOT_FRONTIER"
    assert result["actionable"] is False


def test_rejects_mixed_sessions():
    spot = _spot([10, 11, 12, 13, 12, 11, 10, 9, 10, 11, 12, 13])
    future = _futures(len(spot))
    future[3]["session_date"] = "2026-12-17"
    assert align_swing_futures(spot, future, session_date=SESSION)["reason"] == "SESSION_MISMATCH"


def test_missing_futures_leg_is_never_inferred():
    prices = [10, 11, 12, 13, 12, 11, 10, 9, 10, 11, 12, 13, 14,
              13, 12, 11, 10, 9, 10, 11, 12, 13, 14, 15, 14, 13, 12, 11]
    result = align_swing_futures(_spot(prices), _futures(2), session_date=SESSION)
    assert result["status"] == "PARTIAL_OR_INSUFFICIENT"
    assert result["actionable"] is False


def test_nonmonotonic_timestamps_fail_closed():
    spot = _spot([10, 11, 12, 13, 12, 11, 10, 9, 10, 11, 12, 13])
    spot[5]["source_timestamp_ns"] = spot[4]["source_timestamp_ns"]
    assert align_swing_futures(spot, _futures(12), session_date=SESSION)["reason"] == "INVALID_OR_NONMONOTONIC_TIMESTAMPS"
