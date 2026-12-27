from app.scanner.vptx_rsi_futures_research import compare_rsi_futures


def bars():
    start = 1797555600000000000
    start -= start % 60_000_000_000
    return [{"start_timestamp_ns": start + i*60_000_000_000,
             "closed": True, "underlying": "NIFTY", "session_date": "2026-12-18",
             "open": 25000+i%9, "high": 25002+i%9,
             "low": 24998+i%9, "close": 25000+i%9}
            for i in range(90)]


def futures(b):
    return [{"source_timestamp_ns": b[-1]["start_timestamp_ns"]+i*29_000_000_000,
             "underlying": "NIFTY", "session_date": "2026-12-18",
             "contract_id": "NIFTY_DEC", "futures_price": 25010+i,
             "spot_price": 25000+i, "futures_oi": 1000+i} for i in (0, 1, 2)]


def test_research_join_is_non_actionable():
    b = bars()
    result = compare_rsi_futures(b, futures(b), timeframe="1m")
    assert result["status"] == "OBSERVED"
    assert result["signal"] is None
    assert result["actionable"] is False
    assert result["backtest_executed"] is False


def test_future_quote_rejected():
    b = bars()
    f = futures(b)
    f[-1]["source_timestamp_ns"] = b[-1]["start_timestamp_ns"]+120_000_000_000
    assert compare_rsi_futures(b, f, timeframe="1m")["reason"] == "FUTURES_OUTSIDE_BAR_FRONTIER"


def test_cross_index_quote_rejected():
    b = bars()
    f = futures(b)
    f[-1]["underlying"] = "BANKNIFTY"
    assert compare_rsi_futures(b, f, timeframe="1m")["reason"] == "FUTURES_INSTRUMENT_OR_SESSION_MISMATCH"



def test_old_futures_quotes_cannot_confirm_current_rsi():
    b = bars()
    f = futures(b)
    for i, row in enumerate(f):
        row["source_timestamp_ns"] = b[0]["start_timestamp_ns"] + i*20_000_000_000
    assert compare_rsi_futures(b, f, timeframe="1m")["reason"] == "LATEST_BAR_FUTURES_COVERAGE_INSUFFICIENT"
