"""Bounded shadow payload regressions, including no freshness-based rejection."""
from app.scanner.vptx_shadow_contract import validate_shadow_payload
from app.scanner.vptx_shadow_process import IsolatedShadowProcess


def payload():
    return {"one_minute": [], "five_minute": []}, [
        {"pattern": "V_REVERSAL", "direction": "BUY"}]


def test_valid_payload_without_freshness_gate():
    snapshot, candidates = payload()
    assert validate_shadow_payload(snapshot, candidates, [], 9_999_999_999) is None


def test_oversized_candles_rejected():
    snapshot, candidates = payload()
    snapshot["one_minute"] = [{"start_ms": i * 60000, "open": 1, "high": 1,
                               "low": 1, "close": 1} for i in range(61)]
    assert validate_shadow_payload(snapshot, candidates, None, None) == "OVERSIZED_HISTORY"


def test_invalid_nonfinite_candle_rejected():
    snapshot, candidates = payload()
    snapshot["five_minute"] = [{"start_ms": 0, "open": 1, "high": float("nan"),
                                "low": 1, "close": 1}]
    assert validate_shadow_payload(snapshot, candidates, None, None) == "INVALID_CANDLES"


def test_unstarted_worker_drops_without_starting():
    worker = IsolatedShadowProcess(capacity=1)
    snapshot, candidates = payload()
    assert not worker.submit(snapshot, candidates)
    assert worker._process is None
