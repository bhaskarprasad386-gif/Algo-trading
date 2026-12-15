from dataclasses import replace
from app.scanner.iv_skew_flip.alerts.market_structure import market_structure, MINUTE_NS
from app.scanner.iv_skew_flip.alerts.models import SpotBar

START = 1_800_000_000_000_000_000
WINDOW = ("session", START, START + 375*MINUTE_NS)

def bars(count=30):
    return [SpotBar(START+i*MINUTE_NS, 100+i, 101+i, 99+i, 101+i) for i in range(count)]

def evaluate(rows, spot=130, stamp=START+30*MINUTE_NS, now=None, window=WINDOW):
    return market_structure(rows, window=window, now_ns=stamp if now is None else now,
                            spot=spot, spot_timestamp_ns=stamp)

def test_opening_range_is_frozen_and_regime_uses_actual_spot_observations():
    result = evaluate(bars())
    assert result["quality"] == "OBSERVED"
    assert result["opening_range"]["high"] == 115
    assert result["opening_range"]["low"] == 99
    assert result["opening_range"]["zone"] == "ABOVE"
    assert result["regime"]["label"] == "TREND_UP"
    assert result["authorization"] == "OBSERVATION_ONLY"

def test_missing_opening_minute_never_fabricates_opening_range():
    rows = bars()
    del rows[3]
    result = evaluate(rows)
    assert result["opening_range"] is None
    assert result["regime"]["label"] == "TREND_UP"

def test_failed_breakout_requires_completed_close_and_current_spot_inside():
    rows = [SpotBar(START+i*MINUTE_NS,100,105,95,100) for i in range(30)]
    rows[-1] = replace(rows[-1],high=108,close=103)
    result = evaluate(rows,spot=103)
    assert result["failed_breakout"]["side"] == "UP"
    assert evaluate(rows,spot=107)["failed_breakout"] is None

def test_no_lookahead_and_no_maximum_age_cutoff():
    rows = bars(31)
    stamp = START+30*MINUTE_NS
    result = evaluate(rows,stamp=stamp,now=stamp+120*MINUTE_NS)
    assert result["completed_through_ns"] == stamp
    assert result["opening_range"]["high"] == 115
    assert result["regime"]["label"] == "TREND_UP"
    assert evaluate(rows,stamp=START-1,now=stamp)["quality"] == "SPOT_SESSION_UNVERIFIED"

def test_duplicate_minute_and_invalid_candle_do_not_publish_geometry():
    rows=bars()
    assert evaluate(rows[:4]+[rows[3]]+rows[4:])["quality"] == "INVALID_BAR_GEOMETRY"
    rows[12]=replace(rows[12],high=1)
    assert evaluate(rows)["quality"] == "INVALID_BAR_GEOMETRY"
    assert evaluate(bars(),window=None)["quality"] == "MARKET_CLOSED"

def test_recent_gap_leaves_regime_unavailable_and_opening_range_intact():
    rows=bars()
    del rows[25]
    assert evaluate(rows)["regime"] is None
    assert evaluate(rows)["opening_range"]["high"] == 115


def test_countertrend_rejection_requires_matching_observed_side():
    from app.scanner.iv_skew_flip.alerts.market_structure import directional_context
    frame = {"quality":"OBSERVED","regime":{"label":"TREND_UP"}}
    assert directional_context(frame,"BULLISH")["label"] == "TREND_ALIGNED"
    assert directional_context(frame,"BEARISH")["label"] == "COUNTERTREND_UNCONFIRMED"
    assert directional_context({**frame,"failed_breakout":{"side":"UP"}},"BEARISH")["label"] == "COUNTERTREND_REJECTION_OBSERVED"
    assert directional_context({**frame,"failed_breakout":{"side":"BOTH"}},"BEARISH")["label"] == "COUNTERTREND_UNCONFIRMED"
    assert directional_context({"quality":"WARMING"},"BULLISH")["label"] == "UNAVAILABLE"


def test_bullish_countertrend_context_mirrors_bearish_and_never_authorizes():
    from app.scanner.iv_skew_flip.alerts.market_structure import directional_context
    frame = {"quality":"OBSERVED","regime":{"label":"TREND_DOWN"},
             "failed_breakout":{"side":"DOWN"}}
    assert directional_context(frame,"BEARISH")["label"] == "TREND_ALIGNED"
    result = directional_context(frame,"BULLISH")
    assert result["label"] == "COUNTERTREND_REJECTION_OBSERVED"
    assert result["authorization"] == "OBSERVATION_ONLY"


def test_warming_preserves_valid_spot_identity_without_fabricating_chart():
    result=evaluate([],spot=100,stamp=START)
    assert result["quality"]=="WARMING"
    assert result["spot"]==100 and result["spot_timestamp_ns"]==START
    assert result["session_date"]=="session" and result["completed_through_ns"] is None
    assert result["regime"] is None and result["opening_range"] is None
    assert evaluate([],stamp=START-1,now=START)["quality"]=="SPOT_SESSION_UNVERIFIED"
