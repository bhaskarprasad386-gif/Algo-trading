from copy import deepcopy
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo
import pytest

from app.scanner.iv_skew_flip.alerts.research_chart import ChartHistory, FEATURE_NAMES
from app.scanner.iv_skew_flip.alerts.replay import replay_frames
from test_iv_alert_decision_replay import frames, START, NS

IST=ZoneInfo("Asia/Kolkata")


def manifest():
    days = [date(2026,11,23)+timedelta(days=i) for i in range(18)]
    days = [d for d in days if d.weekday()<5]
    rows = {}
    for i,d in enumerate(days):
        def bar(base):
            close = base+i*10
            return {"open":close-5,"high":close+20,"low":close-30,"close":close}
        rows[d.isoformat()] = {"available_at_ns":int(datetime(d.year,d.month,d.day,18,tzinfo=IST).timestamp())*NS,
                              "indices":{"NIFTY":bar(25800),"BANKNIFTY":bar(64500)}}
    return {"contract":"iv-eod-chart-history-v1","source":"NSE_AUTHORIZED_EOD",
            "for_session":"2026-12-11","coverage_start":"2026-11-23",
            "as_of_ns":START-NS,"expected_sessions":[d.isoformat() for d in days],"rows":rows}


def build(data):
    return ChartHistory(data,session_date="2026-12-11",first_frame_ns=START)


def test_pre_session_chart_levels_and_weekly_trend():
    chart=build(manifest())
    out=chart.features("NIFTY",25900.0,decision_ns=START)
    assert set(out)==set(FEATURE_NAMES)
    assert chart.coverage["previous_week_sessions"]==["2026-11-30","2026-12-01","2026-12-02","2026-12-03","2026-12-04"]
    assert out["weekly_high_distance_bps"]==pytest.approx(10/25900*10000)
    assert out["weekly_low_distance_bps"]==pytest.approx(-80/25900*10000)
    assert out["weekly_close_return_bps"]>0 and out["daily_5_session_return_bps"]>0
    assert out["nearest_support_distance_bps"]>=0
    assert out["nearest_resistance_distance_bps"]>=0
    assert out["swing_high_distance_bps"] is None
    other=chart.features("BANKNIFTY",64600.0,decision_ns=START)
    assert other["weekly_high_distance_bps"]==pytest.approx(10/64600*10000)


def test_missing_expected_sessions_never_fabricate_previous_day_or_week():
    data=manifest()
    del data["rows"]["2026-12-10"]
    del data["rows"]["2026-12-02"]
    chart=build(data)
    out=chart.features("NIFTY",25900.0,decision_ns=START)
    assert not chart.coverage["previous_session_available"]
    assert not chart.coverage["previous_week_complete_in_manifest"]
    assert out["daily_high_distance_bps"] is None
    assert out["weekly_high_distance_bps"] is None
    assert out["daily_5_session_return_bps"] is None
    assert out["nearest_support_distance_bps"] is None


def test_chart_rejects_future_availability_target_and_bad_geometry():
    data=manifest()
    data["rows"]["2026-12-10"]["available_at_ns"]=START+1
    with pytest.raises(ValueError,match="availability"):
        build(data)
    data=manifest()
    data["expected_sessions"].append("2026-12-11")
    with pytest.raises(ValueError,match="future"):
        build(data)
    data=manifest()
    data["rows"]["2026-12-10"]["indices"]["NIFTY"]["high"]=1
    with pytest.raises(ValueError,match="inconsistent"):
        build(data)
    data=manifest()
    data["as_of_ns"]=START+1
    with pytest.raises(ValueError,match="snapshot"):
        build(data)
    with pytest.raises(ValueError,match="precede"):
        build(manifest()).features("NIFTY",25900.0,decision_ns=START-2*NS)


def test_chart_replay_enrichment_does_not_modify_original_signals():
    rows=list(frames("NIFTY",25900.0,"2026-12-15"))
    baseline=replay_frames(rows,research_candidates=True)
    report=replay_frames(rows,research_candidates=True,chart_history=manifest())
    assert baseline["events"]==report["events"]
    assert baseline["private_outbox_rows"]==report["private_outbox_rows"]
    old=baseline["qualified_setup_research"]["rows"][0]
    new=report["qualified_setup_research"]["rows"][0]
    assert new["chart_features"]["weekly_high_distance_bps"]>0
    assert {k:v for k,v in new.items() if k!="chart_features"}==old
    assert not report["qualified_setup_research"]["training_ready"]
    with pytest.raises(ValueError,match="requires"):
        replay_frames(rows,chart_history=manifest())
