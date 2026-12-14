"""Pure advisory geometry and status-path integration, no external requests."""
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from app.scanner import common_daily_context as common
from app.scanner.common_daily_evidence import geometry,reversal_evidence,positioning_evidence,iv_evidence
from app.scanner.vptx_daily_context import DailyContextReader,context,validate


TARGET=datetime(2026,12,10,10,tzinfo=ZoneInfo("Asia/Kolkata"))
NOW=int(TARGET.timestamp()*1000)
ROW={"open":100,"high":110,"low":90,"close":104}
SNAPSHOT=validate({"version":1,"source":"NSE_AUTHORIZED_EOD","for_session":"2026-12-10",
    "previous_session":"2026-12-09","indices":{"NIFTY":ROW,"BANKNIFTY":ROW},
    "month_context":{"coverage":"OBSERVED_SESSIONS_ONLY","sessions":3,
        "first_session":"2026-12-07","last_session":"2026-12-09",
        "indices":{s:{"high":120,"low":80,"mean_daily_range":16} for s in ("NIFTY","BANKNIFTY")}}},
    TARGET.date())


@pytest.mark.parametrize("spot,zone",[(112,"ABOVE_PDH"),(88,"BELOW_PDL"),(100,"INSIDE_PRIOR_RANGE")])
def test_directional_geometry_is_mirrored_and_unclipped(spot,zone):
    out=geometry(context(SNAPSHOT,"NIFTY",spot))
    assert out["zone"]==zone
    assert out["advisory_only"]
    assert out["bullish"]["toward_prior_high_low_r"]==(110-spot)/20
    assert out["bearish"]["toward_prior_high_low_r"]==(spot-90)/20
    assert out["bullish"]["prior_close_displacement_r"]==-out["bearish"]["prior_close_displacement_r"]
    assert out["month"]["prior_day_range_vs_mean"]==1.25
    assert out["month"]["range_position"]==(spot-80)/40


def test_rejection_and_oi_are_distinct():
    view=context(SNAPSHOT,"NIFTY",91)
    view["rejection"]={"quality":"SAMPLED_SPOT_CONTEXT","pdl":"EARLY_REJECTION_CANDIDATE",
                       "pdh":"INSIDE","rejection_band_points":.2}
    assert reversal_evidence(view)["bullish"]["rejection"]=="SUPPORTIVE_REJECTION"
    assert reversal_evidence(view)["bearish"]["rejection"]=="NEUTRAL"
    assert positioning_evidence(view)["oi_confirmation"]=="INDEPENDENT_REQUIRED"
    assert positioning_evidence(view)["regime_direction"]=={
        "SHORT_COVERING":"bullish","LONG_BUILD_UP":"bullish",
        "LONG_UNWINDING":"bearish","SHORT_BUILD_UP":"bearish"}
    assert iv_evidence(view)["iv_confirmation"]=="INDEPENDENT_REQUIRED"


@pytest.mark.parametrize("view",[None,{},{"quality":"SPOT_SESSION_UNVERIFIED"},
    {"quality":"PREVIOUS_SESSION_SPOT_CONTEXT","previous_low":float("nan")}])
def test_invalid_or_unverified_spot_is_neutral(view):
    for fn in (geometry,reversal_evidence,positioning_evidence,iv_evidence):
        assert fn(view)=={"quality":"UNAVAILABLE"}


def test_iv_snapshot_evidence_shares_reader_without_age_gate(monkeypatch):
    calls=[]
    def loader(path,day):
        calls.append(day)
        return SNAPSHOT
    monkeypatch.setattr(common,"_reader",DailyContextReader(loader=loader))
    monkeypatch.setenv("INDEX_DAILY_CONTEXT","1")
    runtime={"status":"RUNNING","spot_feed":{"spot":{
        "NIFTY":{"price":105,"timestamp_ns":(NOW-60_000)*1_000_000},
        "BANKNIFTY":{"price":105,"timestamp_ns":(NOW-86_400_000)*1_000_000}}}}
    assert common.optional_status_context(NOW)["daily_index_context"]["quality"]=="PREVIOUS_SESSION_INDEX_LEVELS"
    out=common.iv_status_evidence(runtime,NOW)
    assert out["NIFTY"]["quality"]=="OBSERVED_SPOT_GEOMETRY"
    assert out["BANKNIFTY"]=={"quality":"UNAVAILABLE"}
    assert len(calls)==1
    assert runtime["spot_feed"]["spot"]["NIFTY"]["price"]==105
    assert all(v=={"quality":"UNAVAILABLE"} for v in common.iv_status_evidence({**runtime,"status":"STOPPED"},NOW).values())
    monkeypatch.delenv("INDEX_DAILY_CONTEXT")
    assert common.iv_status_evidence(runtime,NOW)=={}
