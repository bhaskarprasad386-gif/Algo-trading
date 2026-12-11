"""Daily context is advisory, causal and separately accounted in replay."""
import pytest

from app.scanner.vptx_daily_research import label
from app.scanner.vptx_shadow import AlertStudy
from tests.test_vptx_shadow import sequence, cohort
from tests.test_vptx_runtime_reliability import ring_frame
from app.scanner.vptx_shadow import ShadowScanner


def view(state="EARLY_REJECTION_CANDIDATE"):
    return {"quality":"PREVIOUS_SESSION_SPOT_CONTEXT",
            "distance_from_low":-2,"distance_to_high":202,
            "rejection":{"quality":"SAMPLED_SPOT_CONTEXT","pdl":state,
                         "pdh":"INSIDE","rejection_band_points":2}}


@pytest.mark.parametrize("state,expected",[
    ("EARLY_REJECTION_CANDIDATE","SUPPORTIVE_REJECTION"),
    ("RECLAIM_OBSERVED","SUPPORTIVE_REJECTION"),
    ("BREACH_EXTENDING","ADVERSE_EXTENSION"),
    ("OUTSIDE_AT_ATTACH","UNKNOWN"),
    ("BREACH_ACTIVE","NEUTRAL"),
])
def test_directional_evidence(state,expected):
    assert label(view(state),"BUY")==expected
    assert label(view(state),"SELL")=="NEUTRAL"


def test_missing_and_mirrored():
    assert label(None,"BUY")=="UNKNOWN"
    v=view()
    v["rejection"]["pdh"]="RECLAIM_OBSERVED"
    assert label(v,"SELL")=="SUPPORTIVE_REJECTION"
    v["rejection"]["pdh"]="INSIDE"
    v["distance_to_high"]=1
    assert label(v,"SELL")=="NEAR_DIRECTIONAL_LEVEL"


def test_existing_outcomes_accounted_without_daily_input():
    s=ShadowScanner((2,4))
    for prices in sequence(1,(4,6,8)):
        frame,now=ring_frame(prices)
        s.step(frame,now)
    c=cohort(s.study.report())
    for h in ("2","4"):
        stats=c["entry_outcomes_by_forward_observation_horizon"][h]
        assert stats["outcomes"]=={"TARGET_FIRST":1}
        assert stats["outcomes_by_daily_context"]["UNKNOWN"]=={"TARGET_FIRST":1}


def test_frozen_context_does_not_change_outcome_or_follow_later_label():
    class LabeledStudy(AlertStudy):
        def __init__(self):
            super().__init__((2,4))
            self.entry_seen=False
        def observe(self,symbol,**kwargs):
            if symbol=="NIFTY":
                kwargs["daily_view"]=view("BREACH_EXTENDING" if self.entry_seen else "EARLY_REJECTION_CANDIDATE")
                self.entry_seen |= any(a["status"]=="TRIGGERED" for a in kwargs["alerts"])
            super().observe(symbol,**kwargs)
    s=ShadowScanner((2,4))
    s.study=LabeledStudy()
    for prices in sequence(1,(4,6,8)):
        frame,now=ring_frame(prices)
        s.step(frame,now)
    c=cohort(s.study.report())
    for h in ("2","4"):
        stats=c["entry_outcomes_by_forward_observation_horizon"][h]
        assert stats["outcomes"]=={"TARGET_FIRST":1}
        assert stats["outcomes_by_daily_context"]["SUPPORTIVE_REJECTION"]=={"TARGET_FIRST":1}
        assert stats["outcomes_by_daily_context"]["ADVERSE_EXTENSION"]=={}


@pytest.mark.parametrize("position,direction,expected",[
    (1.1,"BUY","BEYOND_DIRECTIONAL_BOUNDARY"),
    (-.1,"SELL","BEYOND_DIRECTIONAL_BOUNDARY"),
    (1.1,"SELL","BEYOND_OPPOSITE_BOUNDARY"),
    (.75,"BUY","PRIOR_RANGE_DIRECTIONAL_HALF"),
    (.75,"SELL","PRIOR_RANGE_OPPOSITE_HALF"),
    (float("nan"),"BUY","UNKNOWN"),
])
def test_frozen_geometry_bins(position,direction,expected):
    from app.scanner.vptx_daily_research import frozen_geometry
    v={**view(),"range_position":position}
    assert frozen_geometry(v,direction)==(expected,"UNKNOWN")


def test_outcome_denominators_exclude_censoring_and_preserve_no_touch():
    from app.scanner.vptx_daily_research import outcome_summary
    out=outcome_summary({"TARGET_FIRST":2,"INVALIDATION_FIRST":1,
                         "NO_TOUCH_WITHIN_HORIZON":1,"CENSORED_CAPTURE_ENDED":3})
    assert out["total"]==7
    assert out["evaluable"]==4
    assert out["resolved"]==3
    assert out["censored"]==3
    assert out["target_first_fraction_of_evaluable"]==.5
    assert out["target_first_fraction_of_resolved"]==.666667
    assert outcome_summary({"CENSORED_CAPTURE_ENDED":1})["target_first_fraction_of_resolved"] is None


def test_geometry_outcome_frozen_at_entry_not_later_price():
    class GeometryStudy(AlertStudy):
        def __init__(self):
            super().__init__((2,4))
            self.entry_seen=False
        def observe(self,symbol,**kwargs):
            if symbol=="NIFTY":
                kwargs["daily_view"]={**view(),"range_position":1.2 if self.entry_seen else .25,
                    "previous_close":100,"close_deviation":30 if self.entry_seen else 0,
                    "month_context":{"coverage":"OBSERVED_SESSIONS_ONLY","high":120,"low":80}}
                self.entry_seen |= any(a["status"]=="TRIGGERED" for a in kwargs["alerts"])
            super().observe(symbol,**kwargs)
    s=ShadowScanner((2,4))
    s.study=GeometryStudy()
    for prices in sequence(1,(4,6,8)):
        frame,now=ring_frame(prices)
        s.step(frame,now)
    c=cohort(s.study.report())
    for h in ("2","4"):
        stats=c["entry_outcomes_by_forward_observation_horizon"][h]
        assert stats["daily_geometry_comparison"]["PRIOR_RANGE_OPPOSITE_HALF"]["target_first"]==1
        assert stats["daily_geometry_comparison"]["BEYOND_DIRECTIONAL_BOUNDARY"]["total"]==0
        assert stats["monthly_geometry_comparison"]["INSIDE_OBSERVED_MONTH"]["target_first"]==1
        assert stats["monthly_geometry_comparison"]["ABOVE_OBSERVED_MONTH"]["total"]==0
        assert sum(x["total"] for x in stats["monthly_geometry_comparison"].values())==1
