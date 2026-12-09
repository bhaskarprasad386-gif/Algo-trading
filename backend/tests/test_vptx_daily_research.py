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
