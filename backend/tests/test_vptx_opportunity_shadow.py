import pytest

from app.scanner.vptx_opportunity_shadow import (
    CandleContext, OpportunityStudy, anticipatory_candidate, width, wilder_rsi,
)


def test_wilder_flat_and_mirrored_rsi():
    assert wilder_rsi(0,0)==50
    assert wilder_rsi(0,1)==0
    assert wilder_rsi(1,0)==100
    assert wilder_rsi(1,2)+wilder_rsi(2,1)==pytest.approx(100)
    assert width([100]*20)==0


def test_running_candle_rsi_is_not_committed_on_each_tick():
    c=CandleContext()
    for i in range(35):
        c.observe(100+(i%2),i*60000)
    a=c.observe(90,35*60000)
    assert a["rsi"]<40 and a["elevated"]
    assert "BUY" in c.memory
    assert a["expanding"] and c.memory["BUY"]["expansion_seen"] is True
    old_avg=c.avg
    # A temporary extreme survives a small recovery in the same bar.
    b=c.observe(91,35*60000+1)
    assert c.avg==old_avg and "BUY" in c.memory
    assert b["rsi"]>a["rsi"]
    assert c.memory["BUY"]["rsi"]==a["rsi"]
    assert c.memory["BUY"]["expansion_seen"] is True


def setup(direction="BUY"):
    side=1 if direction=="BUY" else -1
    return {"direction":direction,"pattern":"COMPRESSION_REVERSAL","status":"ARMED",
            "opportunity_pressure":{"absorption":True,"failed_continuation":True,
                "micro_flow_coverage":.8,"micro_signed_share":.2,
                "latest_favorable_volume":10,"latest_adverse_volume":0},
            "opportunity_components":{"pattern_geometry":25,"adverse_impulse":20},
            "opportunity_anchor":{"invalidation_price":100-side*2,"entry_limit":100+side*4,
                "micro_pivot":100+side,"pivot_margin":.25,"unit":1}}


def test_anticipation_requires_actual_opposite_flow_and_valid_price_budget():
    for direction,previous in (("BUY",99.5),("SELL",100.5)):
        c=setup(direction)
        assert anticipatory_candidate(c,direction,100,previous)["risk"]==2
        assert anticipatory_candidate(c,direction,100,100) is None
        assert anticipatory_candidate(c,direction,105 if direction=="BUY" else 95,previous) is None
        c["opportunity_pressure"]["absorption"]=False
        assert anticipatory_candidate(c,direction,100,previous) is None


def test_shadow_first_touch_and_single_episode_no_same_tick_win():
    s=OpportunityStudy(("NIFTY",),horizon=4)
    c=s.context["NIFTY"]
    for i in range(35):
        s.observe("NIFTY",100+(i%2),i*60000,[],[])
    s.observe("NIFTY",90,35*60000,[],[])
    assert "BUY" in c.memory
    a=setup()
    a["opportunity_anchor"].update(invalidation_price=89,entry_limit=95,micro_pivot=92)
    s.observe("NIFTY",91,35*60000+1,[a],[])
    assert s.counts["NIFTY"]["opportunities"]==1
    assert s.counts["NIFTY"]["TARGET_FIRST"]==0
    s.observe("NIFTY",91.5,35*60000+2,[a],[])
    assert s.counts["NIFTY"]["opportunities"]==1
    s.observe("NIFTY",93,35*60000+3,[],[{"status":"TRIGGERED","direction":"BUY"}])
    assert s.counts["NIFTY"]["TARGET_FIRST"]==1
    assert s.counts["NIFTY"]["later_baseline_entry"]==1


def test_gap_censors_open_path_and_clears_context():
    s=OpportunityStudy(("NIFTY",))
    s.active["NIFTY"].append({"direction":"BUY"})
    s.censor("NIFTY","GAP")
    assert s.counts["NIFTY"]["CENSORED_GAP"]==1
    assert not s.active["NIFTY"] and not s.context["NIFTY"].memory
