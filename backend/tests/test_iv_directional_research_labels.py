from copy import deepcopy
import pytest
from app.scanner.iv_skew_flip.alerts.research_labels import DirectionalLabelPolicy, load_label_policy


def policy():
    return {"contract":"iv-directional-risk-policy-v1","indices":{
        symbol:{"early_horizon":5,"strong_horizon":15,"adverse_bps":2.0,
                "favorable_bps":3.0,"strong_bps":8.0}
        for symbol in ("NIFTY","BANKNIFTY")}}


def outcome(moves):
    label=DirectionalLabelPolicy(policy()).start("NIFTY")
    for n,move in enumerate(moves,1):
        label.observe(signed_bps=move,source_ns=n)
    return label.result()


def test_adverse_then_strong_recovery_remains_risk_failure():
    result=outcome([-2,0,3,9,0])
    assert result["early_adverse_target"] is True
    assert result["strong_move_target"] is True
    assert result["early_barrier_order"]=="ADVERSE_FIRST"
    assert result["early_quality"]=="EARLY_ADVERSE"
    assert result["first_adverse_hit"]["observation"]==1
    assert result["first_strong_hit"]["observation"]==4


def test_favorable_first_does_not_hide_later_early_adverse():
    result=outcome([3,5,-2,1,1])
    assert result["early_barrier_order"]=="FAVORABLE_FIRST"
    assert result["early_adverse_target"] is True


def test_flat_small_favorable_and_censored_are_not_directional_failures():
    flat=outcome([0]*15)
    assert flat["early_adverse_target"] is False and flat["strong_move_target"] is False
    assert flat["early_quality"]=="NO_EARLY_BARRIER"
    small=outcome([3]*15)
    assert small["early_adverse_target"] is False and small["strong_move_target"] is False
    assert small["early_quality"]=="EARLY_FAVORABLE"
    partial=outcome([1,0])
    assert partial["early_adverse_target"] is None and partial["strong_move_target"] is None
    assert partial["early_quality"]=="CENSORED"
    assert outcome([-2])["early_adverse_target"] is True


def test_late_adverse_does_not_relabel_early_target():
    assert outcome([0]*5+[-10]*10)["early_adverse_target"] is False
    assert outcome([0]*15+[10])["strong_move_target"] is False


@pytest.mark.parametrize("key,value",[("early_horizon",True),("strong_horizon",3),
    ("adverse_bps",0),("strong_bps",3),("favorable_bps",float("inf"))])
def test_policy_validation(key,value):
    bad=policy()
    bad["indices"]["NIFTY"][key]=value
    with pytest.raises(ValueError):
        DirectionalLabelPolicy(bad)


def test_label_source_order_and_file_bounds(tmp_path):
    label=DirectionalLabelPolicy(policy()).start("BANKNIFTY")
    label.observe(signed_bps=1,source_ns=2)
    with pytest.raises(ValueError,match="observation"):
        label.observe(signed_bps=-5,source_ns=2)
    path=tmp_path/"policy.json"
    path.write_text('{"x":NaN}')
    with pytest.raises(ValueError,match="nonfinite"):
        load_label_policy(path)
    path.write_bytes(b"x"*8193)
    with pytest.raises(ValueError,match="byte limit"):
        load_label_policy(path)
