"""Actual-policy outcome observer: no hindsight, no duplicated lead, bounded replay."""
import json
from hashlib import sha256

import pytest

from app.scanner.vptx_actual_outcomes import OutcomeStudy, replay_outcomes, HORIZONS
from tests.test_vptx_live_worker import NOW
from benchmarks.benchmark_vptx_incremental import make_frames


def event(direction="BUY", route="ADVANCED_DIRECT", pattern="V_REVERSAL"):
    side = 1 if direction == "BUY" else -1
    return {"pattern":pattern,"direction":direction,"route":route,
            "reference_price":100.0,"invalidation_price":100.0-side*2}


@pytest.mark.parametrize("direction,price", [("BUY",102.5),("SELL",97.5)])
def test_target_first_and_risk_normalized_excursion(direction,price):
    s=OutcomeStudy()
    s.observe("NIFTY",NOW,100,[],[event(direction)])
    assert not any(c["TARGET_FIRST"] for c in s.stats.values())
    s.observe("NIFTY",NOW+1,price,[],[])
    report=s.report()
    assert len(report["cohorts"])==len(HORIZONS)
    for c in report["cohorts"]:
        assert c["target_first"]==1 and c["invalidation_first"]==0
        assert c["mean_mfe_r"]==1.25 and c["mean_mae_r"]==0


def test_invalidation_before_later_baseline_and_no_touch():
    s=OutcomeStudy()
    s.observe("NIFTY",NOW,100,[],[event()])
    s.observe("NIFTY",NOW+1,97,[event(route="BASELINE_ARMED")],[])
    for i in range(2,66):
        s.observe("NIFTY",NOW+i,100,[],[])
    r=s.report()
    assert r["lead"]["INVALIDATED_BEFORE_MATCH"]==1
    assert all(c["invalidation_first"]==1 for c in r["cohorts"] if c["policy"]=="ADVANCED_ON")
    assert all(c["no_touch"]==1 for c in r["cohorts"] if c["policy"]=="BASELINE_OFF")


def test_same_observation_reservation_and_one_to_one_lead():
    s=OutcomeStudy()
    s.observe("NIFTY",NOW,100,[],[event()])
    s.observe("NIFTY",NOW+1,100,[event(route="BASELINE_ARMED")],[event()])
    s.observe("NIFTY",NOW+2,100,[event(route="BASELINE_ARMED")],[])
    r=s.report()
    assert r["lead"]["SAME_OBSERVATION_BASELINE"]==1
    assert r["lead"]["LATER_BASELINE_MATCH"]==1
    assert r["lead"]["mean_matched_lead_observations"]==2


def test_gap_and_right_censor_never_count_as_losses():
    s=OutcomeStudy()
    s.observe("BANKNIFTY",NOW,100,[],[event()])
    s.censor("BANKNIFTY","ACCEPTED_GAP")
    s.observe("BANKNIFTY",NOW+1,102,[],[event()],uncertain="ACCEPTED_GAP")
    s.observe("BANKNIFTY",NOW+2,100,[],[event()])
    r=s.report()
    assert all(c["censored"]==3 and c["target_fraction_resolved"] is None for c in r["cohorts"])
    assert r["lead"]["CENSORED_ACCEPTED_GAP"]==2
    assert r["lead"]["CENSORED_END_OF_CORPUS"]==1


def test_replay_real_scanners_on_identical_synthetic_frames(tmp_path):
    path=tmp_path/"tape.jsonl"
    raw=b"".join(json.dumps(f).encode()+b"\n" for f in make_frames())
    path.write_bytes(raw)
    report=replay_outcomes(path,sha256(raw).hexdigest(),"synthetic")
    assert report["frames"]==2
    assert report["paired_forward_observations"]>0
    assert report["daily_context_replayed"] is False
    assert report["production_accuracy_certified"] is False
    assert report["orders_enabled"] is report["external_notifications_sent"] is False
    with pytest.raises(ValueError,match="mismatched corpus"):
        replay_outcomes(path,"0"*64,"synthetic")
