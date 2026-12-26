"""Causal shadow research: controlled fixtures, never broker/Telegram I/O."""
from copy import deepcopy
from hashlib import sha256
import json
import subprocess
import sys
from pathlib import Path

import pytest

from app.scanner.vptx_live_worker import LiveScanner
from app.scanner.vptx_replay import replay, semantic_result, validate_frame
from app.scanner.vptx_shadow import AlertStudy, ShadowScanner, validate_horizons
from tests.test_vptx_early_entry import IMPULSE
from tests.test_vptx_runtime_reliability import ring_frame
from tests.test_vptx_live_worker import NOW, row
from tests.test_vptx_incremental_tape import push

PATTERN = "V_REVERSAL"
SYM = "NIFTY"


def cohort(report, direction="BUY", pattern=PATTERN, symbol=SYM):
    return next(c for c in report["cohorts"] if (c["underlying"],c["pattern"],c["direction"]) ==
                (symbol,pattern,direction))


def outcomes(report, horizon, **kwargs):
    return cohort(report, **kwargs)["entry_outcomes_by_forward_observation_horizon"][str(horizon)]["outcomes"]


def sequence(sign, continuation):
    base = [p if sign == 1 else 50000-p for p in IMPULSE]
    entry = base + [base[-1]+sign*x for x in (.4,.8,1.2)]
    return [base[:24], base, entry, entry+[base[-1]+sign*x for x in continuation]]


@pytest.mark.parametrize("sign", [1, -1])
@pytest.mark.parametrize("continuation,outcome", [
    ((4,6,8), "TARGET_FIRST"), ((-.8,-2,-4), "INVALIDATION_FIRST"),
])
def test_real_mirrored_engine_transitions_and_first_touch(sign, continuation, outcome):
    shadow, live = ShadowScanner((2,4,8)), LiveScanner()
    for prices in sequence(sign, continuation):
        f, now = ring_frame(prices)
        # Old source observation is still processed. Research latency reports
        # the delay and doesn't create a time-based acceptance gate.
        now += 180000
        f["published_at_ms"] = now
        assert semantic_result(shadow.step(f, now)) == semantic_result(live.step(f, now))
    report = shadow.study.report()
    direction = "BUY" if sign == 1 else "SELL"
    target = cohort(report, direction)
    assert target["alerts"] == {"ARMED":1,"PAIRED_ENTRY":1,"TRIGGERED":1}
    assert target["prearm_outcomes"] == {"EARLY_ENTRY":1}
    assert target["entry_source_to_mailbox_ms"]["min"] >= 180000
    assert target["paired_prearm_to_entry_observations"]["min"] > 0
    assert 0 < target["paired_entry_distance_fraction_of_arm_impulse"]["mean"] < .35
    for h in (2,4,8):
        assert outcomes(report, h, direction=direction) == {outcome:1}
    assert len(report["cohorts"]) == 12
    q=target["qualification_observation_counts"]
    assert q["observations"]>0
    assert 0<=q["direct_ready"]<=q["observations"]
    assert 0<=q["pattern_direct_ready"]<=q["observations"]


def test_single_multi_tick_frame_counts_intermediate_alerts_not_just_final_candidate():
    shadow = ShadowScanner((2,4))
    seq = sequence(1, (4,6,8))
    first, now = ring_frame(seq[0])
    shadow.step(first, now)
    last, now = ring_frame(seq[-1])
    last["published_at_ms"] = now+600000
    out = shadow.step(last, now+600000)
    c = cohort(shadow.study.report())
    assert c["alerts"] == {"ARMED":1,"PAIRED_ENTRY":1,"TRIGGERED":1}
    # Both transitions arrived in the same sampled mailbox, but source order
    # and forward observation distance remain distinct.
    assert c["paired_prearm_to_entry_mailbox_ms"]["min"] == 0
    assert c["paired_prearm_to_entry_source_ms"]["min"] > 0
    assert c["entry_outcomes_by_forward_observation_horizon"]["2"]["outcomes"] == {"TARGET_FIRST":1}
    assert any(e["status"] == "TRIGGERED" for e in out["notification_stream"]["events"])


def start_entry(horizons=(2,4)):
    shadow = ShadowScanner(horizons)
    seq = sequence(1, (4,6,8))
    for prices in seq[:3]:
        f, now = ring_frame(prices)
        shadow.step(f, now)
    return shadow, f, now


def test_capture_end_is_censored_not_invalidated_and_bootstrap_not_an_alert():
    shadow, f, now = start_entry()
    r = shadow.study.report()
    assert outcomes(r, 2) == {"CENSORED_CAPTURE_ENDED":1}
    assert cohort(r)["entry_outcomes_by_forward_observation_horizon"]["2"]["target_first_fraction_of_resolved"] is None
    other = ShadowScanner((2,))
    other.step(f, now)
    c = cohort(other.study.report())
    assert c["alerts"] == {}
    assert c["entry_outcomes_by_forward_observation_horizon"]["2"]["outcomes"] == {}


@pytest.mark.parametrize("boundary,expected", [
    ("gap", "CENSORED_ACCEPTED_ORDINAL_GAP"),
    ("generation", "CENSORED_GENERATION_CHANGED"),
    ("contract", "CENSORED_CONTRACT_OR_SESSION_CHANGED"),
    ("partial", "CENSORED_PARTIAL_PRICE_FRAME"),
    ("untracked", "CENSORED_UNTRACKED_FUTURE_FRAME"),
])
def test_uncertainty_does_not_become_a_winning_or_losing_outcome(boundary, expected):
    shadow, f, now = start_entry()
    old = f["tapes"][SYM]["future"][-1]
    fresh = row(now+1000,old["price"]+8,volume=3000,session=old["session"])
    push(f,SYM,"future",fresh)
    if boundary == "gap":
        ring = f["arrivals"][SYM]["future"]
        ring[-1]["ordinal"] += 3
        ring[:] = [ring[-1]]
    elif boundary == "generation":
        f["generation"] = "new:1"
    elif boundary == "contract":
        f["tapes"][SYM]["future"][-1]["session"] = "new:1"
        f["arrivals"][SYM]["future"][-1]["session"] = "new:1"
    elif boundary == "partial":
        ring=f["arrivals"][SYM]["future"]
        # A missing price after entry could hide the first touch. Never
        # score a later favorable price in this ambiguous captured frame.
        ring[-1]["price"]=None
        push(f,SYM,"future",row(now+2000,old["price"]+9,volume=4000,session=old["session"]))
    elif boundary == "untracked":
        f["arrivals"][SYM]["future"]=[]
    shadow.step(f, now+2000)
    result = shadow.study.report()
    assert outcomes(result, 2) == {expected:1}
    assert outcomes(result, 4) == {expected:1}


def test_delayed_source_revision_and_spot_do_not_advance_forward_outcome_horizon():
    shadow, f, now = start_entry()
    old = f["tapes"][SYM]["future"][-1]
    push(f,SYM,"future",row(NOW-1,old["price"]+100,volume=3000,session=old["session"]))
    spot=f["tapes"][SYM]["index"][-1]
    push(f,SYM,"index",row(now+1000,spot["price"]+100,kind="index",session=spot["session"]))
    shadow.step(f,now+180000)
    report=shadow.study.report()
    assert report["quality"][SYM]["historical_revisions_not_outcome_samples"] == 1
    assert outcomes(report,2) == {"CENSORED_CAPTURE_ENDED":1}


def test_bootstrap_arm_entry_is_explicitly_unpaired():
    shadow = ShadowScanner((2,4))
    seq = sequence(1, (4,6,8))
    for prices in seq[1:]:
        f, now = ring_frame(prices)
        shadow.step(f, now)
    c = cohort(shadow.study.report())
    assert c["alerts"] == {"ENTRY_WITHOUT_OBSERVED_PREARM":1,"TRIGGERED":1}
    assert c["paired_prearm_to_entry_observations"]["count"] == 0
    assert c["entry_outcomes_by_forward_observation_horizon"]["2"]["outcomes"] == {"TARGET_FIRST":1}


def test_horizon_first_touch_order_and_excursions_no_trade_simulation():
    study=AlertStudy((1,2,4))
    anchor={"armed_event_key":"a","extreme_price":99,"unit":1,"invalidation_price":99}
    c={"pattern":PATTERN,"direction":"BUY","status":"TRIGGERED","anchor":anchor}
    alert={"pattern":PATTERN,"direction":"BUY","status":"TRIGGERED"}
    def obs(price, alerts=()):
        study.observe(SYM,price=price,source_ms=NOW,frame_ms=NOW,
                      candidates=[c],alerts=list(alerts))
    obs(100,[alert])  # risk unit = 1; this tick is not an outcome
    obs(100.3)
    obs(99)  # first adverse touch
    obs(105)  # too late to claim a target-first outcome
    report=study.report()
    assert outcomes(report,1)=={"NO_TOUCH_WITHIN_HORIZON":1}
    assert outcomes(report,2)==outcomes(report,4)=={"INVALIDATION_FIRST":1}
    two=cohort(report)["entry_outcomes_by_forward_observation_horizon"]["2"]
    assert two["adverse_excursion_r"]["max"] == 1
    assert two["favorable_excursion_r"]["max"] == pytest.approx(.3)
    assert two["observations_to_resolution"]["max"] == 2
    assert report["no_trade_execution_or_pnl"]


@pytest.mark.parametrize("bad", [[],[0],[257],[8,4],[4,4],[True],[1,2,3,4,5,6]])
def test_invalid_research_horizon_configuration(bad):
    with pytest.raises(ValueError):
        validate_horizons(bad)


def test_sha_verified_offline_report_and_cli(tmp_path):
    path=tmp_path/"accepted.jsonl"
    frames=[]
    for prices in sequence(1,(4,6,8)):
        f, now=ring_frame(prices)
        f["journal_path"]="/private/never-opened.sqlite3"
        frames.append(f)
    path.write_text("".join(json.dumps(f)+"\n" for f in frames))
    digest=sha256(path.read_bytes()).hexdigest()
    result=replay(path,expected_sha256=digest,source_kind="captured_accepted_mailbox",shadow_horizons=(2,4))
    assert result["semantic_parity"]
    assert result["sha256"]==digest
    assert result["real_market_calibration_accepted"] is False
    assert result["shadow"]["captured_provenance_independently_verified"] is False
    assert result["external_notifications_sent"] is result["orders_enabled"] is False
    assert outcomes(result["shadow"],2)=={"TARGET_FIRST":1}
    with pytest.raises(ValueError,match="SHA-256 mismatch"):
        replay(path,expected_sha256="0"*64,source_kind="synthetic",shadow_horizons=(2,4))
    cli=Path(__file__).resolve().parents[1]/"scripts/replay_vptx_accepted_tape.py"
    process=subprocess.run([sys.executable,str(cli),"replay",str(path),"--sha256",digest,
                            "--source-kind","synthetic","--shadow","--horizons","2","4"],
                           capture_output=True,text=True,timeout=10,check=True)
    assert outcomes(json.loads(process.stdout)["shadow"],2)=={"TARGET_FIRST":1}
    bad=deepcopy(frames[0])
    bad["tapes"][SYM]["future"][-1]["received_ns"]=[]
    with pytest.raises(ValueError,match="tape structure"):
        validate_frame(bad)


@pytest.mark.parametrize("sign", [1, -1])
def test_banknifty_swing_real_engine_cohort(sign):
    from tests.test_vptx_early_entry import SWING
    base = [p if sign == 1 else 50000-p for p in SWING]
    entry = base+[base[-1]+sign*x for x in (.4,.8,1.2)]
    shadow=ShadowScanner((2,4))
    for prices in (base[:24],base,entry,entry+[base[-1]+sign*x for x in (5,8,10)]):
        f, now = ring_frame(prices)
        # The same independent causal engine receives BANKNIFTY-scale
        # futures and spot prices without changing its parameters.
        for table in ("tapes","arrivals"):
            f[table]["BANKNIFTY"]=deepcopy(f[table]["NIFTY"])
            for rows in f[table]["BANKNIFTY"].values():
                for r in rows:
                    r["key"]=r["key"].replace("NIFTY","BANKNIFTY")
                    for key in ("price","bid","ask"):
                        r[key]+=35000
        shadow.step(f,now)
    direction="BUY" if sign==1 else "SELL"
    report=shadow.study.report()
    c=cohort(report,direction,pattern="SWING_EXHAUSTION",symbol="BANKNIFTY")
    assert c["alerts"]["PAIRED_ENTRY"] == 1
    assert c["entry_outcomes_by_forward_observation_horizon"]["2"]["outcomes"]=={"TARGET_FIRST":1}


def test_correlated_alert_groups_and_bounded_research_paths():
    study=AlertStudy((16,32,64))
    candidates=[]
    alerts=[]
    from app.scanner.vpt_x_reversal_engine import PATTERNS
    for direction,invalid in (("BUY",99),("SELL",101)):
        for p in PATTERNS:
            candidates.append({"pattern":p,"direction":direction,"status":"TRIGGERED",
                               "anchor":{"armed_event_key":"a","extreme_price":100,
                                         "unit":1,"invalidation_price":invalid}})
            alerts.append({"pattern":p,"direction":direction,"status":"TRIGGERED","group_id":direction})
    # Deliberately stress the theoretical bound with six novel alerts per
    # observation. Constant price cannot satisfy either first-touch boundary.
    for i in range(200):
        study.observe(SYM,price=100,source_ms=NOW+i,frame_ms=NOW+i,
                      candidates=candidates,alerts=alerts)
    report=study.report()
    assert report["peak_pending_entry_paths"] == 6*64
    assert report["quality"][SYM]["early_entry_pattern_transitions"] == 1200
    assert report["quality"][SYM]["early_entry_grouped_transitions"] == 400
    h=cohort(report)["entry_outcomes_by_forward_observation_horizon"]["64"]
    assert h["outcomes"] == {"NO_TOUCH_WITHIN_HORIZON":136,"CENSORED_CAPTURE_ENDED":64}
    assert h["evaluable_count"]==136 and h["censored_count"]==64
    assert h["target_first_fraction_of_resolved"] is None
    assert h["target_first_fraction_of_evaluable"]==0


def test_frozen_regime_and_pressure_evidence_are_measured_not_fabricated():
    shadow, f, now = start_entry()
    old=f["tapes"][SYM]["future"][-1]
    push(f,SYM,"future",row(now+1000,old["price"]+8,volume=3000,session=old["session"]))
    shadow.step(f,now+1000)
    result=cohort(shadow.study.report())
    entry=result["entry_evidence"]
    arm=result["prearm_evidence"]
    assert sum(entry["frozen_regime_counts"].values())==1
    assert entry["frozen_regime_counts"]==arm["frozen_regime_counts"]
    regime=next(iter(entry["frozen_regime_counts"]))
    assert regime != "UNKNOWN"
    assert entry["metrics"]["micro_flow_coverage"]["count"]==1
    assert entry["metrics"]["pivot_margin_units"]["count"]==1
    assert result["entry_outcomes_by_forward_observation_horizon"]["2"]["outcomes_by_frozen_regime"][regime]=={"TARGET_FIRST":1}
    # An unavailable decay measurement is explicitly missing, not zero.
    study=AlertStudy((1,))
    candidate={"pattern":PATTERN,"direction":"BUY","status":"TRIGGERED",
               "anchor":{"armed_event_key":"a","extreme_price":99,"unit":1,"invalidation_price":99},
               "pressure":{"adverse_impact_decay":None}}
    study.observe(SYM,price=100,source_ms=NOW,frame_ms=NOW,candidates=[candidate],
                  alerts=[{"pattern":PATTERN,"direction":"BUY","status":"TRIGGERED"}])
    e=cohort(study.report())["entry_evidence"]
    assert e["metrics"]["adverse_impact_decay"]["count"]==0
    assert e["unavailable_evidence_counts"]["adverse_impact_decay"]==1


@pytest.mark.parametrize("shift,outcome", [(-1.5,"INVALIDATED"),(8,"MISSED")])
def test_observed_prearm_terminal_failure_distinguishes_no_chase_and_invalidation(shift,outcome):
    shadow=ShadowScanner((2,))
    for prices in (IMPULSE[:24],IMPULSE,IMPULSE+[IMPULSE[-1]+shift]):
        f,now=ring_frame(prices)
        shadow.step(f,now)
    c=cohort(shadow.study.report())
    assert c["alerts"]=={"ARMED":1}
    assert c["prearm_outcomes"]=={outcome:1}
    assert c["paired_entry_fraction_of_observed_prearm_outcomes"]==0
    assert c["entry_outcomes_by_forward_observation_horizon"]["2"]["outcomes"]=={}
