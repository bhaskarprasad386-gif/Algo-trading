from dataclasses import asdict
from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from app.scanner.iv_skew_flip.alerts.models import OptionObservation
from app.scanner.iv_skew_flip.alerts.replay import NS, replay_frames, read_jsonl

START = int(datetime(2026,12,11,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*NS


def frames(symbol, base, expiry):
    for i in range(16):
        stamp = START+i*60*NS
        rows = []
        for side in ("CE","PE"):
            qualifies = i == 15 and side == "CE"
            row = OptionObservation(f"{symbol}-{side}",symbol,expiry,base,side,
                stamp,stamp,stamp,base,10.4 if qualifies else 10.0,"BROKER_NATIVE",
                104 if qualifies else 99,105 if qualifies else 100,100,
                900 if qualifies else 1000,stamp,100+i*10+(100 if qualifies else 0),
                "ANGEL_ONE",stamp)
            rows.append(asdict(row))
        yield {"underlying":symbol,"expiry":expiry,"now_ns":stamp,"status":"LIVE",
               "spot":{"price":base,"timestamp_ns":stamp},"live_samples":rows}
    for i in range(1,7):
        stamp = START+15*60*NS+i*NS
        # Duplicate source tick on the second observation does not advance outcomes.
        source = stamp-NS if i==2 else stamp
        yield {"underlying":symbol,"expiry":expiry,"now_ns":stamp,"status":"DEGRADED",
               "spot":{"price":base+i,"timestamp_ns":source},"live_samples":[]}


def test_replay_real_orchestrator_store_both_indices_and_no_telegram():
    rows = sorted([*frames("NIFTY",25900.0,"2026-12-15"),
                   *frames("BANKNIFTY",64600.0,"2026-12-29")],key=lambda row:row["now_ns"])
    report = replay_frames(rows)
    assert report["private_outbox_rows"] == 2
    assert report["telegram_sent"] == 0 and not report["live_accuracy_certified"]
    for symbol in ("NIFTY","BANKNIFTY"):
        assert report["indices"][symbol]["accepted"]["IV_VOLUME_MOMENTUM:BULLISH"] == 1
        summary = report["indices"][symbol]["outcome_summary"]
        assert summary["5"]["complete"] == 1 and summary["5"]["positive"] == 1
        assert summary["15"]["incomplete"] == 1
    assert len(report["events"]) == 2
    assert all(e["outcomes"]["5"]["directional_move_points"] == 6 for e in report["events"])
    assert all(e["outcomes"]["5"]["elapsed_seconds"] == 6 for e in report["events"])
    assert report["performance"]["frames"] == len(rows)


def test_replay_rejects_future_capture_and_evaluation_regression():
    rows = list(frames("NIFTY",25900.0,"2026-12-15"))
    future = {**rows[0],"live_samples":[{**rows[0]["live_samples"][0],"iv_timestamp_ns":START+1}]}
    with pytest.raises(ValueError,match="IV capture"):
        replay_frames([future])
    with pytest.raises(ValueError,match="order regression"):
        replay_frames([rows[1],rows[0]])
    with pytest.raises(ValueError,match="frame limit"):
        replay_frames(rows,max_frames=1)


def test_replay_rejects_duplicate_leg_or_display_iv():
    row = next(frames("NIFTY",25900.0,"2026-12-15"))
    ce=row["live_samples"][0]
    duplicate={**row,"live_samples":[ce,{**ce,"token":"other"}]}
    with pytest.raises(ValueError,match="ambiguous"):
        replay_frames([duplicate])
    display={**row,"live_samples":[{**ce,"iv_input":"BID_ASK_MIDPOINT"}]}
    with pytest.raises(ValueError,match="broker-native"):
        replay_frames([display])


def test_jsonl_rejects_nonfinite_and_oversized_frames(tmp_path):
    path=tmp_path/"frames.jsonl"
    path.write_text('{"x":NaN}\n')
    with pytest.raises(ValueError,match="nonfinite"):
        list(read_jsonl(path))
    path.write_bytes(b"x"*(256*1024+1))
    with pytest.raises(ValueError,match="byte limit"):
        list(read_jsonl(path))


def test_replay_requires_captured_policy_to_match_fixed_rules():
    row = next(frames("BANKNIFTY",64600.0,"2026-12-29"))
    policy = {"strike_step":100.0,"max_consolidation_points":110.0,
              "wall_tolerance_points":30.0,"spot_sync_tolerance_points":10.0}
    assert replay_frames([{**row,"evaluation_policy":policy}])["performance"]["frames"] == 1
    with pytest.raises(ValueError,match="captured evaluation policy"):
        replay_frames([{**row,"evaluation_policy":{**policy,"max_consolidation_points":165}}])


def test_replay_exports_point_in_time_features_separate_from_outcomes():
    from app.scanner.iv_skew_flip.futures_context import FuturesPositioningContext
    from types import SimpleNamespace
    rows=list(frames("NIFTY",25900.0,"2026-12-15"))
    engine=FuturesPositioningContext()
    for i in (14,15):
        row=rows[i]
        stamp=row["now_ns"]
        context=engine.update(underlying="NIFTY",token="101",expiry="2026-12-29",
            quote={"underlying":"NIFTY","expiry":"2026-12-29","timestamp_ns":stamp,
                   "price":25910.0+(i-14)*5,"oi":1000-(i-14)*100},
            spot=SimpleNamespace(price=25900.0,timestamp_ns=stamp),now_ns=stamp)
        row["futures_context"]=context
    report=replay_frames(rows)
    event=report["events"][0]
    features=event["research_features"]
    assert features["futures_positioning"]=="SHORT_COVERING"
    assert features["futures_alignment"]=="ALIGNED"
    assert features["basis_change_bps"]>0
    assert "outcomes" not in features and event["outcomes"]["5"]["directional_move_points"]==6
    assert report["research_population"]=="ACCEPTED_ALERTS_ONLY"
    rows[15]["futures_context"]={**rows[15]["futures_context"],"positioning":"LONG_BUILD_UP"}
    with pytest.raises(ValueError,match="derived feature mismatch"):
        replay_frames(rows)

def test_optional_qualified_research_preserves_alerts_and_labels_adverse_first_move():
    rows = list(frames("NIFTY",25900.0,"2026-12-15"))
    rows[16]["spot"]["price"] = 25897.0
    baseline = replay_frames(rows)
    report = replay_frames(rows, research_candidates=True)
    assert "qualified_setup_research" not in baseline
    assert report["events"] == baseline["events"]
    assert report["private_outbox_rows"] == baseline["private_outbox_rows"] == 1
    research = report["qualified_setup_research"]
    assert research["decisions"] == {"ACCEPTED": 1}
    row = research["rows"][0]
    assert row["first_nonflat_direction"] == "ADVERSE"
    assert row["outcomes"]["1"]["signed_move_bps"] < 0
    assert row["outcomes"]["5"]["signed_move_bps"] > 0
    assert row["outcomes"]["5"]["mae_bps"] > 0
    assert row["observations"] == 5
    assert row["outcome_status"] == "INCOMPLETE"
    assert "15" not in row["outcomes"] and "outcomes" not in row["features"]
    assert not research["missed_market_moves_measured"] and not research["training_ready"]


def test_qualified_research_keeps_store_rejection_without_outbox(monkeypatch):
    from app.scanner.iv_skew_flip.alerts.store import AlertCooldownStore
    monkeypatch.setattr(AlertCooldownStore, "record",
                        lambda self, candidate: {"accepted": False, "reason": "DUPLICATE_SETUP"})
    report = replay_frames(frames("BANKNIFTY",64600.0,"2026-12-29"),
                           research_candidates=True)
    assert report["events"] == [] and report["private_outbox_rows"] == 0
    research = report["qualified_setup_research"]
    assert research["decisions"] == {"STORE_REJECTED": 1}
    row = research["rows"][0]
    assert row["accepted_event_id"] is None and row["decision_reason"] == "DUPLICATE_SETUP"
    assert row["outcomes"]["5"]["signed_move_bps"] > 0


def test_qualified_research_ranking_conflict_and_bound():
    from dataclasses import replace
    from app.scanner.iv_skew_flip.alerts.models import AlertCandidate, AlertState
    from app.scanner.iv_skew_flip.alerts.research_dataset import QualifiedSetupResearch
    stamp = START + 900*NS
    first = AlertCandidate("IV_VOLUME_MOMENTUM","NIFTY","2026-12-15",25900.0,
        "BULLISH","CE",AlertState.EARLY_ENTRY,stamp,25900.0,100.0,.4,3.0,"test")
    other = replace(first,strike=25950.0)
    common = dict(publication_block=None, structure={"quality":"OBSERVED","spot":25900.0,
        "spot_timestamp_ns":stamp}, futures_shadow={}, futures_directional={"BULLISH":{},"BEARISH":{}},
        now_ns=stamp,spot_price=25900.0,spot_timestamp_ns=stamp)
    collector=QualifiedSetupResearch(max_candidates=2)
    collector.observe(qualified=[first,other],selected=[first],persisted=[{"accepted":True,"event_id":1}],
                      conflicts=[],conflict_records=[],**common)
    assert collector.report()["decisions"] == {"ACCEPTED":1,"RANKED_OUT":1}
    with pytest.raises(ValueError,match="research limit"):
        collector.observe(qualified=[first],selected=[first],persisted=[{"accepted":True,"event_id":2}],
                          conflicts=[],conflict_records=[],**common)
    bearish=replace(first,direction="BEARISH",option_type="PE")
    collector=QualifiedSetupResearch()
    collector.observe(qualified=[first,bearish],selected=[first,bearish],persisted=[],
        conflicts=[first,bearish],conflict_records=[{"event_id":1},{"event_id":2}],**common)
    assert collector.report()["decisions"] == {"CONFLICT":2}
    assert all(row["accepted_event_id"] is None for row in collector.report()["rows"])


def test_explicit_risk_policy_replay_preserves_alerts_and_separates_labels():
    rows=list(frames("NIFTY",25900.0,"2026-12-15"))
    rows[16]["spot"]["price"]=25897.0
    policy={"contract":"iv-directional-risk-policy-v1","indices":{
        s:{"early_horizon":5,"strong_horizon":15,"adverse_bps":1.0,
           "favorable_bps":2.0,"strong_bps":10.0}
        for s in ("NIFTY","BANKNIFTY")}}
    baseline=replay_frames(rows,research_candidates=True)
    report=replay_frames(rows,research_candidates=True,label_policy=policy)
    assert report["events"]==baseline["events"]
    assert report["private_outbox_rows"]==baseline["private_outbox_rows"]
    research=report["qualified_setup_research"]
    row=research["rows"][0]
    assert row["directional_labels"]["early_adverse_target"] is True
    assert row["directional_labels"]["strong_move_target"] is None
    assert row["directional_labels"]["early_barrier_order"]=="ADVERSE_FIRST"
    assert research["label_summary"]["NIFTY"]["early_adverse_target"]=={"positive":1,"negative":0,"censored":0}
    assert {k:v for k,v in row.items() if k!="directional_labels"}==baseline["qualified_setup_research"]["rows"][0]
    with pytest.raises(ValueError,match="requires"):
        replay_frames(rows,label_policy=policy)


def test_chart_replay_enrichment_does_not_modify_original_signals():
    from datetime import date, timedelta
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


def test_shadow_offer_failure_does_not_change_durable_replay_alerts(monkeypatch):
    from app.scanner.iv_skew_flip.alerts.orchestrator import IVEarlyEntryAlertEngine
    rows=list(frames("NIFTY",25900.0,"2026-12-15"))
    baseline=replay_frames(rows)
    calls=[]
    class BrokenShadow:
        def offer(self,candidate,**kwargs):
            calls.append(kwargs["event_id"])
            raise RuntimeError("shadow unavailable")
    original=IVEarlyEntryAlertEngine.__init__
    def inject(self,*args,**kwargs):
        original(self,*args,**kwargs,ai_shadow_lane=BrokenShadow())
    monkeypatch.setattr(IVEarlyEntryAlertEngine,"__init__",inject)
    report=replay_frames(rows)
    assert len(calls)==1
    assert report["events"]==baseline["events"]
    assert report["private_outbox_rows"]==baseline["private_outbox_rows"]==1


@pytest.mark.parametrize("missing_oi", [False, True])
def test_real_iv_publication_uses_combined_futures_before_outbox(missing_oi):
    from app.scanner.iv_skew_flip.futures_context import FuturesPositioningContext
    from types import SimpleNamespace
    for sign in (-1,1):
        rows=list(frames("NIFTY",25900.0,"2026-12-15"))
        end=rows[15]["now_ns"]
        engine=FuturesPositioningContext()
        for i, volume in enumerate((100,110,140,180)):
            stamp=end-(3-i)*NS
            price=25910+sign*7*i
            context=engine.update(underlying="NIFTY",token="101",expiry="2026-12-29",
                quote={"underlying":"NIFTY","expiry":"2026-12-29","timestamp_ns":stamp,
                       "price":price,"oi":None if missing_oi else 1000-i*10,"volume":volume,
                       "bid":price-1,"ask":price+1,
                       "bid_qty":75 if sign>0 else 25,"ask_qty":25 if sign>0 else 75},
                spot=SimpleNamespace(price=25900.,timestamp_ns=stamp),now_ns=stamp)
        rows[15]["futures_context"]=context
        report=replay_frames(rows,research_candidates=True)
        if sign<0:
            assert report["private_outbox_rows"]==0
            assert not report["events"]
            assert report["qualified_setup_research"]["decisions"]=={"PUBLICATION_BLOCKED":1}
            row=report["qualified_setup_research"]["rows"][0]
            assert row["decision_reason"]=="FUTURES_DIRECTION_CONFLICT"
            # A blocked valid native candidate still needs outcome measurement
            # to assess the false-veto rate; it is not an off-market setup.
            assert row["outcomes"]["5"]["signed_move_bps"] > 0
        else:
            assert report["private_outbox_rows"]==1 and len(report["events"])==1
        assert report["telegram_sent"]==0


@pytest.mark.parametrize("symbol,base,expiry", [
    ("NIFTY",25900.0,"2026-12-15"),
    ("BANKNIFTY",64600.0,"2026-12-29"),
])
@pytest.mark.parametrize("side", ["CE","PE"])
@pytest.mark.parametrize("missing_oi", [False,True])
@pytest.mark.parametrize("depletion", [False,True])
def test_joint_early_pressure_replay_without_price_breakout(symbol,base,expiry,side,missing_oi,depletion):
    from app.scanner.iv_skew_flip.futures_context import FuturesPositioningContext
    from types import SimpleNamespace
    rows=list(frames(symbol,base,expiry))
    last=rows[15]
    for row in last["live_samples"]:
        wanted=row["option_type"]==side
        row.update(iv=10.5 if wanted else 10.0,
                   bid=104 if wanted else 99, ask=105 if wanted else 100,
                   ltp=105 if wanted else 100,
                   volume=350 if wanted else 250,
                   oi=None if missing_oi else 1000,
                   oi_timestamp_ns=None if missing_oi else rows[14]["now_ns"])
    end=last["now_ns"]
    engine=FuturesPositioningContext()
    sign=1 if side=="CE" else -1
    for i, volume in enumerate((100,110,150)):
        stamp=end-(2-i)*NS
        price=base+10+(sign if i==2 else 0)
        bq=75 if sign>0 else (25 if i==2 and depletion else 75)
        aq=75 if sign<0 else (25 if i==2 and depletion else 75)
        context=engine.update(underlying=symbol,token="101",expiry="2026-12-29",
            quote={"underlying":symbol,"expiry":"2026-12-29","timestamp_ns":stamp,
                   "price":price,"oi":None if missing_oi else 1000,"volume":volume,
                   "bid":base+9,"ask":base+11,"bid_qty":bq,"ask_qty":aq},
            spot=SimpleNamespace(price=base,timestamp_ns=stamp),now_ns=stamp)
    last["futures_context"]=context
    report=replay_frames(rows)
    assert report["private_outbox_rows"] == int(depletion)
    assert report["telegram_sent"]==0


@pytest.mark.parametrize("symbol,base,expiry", [
    ("NIFTY",25900.0,"2026-12-15"),
    ("BANKNIFTY",64600.0,"2026-12-29"),
])
@pytest.mark.parametrize("side", ["CE","PE"])
@pytest.mark.parametrize("joint", [False,True])
@pytest.mark.parametrize("touch_conflict", [None, "FUTURES", "OPTION", "OPPOSITE", "OPPOSITE_BOOK_ONLY"])
def test_short_joint_path_admits_before_fifteen_spot_bars(symbol,base,expiry,side,joint,touch_conflict):
    from app.scanner.iv_skew_flip.futures_context import FuturesPositioningContext
    from types import SimpleNamespace
    rows=list(frames(symbol,base,expiry))[:3]
    last=rows[-1]
    for row in last["live_samples"]:
        wanted=row["option_type"]==side
        row.update(iv=10.5 if wanted else 10.0,
                   bid=104 if wanted else 99, ask=105 if wanted else 100,
                   ltp=105 if wanted else 100, volume=220 if wanted else 120,
                   oi=None, oi_timestamp_ns=None)
        if wanted and touch_conflict == "OPTION":
            row.update(bid=105, ask=106)  # LTP at new bid, despite crossing prior ask
        if not wanted and touch_conflict in {"OPPOSITE", "OPPOSITE_BOOK_ONLY"}:
            row.update(bid=106, ask=107, ltp=107,
                       volume=220 if touch_conflict=="OPPOSITE" else 120)
    end=last["now_ns"]
    if joint:
        engine=FuturesPositioningContext()
        sign=1 if side=="CE" else -1
        for i, volume in enumerate((100,110,150)):
            stamp=end-(2-i)*NS
            price = base+10+(sign if i==2 else 0)
            bid, ask = base+9, base+11
            if i==2 and touch_conflict=="FUTURES":
                bid, ask = (price, price+2) if sign>0 else (price-2, price)
            context=engine.update(underlying=symbol,token="101",expiry="2026-12-29",
                quote={"underlying":symbol,"expiry":"2026-12-29","timestamp_ns":stamp,
                       "price":price,"oi":None,"volume":volume,
                       "bid":bid,"ask":ask,
                       "bid_qty":25 if sign<0 and i==2 else 75,
                       "ask_qty":25 if sign>0 and i==2 else 75},
                spot=SimpleNamespace(price=base,timestamp_ns=stamp),now_ns=stamp)
        last["futures_context"]=context
        from app.scanner.iv_skew_flip.futures_context import combined_directional_evidence
        evidence = combined_directional_evidence(context, underlying=symbol, now_ns=end,
            spot_price=base, spot_stamp=end, early_only=True)
        direction = "BULLISH" if sign>0 else "BEARISH"
        assert evidence["checks_by_direction"][direction]["trade_at_previous_touch"]
        assert evidence["checks_by_direction"][direction]["trade_not_at_opposite_current_touch"] == (touch_conflict!="FUTURES")
    report=replay_frames(rows,research_candidates=True)
    qualifies = joint and touch_conflict in {None, "OPPOSITE_BOOK_ONLY"}
    assert report["private_outbox_rows"]==int(qualifies)
    assert report["telegram_sent"]==0
    if joint and touch_conflict=="OPPOSITE":
        assert report["indices"][symbol]["reasons"]["IV_VOLUME_MOMENTUM:JOINT_OPPOSITE_OPTION_PARTICIPATION"]>=1
    if qualifies:
        expected="BULLISH" if side=="CE" else "BEARISH"
        assert report["indices"][symbol]["accepted"]["IV_VOLUME_MOMENTUM:"+expected]==1


def test_elapsed_replay_uses_real_seconds_and_censors_missing_endpoints():
    rows = list(frames("NIFTY",25900.0,"2026-12-15"))
    decision = rows[15]["now_ns"]
    for seconds, move in ((9,-4),(11,6),(29,9),(34,15),(60,20)):
        stamp = decision+seconds*NS
        rows.append({"underlying":"NIFTY","expiry":"2026-12-15","now_ns":stamp,
                     "status":"DEGRADED","spot":{"price":25900.+move,"timestamp_ns":stamp},
                     "live_samples":[]})
    report = replay_frames(rows)
    audit = report["elapsed_outcome_audit"]
    assert audit["horizons_seconds"] == (10,30,60)
    event = audit["events"][0]
    assert event["decision_ns"] == decision
    assert event["reference_spot"] == 25900.
    assert event["outcomes"]["10"]["elapsed_seconds"] == 11
    assert event["outcomes"]["10"]["observed_mae_points"] == 4
    assert event["outcomes"]["10"]["directional_move_points"] == 6
    assert event["outcomes"]["30"] == {"status":"CENSORED","reason":"ENDPOINT_GAP"}
    assert event["outcomes"]["60"]["directional_move_points"] == 20
    assert audit["indices"]["NIFTY"]["30"]["censored"] == 1
    assert not audit["live_accuracy_certified"] and not audit["path_complete"]
    assert report["private_outbox_rows"] == 1 and report["telegram_sent"] == 0


def test_elapsed_audit_excludes_pre_decision_source_and_mirrors_bearish():
    from app.scanner.iv_skew_flip.alerts.replay import _elapsed_outcome_report
    decision = START+100*NS
    ref = {"underlying":"BANKNIFTY","direction":"BEARISH","decision_ns":decision,
           "reference_spot":64600., "reference_source_ns":decision-NS}
    tape = [(decision-NS,64700.),(decision,64600.),(decision+NS,64605.),
            (decision+10*NS,64590.)]
    audit = _elapsed_outcome_report([ref],{"BANKNIFTY":tape,"NIFTY":[]})
    outcome = audit["events"][0]["outcomes"]["10"]
    assert outcome["observed_updates"] == 2
    assert outcome["observed_mae_points"] == 5
    assert outcome["observed_mfe_points"] == 10
    assert outcome["directional_move_points"] == 10
    assert audit["events"][0]["outcomes"]["60"]["reason"] == "NO_OBSERVED_ENDPOINT"


def test_independent_observed_moves_classify_before_after_and_unmatched():
    from app.scanner.iv_skew_flip.alerts.move_audit import observed_move_audit
    tape = []
    for anchor in (0, 65, 130):
        tape.extend((START+(anchor+i)*NS, 25000.+(30 if i>=20 else 0))
                    for i in range(0,61,5))
    refs = [{"underlying":"NIFTY","direction":"BULLISH","decision_ns":START+10*NS,"event_id":1},
            {"underlying":"NIFTY","direction":"BULLISH","decision_ns":START+90*NS,"event_id":2},
            {"underlying":"NIFTY","direction":"BEARISH","decision_ns":START+140*NS,"event_id":3}]
    result = observed_move_audit({"NIFTY":tape,"BANKNIFTY":[]},refs,barrier_bps=10)
    counts = result["indices"]["NIFTY"]
    assert counts["covered_windows"]==counts["observed_crossings"]==3
    assert counts["before_crossing"]==counts["after_crossing"]==counts["no_matched_alert"]==1
    assert [row["lead_seconds_to_observed_crossing"] for row in result["moves"]]==[10,-5,None]
    assert not result["true_missed_move_rate_certified"]


def test_observed_move_audit_censors_gaps_and_preserves_native_replay():
    from app.scanner.iv_skew_flip.alerts.move_audit import observed_move_audit
    sparse = [(START,64600.),(START+30*NS,64400.),(START+60*NS,64300.)]
    result = observed_move_audit({"NIFTY":[],"BANKNIFTY":sparse},[],barrier_bps=10)
    assert not result["moves"]
    assert result["indices"]["BANKNIFTY"]["censored_reasons"]=={"OBSERVATION_GAP":1}
    rows=list(frames("NIFTY",25900.0,"2026-12-15"))
    baseline=replay_frames(rows)
    audited=replay_frames(rows,move_audit_bps=10)
    assert audited["events"]==baseline["events"]
    assert audited["private_outbox_rows"]==baseline["private_outbox_rows"]
    assert "observed_move_audit" in audited and "observed_move_audit" not in baseline
    with pytest.raises(ValueError,match="move audit barrier"):
        replay_frames(rows,move_audit_bps=0)


def test_observed_move_audit_counts_both_directions_and_exact_crossing():
    from app.scanner.iv_skew_flip.alerts.move_audit import observed_move_audit
    tape=[(START+i*NS, 64600.+(-100 if 10<=i<30 else 100 if i>=30 else 0))
          for i in range(0,61,5)]
    refs=[{"underlying":"BANKNIFTY","direction":"BEARISH","decision_ns":START+10*NS,"event_id":4}]
    result=observed_move_audit({"NIFTY":[],"BANKNIFTY":tape},refs,barrier_bps=10)
    assert [m["matching_status"] for m in result["moves"]]==["AT_CROSSING","NO_MATCHED_ALERT"]
    assert result["indices"]["BANKNIFTY"]["observed_crossings"]==2


def test_opposite_counterflow_requires_observed_interval_overlap_and_normalized_volume():
    from dataclasses import replace
    from app.scanner.iv_skew_flip.alerts.conditions import _opposite_trade_evidence
    raw=list(frames("NIFTY",25900.0,"2026-12-15"))[:3]
    a,b,z=[OptionObservation(**r["live_samples"][1]) for r in raw]
    p,q=[OptionObservation(**r["live_samples"][0]) for r in raw[1:3]]
    q=replace(q,ltp=105.,bid=104.,ask=105.)
    z=replace(z,ltp=107.,bid=106.,ask=107.,volume=220)
    assert _opposite_trade_evidence(p,q,(a,b),z)["conflict"]
    # Same raw increment over a much longer interval is not the same rate.
    slow=replace(z,source_timestamp_ns=z.source_timestamp_ns+600*NS)
    result=_opposite_trade_evidence(p,q,(a,b),slow)
    assert not result["conflict"] and not result["checks"]["volume_rate_expansion"]
    # Shift the entire opposing source interval earlier, preserving its rate.
    old=[replace(r,source_timestamp_ns=r.source_timestamp_ns-180*NS) for r in (a,b,z)]
    result=_opposite_trade_evidence(p,q,old[:2],old[2])
    assert not result["conflict"] and not result["checks"]["overlapping_observed_changes"]


@pytest.mark.parametrize("symbol,base,step,expiry", [
    ("NIFTY",25900.,50.,"2026-12-15"),
    ("BANKNIFTY",64600.,100.,"2026-12-29"),
])
def test_native_partial_iv_chain_keeps_valid_pair_alert(symbol,base,step,expiry):
    rows=list(frames(symbol,base,expiry))
    baseline=replay_frames(rows)
    for frame in rows[:16]:
        outer=[]
        for leg in frame["live_samples"]:
            outer.append({**leg,"token":leg["token"]+"-outer","strike":base+step,
                          "iv":None,"iv_input":None,"iv_source":None,"iv_timestamp_ns":None})
        frame["live_samples"].extend(outer)
    report=replay_frames(rows)
    assert report["private_outbox_rows"]==baseline["private_outbox_rows"]==1
    assert report["events"]==baseline["events"]
    assert report["indices"][symbol]["native_pair_coverage_frames"]["PARTIAL_NATIVE_PAIR_COVERAGE"]==16
    assert report["telegram_sent"]==0
