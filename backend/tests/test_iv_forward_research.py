"""Synthetic quote fixtures only. No live market, replay, archive or orders."""
from copy import deepcopy
from datetime import datetime, timezone
from math import exp
from types import SimpleNamespace
from dataclasses import replace
import json

import pytest

from app.analytics.model_iv import black_scholes_price
from app.analytics.model_iv_worker import run_model_iv
from app.analytics.forward_iv_research import forward_plan, reconcile_forward, risk_reversal, NS
from app.scanner.iv_skew_flip.engine import DEFAULT_CONFIGS, OptionQuote, _expiry_years
from app.scanner.iv_skew_flip.forward_observation import RollingRiskReversal
from app.scanner.iv_skew_flip.model_iv_live import build_request, LiveModelIVLane, _validate_result
from app.scanner.iv_skew_flip.sampler import SpotSnapshot

NOW=datetime(2026,12,29,5,0,tzinfo=timezone.utc)
STAMP=int(NOW.timestamp())*NS
EXPIRY="2026-12-29"


def setup_frame(config=DEFAULT_CONFIGS[0], *, iv=.18):
    atm=25000 if config.symbol=="NIFTY" else 58000
    step=50 if config.symbol=="NIFTY" else 100
    radius=6 if config.symbol=="NIFTY" else 5
    forward=atm+step*.3
    years=_expiry_years(EXPIRY,NOW)
    rate=config.risk_free_rate
    contracts,quotes,native=[],[],[]
    for k in range(atm-radius*step,atm+(radius+1)*step,step):
        for side in ("CE","PE"):
            token=f"{k}-{side}"
            contract_iv=iv  # equal call/put IV at same strike preserves parity
            premium=black_scholes_price(side,forward*exp(-rate*years),k,years,contract_iv,rate,0)
            assert premium>0
            quotes.append(OptionQuote(config.symbol,EXPIRY,k,side,STAMP,premium,
                                       bid=premium*.997,ask=premium*1.003,token=token))
            contracts.append(SimpleNamespace(token=token,strike=k,option_type=side))
            native.append(SimpleNamespace(underlying=config.symbol,expiry=EXPIRY,strike=k,option_type=side,
                          token=token,iv_input="BROKER_NATIVE",iv_source="ANGEL_ONE",iv=iv*100+.25,
                          iv_timestamp_ns=STAMP-NS,source_timestamp_ns=STAMP,native_iv_capture_digest="a"*64))
    u=SimpleNamespace(underlying=config.symbol,expiry=EXPIRY,expiry_type=config.expiry_type,
                      contracts=tuple(contracts),atm_strike=atm,strike_step=step)
    return u,tuple(quotes),SpotSnapshot(atm,STAMP),tuple(native),forward


def request(config=DEFAULT_CONFIGS[0]):
    u,q,spot,native,forward=setup_frame(config)
    r=build_request(f"{config.symbol}_{config.expiry_type}",config,u,q,spot,NOW,STAMP,native)
    return r,forward


@pytest.mark.parametrize("config",DEFAULT_CONFIGS)
def test_known_forward_recovered_and_black76_round_trip(config):
    r,expected=request(config)
    payload=r.payload()
    result=run_model_iv(payload)
    research=reconcile_forward(payload,result["forward_research"])
    assert research["status"]=="FORWARD_READY"
    assert research["forward"]==pytest.approx(expected,abs=1e-7)
    assert research["parity_low"]<=expected<=research["parity_high"]
    assert research["risk_reversal_status"]=="OBSERVED"
    assert research["risk_reversal_25d_iv_points"]==pytest.approx(0,abs=1e-5)
    assert all(w["iv_points"]==pytest.approx(18,abs=1e-5) for w in research["wing_rows"])
    assert len(research["wing_rows"])<=14
    assert result["schema"]=="analytics-model-iv-result-v1"
    assert len(_validate_result(r,result))==len(r.roster)
    json.dumps(research,allow_nan=False)


def test_discounting_in_parity_uses_exact_common_time():
    r,expected=request()
    meta,rows=forward_plan(r.payload())
    assert meta["forward"]==pytest.approx(expected,abs=1e-7)
    assert meta["years_to_expiry"]==pytest.approx(_expiry_years(EXPIRY,NOW))
    assert meta["expiry_seconds"]>0
    assert meta["parity_pairs"]==3


@pytest.mark.parametrize("how,status",[
    ("stale","INVALID_OR_STALE_REFERENCE"),("missing","INSUFFICIENT_ALIGNED_PARITY_PAIRS"),
    ("locked","INSUFFICIENT_ALIGNED_PARITY_PAIRS"),("unaligned","INSUFFICIENT_ALIGNED_PARITY_PAIRS"),
    ("cross_frame","PARITY_CLOCK_SKEW"),("disjoint","DISJOINT_PARITY_INTERVALS"),
    ("duplicate","INVALID_ROSTER")
])
def test_reject_bad_parity_without_affecting_existing_worker(how,status):
    r,_=request()
    p=deepcopy(r.payload())
    rows=p["contracts"]
    atm=p["forward_research"]["atm"]
    call=next(row for row in rows if row["strike"]==atm and row["option_type"]=="CE")
    put=next(row for row in rows if row["strike"]==atm and row["option_type"]=="PE")
    if how=="stale":
        p["forward_research"]["frame_ns"]+=6*NS
    elif how=="missing":
        rows.remove(call)
    elif how=="locked":
        call["bid"]=call["ask"]=call["premium"]
    elif how=="unaligned":
        call["source_timestamp_ns"]-=2*NS
    elif how=="cross_frame":
        p["forward_research"]["frame_ns"]+=NS
        call["source_timestamp_ns"]+=NS
        put["source_timestamp_ns"]-=NS
    elif how=="disjoint":
        call["premium"]+=30
        call["bid"]+=30
        call["ask"]+=30
    else:
        rows[1]["contract_id"]=rows[0]["contract_id"]
    assert forward_plan(p)[0]["status"]==status
    assert run_model_iv(p)["forward_research"]["status"]==status


@pytest.mark.parametrize("field,value",[("iv",.8),("model_price",1.0),("contract_id","other"),
                                        ("source_timestamp_ns",STAMP-NS),("price_error",1.0)])
def test_forward_worker_result_proof_rejects_corruption(field,value):
    r,_=request()
    p=r.payload()
    result=run_model_iv(p)
    result["forward_research"]["results"][0][field]=value
    assert reconcile_forward(p,result["forward_research"])["status"]=="INVALID_FORWARD_RESULT"
    assert len(_validate_result(r,result))==len(r.roster)


def test_25_delta_no_extrapolation_or_nonadjacent_interpolation():
    def row(token,strike,side,delta):
        return dict(token=token,strike=strike,option_type=side,forward_delta=delta,iv_points=20,
                    source_timestamp_ns=STAMP)
    rows=[row("c1",100,"CE",.40),row("c2",200,"CE",.2),
          row("p1",50,"PE",-.2),row("p2",100,"PE",-.4)]
    assert risk_reversal(rows,50)["risk_reversal_status"]=="DELTA_25_NOT_BRACKETED"
    rows[1]["strike"]=150
    assert risk_reversal(rows,50)["risk_reversal_status"]=="OBSERVED"
    rows[1]["source_timestamp_ns"]=STAMP+2*NS
    assert risk_reversal(rows,50)["risk_reversal_status"]=="DELTA_ENDPOINT_CLOCK_SKEW"
    rows[1]["source_timestamp_ns"]=STAMP
    rows[1]["forward_delta"]=.45
    assert risk_reversal(rows,50)["risk_reversal_status"]=="DELTA_25_NOT_BRACKETED"


def test_rolling_prior_only_bucket_duplicates_gap_and_regime():
    r=RollingRiskReversal()
    def result(i,value,sec=3600,offset=0,identity="NIFTY"):
        return r.observe(dict(risk_reversal_status="OBSERVED",reference_ns=STAMP+i*30*NS+offset,
                              risk_reversal_25d_iv_points=value,expiry_seconds=sec),identity)
    for i in range(20):
        assert result(i,float(i))["status"]=="WARMING"
    candidate=result(20,40)
    assert candidate["reference_count"]==20
    assert candidate["reference_mean_iv_points"]==pytest.approx(9.5)
    assert candidate["z_score"]>4
    assert result(20,100,offset=NS)["reference_count"]==20
    assert result(21,20)["reference_count"]==21
    assert result(21,22)["status"]=="SOURCE_CLOCK_CONFLICT"
    assert result(30,1)["reference_count"]==0
    assert result(34,2)["reference_count"]==0
    assert result(35,3,sec=2*86400)["reference_count"]==0
    assert result(36,4,sec=2*86400,identity="BANKNIFTY")["reference_count"]==0


def test_live_lane_forward_advisory_same_capture_and_failure_independence():
    class Client: pass
    lane=LiveModelIVLane(Client())
    u,q,spot,native,_=setup_frame()
    name="NIFTY_WEEKLY"
    lane.offer(name,DEFAULT_CONFIGS[0],u,q,spot,NOW,STAMP,native)
    generation,r=lane._pending[name]
    value=run_model_iv(r.payload())
    lane._finish(generation,r,value)
    research=lane.snapshot()["chains"][name]["forward_research"]
    assert research["authorization"]=="OBSERVATION_ONLY"
    assert research["native_comparison"]["status"]=="SAME_CAPTURE_MODEL_DELTA_WEIGHTS"
    assert research["native_comparison"]["native_capture_ns"]==STAMP-NS
    assert "wing_rows" not in lane.snapshot(compact=True)["chains"][name]["forward_research"]
    assert lane.snapshot()["authorizes_alerts"] is False
    # Same option observations but stale IV capture: keep spot diagnostics,
    # never call the stale native comparison synchronized.
    stale=tuple(SimpleNamespace(**{**vars(x),"iv_timestamp_ns":STAMP-30*NS}) for x in native)
    lane.offer(name,DEFAULT_CONFIGS[0],u,q,spot,NOW,STAMP,stale)
    second,r2=lane._pending[name]
    v2=run_model_iv(r2.payload())
    lane._finish(second,r2,v2)
    snap=lane.snapshot()["chains"][name]
    assert snap["forward_research"]["native_comparison"]["status"]=="UNAVAILABLE"
    assert snap["forward_research"]["rolling_rr"]["reference_count"]==0
    # Corrupted optional response cannot suppress the legacy model result.
    v2["forward_research"]["forward"]+=100
    lane._finish(second,r2,v2)
    assert lane.snapshot()["chains"][name]["forward_research"]["status"]=="WORKER_RESEARCH_UNAVAILABLE_OR_MISMATCH"
    assert lane.snapshot()["chains"][name]["valid_contracts"]>0
    lane.invalidate(name,"ROTATED")
    assert "forward_research" not in lane.snapshot()["chains"][name]


def test_forward_research_spawned_worker_and_existing_message_limits():
    """Fresh full-roster research must actually cross the isolated process."""
    import time
    from app.analytics.isolated_process_supervisor import AnalyticsProcessBudget, IsolatedAnalyticsProcessSupervisor
    supervisor=IsolatedAnalyticsProcessSupervisor("app.analytics.model_iv_worker:run_model_iv",
        enabled=True,budget=AnalyticsProcessBudget(queue_capacity=1,result_capacity=2,
            memory_limit_bytes=512*1024*1024,cpu_time_limit_seconds=5,restart_limit=0,
            max_payload_bytes=65536,max_result_bytes=65536))
    try:
        assert supervisor.start()
        for config in DEFAULT_CONFIGS:
            r,expected=request(config)
            payload=r.payload()
            assert len(json.dumps(payload,allow_nan=False).encode())<65536
            job=supervisor.submit(payload)
            assert job is not None
            deadline=time.monotonic()+5
            results=[]
            while not results and time.monotonic()<deadline:
                results=supervisor.poll_results()
                if not results:
                    time.sleep(.01)
            assert len(results)==1 and results[0]["job_id"]==job and results[0]["ok"]
            value=results[0]["value"]
            assert len(json.dumps(value,allow_nan=False).encode())<65536
            research=reconcile_forward(payload,value["forward_research"])
            assert research["forward"]==pytest.approx(expected,abs=1e-7)
            assert research["risk_reversal_status"]=="OBSERVED"
    finally:
        supervisor.stop()


def test_missing_or_conflicting_native_receipt_never_qualifies_comparison():
    u,q,spot,native,_=setup_frame()
    name="NIFTY_WEEKLY"
    revised=SimpleNamespace(**{**vars(native[len(native)//2]),"native_iv_capture_digest":"b"*64})
    r=build_request(name,DEFAULT_CONFIGS[0],u,q,spot,NOW,STAMP,native+(revised,))
    matched=next(x for x in r.display_rows if x["token"]==revised.token)
    assert matched["broker_iv"] is not None
    assert matched["broker_iv_capture_digest"] is None


def test_missing_outer_mark_does_not_poison_valid_local_surface():
    r,_=request()
    p=r.payload()
    p["contracts"]=[x for x in p["contracts"] if x["strike"]!=24700]
    value=run_model_iv(p)
    research=reconcile_forward(p,value["forward_research"])
    assert research["status"]=="FORWARD_READY"
    assert research["risk_reversal_status"]=="OBSERVED"
