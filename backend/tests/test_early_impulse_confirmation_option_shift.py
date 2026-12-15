"""ATM quote-interval corroboration: synthetic fixtures, not live accuracy."""
from copy import deepcopy
from types import SimpleNamespace
from app.scanner.early_impulse_option_record import option_row, paired_premium_shift, valid_premium_interval
from impulse_test_support import SOURCE_NS, SESSION, sample, evaluate_confirmation

def record(side,offset,bid,ask,volume):
    return SimpleNamespace(instrument=SimpleNamespace(value=side),symbol=side,
        underlying="NIFTY",strike=25000,expiry="2026-12-17",expiry_type="WEEKLY",
        option_type=SimpleNamespace(value=side),ltp=(bid+ask)/2,bid=bid,ask=ask,
        bid_qty=100,ask_qty=100,volume=volume,oi=500,
        received_at_monotonic_ns=10_000_000_000+offset,
        exchange_timestamp_ns=SOURCE_NS+offset)

def row(rec,previous=None,generation=1):
    return option_row(rec,previous or {},epoch=1,generation=generation)

def pair(bull=True):
    a=row(record("CE",0,100,101,100))
    b=row(record("PE",0,100,101,100))
    return {"CE":row(record("CE",2_000_000_000,104 if bull else 96,105 if bull else 97,120),a),
            "PE":row(record("PE",2_000_000_000,96 if bull else 104,97 if bull else 105,120),b)}

def test_mirrored_premium_release_and_synthetic_forward_proxy():
    for bull,direction in ((True,"BUY"),(False,"SELL")):
        result=paired_premium_shift(pair(bull),SESSION)
        assert result["state"]=="DIRECTIONAL" and result["direction"]==direction
        assert result["synthetic_forward_change_proxy"]==(8 if bull else -8)

def test_spread_noise_and_missing_volume_do_not_become_directional():
    p=pair()
    p["CE"]["bid"]=100.5
    assert paired_premium_shift(p)["state"]=="NEUTRAL"
    p=pair()
    p["PE"]["volume_delta"]=0
    assert paired_premium_shift(p)["state"]=="NEUTRAL"
    p=pair()
    p["PE"]["premium_interval"]["source_ns"]=SOURCE_NS+2_000_000_000
    assert paired_premium_shift(p)["state"]=="UNAVAILABLE"

def test_generation_and_regressing_source_never_create_false_baseline():
    a=row(record("CE",2_000_000_000,100,101,100))
    bad=record("CE",1_000_000_000,90,91,110)
    bad.received_at_monotonic_ns=13_000_000_000
    b=row(bad,a)
    assert "premium_interval" not in b and b["premium_source_watermark"]==a["exchange_timestamp_ns"]
    c=row(record("CE",4_000_000_000,105,106,120),b)
    assert "premium_interval" not in c
    assert valid_premium_interval(row(record("CE",5_000_000_000,107,108,130),c))
    assert "premium_interval" not in row(record("CE",5_000_000_000,107,108,130),c,generation=2)

def test_premium_conflict_vetoes_futures_buy_but_unavailable_is_not_confirmation():
    f,p,oi=sample()
    base={"score":None,"features":{"option_premium_shift":paired_premium_shift(pair(False))}}
    result=evaluate_confirmation(base,f,p,"NIFTY",oi)
    assert not result["eligible"] and not result["confirmation_gates"]["options"]
    base["features"]["option_premium_shift"]={"state":"UNAVAILABLE","direction":None}
    assert evaluate_confirmation(base,f,p,"NIFTY",oi)["eligible"]


from app.scanner.early_impulse_option_breadth import option_breadth

def rows(strikes=(24950,25000,25050),bull=True):
    result=[]
    for strike in strikes:
        for side, row in pair(bull).items():
            row.update(strike=strike,key=f"{strike}:{side}")
            row["ask"]=row["bid"]+.2
            row["premium_interval"]["ask"]=row["premium_interval"]["bid"]+.2
            result.append(row)
    return result

def audit(r,**kwargs):
    args=dict(underlying="NIFTY",atm=25000,expiry="2026-12-17",
              session=SESSION,epoch=1,generation=1)
    args.update(kwargs)
    return option_breadth(r,**args)

def test_independent_three_strike_participation_and_mirror():
    for bull,direction in ((True,"BUY"),(False,"SELL")):
        r=audit(rows(bull=bull))
        assert r["state"]=="DIRECTIONAL" and r["direction"]==direction
        assert r["valid_pairs"]==3 and r["expected_pairs"]==13
        assert len(r["buy_strikes"] if bull else r["sell_strikes"])==3

def test_atm_only_is_not_breadth_and_mixed_is_not_confirmation():
    assert audit(rows((25000,)))["state"]=="INSUFFICIENT_PARTICIPATION"
    assert audit(rows()+rows((25100,),False))["state"]=="MIXED"
    assert audit(rows((24900,24950,25050)))["direction"] is None

def test_wrong_expiry_generation_and_outside_window_are_not_votes():
    extra=rows((25100,))
    for r in extra:
        r["expiry"]="2026-12-24"
    assert audit(rows((25000,24950))+extra)["direction"] is None
    extra=rows((25100,))
    for r in extra:
        r["consumer_generation"]=2
    assert audit(rows((25000,24950))+extra)["direction"] is None
    assert audit(rows((25000,24950,25350)))["direction"] is None

def test_duplicate_and_nonoverlap_fail_closed():
    data=rows()
    assert audit(data+[deepcopy(data[0])])["state"]=="AMBIGUOUS_WINDOW"
    for r in data[-2:]:
        r["premium_interval"]["source_ns"]+=3_000_000_000
        r["exchange_timestamp_ns"]+=3_000_000_000
    assert audit(data)["state"]=="NON_OVERLAPPING_INTERVALS"

def test_banknifty_monthly_window():
    data=rows((25000,24950,25050))
    for r in data:
        r.update(underlying="BANKNIFTY",expiry_type="MONTHLY",
                 strike=64000+2*(r["strike"]-25000))
    r=audit(data,underlying="BANKNIFTY",atm=64000)
    assert r["direction"]=="BUY" and r["expected_pairs"]==11


def test_native_iv_structure_uses_exact_pairs_and_same_capture():
    from app.scanner.early_impulse_iv_structure import native_iv_structure
    from types import SimpleNamespace
    identities=[]
    values=[]
    for strike in (24950,25000,25050):
        for side in ("CE","PE"):
            token=f"{strike}-{side}"
            identities.append(("NFO:NFO:"+token,token,"option","NIFTY","2026-12-17",strike,side,"WEEKLY"))
            values.append(SimpleNamespace(underlying="NIFTY",expiry="2026-12-17",
                strike=strike,option_type=side,token=token,value=.20 if side=="CE" else .18,
                captured_at_ns=SOURCE_NS+60_000_000_000,source="ANGEL_ONE",
                change_points=.4 if side=="CE" else -.2,interval_seconds=30.))
    wall=SOURCE_NS+120_000_000_000
    def run():
        return native_iv_structure(values,identities,underlying="NIFTY",
                expiry="2026-12-17",atm=25000,wall_ns=wall)
    r=run()
    assert r["valid_pairs"]==3 and r["change_pairs"]==3
    assert abs(r["atm_skew_change_points"]-.6)<1e-9
    assert abs(r["skew_points_median"]-2)<1e-9
    assert r["capture_age_seconds"]==60 and not r["live_alert_authority"]
    values[0].token="wrong"
    assert run()["valid_pairs"]==2
    values[1].captured_at_ns+=1
    assert run()["state"]=="MIXED_CAPTURE"
