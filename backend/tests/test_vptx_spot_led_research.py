import pytest
from app.scanner.vptx_spot_led_research import aligned_lead_context, transfer_evidence, armed_entry_reason
from app.scanner.vptx_live_worker import LiveScanner
from tests.test_vptx_live_worker import NOW, row

def tapes(side):
    f=[row(NOW+i*1000,25000+side*max(0,i-6)*.2) for i in range(13)]
    spot=[row(NOW+i*1000,24900+side*min(i,6)*.5,kind="index",session="provider:3:0:1") for i in range(13)]
    for a in f+spot:
        a["received_ns"]=a["timestamp_ns"]
    return f,spot

@pytest.mark.parametrize("side",[1,-1])
def test_spot_leads_futures_on_distinct_causal_endpoints(side):
    f,s=tapes(side)
    context=aligned_lead_context(f,s)
    assert context["quality"]=="CAUSAL_ASOF"
    assert side*context["spot_first"]==pytest.approx(3)
    assert side*context["futures_second"]==pytest.approx(1.2)
    ticks=[dict(price=25000+side*i*.2,volume_known=True,volume_delta=10,
                buy_volume=10 if side==1 else 0,sell_volume=10 if side==-1 else 0)
           for i in range(4)]
    assert transfer_evidence(context,ticks,side,1)["qualified"]
    ticks[-1].update(volume_delta=0,buy_volume=0,sell_volume=0)
    assert not transfer_evidence(context,ticks,side,1)["qualified"]

def test_later_receipt_and_future_source_do_not_change_context():
    f,s=tapes(1)
    baseline=aligned_lead_context(f,s)
    for stamp,receipt in [(NOW+5000,NOW+13000),(NOW+13000,NOW+12000)]:
        a=row(stamp,99999,kind="index",session="provider:3:0:1")
        a["received_ns"]=receipt*1000000
        assert aligned_lead_context(f,s+[a])==baseline

def test_unknown_or_mixed_epoch_cannot_confirm():
    f,s=tapes(1)
    assert aligned_lead_context(f,[])["quality"]=="SPOT_UNAVAILABLE"
    s[-1]["session"]="other:3:0:1"
    assert aligned_lead_context(f,s)["quality"]=="PROVIDER_MISMATCH"
    f[-1]["session"]="provider:3:2:2"
    assert aligned_lead_context(f,s)["quality"]=="FUTURES_EPOCH_CHANGED"

@pytest.mark.parametrize("side",[1,-1])
def test_alternate_route_only_on_new_forward_observation_inside_frozen_bounds(side):
    def p(x): return 100+side*x
    base=dict(pattern="SWING_EXHAUSTION",direction="BUY" if side==1 else "SELL",
              price=p(0),setup_ready=True,control_shift=False,unit=1,micro_pivot=p(1),
              pivot_margin=.25,entry_limit=p(3),extreme_price=p(0),invalidation_price=p(-1),
              score=80,pressure={"absorption":True,"failed_continuation":True})
    c={**base,"price":p(1),"spot_led_transfer":{"qualified":True}}
    for enabled in (False,True):
        scanner=LiveScanner()
        if enabled: scanner._armed_entry_reason=armed_entry_reason
        assert scanner._lifecycle("NIFTY",base,NOW,NOW)["status"]=="ARMED"
        assert scanner._lifecycle("NIFTY",c,NOW+1,NOW+1,transition=False)["status"]=="ARMED"
        out=scanner._lifecycle("NIFTY",c,NOW+2,NOW+2)
        assert out["status"]==("TRIGGERED" if enabled else "ARMED")
        if enabled: assert out["lifecycle_reason"]=="SPOT_LED_TRANSFER_RESEARCH"
        assert out["invalidation_price"]==p(-1)
    scanner=LiveScanner()
    scanner._armed_entry_reason=armed_entry_reason
    scanner._lifecycle("NIFTY",base,NOW,NOW)
    assert scanner._lifecycle("NIFTY",{**c,"price":p(4)},NOW+1,NOW+1)["status"]=="MISSED"
