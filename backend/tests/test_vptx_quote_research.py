"""Volume provenance and causal quote-only alternative are distinct from trades."""
import pytest
from app.scanner.vptx_quote_research import volume_provenance, quote_anticipation, quote_armed_entry_reason
from app.scanner.vptx_live_worker import LiveScanner
from tests.test_vptx_live_worker import NOW

@pytest.mark.parametrize("known,delta,buy,sell,expected",[
    (False,0,0,0,"UNKNOWN_OR_RESET"),(True,0,0,0,"KNOWN_ZERO_DELTA"),
    (True,10,0,0,"POSITIVE_UNCLASSIFIED"),(True,10,4,0,"POSITIVE_PARTIAL"),
    (True,10,0,10,"POSITIVE_CLASSIFIED"),(True,0,1,0,"INCONSISTENT")])
def test_provenance(known,delta,buy,sell,expected):
    assert volume_provenance(dict(volume_known=known,volume_delta=delta,buy_volume=buy,sell_volume=sell))==expected

@pytest.mark.parametrize("side",[1,-1])
def test_quote_proxy_requires_persistent_repricing_and_known_zero_volume(side):
    rows=[]
    for j in range(4):
        p=25000+side*j*.25
        rows.append(dict(price=p,bid=p-.1,ask=p+.1,
                         bid_qty=200 if side==1 else 50,ask_qty=50 if side==1 else 200,
                         volume_known=True,volume_delta=0,buy_volume=0,sell_volume=0))
    assert quote_anticipation(rows,side,1)["qualified"]
    rows[-1]["volume_known"]=False
    assert not quote_anticipation(rows,side,1)["qualified"]
    rows[-1]["volume_known"]=True
    rows[-1]["price"]+=side*10
    assert not quote_anticipation(rows,side,1)["qualified"]

@pytest.mark.parametrize("side",[1,-1])
def test_research_entry_keeps_frozen_risk_and_does_not_change_live(side):
    def p(x): return 100+side*x
    base=dict(pattern="V_REVERSAL",direction="BUY" if side==1 else "SELL",price=p(0),
              setup_ready=True,control_shift=False,unit=1,micro_pivot=p(1),
              pivot_margin=.25,entry_limit=p(3),extreme_price=p(0),invalidation_price=p(-1),
              score=80,pressure={"absorption":True,"failed_continuation":True})
    c={**base,"price":p(1),"quote_anticipation":{"qualified":True,"spread":.2}}
    for enabled in (False,True):
        s=LiveScanner()
        if enabled:
            s._armed_entry_reason=quote_armed_entry_reason
        assert s._lifecycle("NIFTY",base,NOW,NOW)["status"]=="ARMED"
        assert s._lifecycle("NIFTY",c,NOW+1,NOW+1,transition=False)["status"]=="ARMED"
        assert s._lifecycle("NIFTY",c,NOW+2,NOW+2,entry_evidence=False)["status"]=="ARMED"
        result=s._lifecycle("NIFTY",c,NOW+3,NOW+3)
        assert result["status"]==("TRIGGERED" if enabled else "ARMED")
        if enabled:
            assert result["lifecycle_reason"]=="QUOTE_ANTICIPATION_RESEARCH"
            assert not result["control_shift"]
        assert result["invalidation_price"]==p(-1)
    s=LiveScanner()
    s._armed_entry_reason=quote_armed_entry_reason
    s._lifecycle("NIFTY",base,NOW,NOW)
    assert s._lifecycle("NIFTY",{**c,"price":p(4)},NOW+1,NOW+1)["status"]=="MISSED"
