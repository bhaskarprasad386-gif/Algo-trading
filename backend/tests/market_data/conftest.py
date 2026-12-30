"""Shared synthetic market-intelligence scenario for independent test collection.

Use pytest fixture injection instead of importing another test module. This
works with the backend's importlib collection mode, including single-file runs.
All records are synthetic; no broker or historical-replay access is required.
"""
from datetime import date
from time import monotonic_ns
from types import SimpleNamespace

import pytest

@pytest.fixture
def intelligence_case():
    from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
    from app.market_data.registry import InstrumentDescriptor
    from app.market_data.market_intelligence_live import (
        MarketIntelligenceLiveLane, _Delivery, _stamp, NANO,
    )
    from app.market_data.market_intelligence_admission import assess_context

    DAY = date(2026,12,30)
    START = _stamp(DAY,9,15)
    CLOSE = _stamp(DAY,15,30)
    FUT_EXP = "2027-01-25"
    CE_EXP = "2027-01-05"

    def roster():
        items=[]
        for symbol, count, base in (("NIFTY",13,1000),("BANKNIFTY",11,2000)):
            items.append(InstrumentDescriptor(InstrumentKey("NFO","NFO",str(base)),symbol+"FUT","future","NFO","NFO",expiry=FUT_EXP,underlying=symbol))
            for i in range(count):
                for j,side in enumerate(("CE","PE")):
                    strike=25000+100*i
                    items.append(InstrumentDescriptor(InstrumentKey("NFO","NFO",str(base+1+2*i+j)),symbol+str(strike)+side,"option","NFO","NFO",
                         expiry=CE_EXP if symbol=="NIFTY" else FUT_EXP,strike=strike,option_type=side,
                         underlying=symbol,expiry_type="WEEKLY" if symbol=="NIFTY" else "MONTHLY"))
        return tuple(items)

    def record(d,ts,oi=100,volume=1000,session="a",buy=True):
        return MarketDataRecord(instrument=d.key,symbol=d.symbol,instrument_type=InstrumentType(d.instrument_type),
                                timestamp_ns=ts,exchange_timestamp_ns=ts,provider_session_id=session,
                                ltp=25000.,bid=24999.,ask=25001.,bid_qty=80. if buy else 20.,
                                ask_qty=20. if buy else 80.,volume=volume,oi=oi,underlying=d.underlying,
                                expiry=d.expiry,strike=d.strike,
                                option_type=OptionType(d.option_type) if d.option_type else None,
                                payload={"open_interest":oi})

    def lane(tmp_path, **kw):
        x=MarketIntelligenceLiveLane(mailbox=tmp_path/"ipc.json",reference_directory=tmp_path/"ref",
                                     calendar=lambda d:d.weekday()<5,**kw)
        x.configure(1,roster())
        return x

    def handle(x,d,ts,**kw):
        x._handle(_Delivery(x._roster,record(d,ts,**kw),monotonic_ns()),ts)

    def warm(x):
        d=roster()[0]
        for i in range(361):
            handle(x,d,START+i*NANO,oi=100+i//120,volume=1000+i)
        for i in (4,8,12,16):
            handle(x,d,START+360*NANO+i*NANO//10,volume=1400+i,oi=103)
        now=START+360*NANO+16*NANO//10
        x._publish(now)
        return now

    def assess(x,now,**kwargs):
        options=dict(scanner="VPT_X",underlying="NIFTY",direction="BUY",now_ns=now,source_ns=now,
                     future_key="NFO:NFO:1000",future_expiry=FUT_EXP,generation=1,instance=x.instance,
                     require_directional=False)  # base gate scenarios; strict pipeline tested separately
        options.update(kwargs)
        return assess_context(x.read_frames(),**options)

    return SimpleNamespace(
        DAY=DAY, START=START, CLOSE=CLOSE, FUT_EXP=FUT_EXP, CE_EXP=CE_EXP,
        roster=roster, record=record, lane=lane, handle=handle,
        warm=warm, assess=assess,
    )
