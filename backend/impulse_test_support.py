"""Offline synthetic fixtures; explicitly importable under pytest importlib mode."""
from dataclasses import replace
from datetime import datetime
from zoneinfo import ZoneInfo
from app.scanner.early_impulse_structure import validate_structure

SESSION="2026-12-11"
SOURCE_NS=int(datetime(2026,12,11,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)

def structure():
    row={"previous_high":25100,"previous_low":24900,"weekly_high":25200,"weekly_low":24800}
    return validate_structure({"contract":"impulse-prior-structure-v1","source":"NSE_AUTHORIZED_EOD",
        "for_session":SESSION,"previous_session":"2026-12-10","weekly_first_session":"2026-11-30",
        "weekly_last_session":"2026-12-04","weekly_observations":5,"indices":{"NIFTY":row,"BANKNIFTY":dict(row)}})

from app.scanner.common_futures_evidence import Evidence
from app.scanner.common_futures_pressure import Pressure
from app.scanner.early_impulse_confirmation import apply_confirmation, is_confirmed
from app.scanner.early_impulse_signal_store import EarlyImpulseSignalStore
from app.scanner.early_impulse_alerts import alert_text

def evaluate_confirmation(*args,**kwargs):
    kwargs.setdefault("structure",structure())
    kwargs.setdefault("session",SESSION)
    return apply_confirmation(*args,**kwargs)

def sample():
    spot=[25000,25001,25002,25003,25004,25006,25008,25010,25012]
    f=dict(prices=spot,current_price=spot[-1],feed_ready=True,
           future_prices=[25050,25057,25065],spot_prices=[25000,25005,25012],
           cross_prices=[64000,64020])
    e=Evidence("OBSERVED",10,SOURCE_NS,price=25065,price_delta=2,volume_status="OBSERVED",
               volume_delta=20,signed_touch_volume_proxy=20,normalized_ofi=.3,
               book_imbalance=.3,spread=.5,spread_bps=.2,basis=53)
    return f,Pressure(e,"PERSISTENT","BULLISH",2,volume_expansion=True),dict(positioning="LONG_BUILD_UP",price=25060,sequence=8)


import json
import pytest
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.scanner.early_impulse_history_process import HistoryEngine, HistoryProcess, MAX_RECORDS

BASE = 1796620000000000000
IDS = {r: InstrumentKey("NFO" if r == "future" else "NSE", "NFO" if r == "future" else "NSE", r)
       for r in ("spot","future","cross")}
SETUP = dict(roles={k.value:r for r,k in IDS.items()}, underlying="NIFTY",
             epoch=1,generation=1,mono=1,wall=BASE)


def events():
    rows = []
    for n in range(96):
        for role in IDS:
            seq = len(rows)+1
            mono = seq*1000000
            stamp = BASE+seq*100000000
            price = 26000.+n*.1+(20 if role=="future" else 0)
            rec = MarketDataRecord(IDS[role],role,
                InstrumentType.FUTURE if role=="future" else InstrumentType.INDEX,
                stamp,exchange_timestamp_ns=stamp,received_at_monotonic_ns=mono,
                received_at_wall_ns=stamp,provider_sequence_number=n+1,
                provider_session_id="s1" if n<48 else "s2",
                underlying="BANKNIFTY" if role=="cross" else "NIFTY",
                expiry="2026-12-29" if role=="future" else None,
                ltp=price,volume=1000+n*10,oi=500+n//10,bid=price-.05,ask=price+.05,
                bid_qty=100,ask_qty=50)
            rows.append(dict(sequence=seq,generation=1 if n<48 else 2,mono=mono,
                             wall=stamp,record=rec.as_dict()))
    return rows



from datetime import datetime
from threading import Event
from time import monotonic,sleep
from types import SimpleNamespace

from app.scanner.early_impulse_durable_delivery import DurableImpulseDelivery


class Notifier:
    configured=True
    config=SimpleNamespace(bot_token="test")
    def __init__(self):
        self.entered=Event()
        self.release=Event()
        self.messages=[]
    def send_text(self,chat,message):
        self.entered.set()
        self.release.wait(3)
        self.messages.append(message)
        return True


def wait(predicate):
    deadline=monotonic()+4
    while monotonic()<deadline:
        if predicate():return True
        sleep(.01)
    return bool(predicate())


def signal(n,symbol="NIFTY"):
    return dict(underlying=symbol,direction="BUY",score=85,entry=100.,invalidation=98.,
                target_1=104.,timestamp="2026-12-11T04:00:00+00:00",
                delivery_identity=(1,1,n,"future","provider"))


def worker(tmp_path,notifier,**kw):
    return DurableImpulseDelivery(notifier,"test",path=str(tmp_path/"alerts.db"),
        session=lambda:"2026-12-11",session_open=kw.pop("session_open",lambda:True),**kw)


