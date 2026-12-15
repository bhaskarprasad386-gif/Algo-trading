from datetime import datetime
from zoneinfo import ZoneInfo
from app.scanner.early_impulse_confirmation_observations import forward_quotes
from app.scanner.early_impulse_synchronized_snapshot import TimedQuote

DAY="2026-12-11"
BASE=int(datetime(2026,12,11,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)
def q(n,stamp,price):
    return TimedQuote("spot",n,price,exchange_timestamp_ns=stamp)

def test_delayed_same_session_and_source_regression():
    a,b,c=q(1,BASE,100),q(2,BASE+10,101),q(3,BASE+5,90)
    d=q(4,BASE+20,102)
    assert forward_quotes([a,b,c],DAY)==[]
    assert forward_quotes([a,b,c,d],DAY)==[a,b,d]
    assert forward_quotes([a,b],DAY)==[a,b]
    assert forward_quotes([a,b],"2026-12-14")==[]
