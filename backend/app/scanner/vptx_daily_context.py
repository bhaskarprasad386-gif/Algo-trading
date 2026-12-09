"""Small, read-only previous-session spot context. No network or broker code."""
import json
import os
import stat
from datetime import date, datetime, time, timedelta
from math import isfinite
from pathlib import Path
from zoneinfo import ZoneInfo

CACHE_PATH = Path("/var/lib/algo-vptx-eod/previous_session.json")
MAX_CACHE_BYTES = 4096
SYMBOLS = ("NIFTY", "BANKNIFTY")


def day(value):
    if not isinstance(value, str):
        raise ValueError("invalid session date")
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError("noncanonical session date")
    return parsed


def validate(payload, trading_day):
    """Reject wrong target session, bad geometry and partial symbol sets."""
    if not isinstance(payload, dict) or payload.get("version") != 1:
        raise ValueError("invalid daily context schema")
    if payload.get("source") != "NSE_AUTHORIZED_EOD":
        raise ValueError("invalid source")
    if day(payload.get("for_session")) != trading_day:
        raise ValueError("wrong target session")
    if day(payload.get("previous_session")) >= trading_day:
        raise ValueError("not a completed prior session")
    rows = payload.get("indices")
    if not isinstance(rows, dict) or set(rows) != set(SYMBOLS):
        raise ValueError("incomplete index context")
    clean = {}
    for symbol, row in rows.items():
        if not isinstance(row, dict) or set(row) != {"open","high","low","close"}:
            raise ValueError("invalid OHLC fields")
        if any(type(v) not in (float,int) or not isfinite(v) or v <= 0 for v in row.values()):
            raise ValueError("nonfinite or nonpositive OHLC")
        if not row["low"] <= min(row["open"],row["close"]) <= max(row["open"],row["close"]) <= row["high"]:
            raise ValueError("inconsistent OHLC")
        if row["high"] <= row["low"]:
            raise ValueError("empty daily range")
        clean[symbol] = dict(row)
    result={**payload,"indices":clean}
    # Optional month summary must never invalidate the baseline OHLC.
    result.pop("month_context",None)
    monthly=validated_month(payload.get("month_context"),trading_day,payload["previous_session"])
    if monthly is not None:
        result["month_context"]=monthly
    return result


def validated_month(value,trading_day,previous):
    try:
        if not isinstance(value,dict) or value.get("coverage")!="OBSERVED_SESSIONS_ONLY":
            return None
        first,last=day(value["first_session"]),day(value["last_session"])
        count=value["sessions"]
        if (type(count) is not int or not 1<=count<=30 or
                not trading_day-timedelta(days=30)<=first<=last<trading_day or
                last.isoformat()!=previous or count>(last-first).days+1):
            return None
        rows=value["indices"]
        if not isinstance(rows,dict) or set(rows)!=set(SYMBOLS):
            return None
        clean={}
        for symbol,row in rows.items():
            if not isinstance(row,dict) or set(row)!={"high","low","mean_daily_range"}:
                return None
            if any(type(v) not in (int,float) or not isfinite(v) or v<=0 for v in row.values()):
                return None
            if not row["high"]>row["low"] or row["mean_daily_range"]>row["high"]-row["low"]:
                return None
            clean[symbol]=dict(row)
        return {"coverage":"OBSERVED_SESSIONS_ONLY","sessions":count,
                "first_session":first.isoformat(),"last_session":last.isoformat(),"indices":clean}
    except (ValueError,TypeError,KeyError,OverflowError):
        return None


def load_cache(path, trading_day):
    try:
        fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
        with os.fdopen(fd,"rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                return None
            raw=stream.read(MAX_CACHE_BYTES+1)
        if len(raw)>MAX_CACHE_BYTES:
            raise ValueError("oversized cache")
        return validate(json.loads(raw),trading_day)
    except (OSError,ValueError,TypeError,OverflowError,RecursionError):
        return None


def context(snapshot, symbol, spot_price):
    """Pure constant-size projection. NSE index OHLC vs live SPOT only."""
    if snapshot is None or symbol not in snapshot["indices"]:
        return {"quality":"UNAVAILABLE"}
    if type(spot_price) not in (float,int) or not isfinite(spot_price) or spot_price<=0:
        return {"quality":"SPOT_UNAVAILABLE"}
    row=snapshot["indices"][symbol]
    high,low,close=row["high"],row["low"],row["close"]
    result={"quality":"PREVIOUS_SESSION_SPOT_CONTEXT",
            "previous_session":snapshot["previous_session"],
            "previous_open":row["open"],"previous_high":high,"previous_low":low,"previous_close":close,
            "distance_to_high":high-spot_price,"distance_from_low":spot_price-low,
            "previous_range":high-low,"previous_midpoint":(high+low)/2,
            "close_deviation":spot_price-close,
            "range_position":(spot_price-low)/(high-low)}
    monthly=snapshot.get("month_context")
    if monthly is not None:
        result["month_context"]={k:monthly[k] for k in ("coverage","sessions","first_session","last_session")}
        result["month_context"].update(monthly["indices"][symbol])
    return result


IST = ZoneInfo("Asia/Kolkata")


class DailyContextReader:
    """Load once per local date after the fetch window, never per tick.

    Restart may read the existing local file once; it never triggers fetch.
    A missing file stays unavailable until next date or explicit restart.
    """
    def __init__(self,path=CACHE_PATH,*,loader=load_cache):
        self.path=path
        self.loader=loader
        self.loaded_day=None
        self.snapshot=None

    def snapshot_for(self,now_ms):
        now=datetime.fromtimestamp(now_ms/1000,IST)
        if now.date()!=self.loaded_day:
            self.snapshot=None
            if now.time()>=time(9,0):
                self.loaded_day=now.date()
                self.snapshot=self.loader(self.path,self.loaded_day)
        return self.snapshot

    def view(self,now_ms,symbol,spot):
        now=datetime.fromtimestamp(now_ms/1000,IST)
        self.snapshot_for(now_ms)
        if self.snapshot is None:
            return {"quality":"UNAVAILABLE"}
        if not isinstance(spot,dict):
            return {"quality":"SPOT_UNAVAILABLE"}
        stamp=spot.get("timestamp_ns")
        try:
            same_session=(type(stamp) is int and stamp>0 and
                          datetime.fromtimestamp(stamp/1_000_000_000,IST).date()==now.date())
        except (ValueError,OverflowError,OSError):
            same_session=False
        if not same_session:
            return {"quality":"SPOT_SESSION_UNVERIFIED"}
        return context(self.snapshot,symbol,spot.get("price"))
