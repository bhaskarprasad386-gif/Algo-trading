"""One-time bounded 30-calendar-day index history, outside live runtime.

Explicit verified sessions only. No market-hour work, guessed holidays, parallel
requests or automatic retries. Checkpoint each validated date and resume only
missing dates on a later explicit start. The daily scanner never reads history.
"""
from contextlib import contextmanager
from datetime import datetime, timedelta, time
import csv
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path

from app.scanner.vptx_daily_context import CACHE_PATH, day, validate
from app.scanner.vptx_eod_fetch import (
    IST, authorized_url, fetch, mapped_previous, parse_report, publish,
)

HISTORY_NAME = "bootstrap-history.json"
MAX_HISTORY_BYTES = 32768
WINDOW_DAYS = 30


def window(now):
    # Deliberately narrower than the daily fetch window, on a verified target day.
    return time(0,0) <= now.astimezone(IST).time() < time(8,15)


def plan(config,trading):
    previous=mapped_previous(config,trading)
    if previous is None:
        raise ValueError("missing verified target session")
    raw=config.get("bootstrap_sessions")
    if not isinstance(raw,list) or not 1<=len(raw)<=WINDOW_DAYS:
        raise ValueError("explicit verified bootstrap sessions required")
    dates=[day(x) for x in raw]
    if dates!=sorted(set(dates)) or dates[-1]!=previous:
        raise ValueError("bootstrap dates must be unique, ascending, end at previous session")
    if dates[0]<trading-timedelta(days=WINDOW_DAYS) or dates[-1]>=trading:
        raise ValueError("bootstrap outside 30-calendar-day lookback")
    return [x.isoformat() for x in dates]


def read_history(path):
    path=Path(path)
    try:
        with path.open("rb") as stream:
            raw=stream.read(MAX_HISTORY_BYTES+1)
    except FileNotFoundError:
        return None
    if len(raw)>MAX_HISTORY_BYTES:
        raise ValueError("oversized history checkpoint")
    result=json.loads(raw)
    if not isinstance(result,dict) or result.get("version")!=1 or result.get("source")!="NSE_AUTHORIZED_EOD":
        raise ValueError("invalid history checkpoint")
    target=day(result["for_session"])
    source_id=result.get("source_id")
    if not isinstance(source_id,str) or len(source_id)!=64 or any(c not in "0123456789abcdef" for c in source_id):
        raise ValueError("invalid source fingerprint")
    if result.get("retired") is True:
        if (set(result)!={"version","source","for_session","source_id","complete","retired","sessions"}
                or result.get("complete") is not True
                or type(result.get("sessions")) is not int
                or not 1<=result["sessions"]<=WINDOW_DAYS):
            raise ValueError("invalid bootstrap retirement marker")
        return result
    expected=result["expected_sessions"]
    rows=result["rows"]
    if (not isinstance(expected,list) or not 1<=len(expected)<=WINDOW_DAYS
        or expected!=sorted(set(expected)) or not isinstance(rows,dict)
        or not set(rows).issubset(expected)):
        raise ValueError("invalid history dates")
    for stamp in expected:
        if not target-timedelta(days=WINDOW_DAYS)<=day(stamp)<target:
            raise ValueError("history date out of bounds")
    if type(result.get("complete")) is not bool or result["complete"]!=(set(rows)==set(expected)):
        raise ValueError("invalid completeness flag")
    for stamp,indices in rows.items():
        validate({"version":1,"source":"NSE_AUTHORIZED_EOD","for_session":target.isoformat(),
                  "previous_session":stamp,"indices":indices},target)
    return result


@contextmanager
def eod_lock(directory):
    fd=os.open(Path(directory)/".fetch.lock",os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
    with os.fdopen(fd,"rb") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        yield


def bootstrap(config,path=CACHE_PATH.parent/HISTORY_NAME,*,clock=lambda:datetime.now(IST),download=fetch):
    """Return compact counters; never writes the live previous-session cache."""
    now=clock().astimezone(IST)
    trading=now.date()
    if not window(now):
        return {"status":"OUTSIDE_BOOTSTRAP_WINDOW","requests":0}
    if config.get("authorized") is not True:
        return {"status":"AUTHORIZATION_UNCONFIGURED","requests":0}
    path=Path(path)
    requests=0
    with eod_lock(path.parent):
        state=read_history(path)
        if state and state["complete"]:
            return {"status":"BOOTSTRAP_ALREADY_COMPLETE","requests":0,
                    "sessions":state["sessions"] if state.get("retired") is True else len(state["rows"])}
        # Pin the original target on resume; only run on a currently verified
        # normal trading day, but never shift the historical window implicitly.
        if mapped_previous(config,trading) is None:
            raise ValueError("missing verified current session")
        target=day(state["for_session"]) if state else trading
        if target>trading:
            raise ValueError("future bootstrap target")
        expected=plan(config,target)
        source_id=sha256(authorized_url(config,day(expected[-1])).encode()).hexdigest()
        if state is None:
            state={"version":1,"source":"NSE_AUTHORIZED_EOD","for_session":target.isoformat(),
                   "expected_sessions":expected,"rows":{},"complete":False,"source_id":source_id}
        elif state["expected_sessions"]!=expected or state.get("source_id")!=source_id:
            # Never silently change the meaning of an interrupted bootstrap.
            raise ValueError("checkpoint plan mismatch; review offline")
        for stamp in expected:
            if stamp in state["rows"]:
                continue
            current=clock().astimezone(IST)
            if current.date()!=trading or not window(current):
                return {"status":"WINDOW_CLOSED","requests":requests,"sessions":len(state["rows"])}
            requests+=1
            # One attempted report per missing session, stop at first failure.
            # Successful checkpoints survive later timeout or service restart.
            raw=download(config,day(stamp))
            payload=parse_report(raw,day(stamp),target)
            current=clock().astimezone(IST)
            if current.date()!=trading or not window(current):
                return {"status":"WINDOW_CLOSED","requests":requests,"sessions":len(state["rows"])}
            state["rows"][stamp]=payload["indices"]
            state["complete"]=len(state["rows"])==len(expected)
            publish(path,state)
        return {"status":"BOOTSTRAP_COMPLETE","requests":requests,"sessions":len(state["rows"])}


def previous_from_bootstrap(config,path,trading,previous):
    """Reuse exact matching initial report, never use incomplete history."""
    try:
        state=read_history(Path(path).parent/HISTORY_NAME)
        if (not state or not state["complete"] or state.get("retired") is True
                or previous.isoformat()!=state["expected_sessions"][-1]):
            return None
        if state["source_id"]!=sha256(authorized_url(config,previous).encode()).hexdigest():
            return None
        return validate({"version":1,"source":"NSE_AUTHORIZED_EOD",
                         "for_session":trading.isoformat(),"previous_session":previous.isoformat(),
                         "indices":state["rows"][previous.isoformat()]},trading)
    except (OSError,ValueError,TypeError,KeyError,OverflowError,RecursionError):
        return None


def main():
    import argparse
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config",required=True,type=Path)
    args=parser.parse_args()
    try:
        with args.config.open("rb") as stream:
            raw=stream.read(65537)
        if len(raw)>65536:
            raise ValueError("oversized config")
        result=bootstrap(json.loads(raw))
        print(json.dumps(result,separators=(",",":")))
        return 0 if result["status"] in {"BOOTSTRAP_COMPLETE","BOOTSTRAP_ALREADY_COMPLETE"} else 2
    except (OSError,ValueError,TypeError,KeyError,OverflowError,RecursionError,csv.Error):
        print("EOD_BOOTSTRAP_FAILED")
        return 1


if __name__=="__main__":
    raise SystemExit(main())
