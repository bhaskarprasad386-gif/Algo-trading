"""EOD-only rolling history publisher; never imported on the live tick path."""
from datetime import date, timedelta
from hashlib import sha256
import json
from pathlib import Path

from app.scanner.vptx_daily_context import day, validate

ROLLING_NAME="common-index-history.json"
MAX_BYTES=32768
WINDOW_DAYS=30


def read_rolling(path,source_id):
    with Path(path).open("rb") as stream:
        raw=stream.read(MAX_BYTES+1)
    if len(raw)>MAX_BYTES:
        raise ValueError("oversized rolling history")
    data=json.loads(raw)
    if data.get("version")!=1 or data.get("source_id")!=source_id:
        raise ValueError("rolling source mismatch")
    target=day(data["for_session"])
    rows=data["rows"]
    if not isinstance(rows,dict) or not 1<=len(rows)<=WINDOW_DAYS:
        raise ValueError("invalid rolling rows")
    for stamp,indices in rows.items():
        if not target-timedelta(days=WINDOW_DAYS)<=day(stamp)<target:
            raise ValueError("rolling date out of range")
        validate({"version":1,"source":"NSE_AUTHORIZED_EOD","for_session":target.isoformat(),
                  "previous_session":stamp,"indices":indices},target)
    return data


def enrich(config,path,payload):
    """Append the already validated daily row, compute compact research context.

    A failed optional history read/write never suppresses the previous-day
    cache. No download, live scan, fabricated missing days or entry changes.
    """
    from app.scanner.vptx_eod_fetch import authorized_url,publish
    from app.scanner.vptx_eod_bootstrap import read_history,HISTORY_NAME
    try:
        target=day(payload["for_session"])
        previous=payload["previous_session"]
        path=Path(path).parent/ROLLING_NAME
        source_id=sha256(authorized_url(config,date(2000,1,1)).encode()).hexdigest()
        try:
            state=read_rolling(path,source_id)
        except FileNotFoundError:
            initial=read_history(path.parent/HISTORY_NAME)
            if not initial or not initial["complete"]:
                return payload
            last=day(initial["expected_sessions"][-1])
            if initial["source_id"]!=sha256(authorized_url(config,last).encode()).hexdigest():
                return payload
            state={"rows":initial["rows"],"for_session":initial["for_session"]}
        if day(state["for_session"])>target:
            return payload
        rows={stamp:indices for stamp,indices in state["rows"].items()
              if target-timedelta(days=WINDOW_DAYS)<=day(stamp)<target}
        # A historical row cannot be silently overwritten with different data.
        if previous in rows and rows[previous]!=payload["indices"]:
            return payload
        rows[previous]=payload["indices"]
        dates=sorted(rows)
        if dates[-1]!=previous:
            return payload
        indices={}
        for symbol in ("NIFTY","BANKNIFTY"):
            values=[rows[stamp][symbol] for stamp in dates]
            indices[symbol]={"high":max(r["high"] for r in values),
                             "low":min(r["low"] for r in values),
                             "mean_daily_range":sum(r["high"]-r["low"] for r in values)/len(values)}
        publish(path,{"version":1,"source_id":source_id,"for_session":target.isoformat(),"rows":rows})
        return {**payload,"month_context":{"coverage":"OBSERVED_SESSIONS_ONLY",
                "sessions":len(dates),"first_session":dates[0],"last_session":dates[-1],
                "indices":indices}}
    except (OSError,ValueError,TypeError,KeyError,OverflowError,RecursionError,AttributeError):
        return payload
