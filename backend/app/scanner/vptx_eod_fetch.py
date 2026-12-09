"""One authorized NSE EOD CSV retrieval outside market hours.

No public website scraping, redirects, retries, broker credentials, or
fallback source. Operator supplies an authorized endpoint and verified
exchange-session mapping. No schedule or entitlement is assumed.
"""
import argparse
import csv
from datetime import datetime, time
from io import StringIO
import json
import os
from pathlib import Path
import tempfile
from urllib.parse import urlsplit
from urllib.request import Request, HTTPRedirectHandler, build_opener
from zoneinfo import ZoneInfo

from app.scanner.vptx_daily_context import CACHE_PATH, day, load_cache, validate

IST = ZoneInfo("Asia/Kolkata")
MAX_REPORT = 512 * 1024
NAMES = {"NIFTY 50":"NIFTY", "NIFTY BANK":"BANKNIFTY"}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def permitted_window(now):
    # Explicit schedule entries are ONLY for confirmed normal trading days.
    # Never use this timer on special sessions without separate review.
    return time(8,30) <= now.astimezone(IST).time() < time(9,0)


def parse_report(raw, previous, trading):
    rows = {}
    reader = csv.DictReader(StringIO(raw.decode("utf-8-sig")))
    required = {"Index Name","Date","Open","High","Low","Close"}
    if reader.fieldnames is None or len(reader.fieldnames)!=len(set(reader.fieldnames)) or not required.issubset(reader.fieldnames):
        raise ValueError("unsupported authorized CSV schema")
    for row in reader:
        symbol = NAMES.get((row.get("Index Name") or "").strip().upper())
        if symbol is None:
            continue
        date_text = (row.get("Date") or "").strip()
        actual = None
        for fmt in ("%Y-%m-%d","%d-%m-%Y","%d-%b-%Y"):
            try:
                actual = datetime.strptime(date_text,fmt).date()
                break
            except ValueError:
                pass
        if actual!=previous or symbol in rows:
            raise ValueError("wrong or duplicate index session")
        rows[symbol] = {k.lower():float(row[k]) for k in ("Open","High","Low","Close")}
    return validate({"version":1,"source":"NSE_AUTHORIZED_EOD",
                     "for_session":trading.isoformat(),"previous_session":previous.isoformat(),
                     "indices":rows},trading)


def fetch(config, previous):
    if config.get("authorized") is not True:
        raise ValueError("authorized entitlement not configured")
    template = config["url_template"]
    if template.count("{date}")!=1:
        raise ValueError("one date placeholder required")
    url = template.replace("{date}",previous.isoformat())
    parsed = urlsplit(url)
    host = config["authorized_host"]
    if (parsed.scheme!="https" or parsed.hostname!=host or parsed.username or
            parsed.password or parsed.fragment or parsed.port not in (None,443)):
        raise ValueError("unauthorized endpoint")
    headers = {"Accept":"text/csv","User-Agent":"Algo-VPTX-EOD/1.0"}
    if config.get("bearer_token"):
        headers["Authorization"] = "Bearer "+config["bearer_token"]
    with build_opener(NoRedirect()).open(Request(url,headers=headers),timeout=8) as response:
        raw = response.read(MAX_REPORT+1)
    if len(raw)>MAX_REPORT:
        raise ValueError("report exceeds size limit")
    return raw


def publish(path, payload):
    path = Path(path)
    fd, tmp = tempfile.mkstemp(dir=path.parent,prefix=".previous-session-")
    try:
        with os.fdopen(fd,"w",encoding="utf-8") as stream:
            json.dump(payload,stream,allow_nan=False,separators=(",",":"))
            stream.flush()
            os.fchmod(stream.fileno(),0o644)
            os.fsync(stream.fileno())
        os.replace(tmp,path)
    finally:
        Path(tmp).unlink(missing_ok=True)


def run(config, path=CACHE_PATH, *, clock=lambda:datetime.now(IST), download=fetch):
    now=clock().astimezone(IST)
    trading=now.date()
    if not permitted_window(now):
        return "OUTSIDE_FETCH_WINDOW"
    previous_value=config.get("sessions",{}).get(trading.isoformat())
    if previous_value is None:
        return "NO_VERIFIED_SESSION"
    previous=day(previous_value)
    if previous>=trading:
        raise ValueError("invalid previous-session mapping")
    cached=load_cache(path,trading)
    if cached and cached["previous_session"]==previous.isoformat():
        return "CACHE_REUSED"
    if config.get("authorized") is not True:
        return "AUTHORIZATION_UNCONFIGURED"
    # One attempt, no loop, never publish after the pre-open window closes.
    raw=download(config,previous)
    if len(raw)>MAX_REPORT:
        raise ValueError("report exceeds size limit")
    payload=parse_report(raw,previous,trading)
    end=clock().astimezone(IST)
    if end.date()!=trading or not permitted_window(end):
        return "WINDOW_CLOSED"
    publish(path,payload)
    return "CACHE_PUBLISHED"


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--config",required=True,type=Path)
    args=parser.parse_args()
    try:
        with args.config.open("rb") as stream:
            raw=stream.read(65537)
        if len(raw)>65536:
            raise ValueError("oversized config")
        status=run(json.loads(raw))
        print(status)
        return 0
    except (OSError,ValueError,TypeError,KeyError,OverflowError,RecursionError):
        # Avoid printing endpoint, credential or remote response content.
        print("EOD_CONTEXT_FAILED")
        return 1


if __name__=="__main__":
    raise SystemExit(main())
