"""One authorized NSE EOD CSV retrieval outside market hours.

No public website scraping, redirects, retries, broker credentials, or
fallback source. Operator supplies an authorized endpoint and verified
exchange-session mapping. No schedule or entitlement is assumed.
"""
import argparse
import csv
import fcntl
from hashlib import sha256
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
REPORT_SCHEMAS = (
    ("Date", "Open", "High", "Low", "Close"),
    ("Index Date", "Open Index Value", "High Index Value",
     "Low Index Value", "Closing Index Value"),
)
DATE_TOKENS = {"{date}":"%Y-%m-%d", "{date_ddmmyyyy}":"%d%m%Y"}
NSE_ARCHIVE_HOST = "nsearchives.nseindia.com"
NSE_ARCHIVE_TEMPLATE = "https://nsearchives.nseindia.com/content/indices/ind_close_all_{date_ddmmyyyy}.csv"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def permitted_window(now):
    # Explicit schedule entries are ONLY for confirmed normal trading days.
    # Never use this timer on special sessions without separate review.
    return time(8,30) <= now.astimezone(IST).time() < time(9,0)


def parse_report(raw, previous, trading):
    if len(raw)>MAX_REPORT:
        raise ValueError("report exceeds size limit")
    rows = {}
    reader = csv.DictReader(StringIO(raw.decode("utf-8-sig")),strict=True)
    names = reader.fieldnames
    if names is None or len(names)!=len(set(names)) or "Index Name" not in names:
        raise ValueError("unsupported authorized CSV schema")
    matching = [schema for schema in REPORT_SCHEMAS if set(schema).issubset(names)]
    if len(matching)!=1:
        raise ValueError("unsupported or ambiguous authorized CSV schema")
    date_col,*price_cols = matching[0]
    if any(set(schema).intersection(names) for schema in REPORT_SCHEMAS if schema!=matching[0]):
        raise ValueError("mixed authorized CSV schema")
    for row in reader:
        symbol = NAMES.get((row.get("Index Name") or "").strip().upper())
        if symbol is None:
            continue
        if None in row or any(row.get(k) is None for k in (date_col,*price_cols)):
            raise ValueError("malformed index row")
        date_text = (row.get(date_col) or "").strip()
        actual = None
        for fmt in ("%Y-%m-%d","%d-%m-%Y","%d-%b-%Y"):
            try:
                actual = datetime.strptime(date_text,fmt).date()
                break
            except ValueError:
                pass
        if actual!=previous or symbol in rows:
            raise ValueError("wrong or duplicate index session")
        rows[symbol] = {k:float(row[col]) for k,col in zip(("open","high","low","close"),price_cols)}
    return validate({"version":1,"source":"NSE_AUTHORIZED_EOD",
                     "for_session":trading.isoformat(),"previous_session":previous.isoformat(),
                     "indices":rows},trading)


def delivery_config(config):
    """Explicit opt-in archive preset, never an implicit fallback."""
    source = config.get("source","custom")
    if source == "custom":
        return config
    if source != "nse_index_daily_archive":
        raise ValueError("unknown EOD delivery source")
    if "authorized_host" in config or "url_template" in config:
        raise ValueError("archive preset cannot override destination")
    if config.get("bearer_token"):
        raise ValueError("archive preset does not transmit bearer credentials")
    return {**config,"authorized_host":NSE_ARCHIVE_HOST,"url_template":NSE_ARCHIVE_TEMPLATE}


def authorized_url(config, previous):
    if config.get("authorized") is not True:
        raise ValueError("authorized entitlement not configured")
    config=delivery_config(config)
    template = config["url_template"]
    if not isinstance(template,str):
        raise ValueError("invalid URL template")
    tokens = [token for token in DATE_TOKENS if token in template]
    if len(tokens)!=1 or template.count(tokens[0])!=1:
        raise ValueError("one date placeholder required")
    token=tokens[0]
    url=template.replace(token,previous.strftime(DATE_TOKENS[token]))
    if "{" in url or "}" in url:
        raise ValueError("unresolved URL template placeholder")
    parsed = urlsplit(url)
    host = config["authorized_host"]
    if (not isinstance(host,str) or not host or
            parsed.scheme!="https" or parsed.hostname!=host or parsed.username or
            parsed.password or parsed.fragment or parsed.port not in (None,443)):
        raise ValueError("unauthorized endpoint")
    token = config.get("bearer_token")
    if token is not None and (not isinstance(token,str) or any(c in token for c in "\r\n")):
        raise ValueError("invalid credential format")
    return url


def fetch(config, previous):
    url = authorized_url(config,previous)
    if urlsplit(url).hostname.endswith(".example"):
        raise ValueError("placeholder endpoint")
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


def mapped_previous(config,trading):
    if not isinstance(config,dict) or not isinstance(config.get("sessions",{}),dict):
        raise ValueError("invalid session mapping")
    previous_value=config.get("sessions",{}).get(trading.isoformat())
    if previous_value is None:
        return None
    previous=day(previous_value)
    if previous>=trading:
        raise ValueError("invalid previous-session mapping")
    return previous


def preflight(config,trading,path=CACHE_PATH):
    """Read-only configuration check; no network, secrets or cache writes."""
    previous=mapped_previous(config,trading)
    if previous is None:
        return {"status":"NO_VERIFIED_SESSION","for_session":trading.isoformat(),
                "network_requests":0,"provider_verified":False}
    report={"for_session":trading.isoformat(),"previous_session":previous.isoformat(),
            "network_requests":0,"provider_verified":False}
    if config.get("authorized") is not True:
        return {**report,"status":"AUTHORIZATION_UNCONFIGURED"}
    url=authorized_url(config,previous)
    if urlsplit(url).hostname.endswith(".example"):
        return {**report,"status":"PLACEHOLDER_ENDPOINT"}
    cached=load_cache(path,trading)
    return {**report,"status":"CONFIG_VALID",
            "cache_ready":bool(cached and cached["previous_session"]==previous.isoformat())}


def check_report(config,trading,report_path):
    """Validate an operator-supplied licensed file without activation or I/O to live paths."""
    previous=mapped_previous(config,trading)
    if previous is None:
        raise ValueError("no verified session mapping")
    if config.get("authorized") is not True:
        raise ValueError("authorized entitlement not configured")
    with Path(report_path).open("rb") as stream:
        raw=stream.read(MAX_REPORT+1)
    payload=parse_report(raw,previous,trading)
    return {"status":"REPORT_VALID","for_session":trading.isoformat(),
            "previous_session":previous.isoformat(),"symbols":sorted(payload["indices"]),
            "report_sha256":sha256(raw).hexdigest(),"report_bytes":len(raw),
            "network_requests":0,"cache_written":False,"provider_verified":False}


def run(config, path=CACHE_PATH, *, clock=lambda:datetime.now(IST), download=fetch):
    now=clock().astimezone(IST)
    trading=now.date()
    if not permitted_window(now):
        return "OUTSIDE_FETCH_WINDOW"
    previous=mapped_previous(config,trading)
    if previous is None:
        return "NO_VERIFIED_SESSION"
    if config.get("authorized") is not True:
        return "AUTHORIZATION_UNCONFIGURED"
    # Serialize even manual invocations. Lock only the dedicated EOD path,
    # never a Shared Runner/SQLite/scanner lock. Nonblocking on contention.
    path=Path(path)
    fd=os.open(path.parent/".fetch.lock",os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
    with os.fdopen(fd,"rb") as lock:
        try:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            return "FETCH_ALREADY_RUNNING"
        return _run_locked(config,path,clock,download,trading,previous)


def _run_locked(config,path,clock,download,trading,previous):
    now=clock().astimezone(IST)
    if now.date()!=trading or not permitted_window(now):
        return "WINDOW_CLOSED"
    from app.scanner.index_daily_history import enrich, retire_bootstrap
    cached=load_cache(path,trading)
    if cached and cached["previous_session"]==previous.isoformat():
        retire_bootstrap(config,path,trading)
        return "CACHE_REUSED"
    # Bootstrap is optional and never read by the scanner. Its last exact
    # report may seed today's cache, avoiding a redundant initial download.
    from app.scanner.vptx_eod_bootstrap import previous_from_bootstrap
    seeded=previous_from_bootstrap(config,path,trading,previous)
    if seeded is not None:
        publish(path,enrich(config,path,seeded))
        retire_bootstrap(config,path,trading)
        return "CACHE_SEEDED_FROM_BOOTSTRAP"
    # One attempt, no loop, never publish after the pre-open window closes.
    raw=download(config,previous)
    if len(raw)>MAX_REPORT:
        raise ValueError("report exceeds size limit")
    payload=parse_report(raw,previous,trading)
    end=clock().astimezone(IST)
    if end.date()!=trading or not permitted_window(end):
        return "WINDOW_CLOSED"
    publish(path,enrich(config,path,payload))
    retire_bootstrap(config,path,trading)
    return "CACHE_PUBLISHED"


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--config",required=True,type=Path)
    parser.add_argument("--check-session",type=day,help="read-only check of a target session; no download")
    parser.add_argument("--check-report",type=Path,help="validate a detached licensed CSV; requires --check-session")
    args=parser.parse_args()
    if args.check_report is not None and args.check_session is None:
        parser.error("--check-report requires --check-session")
    try:
        with args.config.open("rb") as stream:
            raw=stream.read(65537)
        if len(raw)>65536:
            raise ValueError("oversized config")
        config=json.loads(raw)
        if args.check_report is not None:
            report=check_report(config,args.check_session,args.check_report)
            print(json.dumps(report,separators=(",",":")))
            return 0
        if args.check_session is not None:
            report=preflight(config,args.check_session)
            print(json.dumps(report,separators=(",",":")))
            return 0 if report["status"]=="CONFIG_VALID" else 2
        status=run(config)
        print(status)
        return 0
    except (OSError,ValueError,TypeError,KeyError,OverflowError,RecursionError,csv.Error):
        # Avoid printing endpoint, credential or remote response content.
        print("EOD_CONTEXT_FAILED")
        return 1


if __name__=="__main__":
    raise SystemExit(main())
