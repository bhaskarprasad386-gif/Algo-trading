"""Explicit offline VPT-X snapshot qualification using the existing fetch-only gateway.

No broker, jobs, alerts, orders, outcome labels or backtest. The historical
gateway remains unchanged. Caller chooses one date, instrument pair, cutoff
and trusted partition pin. A partial snapshot is not full-session readiness.
"""
from __future__ import annotations

import json
import re
from datetime import date, datetime, time, timezone, timedelta
from collections import Counter

from app.scanner.vptx_historical_field_adapter import map_journal_research_row
from app.scanner.vptx_causal_multitimeframe_research import analyze_causal_context, MINUTE, MAX_ROWS

IST=timezone(timedelta(hours=5,minutes=30))
COLUMNS=("source","instrument","timeframe","timestamp_ns","sequence","payload_json","ingested_at_ns")
CHECKS=("indicators","retests","swings","pattern_structure","market_regime",
        "futures_pressure_transfer","aligned_evidence","timeframe_context_agreement")


def _clock(day,hhmm):
    if not isinstance(hhmm,str) or not re.fullmatch(r"[0-9]{2}:[0-9]{2}",hhmm):
        raise ValueError("explicit HH:MM IST clock required")
    h,m=map(int,hhmm.split(":"))
    return int(datetime.combine(day,time(h,m),tzinfo=IST).timestamp())*1_000_000_000


def _request(session,opening,closing,observation,underlying,spot_instrument,future_instrument,
             partition_sha256,max_rows_per_token):
    day=date.fromisoformat(session)
    if day.isoformat()!=session:
        raise ValueError("canonical session date required")
    start,end,frontier=(_clock(day,x) for x in (opening,closing,observation))
    if not start<frontier<=end or start%(5*MINUTE):
        raise ValueError("invalid session or snapshot frontier")
    if underlying not in ("NIFTY","BANKNIFTY"):
        raise ValueError("unsupported underlying")
    if (not isinstance(spot_instrument,str) or not re.fullmatch(r"NSE:NSE:[0-9]+",spot_instrument)
            or not isinstance(future_instrument,str) or not re.fullmatch(r"NFO:NFO:[0-9]+",future_instrument)):
        raise ValueError("explicit spot and futures tokens required")
    if not isinstance(partition_sha256,str) or not re.fullmatch(r"[0-9a-f]{64}",partition_sha256):
        raise ValueError("trusted partition SHA256 pin required")
    if type(max_rows_per_token) is not int or not 2<=max_rows_per_token<=MAX_ROWS:
        raise ValueError("invalid bounded row budget")
    return start,end,frontier


def qualify_verified_batches(batches, *, session, opening, closing, observation,
                             underlying, spot_instrument, future_instrument,
                             partition_sha256, max_rows_per_token=MAX_ROWS):
    """Qualification-only consumer of caller-verified gateway batches.

    Input may contain late-received events before the event-time cutoff.
    Verify their clocks, separate availability, and compare the explicit
    as-of calculation with physically receipt-truncated data. All failures
    abort without returning a partial or misleading successful result.
    """
    start,end,frontier=_request(session,opening,closing,observation,underlying,spot_instrument,
                                future_instrument,partition_sha256,max_rows_per_token)
    tokens={spot_instrument:"index",future_instrument:"future"}
    tapes={k:[] for k in tokens}
    counts=Counter()
    for batch_day,rows in batches:
        if batch_day!=session:
            raise ValueError("unexpected batch session")
        for row in rows:
            if not isinstance(row,dict) or row.get("instrument") not in tokens:
                raise ValueError("unexpected batch instrument")
            inst=row["instrument"];counts[inst]+=1
            if counts[inst]>max_rows_per_token:
                raise ValueError("row budget exceeded; no partial output")
            # Query is [open, observation) in source time; fail on gateway leakage.
            event=row.get("timestamp_ns")
            if type(event) is not int or not start<=event<frontier:
                raise ValueError("event outside explicitly requested source window")
            payload=json.loads(row["payload_json"])
            if not isinstance(payload,dict):
                raise ValueError("invalid journal payload")
            clocks=(row.get("ingested_at_ns"),payload.get("journal_received_at_ns"),payload.get("received_at_wall_ns"))
            if any(type(v) is not int or v<=0 for v in clocks):
                raise ValueError("invalid availability clocks")
            # Normalize even late rows at their own real availability frontier,
            # never pretend that a callback was present earlier.
            normalized=map_journal_research_row(row,expected_instrument=inst,expected_underlying=underlying,
                         expected_kind=tokens[inst],session_date=session,session_start_ns=start,
                         session_end_ns=end,as_of_ns=max(clocks))
            tapes[inst].append(normalized)
    visible={k:[r for r in tape if r["available_at_ns"]<=frontier] for k,tape in tapes.items()}
    expected=set(range(start,frontier,MINUTE))
    coverage={}
    for token in tokens:
        event_minutes={start+(r["source_timestamp_ns"]-start)//MINUTE*MINUTE for r in tapes[token]}
        known_minutes={start+(r["source_timestamp_ns"]-start)//MINUTE*MINUTE for r in visible[token]}
        coverage[token]={"fetched_rows":counts[token],"available_rows":len(visible[token]),
                         "late_rows":counts[token]-len(visible[token]),
                         "event_minutes":len(event_minutes),"available_minutes":len(known_minutes),
                         "expected_minutes":len(expected),"missing_available_minutes_ns":sorted(expected-known_minutes)}
    if not visible[spot_instrument]:
        return {"status":"PARTIAL_MINUTE_COVERAGE","scope":"CALLER_VERIFIED_EVENT_WINDOW_NOT_FULL_DAY_OR_ACCURACY",
                "session":session,"underlying":underlying,"partition_sha256_pin":partition_sha256,
                "opening_ist":opening,"observation_ist":observation,"session_close_ist":closing,
                "full_day_requested":frontier==end,"coverage":coverage,"sealed_1m":0,"sealed_5m":0,
                "causal_checks":{},"qualification_reason":"NO_AVAILABLE_SPOT_ROWS","pressure_window_status":{},
                "actionable":False,"signal":None,"backtest_executed":False}
    kw={"session_start_ns":start,"session_end_ns":end,"as_of_ns":frontier}
    a=analyze_causal_context(tapes[spot_instrument],tapes[future_instrument],**kw)
    b=analyze_causal_context(visible[spot_instrument],visible[future_instrument],**kw)
    checks={k:a[k]==b[k] for k in CHECKS}
    checks["sealed_1m"]=a["candles"]["one_minute"]==b["candles"]["one_minute"]
    checks["sealed_5m"]=a["candles"]["five_minute"]==b["candles"]["five_minute"]
    checks["no_action"]=all(x["signal"] is None and not x["actionable"] and not x["backtest_executed"] for x in (a,b))
    if not all(checks.values()):
        raise RuntimeError("causal qualification failed; discard result")
    complete=(all(x["available_minutes"]==len(expected) for x in coverage.values())
              and len(a["candles"]["one_minute"])==len(expected))
    return {"status":"COMPLETE_MINUTE_COVERAGE" if complete else "PARTIAL_MINUTE_COVERAGE",
            "scope":"CALLER_VERIFIED_EVENT_WINDOW_NOT_FULL_DAY_OR_ACCURACY",
            "session":session,"underlying":underlying,"partition_sha256_pin":partition_sha256,
            "opening_ist":opening,"observation_ist":observation,"session_close_ist":closing,
            "full_day_requested":frontier==end,"coverage":coverage,
            "sealed_1m":len(a["candles"]["one_minute"]),"sealed_5m":len(a["candles"]["five_minute"]),
            "causal_checks":checks,"pressure_window_status":{k:v["status"] for k,v in a["futures_pressure_transfer"]["windows"].items()},
            "actionable":False,"signal":None,"backtest_executed":False}


def qualify_snapshot(state, *, guard, max_download_bytes, session, opening, closing, observation,
                     underlying, spot_instrument, future_instrument, partition_sha256,
                     max_rows_per_token=MAX_ROWS):
    """Explicit operator call; reuse pinned range hashes and backup guard.

    No archive publication, deletion, automatic retries or direct Drive download.
    The existing gateway may write its verified disposable block cache.
    A missing trusted receipt or byte-cap failure propagates with no report.
    """
    if not callable(guard) or type(max_download_bytes) is not int or max_download_bytes<0:
        raise ValueError("explicit backup guard and nonnegative transfer allowance required")
    _request(session,opening,closing,observation,underlying,spot_instrument,future_instrument,
             partition_sha256,max_rows_per_token)
    if guard() is not True:
        raise RuntimeError("backup guard not idle")
    from app.historical_data.data_gateway import fetch, BlockCache
    cache=BlockCache(state,max_download_bytes=max_download_bytes)
    batches=fetch(state,start=session,end=session,sessions=[session],guard=guard,
                  opening=opening,closing=observation,instruments=[spot_instrument,future_instrument],
                  columns=COLUMNS,pins={session:partition_sha256},cache=cache)
    report=qualify_verified_batches(batches,session=session,opening=opening,closing=closing,
                    observation=observation,underlying=underlying,spot_instrument=spot_instrument,
                    future_instrument=future_instrument,partition_sha256=partition_sha256,
                    max_rows_per_token=max_rows_per_token)
    if guard() is not True:
        raise RuntimeError("backup guard changed; discard report")
    report["verified_range_transport"]={"requested_bytes":cache.requested_bytes,
                  "downloaded_bytes":cache.download_bytes,"range_requests":cache.range_requests,
                  "cache_hits":cache.hits,"max_download_bytes":max_download_bytes}
    return report


def main(argv=None):
    """Operator-only entrypoint; no defaults for scope, guard or allowance."""
    import argparse
    from app.backtesting.systemd_backup_guard import SystemdBackupIdleGuard
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state",required=True)
    parser.add_argument("--backup-unit",action="append",required=True)
    parser.add_argument("--max-download-bytes",type=int,required=True)
    for arg in ("session","opening","closing","observation","underlying",
                "spot-instrument","future-instrument","partition-sha256"):
        parser.add_argument("--"+arg,required=True)
    parser.add_argument("--max-rows-per-token",type=int,default=MAX_ROWS)
    args=vars(parser.parse_args(argv))
    guard=SystemdBackupIdleGuard(tuple(args.pop("backup_unit")))
    try:
        report=qualify_snapshot(guard=guard,**args)
    except Exception as exc:
        # No partial JSON success receipt if transfer, cap or guard failed.
        import sys
        print(f"qualification failed: {type(exc).__name__}: {exc}",file=sys.stderr)
        return 1
    print(json.dumps(report,sort_keys=True))
    return 0 if report["status"]=="COMPLETE_MINUTE_COVERAGE" else 2


if __name__=="__main__":
    raise SystemExit(main())
