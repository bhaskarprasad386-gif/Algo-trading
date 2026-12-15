"""Read-only, bounded historical IV coverage inventory on a CLOSED SQLite backup.

Saved rows are not evaluator frames. Never reconstruct a candidate or label
from this inventory, and never run against the live market-data database.
No application imports, network, broker access or model fitting.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from datetime import date, datetime, time, timedelta
import json
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

IST=ZoneInfo("Asia/Kolkata")
NS=10**9
MINUTE=60*NS
SYMBOLS=("NIFTY","BANKNIFTY")
MAX_CALENDAR_DAYS=400
MAX_EXPIRY_ROWS=256

REQUIRED={
    "iv_option_observations":{"underlying","expiry","token","strike","option_type",
        "source_timestamp_ns","sampled_at_ns","observation_kind","iv_source","iv",
        "iv_timestamp_ns","oi","oi_timestamp_ns","volume","spot_price","spot_timestamp_ns"},
    "iv_spot_observations":{"underlying","source_timestamp_ns","received_at_ns","price"},
    "iv_early_entry_alert_events":{"underlying","observed_at_ns","state","direction","delivery_status"},
}
# Only explicit WS provenance is counted in strict coverage. No guessed
# conversion of legacy NULL kinds or REST display observations.
WS="observation_kind='WS_QUOTE'"
NUMERIC=lambda field: f"typeof({field}) IN ('integer','real')"
VALID_SPOT=f"({NUMERIC('price')} AND price>0 AND price<1e9 AND received_at_ns>=source_timestamp_ns)"
VALID_OPTION=f"""({WS} AND typeof(source_timestamp_ns)='integer'
    AND typeof(sampled_at_ns)='integer' AND sampled_at_ns>=source_timestamp_ns
    AND token IS NOT NULL AND length(token)>0 AND option_type IN ('CE','PE')
    AND {NUMERIC('strike')} AND strike>0 AND strike<1e9
    AND {NUMERIC('spot_price')} AND spot_price>0 AND spot_price<1e9
    AND typeof(spot_timestamp_ns)='integer' AND spot_timestamp_ns>0
    AND spot_timestamp_ns<=sampled_at_ns)"""
NATIVE=f"""({VALID_OPTION} AND iv_source='ANGEL_ONE'
    AND {NUMERIC('iv')} AND iv>0 AND iv<=500
    AND typeof(iv_timestamp_ns)='integer' AND iv_timestamp_ns>0
    AND iv_timestamp_ns<=sampled_at_ns)"""
OI=f"""({VALID_OPTION} AND typeof(oi)='integer' AND oi>=0
    AND typeof(oi_timestamp_ns)='integer' AND oi_timestamp_ns>0
    AND oi_timestamp_ns<=sampled_at_ns)"""
VOLUME="(typeof(volume)='integer' AND volume>=0)"
JOINT=f"({NATIVE} AND {OI} AND {VOLUME})"


def _stamp(day,clock):
    return int(datetime.combine(day,clock,IST).timestamp())*NS


def _check_closed(path):
    for suffix in ("-wal","-shm","-journal"):
        if Path(str(path)+suffix).exists():
            raise ValueError("backup has SQLite sidecars; require a closed consistent backup")


def _identity(path):
    s=path.stat()
    return (s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns)


def _counts(conn,query,args):
    return dict(conn.execute(query,args).fetchone())


def _option(conn,symbol,start,end):
    args=(symbol,start,end)
    counts=_counts(conn,f"""SELECT COUNT(*) AS saved_rows,
        COALESCE(SUM(CASE WHEN {WS} THEN 1 ELSE 0 END),0) AS explicit_ws_rows,
        COALESCE(SUM(CASE WHEN observation_kind IS NULL THEN 1 ELSE 0 END),0) AS legacy_unknown_rows,
        COALESCE(SUM(CASE WHEN observation_kind='REST_CAPTURE' THEN 1 ELSE 0 END),0) AS rest_capture_rows,
        COALESCE(SUM(CASE WHEN {VALID_OPTION} THEN 1 ELSE 0 END),0) AS valid_ws_rows,
        COALESCE(SUM(CASE WHEN {NATIVE} THEN 1 ELSE 0 END),0) AS native_iv_rows,
        COALESCE(SUM(CASE WHEN {OI} THEN 1 ELSE 0 END),0) AS valid_oi_rows,
        COALESCE(SUM(CASE WHEN {JOINT} THEN 1 ELSE 0 END),0) AS native_iv_oi_volume_rows,
        COUNT(DISTINCT CASE WHEN {JOINT} THEN source_timestamp_ns/{MINUTE} END) AS joint_minute_buckets,
        MIN(CASE WHEN {JOINT} THEN source_timestamp_ns END) AS first_joint_source_ns,
        MAX(CASE WHEN {JOINT} THEN source_timestamp_ns END) AS last_joint_source_ns
        FROM iv_option_observations WHERE underlying=?
          AND source_timestamp_ns>=? AND source_timestamp_ns<?""",args)
    expiries=conn.execute(f"""SELECT expiry,COUNT(*) AS joint_rows,
        COUNT(DISTINCT CASE WHEN option_type='CE' THEN strike END) AS ce_strikes,
        COUNT(DISTINCT CASE WHEN option_type='PE' THEN strike END) AS pe_strikes,
        COUNT(DISTINCT token) AS tokens
        FROM iv_option_observations WHERE underlying=? AND source_timestamp_ns>=?
          AND source_timestamp_ns<? AND {JOINT}
        GROUP BY expiry ORDER BY expiry LIMIT ?""",(*args,MAX_EXPIRY_ROWS+1)).fetchall()
    if len(expiries)>MAX_EXPIRY_ROWS:
        raise ValueError("expiry inventory bound exceeded")
    counts["by_expiry"]=[dict(r) for r in expiries]
    return counts


def _spot(conn,symbol,start,end):
    return _counts(conn,f"""SELECT COUNT(*) AS saved_rows,
        COALESCE(SUM(CASE WHEN {VALID_SPOT} THEN 1 ELSE 0 END),0) AS valid_rows,
        COUNT(DISTINCT CASE WHEN {VALID_SPOT} THEN source_timestamp_ns/{MINUTE} END) AS minute_buckets,
        MIN(CASE WHEN {VALID_SPOT} THEN source_timestamp_ns END) AS first_source_ns,
        MAX(CASE WHEN {VALID_SPOT} THEN source_timestamp_ns END) AS last_source_ns
        FROM iv_spot_observations WHERE underlying=?
          AND source_timestamp_ns>=? AND source_timestamp_ns<?""",(symbol,start,end))


def _alerts(conn,symbol,midnight,start,end,tomorrow):
    return _counts(conn,"""SELECT COUNT(*) AS saved_rows,
        COALESCE(SUM(CASE WHEN state='EARLY_ENTRY' AND observed_at_ns>=?
          AND observed_at_ns<? THEN 1 ELSE 0 END),0) AS regular_entry_rows,
        COALESCE(SUM(CASE WHEN state='CONFLICT' THEN 1 ELSE 0 END),0) AS conflict_rows,
        COALESCE(SUM(CASE WHEN observed_at_ns<? OR observed_at_ns>=? THEN 1 ELSE 0 END),0) AS outside_regular_rows
        FROM iv_early_entry_alert_events WHERE underlying=? AND observed_at_ns>=?
          AND observed_at_ns<?""",(start,end,start,end,symbol,midnight,tomorrow))


def audit_inventory(path,start_day,end_day):
    if (type(start_day) is not date or type(end_day) is not date
            or not 0<=(end_day-start_day).days<MAX_CALENDAR_DAYS):
        raise ValueError("invalid calendar range (maximum 400 inclusive days)")
    source=Path(path).resolve(strict=True)
    if not source.is_file():
        raise ValueError("expected closed SQLite backup file")
    _check_closed(source)
    before=_identity(source)
    daily=[]
    totals={symbol:Counter() for symbol in SYMBOLS}
    # One transaction across the range. Immutable is appropriate ONLY for a
    # closed, stable offline copy; callers must never pass a live DB path.
    with closing(sqlite3.connect(source.as_uri()+"?mode=ro&immutable=1",uri=True,timeout=1.0)) as conn:
        conn.row_factory=sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        tables={r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table,required in REQUIRED.items():
            if table not in tables:
                raise ValueError("missing IV evidence table: "+table)
            columns={r[1] for r in conn.execute("PRAGMA table_info("+table+")")}
            if not required<=columns:
                raise ValueError("missing IV evidence columns: "+table+": "+",".join(sorted(required-columns)))
        day=start_day
        while day<=end_day:
            midnight=_stamp(day,time())
            start=_stamp(day,time(9,15))
            end=_stamp(day,time(15,30))
            tomorrow=_stamp(day+timedelta(days=1),time())
            indices={}
            for symbol in SYMBOLS:
                option=_option(conn,symbol,start,end)
                spot=_spot(conn,symbol,start,end)
                alerts=_alerts(conn,symbol,midnight,start,end,tomorrow)
                joint=option["native_iv_oi_volume_rows"]>0
                observed=spot["valid_rows"]>0 and joint
                # Presence, not a "usable session" or completeness claim.
                state=("SPOT_AND_JOINT_OPTION_EVIDENCE_PRESENT" if observed else
                    "PARTIAL_SAVED_EVIDENCE" if option["saved_rows"] or spot["saved_rows"] or alerts["saved_rows"]
                    else "NO_SAVED_EVIDENCE")
                indices[symbol]={"state":state,"option":option,"spot":spot,"alerts":alerts}
                totals[symbol]["days_with_spot_and_joint_option_evidence"]+=int(observed)
                totals[symbol]["days_with_regular_entry_rows"]+=int(alerts["regular_entry_rows"]>0)
                totals[symbol]["days_without_saved_evidence"]+=int(state=="NO_SAVED_EVIDENCE")
                totals[symbol]["valid_spot_rows"]+=spot["valid_rows"]
                totals[symbol]["native_iv_oi_volume_rows"]+=option["native_iv_oi_volume_rows"]
                totals[symbol]["regular_entry_rows"]+=alerts["regular_entry_rows"]
            daily.append({"date":day.isoformat(),"weekday":day.weekday(),"indices":indices})
            day+=timedelta(days=1)
    _check_closed(source)
    if _identity(source)!=before:
        raise ValueError("backup changed during inventory")
    return {"contract":"iv-historical-coverage-inventory-v1","start":start_day.isoformat(),
            "end":end_day.isoformat(),"calendar_days":len(daily),"backup_bytes":before[2],
            "source":"CLOSED_SQLITE_BACKUP","source_authenticity_verified":False,
            "calendar_verified":False,"ordinary_session_window_ist":"09:15-15:30",
            "indices":{s:dict(v) for s,v in totals.items()},"daily":daily,
            "exact_evaluator_frame_parity":False,"training_ready":False,
            "minimum_training_coverage_certified":False,
            "limitations":["Calendar dates include weekends/holidays; no exchange calendar inferred",
                "Joint row presence does not establish synchronized chains, ATM rosters or complete sessions",
                "No futures positioning, chart availability, rejected candidates or evaluator-frame reconstruction",
                "Saved entry rows are not a verified alert delivery or outcome population"]}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sqlite-backup",required=True)
    parser.add_argument("--start",required=True,type=date.fromisoformat)
    parser.add_argument("--end",required=True,type=date.fromisoformat)
    args=parser.parse_args()
    print(json.dumps(audit_inventory(args.sqlite_backup,args.start,args.end),
                     sort_keys=True,allow_nan=False))


if __name__=="__main__":
    main()
