"""Read-only historical IV evidence audit from a consistent SQLite backup.

No application imports, production sessions, network or broker requests.
Saved observations cannot establish exact evaluator-frame/roster parity.
"""
from __future__ import annotations

import argparse
from collections import Counter
from contextlib import closing
from datetime import date, datetime, time
import json
from math import isfinite
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
NS = 1_000_000_000
SYMBOLS = ("NIFTY", "BANKNIFTY")
MAX_ALERTS = 2000
MAX_OUTCOME_ROWS = 1000
HORIZONS = (5, 15, 30)

# The production model deliberately excludes ambiguous legacy REST captures.
EXCHANGE = """(observation_kind='WS_QUOTE' OR
    (observation_kind IS NULL AND NOT
     (iv_source='ANGEL_ONE' AND source_timestamp_ns=sampled_at_ns
      AND oi_timestamp_ns IS NULL)))"""
NATIVE = """(iv_source='ANGEL_ONE' AND iv>0 AND iv<=500
    AND iv_timestamp_ns>0 AND iv_timestamp_ns<=sampled_at_ns)"""
OI = """(oi>=0 AND oi_timestamp_ns>0 AND oi_timestamp_ns<=sampled_at_ns)"""


def _bounds(day):
    def ns(t):
        return int(datetime.combine(day,t,IST).timestamp())*NS
    from datetime import timedelta
    tomorrow = int(datetime.combine(day+timedelta(days=1),time(),IST).timestamp())*NS
    return ns(time()), ns(time(9,15)), ns(time(15,30)), tomorrow


def _outcome(conn, alert, market_end):
    spot = alert["spot"]
    if (type(spot) not in (int,float) or not isfinite(spot) or spot<=0
            or alert["direction"] not in {"BULLISH","BEARISH"}):
        return {"quality":"INVALID_ALERT_REFERENCE","horizons":{}}
    if alert["observed_at_ns"] >= market_end:
        return {"quality":"AFTER_CLOSE","horizons":{}}
    # Delayed source events received after the alert are allowed, but only
    # strictly later source timestamps may contribute to outcome geometry.
    rows = conn.execute("""SELECT source_timestamp_ns,received_at_ns,price
        FROM iv_spot_observations WHERE underlying=? AND source_timestamp_ns>?
          AND source_timestamp_ns<? AND received_at_ns>? AND received_at_ns<?
        ORDER BY source_timestamp_ns LIMIT ?""",
        (alert["underlying"],alert["observed_at_ns"],market_end,
         alert["observed_at_ns"],market_end,MAX_OUTCOME_ROWS))
    count,mfe,mae=0,0.0,0.0
    result={}
    # Source-order outcome on persisted observations, NOT arrival-order or
    # option returns. Explicitly report incomplete coverage.
    for row in rows:
        price=row["price"]
        if (type(price) not in (int,float) or not isfinite(price) or price<=0
                or row["received_at_ns"]<row["source_timestamp_ns"]):
            continue
        count+=1
        move=(price-spot)*(1 if alert["direction"]=="BULLISH" else -1)
        mfe=max(mfe,move)
        mae=max(mae,-move)
        if count in HORIZONS:
            result[str(count)]={"move_points":round(move,6),"mfe_points":round(mfe,6),
                "mae_points":round(mae,6),"source_timestamp_ns":row["source_timestamp_ns"],
                "elapsed_seconds":(row["source_timestamp_ns"]-alert["observed_at_ns"])/NS}
        if count==HORIZONS[-1]:
            break
    return {"quality":"SAVED_SOURCE_ORDER_ONLY","observations":count,"horizons":result}


def audit_saved_session(path, day):
    """Require a preexisting consistent copy; open with SQLite mode=ro."""
    if type(day) is not date:
        raise ValueError("expected session date")
    source=Path(path).resolve(strict=True)
    if not source.is_file():
        raise ValueError("expected SQLite backup file")
    midnight,start,end,tomorrow=_bounds(day)
    with closing(sqlite3.connect(source.as_uri()+"?mode=ro",uri=True,timeout=1.0)) as conn:
        conn.row_factory=sqlite3.Row
        conn.execute("PRAGMA query_only=ON")
        conn.execute("BEGIN")
        tables={r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        required={"iv_option_observations","iv_spot_observations","iv_early_entry_alert_events"}
        if not required<=tables:
            raise ValueError("missing IV evidence tables: "+", ".join(sorted(required-tables)))
        option_cols={r[1] for r in conn.execute("PRAGMA table_info(iv_option_observations)")}
        if not {"observation_kind","iv_source","iv_timestamp_ns","oi_timestamp_ns"}<=option_cols:
            raise ValueError("missing observation provenance columns; no guessed backfill")
        report={"contract":"iv-saved-session-audit-v1","session_date":day.isoformat(),
                "coverage":"PERSISTED_OBSERVATIONS_AND_ALERTS_ONLY","exact_frame_parity":False,
                "live_accuracy_certified":False,"market_start_ns":start,"market_end_ns":end,
                "indices":{}}
        for symbol in SYMBOLS:
            options=dict(conn.execute(f"""SELECT COUNT(*) AS saved_rows,
                COALESCE(SUM(CASE WHEN {EXCHANGE} THEN 1 ELSE 0 END),0) AS exchange_rows,
                COALESCE(SUM(CASE WHEN {EXCHANGE} AND {NATIVE} THEN 1 ELSE 0 END),0) AS native_iv_rows,
                COALESCE(SUM(CASE WHEN {EXCHANGE} AND {OI} THEN 1 ELSE 0 END),0) AS valid_oi_rows,
                COALESCE(SUM(CASE WHEN {EXCHANGE} AND {NATIVE} AND {OI}
                    THEN 1 ELSE 0 END),0) AS native_iv_and_oi_rows,
                MIN(source_timestamp_ns) AS first_source_ns,
                MAX(source_timestamp_ns) AS last_source_ns
                FROM iv_option_observations WHERE underlying=?
                    AND source_timestamp_ns>=? AND source_timestamp_ns<?""",
                (symbol,start,end)).fetchone())
            options["by_expiry"]=[dict(r) for r in conn.execute(f"""SELECT expiry,
                COUNT(*) AS exchange_rows,COUNT(DISTINCT token) AS observed_tokens,
                COUNT(DISTINCT CASE WHEN {NATIVE} THEN token END) AS native_iv_tokens,
                COUNT(DISTINCT CASE WHEN {OI} THEN token END) AS oi_tokens
                FROM iv_option_observations WHERE underlying=? AND source_timestamp_ns>=?
                  AND source_timestamp_ns<? AND {EXCHANGE} GROUP BY expiry ORDER BY expiry""",
                (symbol,start,end))]
            spot=dict(conn.execute("""SELECT COUNT(*) AS saved_rows,
                MIN(source_timestamp_ns) AS first_source_ns,
                MAX(source_timestamp_ns) AS last_source_ns,
                COUNT(DISTINCT source_timestamp_ns/60000000000) AS observed_minute_buckets
                FROM iv_spot_observations WHERE underlying=? AND source_timestamp_ns>=?
                AND source_timestamp_ns<?""",(symbol,start,end)).fetchone())
            rows=conn.execute("""SELECT id,underlying,expiry,strategy,strike,direction,
                option_type,state,observed_at_ns,spot,delivery_status,reason
                FROM iv_early_entry_alert_events WHERE underlying=? AND observed_at_ns>=?
                AND observed_at_ns<? ORDER BY observed_at_ns,id LIMIT ?""",
                (symbol,midnight,tomorrow,MAX_ALERTS+1)).fetchall()
            if len(rows)>MAX_ALERTS:
                raise ValueError("alert bound exceeded; do not silently truncate")
            alerts=[]
            counts=Counter()
            for row in rows:
                alert=dict(row)
                stamp=alert["observed_at_ns"]
                alert["session_phase"]="PRE_OPEN" if stamp<start else "AFTER_CLOSE" if stamp>=end else "REGULAR"
                counts[alert["strategy"]+":"+alert["direction"]+":"+alert["delivery_status"]]+=1
                if alert["state"]=="CONFLICT":
                    alert["outcome"]={"quality":"CONFLICT_NOT_ENTRY","horizons":{}}
                elif alert["session_phase"]!="REGULAR":
                    alert["outcome"]={"quality":"OUTSIDE_REGULAR_SESSION","horizons":{}}
                else:
                    alert["outcome"]=_outcome(conn,alert,end)
                alerts.append(alert)
            report["indices"][symbol]={"option_coverage":options,"spot_coverage":spot,
                "saved_alert_count":len(alerts),"saved_alert_counts":dict(counts),
                "outside_regular_session_count":sum(a["session_phase"]!="REGULAR" for a in alerts),
                "alerts":alerts}
        return report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sqlite-backup",required=True)
    parser.add_argument("--session",required=True,type=date.fromisoformat)
    args=parser.parse_args()
    print(json.dumps(audit_saved_session(args.sqlite_backup,args.session),
                     sort_keys=True,allow_nan=False))


if __name__=="__main__":
    main()
