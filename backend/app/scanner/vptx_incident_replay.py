"""Read-only pre-admission journal incident reconstruction, not live parity."""
import argparse
from collections import Counter, defaultdict, deque
from datetime import datetime
import json
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

from app.scanner.vptx_combined_research import (POLICY as COMBINED_POLICY, CombinedScanner,
    combined_candidates, bounded_calibration)
from app.scanner.vptx_arbitration_research import arbitrate, record_decision, assert_accounting
from app.scanner.vptx_episode_research import EpisodeGate
from app.scanner.vptx_actual_outcomes import OutcomeStudy, HORIZONS
from app.scanner.vptx_early_entry import early_candidates
from app.scanner.vptx_adaptive_research import POLICIES, research_candidates
from app.scanner.vptx_arrival_recovery import _compact_payload
from app.scanner.vptx_quote_research import POLICY, quote_armed_entry_reason, volume_provenance
from app.scanner.vptx_retest_research import POLICY as RETEST_POLICY, RetestScanner, frozen_retest
from app.scanner.vptx_live_worker import (
    LiveScanner, classify_interval, observation_key, timestamp, valid_latest, quote_valid, MIN_TICKS,
)

IST = ZoneInfo("Asia/Kolkata")
MAX_ROWS = 50000
NAMES = ("baseline", "spread_cap", *POLICIES, "spread_cap_gradual", RETEST_POLICY, COMBINED_POLICY)


def candidates(ticks, name):
    if name==COMBINED_POLICY:
        return combined_candidates(ticks)
    if name in ("baseline",RETEST_POLICY):
        return early_candidates(ticks)
    if name == "spread_cap":
        return early_candidates(ticks, calibrator=bounded_calibration)
    if name == "spread_cap_gradual":
        return research_candidates(ticks,"gradual_exhaustion",calibrator=bounded_calibration)
    return research_candidates(ticks,name)


def replay(rows, symbol, start_ns, end_ns, names=NAMES):
    scanners = {n:CombinedScanner() if n==COMBINED_POLICY else RetestScanner() if n==RETEST_POLICY else LiveScanner() for n in names}
    if POLICY in scanners:
        scanners[POLICY]._armed_entry_reason = quote_armed_entry_reason
    stats = {n:Counter() for n in names}
    unified = {n:OutcomeStudy() for n in names}
    episode_studies={n:OutcomeStudy() for n in names}
    episode_gates={n:EpisodeGate() for n in names}
    decisions = {n:Counter() for n in names}
    buckets = {n:defaultdict(Counter) for n in names}
    entries = {n:[] for n in names}
    pending = {n:[] for n in names}
    ticks = deque(maxlen=179)
    prev = None
    key = None
    epoch = None
    quality = Counter()
    for row in rows:
        k = observation_key(row)
        if not valid_latest(row):
            quality["invalid_price_or_identity"] += 1
            continue
        if key is not None and k <= key:
            quality["duplicate_or_nonforward_identity"] += 1
            continue
        key = k
        stamp = timestamp(row)
        source = row["timestamp_ns"]
        if source >= end_ns:
            # Do not break: exchange time can regress relative to canonical time.
            quality["outside_source_end"] += 1
            continue
        if epoch != (row["key"],row.get("session")):
            for n, s in scanners.items():
                stats[n]["censored_epoch"] += len(pending[n])
                for item in pending[n]:
                    item["entry"]["outcome"] = "censored_epoch"
                    stats[n][item["entry"]["direction"]+":censored_epoch"] += 1
                pending[n].clear()
                s.reset(symbol)
                unified[n].censor(symbol,"CONTRACT_OR_SESSION_CHANGED")
                episode_studies[n].censor(symbol,"CONTRACT_OR_SESSION_CHANGED")
                episode_gates[n].reset(symbol,"CONTRACT_OR_SESSION_CHANGED")
            ticks.clear()
            prev = None
            epoch = row["key"],row.get("session")
            quality["epochs"] += 1
        if prev is not None:
            ticks.append(classify_interval(prev,row))
        prev = row
        in_window = start_ns <= source < end_ns
        quality["incident_rows" if in_window else "warmup_rows"] += 1
        if in_window and ticks:
            quality["volume:"+volume_provenance(ticks[-1])] += 1
        if len(ticks) < MIN_TICKS:
            continue
        minute = datetime.fromtimestamp(stamp/1000,IST).strftime("%H:%M")
        bucket = minute[:3]+str(int(minute[3:])//5*5).zfill(2)
        for name,scanner in scanners.items():
            count = stats[name]
            active = []
            for item in pending[name]:
                item["samples"] += 1
                side = item["side"]
                change = side*(row["price"]-item["price"])
                result = ("invalidation_first" if change<=-item["risk"] else
                          "target_first" if change>=item["risk"] else
                          "no_touch_64" if item["samples"]>=64 else None)
                if result:
                    count[result] += 1
                    count[item["entry"]["direction"]+":"+result] += 1
                    item["entry"]["outcome"] = result
                else:
                    active.append(item)
            pending[name] = active
            event_entries=[]
            for c in candidates(list(ticks),name):
                before = scanner.states.get(symbol,{}).get((c["pattern"],c["direction"]),{})
                out = scanner._lifecycle(symbol,c,stamp,stamp,event_key=str(k),
                                         transition=True,entry_evidence=quote_valid(row),notify=False)
                if not in_window:
                    continue
                d = c["direction"]
                b = buckets[name][bucket]
                count[d+":evaluations"] += 1
                b[d+":evaluations"] += 1
                for blocker in c["arm_blockers"]:
                    count[d+":block:"+blocker] += 1
                    b[d+":block:"+blocker] += 1
                corridor=c.get("calibration",{}).get("corridor_research")
                if corridor:
                    count[d+":corridor:"+corridor["status"]] += 1
                if c["control_shift"]:
                    b[d+":control_transfer"] += 1
                if c["setup_ready"]:
                    b[d+":setup_ready"] += 1
                if out.get("retest_diagnostic"):
                    count[d+":retest:"+out["retest_diagnostic"]] += 1
                state = out["status"]
                if state == before.get("status") or state not in {"ARMED","TRIGGERED","MISSED","INVALIDATED"}:
                    continue
                count[d+":"+state] += 1
                b[d+":"+state] += 1
                frozen=((out.get("anchor") or {}).get("calibration") or {}).get("corridor_research")
                if frozen and frozen["status"]=="EXTENDED_PREARM":
                    count[d+":extended_corridor:"+state] += 1
                retest=frozen_retest(out)
                if retest:
                    count[d+":retest_anchor:"+state] += 1
                if state != "TRIGGERED":
                    reason = out.get("lifecycle_reason")
                    if reason:
                        count[d+":reason:"+reason] += 1
                    continue
                event_entries.append({"direction":d,"pattern":c["pattern"],
                    "reference_price":out["entry_price"],"invalidation_price":out["invalidation_price"],
                    "entry_limit":out["entry_limit"],"route":out.get("lifecycle_reason") or "BASELINE_ARMED"})
                side = 1 if d=="BUY" else -1
                risk = side*(row["price"]-out["invalidation_price"])
                item = {"source_IST":datetime.fromtimestamp(stamp/1000,IST).isoformat(),
                        "direction":d,"pattern":c["pattern"],"price":row["price"],
                        "invalidation":out["invalidation_price"],"no_chase":out["entry_limit"],
                        "route":out.get("lifecycle_reason") or "BASELINE_ARMED",
                        "frozen_corridor":frozen,"frozen_retest":retest,
                        "outcome":"censored_end"}
                if risk<=0:
                    count["invalid_geometry"] += 1
                    item["outcome"]="invalid_geometry"
                else:
                    pending[name].append({"price":row["price"],"side":side,"risk":risk,
                                          "samples":0,"entry":item})
                if len(entries[name])<100:
                    entries[name].append(item)
            if in_window:
                decision=arbitrate(event_entries,row["price"])
                record_decision(decisions[name],decision)
                selected=decision["selected"]
                unified[name].observe(symbol,stamp,row["price"],[selected] if selected else [],[])
                admitted=episode_gates[name].observe(symbol,k,stamp,row["price"],selected)
                episode_studies[name].observe(symbol,stamp,row["price"],[admitted] if admitted else [],[])
    group_reports={}
    episode_reports={}
    for n in names:
        assert_accounting(decisions[n])
        report=unified[n].report()
        for h in HORIZONS:
            if sum(c["entries"] for c in report["cohorts"] if c["horizon"]==h)!=decisions[n]["selected_entries"]:
                raise ValueError("unified outcome accounting mismatch")
        group_reports[n]={"counts":dict(decisions[n]),"cohorts":report["cohorts"],
                          "quality":report["quality"],"cross_event_overlap_resolved":False}
        ec=episode_gates[n].report()
        es=episode_studies[n].report()
        if ec["event_selected"]!=decisions[n]["selected_entries"]:
            raise ValueError("episode/event accounting mismatch")
        for h in HORIZONS:
            if sum(c["entries"] for c in es["cohorts"] if c["horizon"]==h)!=ec["admitted"]:
                raise ValueError("episode outcome accounting mismatch")
        episode_reports[n]={"counts":ec,"cohorts":es["cohorts"],"quality":es["quality"],
                            "production_alert_policy_changed":False}
        stats[n]["censored_end"] += len(pending[n])
        for item in pending[n]:
            stats[n][item["entry"]["direction"]+":censored_end"] += 1
    return {"quality":dict(quality),"market_acceptance":{"status":"NOT_CERTIFIED",
                "blockers":["PRE_ADMISSION_JOURNAL_NOT_ACCEPTED_PARITY"]+
                  (["NO_INCIDENT_ROWS"] if not quality["incident_rows"] else [])+
                  (["NO_EVALUATIONS"] if not any(c.get("BUY:evaluations",0)+c.get("SELL:evaluations",0) for c in stats.values()) else [])},
            "policies":{n:{"counts":dict(stats[n]),
             "five_minute":{b:dict(c) for b,c in sorted(buckets[n].items())},
             "first_100_entries":entries[n],"unified_arbitration":group_reports[n],
             "structural_episode_study":episode_reports[n]} for n in names},
            "accepted_arrival_parity":False,"advanced_direct_enabled":False,
            "combined_spot_context_enabled":False,
            "baseline_definition":"consolidated corrected default (adverse excursion + bounded spread)",
            "spread_cap_policy_is_baseline_alias":True,
            "spread_cap_gradual_uses_corrected_default":True,
            "external_notifications_sent":False,"orders_enabled":False}


def read_rows(path, instrument, start_ns, end_ns):
    db=sqlite3.connect(Path(path).resolve().as_uri()+"?mode=ro",uri=True,timeout=1)
    try:
        db.execute("PRAGMA query_only=ON")
        # Bounded read; explicit index-friendly instrument and time range.
        sql="""SELECT timestamp_ns,payload_json FROM data_catalog
               WHERE source='shared-index-runner' AND instrument=? AND timeframe='tick'"""
        warm=db.execute(sql+" AND timestamp_ns<? ORDER BY timestamp_ns DESC,sequence DESC LIMIT 180",
                        (instrument,start_ns)).fetchall()
        body=db.execute(sql+" AND timestamp_ns>=? AND timestamp_ns<? ORDER BY timestamp_ns,sequence LIMIT ?",
                        (instrument,start_ns,end_ns,MAX_ROWS+1)).fetchall()
        if len(body)>MAX_ROWS:
            raise ValueError("incident row cap exceeded; narrow interval")
        rows=[_compact_payload(instrument,stamp,json.loads(raw)) for stamp,raw in warm+body]
        return sorted(rows,key=observation_key)
    finally:
        db.close()


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("journal",type=Path)
    parser.add_argument("--instrument",required=True)
    parser.add_argument("--symbol",choices=("BANKNIFTY","NIFTY"),required=True)
    parser.add_argument("--start",required=True,help="ISO local IST")
    parser.add_argument("--end",required=True,help="ISO local IST")
    parser.add_argument("--policies",nargs="+",choices=NAMES,default=list(NAMES))
    args=parser.parse_args()
    def ns(s):
        dt=datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt=dt.replace(tzinfo=IST)
        return int(dt.timestamp()*1e9)
    start,end=ns(args.start),ns(args.end)
    if not 0<end-start<=2*3600*10**9:
        parser.error("use a positive incident interval of at most two hours")
    rows=read_rows(args.journal,args.instrument,start,end)
    if not any(start<=r["timestamp_ns"]<end for r in rows):
        parser.error("no incident observations in requested source interval; historical data missing or expired")
    result=replay(rows,args.symbol,start,end,tuple(dict.fromkeys(args.policies)))
    print(json.dumps({"journal_rows":len(rows),"instrument":args.instrument,**result},allow_nan=False))


if __name__=="__main__":
    main()
