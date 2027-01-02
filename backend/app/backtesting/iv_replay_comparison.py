"""Detached revision-to-revision comparison of completed IV replay jobs.

No scanner/evaluator/DB/network dependency. Pins prove consistency of supplied
bytes, not a signed attestation or permission to deploy. Never use on a live host.
"""
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from datetime import date
from hashlib import sha256
import json
import os
from math import isfinite
from pathlib import Path
import re
import stat
from statistics import median

from app.backtesting.iv_replay_job import CONTRACT, MAX_LEDGER, MAX_ARTIFACT, digest, file_digest, semantic_signature
from app.backtesting.iv_full_day import bounds, detached_root
from app.backtesting.iv_publication_evidence import validate as validate_publication

NS=10**9
SYMBOLS=("NIFTY","BANKNIFTY")
STRATEGIES=("IV_VOLUME_MOMENTUM","OI_WALL_REJECTION")
DIRECTIONS=("BULLISH","BEARISH")
HORIZONS=(60,180,300,600,900)
MAX_EVENTS=20_000
MAX_EDGES=250_000
MAX_REPORT=MAX_ARTIFACT
SHA=re.compile(r"[0-9a-f]{40}")
HEX=re.compile(r"[0-9a-f]{64}")
PLAN_FIELDS={"contract","code_sha","runtime","session_date","input_mode","inputs",
             "ordered_input_names","symbols","allow_partial","move_bps","job_label","require_native_receipts"}
MATCH_FIELDS=("underlying","strategy","direction","expiry","strike")
CANDIDATE_FIELDS=(*MATCH_FIELDS,"option_type","decision_ns")
ARTIFACT_NAMES={"report.json","signals.csv","manifest.json"}
DECISIONS={"ACCEPTED","STORE_REJECTED","CONFLICT","PUBLICATION_BLOCKED","RANKED_OUT"}
MATCH_STATES={"BEFORE_CROSSING","AT_CROSSING","AFTER_CROSSING","NO_MATCHED_ALERT"}


def require(ok,message):
    if not ok:
        raise ValueError(message)


def finite(v):
    return type(v) in (int,float) and isfinite(v)


def num(v,field):
    require(finite(v),"invalid numeric evidence: "+field)
    return v


def int_nonnegative(v):
    return type(v) is int and v>=0


def valid_hex(v,pattern=HEX):
    return isinstance(v,str) and pattern.fullmatch(v) is not None


def valid_event_id(v):
    # Production SQLAlchemy event PK is a positive integer. Retain support
    # for explicit opaque strings in older/synthetic detached export evidence.
    # bool is not an int identity; never coerce int/string IDs to each other.
    return (type(v) is int and 0<v<2**63) or (type(v) is str and 0<len(v)<=256)


def identity(st):
    return (st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns)


def read_pinned(path,pin,limit):
    """Read exactly a detached file, without symlink/hardlink or silent truncation."""
    require(valid_hex(pin),"explicit SHA256 pin required")
    st=path.lstat()
    require(stat.S_ISREG(st.st_mode) and st.st_nlink==1 and 0<st.st_size<=limit,
            "unsafe or oversized detached evidence: "+path.name)
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW)
    with os.fdopen(fd,"rb") as f:
        require(identity(os.fstat(f.fileno()))==identity(st),"detached evidence changed before read")
        raw=f.read(limit+1)
        require(identity(os.fstat(f.fileno()))==identity(st),"detached evidence changed during read")
    require(len(raw)==st.st_size and len(raw)<=limit and identity(path.lstat())==identity(st)
            and sha256(raw).hexdigest()==pin,"detached evidence changed or SHA256 mismatch: "+path.name)
    return raw


def _strict_json(raw):
    def bad(value):
        raise ValueError("nonfinite JSON constant: "+value)
    def pairs(items):
        result={}
        for k,v in items:
            require(k not in result,"duplicate JSON evidence key: "+k)
            result[k]=v
        return result
    return json.loads(raw,parse_constant=bad,object_pairs_hook=pairs)


def pinned_record(path,pin):
    value=_strict_json(read_pinned(path,pin,MAX_LEDGER))
    require(isinstance(value,dict) and set(value)=={"payload","sha256"} and
            value["sha256"]==digest(value["payload"]),"invalid checksummed job record")
    return value["payload"]


def child(root,name,*,directory=False):
    require(isinstance(name,str) and Path(name).name==name and name not in ("",".",".."),
            "evidence item must be one detached child name")
    p=root/name
    require(p.resolve(strict=True)==p,"symlinked detached evidence forbidden")
    if directory:
        require(stat.S_ISDIR(p.lstat().st_mode),"detached result directory required")
    return p


def _validate_plan(plan):
    require(isinstance(plan,dict) and set(plan)==PLAN_FIELDS and plan["contract"]==CONTRACT,
            "unsupported replay plan contract or new/unrecognized policy")
    require(valid_hex(plan["code_sha"],SHA),"invalid plan code revision")
    require(date.fromisoformat(plan["session_date"]).isoformat()==plan["session_date"],"invalid replay session")
    require(plan["input_mode"] in ("RECONSTRUCTED_SAMPLER_ROWS","VERIFIED_EVALUATOR_TAPE"),"unsupported input mode")
    require(plan["symbols"] in (["NIFTY"],["BANKNIFTY"],list(SYMBOLS)),"unsupported index scope")
    inputs=plan["inputs"]; order=plan["ordered_input_names"]
    require(isinstance(inputs,dict) and 1<=len(inputs)<=3 and isinstance(order,list)
            and len(order)==len(inputs) and set(order)==set(inputs)
            and all(isinstance(k,str) and Path(k).name==k and k not in ("",".","..") and valid_hex(v)
                    for k,v in inputs.items()),"invalid pinned input plan")
    require(type(plan["allow_partial"]) is bool and type(plan["require_native_receipts"]) is bool,
            "invalid replay coverage policy")
    require(plan["move_bps"] is None or (finite(plan["move_bps"]) and 0<plan["move_bps"]<=1000),
            "invalid replay move barrier")
    require(isinstance(plan["job_label"],str) and len(plan["job_label"])<=32,"invalid run label")
    runtime=plan["runtime"]
    require(isinstance(runtime,dict) and set(runtime)=={"python","installed_packages_sha256"}
            and isinstance(runtime["python"],str) and runtime["python"] and
            valid_hex(runtime["installed_packages_sha256"]),"invalid replay runtime signature")


def _prefix(prefix):
    require(isinstance(prefix,dict) and set(prefix)=={"frames","sha256"} and
            type(prefix["frames"]) is int and 0<prefix["frames"]<=50_000 and valid_hex(prefix["sha256"]),
            "incomplete evaluator prefix")


def load_completed(result,state_path,*,manifest_pin,state_pin):
    """Verify completed ledger, result manifest, exact report and CSV bytes.

    Only compact evidence needed by comparison is returned so two complete
    high-volume intelligence reports need not be retained in memory.
    """
    require(result.resolve(strict=True)==result and stat.S_ISDIR(result.lstat().st_mode),
            "unsafe detached result directory")
    names=set()
    for p in result.iterdir():
        names.add(p.name)
        require(len(names)<=len(ARTIFACT_NAMES),"unexpected replay result artifacts")
    require(names==ARTIFACT_NAMES,"incomplete or unexpected replay result artifacts")
    state=pinned_record(state_path,state_pin)
    manifest=pinned_record(result/"manifest.json",manifest_pin)
    plan=state["plan"]
    _validate_plan(plan)
    job_id=digest(plan)
    prefix=state["prefix"]
    _prefix(prefix)
    require(state["phase"]=="COMPLETE" and state["job_id"]==job_id and
            type(state["attempt"]) is int and state["attempt"]>=1,"replay job is not complete")
    require(manifest["job_id"]==manifest["plan_sha256"]==job_id and manifest["prefix"]==prefix
            and valid_hex(manifest["semantic_sha256"]),"manifest does not match completed job")
    artifacts=manifest["artifacts"]
    require(isinstance(artifacts,dict) and set(artifacts)=={"report.json","signals.csv"} and
            all(isinstance(v,dict) and set(v)=={"bytes","sha256"} and type(v["bytes"]) is int and
                0<v["bytes"]<=MAX_ARTIFACT and valid_hex(v["sha256"]) for v in artifacts.values()),
            "invalid artifact manifest")
    require(file_digest(result/"signals.csv")==artifacts["signals.csv"],"signal CSV integrity mismatch")
    raw=read_pinned(result/"report.json",artifacts["report.json"]["sha256"],MAX_REPORT)
    require(len(raw)==artifacts["report.json"]["bytes"],"report byte length mismatch")
    report=_strict_json(raw)
    del raw
    return compact_completed(report,plan,prefix,manifest,state,pins={"manifest_sha256":manifest_pin,"state_sha256":state_pin})


def _alert_key(r):
    require(r["underlying"] in SYMBOLS and r["strategy"] in STRATEGIES and r["direction"] in DIRECTIONS
            and date.fromisoformat(r["expiry"]).isoformat()==r["expiry"] and finite(r["strike"]) and r["strike"]>0,
            "invalid replay alert identity")
    return tuple(r[k] for k in MATCH_FIELDS)


def _observed(report,signals_by_id):
    rows=report["elapsed_outcomes"]
    require(isinstance(rows,list) and len(rows)==len(signals_by_id),"accepted outcome count mismatch")
    result={}
    for row in rows:
        eid=row["event_id"]; require(valid_event_id(eid),"invalid accepted outcome event ID")
        signal=signals_by_id.get(eid)
        require(signal is not None and eid not in result and all(row[k]==signal[k] for k in
                ("underlying","strategy","direction","decision_ns")),"accepted outcome identity mismatch")
        ref=row["reference_spot"]; source=row["reference_source_ns"]
        require((ref is None and source is None) or (finite(ref) and ref>0 and type(source) is int
                and 0<source<=signal["decision_ns"]),"invalid evaluation reference")
        horizons=row["horizons_seconds"]
        require(set(horizons)=={str(h) for h in HORIZONS},"incompatible accepted outcome horizons")
        reduced={}
        for h in HORIZONS:
            outcome=horizons[str(h)]
            if outcome["status"]=="CENSORED":
                require(isinstance(outcome["reason"],str) and outcome["reason"],"missing outcome censor reason")
                reduced[str(h)]={"status":"CENSORED","reason":outcome["reason"]}
            else:
                require(outcome["status"]=="OBSERVED" and finite(ref) and ref>0 and
                        type(outcome["endpoint_ns"]) is int and
                        signal["decision_ns"]+h*NS<=outcome["endpoint_ns"]<=signal["decision_ns"]+(h+5)*NS,
                        "invalid observed outcome endpoint/reference")
                move=num(outcome["move_points"],"move_points")
                mfe=num(outcome["mfe_points"],"mfe_points")
                mae=num(outcome["mae_points"],"mae_points")
                require(mfe>=0 and mae>=0 and mfe>=move and mae>=-move,"inconsistent observed MFE/MAE")
                reduced[str(h)]={"status":"OBSERVED","endpoint_ns":outcome["endpoint_ns"],
                    "directional_bps":move*10_000/ref,"mfe_bps":mfe*10_000/ref,"mae_bps":mae*10_000/ref}
        result[eid]={"reference_spot":ref,"reference_source_ns":source,"horizons":reduced}
    return result


def _candidate_projection(report,signals_by_id,symbols):
    intelligence=report.get("signal_intelligence")
    if intelligence is None:
        return None
    require(intelligence["contract"]=="iv-advanced-signal-intelligence-v1","unsupported intelligence contract")
    data=report["evaluation"]["qualified_setup_research"]
    require(data["population"]=="QUALIFIED_CANDIDATES_BEFORE_PUBLICATION"
            and data["condition_failed_candidates_included"] is False,"unexpected candidate population")
    rows=data["rows"]
    require(len(rows)<=MAX_EVENTS and len(rows)==intelligence["qualified_candidate_count"],"candidate count mismatch")
    result={}; accepted=set(); decisions=Counter()
    for n,r in enumerate(rows,1):
        key=(*_alert_key(r),r["option_type"],r["decision_ns"])
        require(r["candidate_id"]==n and key not in result and r["option_type"] in ("CE","PE") and
                type(r["decision_ns"]) is int and r["decision_ns"]>0 and r["underlying"] in symbols
                and r["decision"] in DECISIONS,"duplicate or invalid candidate identity")
        # Candidate diagnostics can include out-of-session offered tape frames.
        # Accepted publications must still correspond to a regular-session alert.
        eid=r["accepted_event_id"]; reason=r["decision_reason"]
        if r["decision"]=="ACCEPTED":
            require(valid_event_id(eid),"invalid candidate accepted event ID")
            sig=signals_by_id.get(eid)
            require(sig is not None and eid not in accepted and reason is None and
                    _alert_key(sig)==key[:5] and sig["decision_ns"]==r["decision_ns"],
                    "candidate accepted-event identity mismatch")
            accepted.add(eid)
        else:
            require(eid is None and isinstance(reason,str) and reason,"invalid nonaccepted candidate")
        decisions[r["decision"]]+=1
        result[key]={"candidate_id":n,"decision":r["decision"],"reason":reason}
    require(accepted==set(signals_by_id) and dict(decisions)==data["decisions"],"candidate disposition reconciliation failed")
    return result


def compact_completed(report,plan,prefix,manifest,state,*,pins):
    """Validate report-to-plan provenance and project out ephemeral IDs/timing."""
    job_id=digest(plan)
    job=report["replay_job"]
    require(job["job_id"]==report["run_id"]==job_id and job["attempt"]==state["attempt"]
            and job["evaluated_input_prefix"]==prefix and job["scanner_state_restored"] is False,
            "report does not describe completed job")
    require(all(report[k]==plan[k] for k in ("session_date","input_mode","code_sha","inputs"))
            and report["status"] in ("PARTIAL_REPLAY","VERIFIED_EVALUATOR_INPUT_REPLAY")
            and (report["input_mode"]!="RECONSTRUCTED_SAMPLER_ROWS" or report["status"]=="PARTIAL_REPLAY")
            and report["runtime_parity"] is False and report["live_accuracy_certified"] is False
            and type(report["telegram_sent"]) is int and report["telegram_sent"]==0
            and type(report["live_orders"]) is int and report["live_orders"]==0
            and report["automatic_execution"] is False,"report scope or live-side-effect evidence mismatch")
    if report["coverage_errors"]:
        require(plan["allow_partial"],"incomplete coverage without explicit partial research")
    semantic=report["reproducibility"]
    contract=semantic["contract"]
    require(contract in ("iv-semantic-projection-v2","iv-semantic-projection-v3")
            and ((contract=="iv-semantic-projection-v3")==("signal_intelligence" in report))
            and semantic["sha256"]==manifest["semantic_sha256"]==semantic_signature(report)["sha256"],
            "unsupported or mismatched semantic report digest")
    evaluation=report["evaluation"]
    require(evaluation["contract"]=="iv-alert-decision-replay-v1" and evaluation["performance"]["frames"]==prefix["frames"]
            and type(evaluation["telegram_sent"]) is int and evaluation["telegram_sent"]==0 and evaluation["private_outbox_rows"]==len(report["signals"]),
            "evaluator frame/alert accounting mismatch")
    symbols=plan["symbols"]; start,end=bounds(date.fromisoformat(plan["session_date"]))
    rows=report["signals"]
    require(isinstance(rows,list) and len(rows)<=MAX_EVENTS,"accepted alert bound exceeded")
    by_id={}; seen=set()
    for row in rows:
        key=_alert_key(row); eid=row["id"]; ts=row["decision_ns"]
        require(valid_event_id(eid) and eid not in by_id and (key,ts) not in seen
                and row["underlying"] in symbols and type(ts) is int and start<=ts<end
                and type(row["observed_at_ns"]) is int and 0<row["observed_at_ns"]<=ts,
                "duplicate or invalid accepted replay event")
        by_id[eid]=row; seen.add((key,ts))
    require(all(valid_event_id(r["id"]) for r in evaluation["events"]),"invalid accepted evaluator event ID")
    eids={r["id"] for r in evaluation["events"]}
    require(len(eids)==len(evaluation["events"]) and eids==set(by_id),"accepted evaluator event identity mismatch")
    for r in evaluation["events"]:
        own=by_id[r["id"]]
        require(_alert_key(r)==_alert_key(own) and r["observed_at_ns"]==own["observed_at_ns"],
                "accepted evaluator event values mismatch")
        require(("publication_evidence" in r)==("publication_evidence" in own)
                and r.get("publication_evidence")==own.get("publication_evidence"),
                "accepted evaluator publication evidence mismatch")
    observed=_observed(report,by_id)
    compact=[]
    for eid,row in by_id.items():
        compact.append({**{k:row[k] for k in MATCH_FIELDS},"event_id":eid,"decision_ns":row["decision_ns"],
                        "observed_at_ns":row["observed_at_ns"],"outcome":observed[eid],
                        "publication":validate_publication(row["publication_evidence"],row)
                            if "publication_evidence" in row else None,
                        "spot":row.get("spot")})
    candidates=_candidate_projection(report,by_id,symbols)
    inventory=report.get("independent_session_moves")
    require((inventory is None)==(plan["move_bps"] is None),"move inventory does not match declared policy")
    if inventory is not None:
        require(inventory["contract"]=="iv-independent-session-crossings-v1" and
                inventory["barrier_bps"]==plan["move_bps"] and set(inventory["indices"])==set(symbols),
                "incompatible crossing inventory")
    # Semantic contract v2 is accepted-only comparison; candidate-level
    # transitions require intelligence v3 on both sides.
    return {"plan":plan,"job_id":job_id,"prefix":prefix,"pins":pins,"semantic_contract":contract,
            "coverage_digest":digest({"coverage":report["coverage"],"errors":report["coverage_errors"],
                                      "status":report["status"],"native_receipts":report["native_receipt_verification"]}),
            "coverage_errors":report["coverage_errors"],"status":report["status"],"alerts":compact,
            "candidates":candidates,"inventory":inventory,
            "offline_evaluation_timing":{k:evaluation["performance"].get(k) for k in
                 ("evaluation_wall_ms_p50","evaluation_wall_ms_p95","evaluation_wall_ms_max","replay_process_cpu_ms")}}


def match_alerts(baseline,candidate,tolerance_seconds):
    """Sparse maximum-cardinality monotone matching, then exact-clock priority.

    Per exact contract, prefer maximum pair count, then more exact clocks,
    then minimum total absolute shift. A Fenwick tree stores the optimal
    increasing chain of eligible pairs. Ties use first encountered chain.
    Fail closed if the explicitly selected tolerance creates excessive edges.
    """
    require(type(tolerance_seconds) is int and 0<=tolerance_seconds<=600,
            "explicit match tolerance must be integer seconds in [0,600]")
    tol=tolerance_seconds*NS
    group_a=defaultdict(list);group_b=defaultdict(list)
    for i,r in enumerate(baseline): group_a[_alert_key(r)].append(i)
    for j,r in enumerate(candidate): group_b[_alert_key(r)].append(j)
    pairs=[];edges=0
    for key in sorted(set(group_a)&set(group_b)):
        a=sorted(group_a[key],key=lambda i:baseline[i]["decision_ns"])
        b=sorted(group_b[key],key=lambda j:candidate[j]["decision_ns"])
        times=[candidate[j]["decision_ns"] for j in b]
        # State tuple: (matched count, exact count, negative shift cost,
        # predecessor state, original baseline index, original candidate index).
        states=[(0,0,0,0,-1,-1)]
        tree=[0]*(len(b)+1)
        def better(left,right):
            return left if states[left][:3]>states[right][:3] else right if states[right][:3]>states[left][:3] else min(left,right)
        def query(k):
            best=0
            while k:
                best=better(best,tree[k]);k-=k&-k
            return best
        def update(k,node):
            while k<len(tree):
                tree[k]=better(tree[k],node);k+=k&-k
        for i in a:
            stamp=baseline[i]["decision_ns"]
            lo=bisect_left(times,stamp-tol);hi=bisect_right(times,stamp+tol)
            edges+=hi-lo
            require(edges<=MAX_EDGES,"alert matching edge budget exceeded; choose a narrower explicit tolerance")
            pending=[]
            for pos in range(lo,hi):
                prev=query(pos) # only strictly earlier candidate indices
                n,exact,cost=states[prev][:3]; shift=abs(times[pos]-stamp)
                states.append((n+1,exact+int(shift==0),cost-shift,prev,i,b[pos]))
                pending.append((pos+1,len(states)-1))
            # Updating only after this baseline row prevents reuse of it.
            for pos,node in pending: update(pos,node)
        node=query(len(b))
        while node:
            _,_,_,prev,i,j=states[node]
            pairs.append((i,j));node=prev
    pairs.sort(key=lambda pair:(baseline[pair[0]]["decision_ns"],_alert_key(baseline[pair[0]])))
    used_a={i for i,_ in pairs};used_b={j for _,j in pairs}
    require(len(used_a)==len(used_b)==len(pairs),"alert match reused an event")
    return pairs,[i for i in range(len(baseline)) if i not in used_a],[j for j in range(len(candidate)) if j not in used_b],edges


def _alert_ref(r):
    return {k:r[k] for k in (*MATCH_FIELDS,"event_id","decision_ns","observed_at_ns")}


def _compare_alerts(a,b,tolerance_seconds):
    pairs,removed,added,edges=match_alerts(a,b,tolerance_seconds)
    counts=Counter(matched=0,unchanged_clock=0,earlier=0,later=0,baseline_only=0,candidate_only=0)
    groups=defaultdict(Counter); records=[]; values=defaultdict(list)
    stat_fields=("directional_bps","mfe_bps","mae_bps")
    def empty_coverage():
        return {str(h):Counter(common_observed=0,baseline_only_observed=0,candidate_only_observed=0,both_censored=0)
                for h in HORIZONS}
    coverage=empty_coverage()
    group_coverage=defaultdict(empty_coverage);group_values=defaultdict(list)
    def group(r):
        return ":".join(r[k] for k in ("underlying","strategy","direction"))
    for i,j in pairs:
        left,right=a[i],b[j]
        shift=right["decision_ns"]-left["decision_ns"]
        label="unchanged_clock" if shift==0 else "earlier" if shift<0 else "later"
        counts["matched"]+=1;counts[label]+=1
        name=group(left);g=groups[name];g["matched"]+=1;g[label]+=1
        outcomes={}
        for h in HORIZONS:
            key=str(h)
            x,y=left["outcome"]["horizons"][key],right["outcome"]["horizons"][key]
            xok=x["status"]=="OBSERVED";yok=y["status"]=="OBSERVED"
            status="common_observed" if xok and yok else "baseline_only_observed" if xok else "candidate_only_observed" if yok else "both_censored"
            coverage[key][status]+=1;group_coverage[name][key][status]+=1
            if shift==0:
                # Identical input, clock and evaluation spot should have identical
                # independent price evidence. Do not call a changed reporting
                # algorithm an improved strategy at an unchanged decision.
                require(left["outcome"]["reference_spot"]==right["outcome"]["reference_spot"] and
                        left["outcome"]["reference_source_ns"]==right["outcome"]["reference_source_ns"] and
                        x==y,"independent outcome discrepancy at identical alert clock")
            if xok and yok:
                delta={k:y[k]-x[k] for k in stat_fields}
                sample=tuple(delta[k] for k in stat_fields)
                values[key].append(sample);group_values[(name,key)].append(sample)
                outcomes[key]={"status":"COMMON_OBSERVED","baseline":x,"candidate":y,
                               "candidate_minus_baseline":{k:round(v,8) for k,v in delta.items()}}
            else:
                outcomes[key]={"status":status.upper(),"baseline":x,"candidate":y}
        records.append({"baseline":_alert_ref(left),"candidate":_alert_ref(right),
                        "match_status":label.upper(),"decision_shift_seconds":shift/NS,"outcomes":outcomes})
    for i in removed:
        counts["baseline_only"]+=1;groups[group(a[i])]["baseline_only"]+=1
    for j in added:
        counts["candidate_only"]+=1;groups[group(b[j])]["candidate_only"]+=1
    def summarize(c,v):
        c["median_directional_delta_bps"]=median(x[0] for x in v) if v else None
        c["median_mfe_delta_bps"]=median(x[1] for x in v) if v else None
        c["median_mae_delta_bps"]=median(x[2] for x in v) if v else None
        c["directional_improved_pairs"]=sum(x[0]>0 for x in v)
        c["directional_worsened_pairs"]=sum(x[0]<0 for x in v)
        c["directional_unchanged_pairs"]=sum(x[0]==0 for x in v)
    for h,c in coverage.items():
        summarize(c,values[h])
    for name in groups:
        for h,c in group_coverage[name].items():
            summarize(c,group_values[(name,h)])
    require(counts["matched"]+counts["baseline_only"]==len(a) and
            counts["matched"]+counts["candidate_only"]==len(b),"alert comparison accounting mismatch")
    return {"match_policy":"EXACT_CONTRACT_MONOTONE_MAX_PAIRS_THEN_MAX_EXACT_CLOCKS_THEN_MIN_ABSOLUTE_SHIFT",
            "tolerance_seconds":tolerance_seconds,"eligible_pair_edges":edges,
            "counts":dict(counts),"groups":{k:dict(v) for k,v in sorted(groups.items())},
            "baseline_alerts":len(a),"candidate_alerts":len(b),"matched":records,
            "baseline_only":[_alert_ref(a[i]) for i in removed],
            "candidate_only":[_alert_ref(b[j]) for j in added],
            "paired_horizon_outcomes":coverage,"paired_outcomes_by_index_strategy_direction":dict(group_coverage),
            "baseline_only_is_not_proven_missed_market_signal":True,"option_pnl":False}


def _compare_candidates(a,b):
    if a is None or b is None:
        return {"status":"UNAVAILABLE_BOTH_INTELLIGENCE_V3_REQUIRED"}
    transitions=Counter();reasons_changed=0;records=[];groups=defaultdict(Counter)
    for key in sorted(set(a)|set(b),key=lambda k:(k[-1],k[:-1])):
        x,y=a.get(key),b.get(key)
        before=x["decision"] if x is not None else "NOT_QUALIFIED_IN_OFFERED_FRAME"
        after=y["decision"] if y is not None else "NOT_QUALIFIED_IN_OFFERED_FRAME"
        transition=before+"->"+after
        transitions[transition]+=1;groups[":".join(key[:3])][transition]+=1
        reason_changed=x is not None and y is not None and x["reason"]!=y["reason"]
        reasons_changed+=reason_changed
        if before!=after or reason_changed:
            records.append({**dict(zip(CANDIDATE_FIELDS,key)),"baseline":x,"candidate":y,
                            "disposition_transition":transition,"reason_changed":reason_changed})
    return {"status":"COMPARED_EXACT_OFFERED_FRAME_AND_CONTRACT","baseline_candidates":len(a),
            "candidate_candidates":len(b),"disposition_transitions":dict(transitions),
            "groups":{k:dict(v) for k,v in sorted(groups.items())},"reason_changed_count":reasons_changed,
            "changed_candidates":records,"missing_qualified_candidate_is_not_a_condition_failed_signal":True}


def _crossing_source(inventory,symbol,width):
    w=inventory["indices"][symbol][width]
    # Preserve independent population, not alert-matching counts.
    evidence={k:w[k] for k in ("windows","covered","censored","no_crossing","crossings","censored_reasons")}
    require(all(int_nonnegative(evidence[k]) for k in ("windows","covered","censored","no_crossing","crossings"))
            and evidence["windows"]==evidence["covered"]+evidence["censored"]
            and evidence["no_crossing"]<=evidence["covered"] and evidence["crossings"]<=2*evidence["covered"]
            and isinstance(evidence["censored_reasons"],dict)
            and all(int_nonnegative(v) for v in evidence["censored_reasons"].values())
            and sum(evidence["censored_reasons"].values())==evidence["censored"],
            "invalid independent crossing coverage counts")
    independent=("underlying","direction","window_start_ns","window_end_ns","anchor_source_ns",
                 "anchor_spot","crossing_source_ns","crossing_spot","crossing_bps")
    rows={}; statuses=Counter()
    for r in w["moves"]:
        require(r["underlying"]==symbol and r["direction"] in DIRECTIONS and
                r["matching_status"] in MATCH_STATES and
                all(type(r[k]) is int for k in ("window_start_ns","window_end_ns","anchor_source_ns","crossing_source_ns"))
                and r["window_end_ns"]-r["window_start_ns"]==int(width)*NS
                and r["window_start_ns"]<=r["anchor_source_ns"]<r["crossing_source_ns"]<r["window_end_ns"]
                and finite(r["anchor_spot"]) and r["anchor_spot"]>0
                and finite(r["crossing_spot"]) and r["crossing_spot"]>0
                and finite(r["crossing_bps"]) and (r["crossing_bps"]>0 if r["direction"]=="BULLISH" else r["crossing_bps"]<0),
                "invalid crossing record")
        statuses[r["matching_status"].lower()]+=1
        key=(r["window_start_ns"],r["direction"])
        require(key not in rows,"ambiguous independent crossing identity")
        rows[key]=({k:r[k] for k in independent},r)
    require(len(rows)==evidence["crossings"] and all(w[k]==statuses[k] for k in
            ("before_crossing","at_crossing","after_crossing","no_matched_alert")),"crossing count mismatch")
    return evidence,rows


def _crossing_match(row,alerts_by_id):
    status=row["matching_status"]; eid=row["matched_event_id"]; decision=row["decision_ns"]
    lead=row["lead_seconds_to_crossing"]; earliest=row["earliest_prior_lead_seconds"]
    if status=="NO_MATCHED_ALERT":
        require(eid is None and decision is None and lead is None and earliest is None and row["strategy"] is None,
                "unmatched crossing has alert")
    else:
        require(valid_event_id(eid),"invalid crossing event ID")
        alert=alerts_by_id.get(eid)
        require(alert is not None and alert["underlying"]==row["underlying"] and
                alert["direction"]==row["direction"] and alert["strategy"]==row["strategy"] and
                alert["decision_ns"]==decision and lead==(row["crossing_source_ns"]-decision)/NS,
                "crossing alert reference mismatch")
        require((status=="BEFORE_CROSSING" and 0<lead<=600 and finite(earliest) and lead<=earliest<=600)
                or (status=="AT_CROSSING" and lead==0 and earliest is None)
                or (status=="AFTER_CROSSING" and lead<0 and decision<row["window_end_ns"] and earliest is None),"invalid observed crossing lead")
    return {"status":status,"lead_seconds":lead,"earliest_prior_lead_seconds":earliest,
            "event_id":eid,"strategy":row["strategy"]}


def _compare_crossings(a,b,alerts_a,alerts_b,symbols):
    if a is None and b is None:
        return {"status":"UNAVAILABLE_NO_EXPLICIT_RESEARCH_BARRIER"}
    require(a is not None and b is not None and
            {k:v for k,v in a.items() if k!="indices"}=={k:v for k,v in b.items() if k!="indices"},
            "independent crossing policy differs")
    aid={r["event_id"]:r for r in alerts_a};bid={r["event_id"]:r for r in alerts_b}
    overall=Counter(lost_prior_crossings=0,gained_prior_crossings=0,lost_latest_5_to_10m_crossings=0,
                    gained_latest_5_to_10m_crossings=0,lost_earliest_5_to_10m_crossings=0,
                    gained_earliest_5_to_10m_crossings=0)
    indices={}
    for s in symbols:
        require(set(a["indices"][s])==set(b["indices"][s])=={"300","600"},"crossing window policy differs")
        windows={}
        for w in ("300","600"):
            ev_a,rows_a=_crossing_source(a,s,w);ev_b,rows_b=_crossing_source(b,s,w)
            require(ev_a==ev_b and set(rows_a)==set(rows_b),"independent crossing population/coverage differs")
            transitions=Counter();changes=[];counts=Counter()
            for key in sorted(rows_a):
                immutable,x=rows_a[key]; other,y=rows_b[key]
                require(immutable==other,"independent crossing source evidence differs")
                left,right=_crossing_match(x,aid),_crossing_match(y,bid)
                before=left["status"]=="BEFORE_CROSSING";after=right["status"]=="BEFORE_CROSSING"
                transitions[left["status"]+"->"+right["status"]]+=1
                counts["lost_prior_crossings"]+=before and not after
                counts["gained_prior_crossings"]+=after and not before
                for field,label in (("lead_seconds","latest"),("earliest_prior_lead_seconds","earliest")):
                    l=left[field];r=right[field]
                    was=l is not None and 300<=l<=600;now=r is not None and 300<=r<=600
                    counts["lost_"+label+"_5_to_10m_crossings"]+=was and not now
                    counts["gained_"+label+"_5_to_10m_crossings"]+=now and not was
                delay=right["lead_seconds"]-left["lead_seconds"] if left["lead_seconds"] is not None and right["lead_seconds"] is not None else None
                changes.append({**immutable,"baseline":left,"candidate":right,"candidate_minus_baseline_lead_seconds":delay})
            overall.update(counts)
            windows[w]={"independent_coverage":ev_a,"matching_transitions":dict(transitions),
                         "changes":changes,"findings":{k:counts[k] for k in overall}}
        indices[s]=windows
    return {"status":"COMPARED_IDENTICAL_OBSERVED_CROSSING_POPULATION","counts":dict(overall),
            "indices":indices,"crossing_windows_across_horizons_are_not_independent":True,"true_market_recall_certified":False}


def compare(baseline,candidate,*,tolerance_seconds):
    """No comparing apples to oranges: same inputs AND exact offered prefix."""
    a,b=baseline,candidate
    require(a["job_id"]!=b["job_id"],"comparison requires distinct completed jobs")
    pa,pb=a["plan"],b["plan"]
    matching_fields=PLAN_FIELDS-{"code_sha","job_label"}
    mismatched=[k for k in sorted(matching_fields) if pa[k]!=pb[k]]
    require(not mismatched,"incompatible replay plans: "+", ".join(mismatched))
    require(a["prefix"]==b["prefix"],"EVALUATOR_FRAME_DIVERGENCE: exact offered frame sequence differs")
    require(a["coverage_digest"]==b["coverage_digest"],"historical coverage or receipt evidence differs")
    alerts=_compare_alerts(a["alerts"],b["alerts"],tolerance_seconds)
    candidates=_compare_candidates(a["candidates"],b["candidates"])
    crossings=_compare_crossings(a["inventory"],b["inventory"],a["alerts"],b["alerts"],pa["symbols"])
    findings={"baseline_only_alerts":alerts["counts"]["baseline_only"],
              "candidate_only_alerts":alerts["counts"]["candidate_only"],
              "later_matched_alerts":alerts["counts"]["later"],"earlier_matched_alerts":alerts["counts"]["earlier"],
              "lost_prior_crossing_windows":crossings.get("counts",{}).get("lost_prior_crossings"),
              "lost_latest_5_to_10m_crossing_windows":crossings.get("counts",{}).get("lost_latest_5_to_10m_crossings"),
              "lost_earliest_5_to_10m_crossing_windows":crossings.get("counts",{}).get("lost_earliest_5_to_10m_crossings"),
              "paired_5m_median_directional_delta_bps":alerts["paired_horizon_outcomes"]["300"]["median_directional_delta_bps"],
              "paired_10m_median_directional_delta_bps":alerts["paired_horizon_outcomes"]["600"]["median_directional_delta_bps"]}
    return {"contract":"iv-detached-revision-comparison-v1","status":"COMPARABLE_FOR_MANUAL_REVIEW",
            "session_date":pa["session_date"],"input_mode":pa["input_mode"],"symbols":pa["symbols"],
            "baseline":{"job_id":a["job_id"],"code_sha":pa["code_sha"],"pins":a["pins"],"semantic_contract":a["semantic_contract"]},
            "candidate":{"job_id":b["job_id"],"code_sha":pb["code_sha"],"pins":b["pins"],"semantic_contract":b["semantic_contract"]},
            "same_revision_repeat":pa["code_sha"]==pb["code_sha"],"exact_evaluator_input_prefix":a["prefix"],
            "same_runtime_signature":True,"coverage_status":a["status"],"coverage_errors":a["coverage_errors"],
            "alerts":alerts,"candidate_transitions":candidates,"crossing_transitions":crossings,
            "observed_regression_review_findings":findings,
            "offline_evaluation_timing":{"baseline":a["offline_evaluation_timing"],"candidate":b["offline_evaluation_timing"],
                                         "comparable_host_resources_proven":False,"production_latency_measured":False},
            "threshold_policy_status":"NOT_CONFIGURED_MANUAL_REVIEW",
            "signed_origin_authenticated":False,"live_accuracy_certified":False,"production_certified":False,
            "authorizes_replay_orders_or_deployment":False,"automatic_execution":False}


POLICY_FIELDS={
    "max_baseline_only_alerts","max_later_matched_alerts","max_later_shift_seconds",
    "max_lost_prior_crossing_windows","max_lost_latest_5_to_10m_crossing_windows",
    "max_lost_earliest_5_to_10m_crossing_windows","min_common_observed_pairs_per_5m_10m",
    "max_paired_median_directional_drop_bps",
}


def review_policy(comparison,policy):
    """Optional explicit research limits, never a production release gate."""
    require(isinstance(policy,dict) and set(policy)==POLICY_FIELDS|{"contract"} and
            policy["contract"]=="iv-comparison-review-policy-v1","unsupported comparison policy")
    require(any(policy[k] is not None for k in POLICY_FIELDS),"comparison policy has no enabled limits")
    for k in POLICY_FIELDS:
        value=policy[k]
        if value is None: continue
        require(finite(value) and value>=0 and
                (k=="max_paired_median_directional_drop_bps" or type(value) is int),
                "invalid explicit comparison limit: "+k)
    findings=comparison["observed_regression_review_findings"]
    gates=[]
    def gate(key,actual,*,minimum=False):
        limit=policy[key]
        if limit is None:
            status="DISABLED_BY_EXPLICIT_POLICY"
        elif actual is None:
            status="INSUFFICIENT_EVIDENCE"
        else:
            status="PASS" if (actual>=limit if minimum else actual<=limit) else "FAIL"
        gates.append({"check":key,"actual":actual,"limit":limit,"status":status})
    for k,metric in (
        ("max_baseline_only_alerts","baseline_only_alerts"),
        ("max_later_matched_alerts","later_matched_alerts"),
        ("max_lost_prior_crossing_windows","lost_prior_crossing_windows"),
        ("max_lost_latest_5_to_10m_crossing_windows","lost_latest_5_to_10m_crossing_windows"),
        ("max_lost_earliest_5_to_10m_crossing_windows","lost_earliest_5_to_10m_crossing_windows")):
        gate(k,findings[metric])
    latest=max([0,*[r["decision_shift_seconds"] for r in comparison["alerts"]["matched"]]])
    gate("max_later_shift_seconds",latest)
    group_horizons=comparison["alerts"]["paired_outcomes_by_index_strategy_direction"]
    common=min((horizons[h]["common_observed"] for horizons in group_horizons.values() for h in ("300","600")),default=0)
    gate("min_common_observed_pairs_per_5m_10m",common,minimum=True)
    medians=[horizons[h]["median_directional_delta_bps"] for horizons in group_horizons.values() for h in ("300","600")]
    worst=None if not medians or any(v is None for v in medians) else max(0,-min(medians))
    gate("max_paired_median_directional_drop_bps",worst)
    statuses={g["status"] for g in gates}
    result=("COMPARISON_LIMIT_VIOLATION" if "FAIL" in statuses else
            "INSUFFICIENT_EVIDENCE" if "INSUFFICIENT_EVIDENCE" in statuses else
            "WITHIN_EXPLICIT_RESEARCH_LIMITS")
    return {"status":result,"checks":gates,"production_certified":False,"automatic_deployment_authorized":False}
