"""Manual comparison of copied production publication evidence and sealed replay.

Never opens a live database or invokes an evaluator. The production schema
records candidate observed time, NOT actual engine evaluation or delivery time.
"""
from collections import Counter, defaultdict
from contextlib import ExitStack
from datetime import date
from hashlib import sha256
import re

from app.backtesting import iv_full_day as full
from app.backtesting import iv_replay_comparison as cmp
from app.backtesting.iv_archive_readiness import Budget, root_path, pin, open_db
from app.backtesting.iv_publication_evidence import IDENTITY, VALUES, projection
from app.backtesting.iv_replay_job import canonical
from app.backtesting.iv_tape_readiness import decode_tape_frame
from app.backtesting.iv_tape_verification import verified_tape, MAX_BYTES

CONTRACT="iv-original-publication-review-v1"
EVENT_TABLE="iv_early_entry_alert_events"
OUTBOX_TABLE="iv_early_entry_notification_outbox"
EVENT_COLUMNS=("id",*IDENTITY,*VALUES,"delivery_status")
OUTBOX_COLUMNS=("id","event_id","channel","status","payload_json")
STATES={"EARLY_ENTRY","INVALIDATED","EXPIRED","CONFLICT"}
MAX_PAYLOAD=256*1024


def require_table(db,table,columns):
    row=db.execute("SELECT type,sql FROM sqlite_master WHERE name=?",(table,)).fetchone()
    cmp.require(row is not None and row[0]=="table" and re.match(r"^CREATE\s+TABLE\s+",row[1] or "",re.I),
                "missing original publication table: "+table)
    full.require_columns(db,table,columns)


def original_rows(path, plan, budget):
    start,end=full.bounds(date.fromisoformat(plan["session_date"]))
    symbols=plan["symbols"]
    marks=",".join("?" for _ in symbols)
    seen=set()
    observed=[]
    missing=[]
    conflicts=[]
    lifecycle=Counter()
    delivery=Counter()
    with ExitStack() as stack:
        db=open_db(stack,path,budget)
        require_table(db,EVENT_TABLE,EVENT_COLUMNS)
        require_table(db,OUTBOX_TABLE,OUTBOX_COLUMNS)
        # Do not silently overlook dangling notifications, or assume an
        # unlinked/mutated event is an original accepted publication.
        orphan=db.execute("SELECT 1 FROM "+OUTBOX_TABLE+" o LEFT JOIN "+EVENT_TABLE+" e ON e.id=o.event_id WHERE e.id IS NULL LIMIT 1").fetchone()
        cmp.require(orphan is None,"detached outbox contains orphan event references")
        sql=("SELECT "+",".join("e."+k for k in EVENT_COLUMNS)+
             ",o.id AS notification_id,o.channel AS notification_channel,o.status AS notification_status,o.payload_json AS notification_payload "
             "FROM "+EVENT_TABLE+" e LEFT JOIN "+OUTBOX_TABLE+" o ON o.event_id=e.id "
             "WHERE e.underlying IN ("+marks+") AND e.observed_at_ns>=? AND e.observed_at_ns<? "
             "ORDER BY e.observed_at_ns,e.id LIMIT ?")
        for n,r in enumerate(db.execute(sql,(*symbols,start,end,cmp.MAX_EVENTS+1)),1):
            budget.check()
            cmp.require(n<=cmp.MAX_EVENTS,"original alert row budget exceeded")
            row=dict(r);eid=row["id"]
            cmp.require(type(eid) is int and cmp.valid_event_id(eid) and eid not in seen,
                        "duplicate or invalid original alert/outbox identity")
            seen.add(eid)
            cmp._alert_key(row)
            cmp.require(row["state"] in STATES and row["option_type"] in ("CE","PE")
                        and type(row["observed_at_ns"]) is int and start<=row["observed_at_ns"]<end,
                        "invalid stored alert lifecycle/clock")
            lifecycle[row["state"]]+=1
            ref={k:row[k] for k in IDENTITY}
            ref.update(event_id=eid,option_type=row["option_type"],current_state=row["state"])
            if row["notification_id"] is None:
                (conflicts if row["state"]=="CONFLICT" else missing).append(ref)
                continue
            cmp.require(type(row["notification_id"]) is int and row["notification_id"]>0
                        and row["notification_channel"]=="TELEGRAM"
                        and isinstance(row["notification_status"],str) and 0<len(row["notification_status"])<=24,
                        "invalid original Telegram outbox record")
            raw=row["notification_payload"]
            cmp.require(isinstance(raw,str) and len(raw.encode("utf-8"))<=MAX_PAYLOAD,
                        "original notification payload byte bound")
            payload=cmp._strict_json(raw)
            cmp.require(isinstance(payload,dict) and type(payload.get("event_id")) is int and payload["event_id"]==eid,
                        "original notification payload ID mismatch")
            p=projection(payload)
            # State and reason can change after publication. Compare immutable
            # columns to the outbox; when still active, state/reason must agree.
            cmp.require(all(p[k]==row[k] for k in (*IDENTITY,"option_type","spot","premium","iv_change_points","volume_ratio"))
                        and (row["state"]!="EARLY_ENTRY" or row["reason"]==p["reason"]),
                        "original event and outbox publication differ")
            delivery[row["notification_status"]]+=1
            observed.append({**ref,"publication":p,
                             "persisted_outbox_status":row["notification_status"]})
    # An outbox status is a stored workflow state, not delivery receipt proof.
    return observed, {"scoped_event_rows":len(seen),"outbox_backed_publications":len(observed),
                      "current_lifecycle_counts":dict(lifecycle),"persisted_outbox_status_counts":dict(delivery),
                      "nonconflict_rows_without_outbox":missing,"conflict_rows_without_outbox":conflicts,
                      "snapshot_completeness_proven":False,"delivery_receipts_verified":False}


def tape_link(root, plan, prefix, alerts, budget):
    if plan["input_mode"]!="VERIFIED_EVALUATOR_TAPE":
        return {"status":"RECONSTRUCTED_ROWS_NOT_ORIGINAL_EVALUATOR_TAPE","selected_prefix_verified":False}
    names=plan["ordered_input_names"]
    cmp.require(len(names)==2 and names[1]==names[0]+".seal.json","invalid sealed tape plan names")
    tape,ti,_=pin(root,names[0],plan["inputs"][names[0]],budget,MAX_BYTES)
    seal,si,_=pin(root,names[1],plan["inputs"][names[1]],budget,8192)
    h=sha256()
    count=0
    wanted={(r["underlying"],r["expiry"],r["decision_ns"]) for r in alerts}
    found=set()
    def decode(frame):
        budget.check()
        return decode_tape_frame(frame)
    with verified_tape(tape,decode) as (stream,evidence):
        cmp.require(evidence["session_date"]==plan["session_date"],"sealed tape session mismatch")
        for frame in stream:
            if frame["underlying"] not in plan["symbols"]:
                continue
            h.update(canonical(frame));h.update(b"\n");count+=1
            key=(frame["underlying"],frame["expiry"],frame["now_ns"])
            if key in wanted:
                found.add(key)
    cmp.require({"frames":count,"sha256":h.hexdigest()}==prefix,"replay evaluated prefix differs from pinned original tape")
    cmp.require(found==wanted,"replay accepted event missing exact offered evaluator frame")
    cmp.require(full.safe_path(root,names[0])==tape and full.identity(tape)==ti
                and full.safe_path(root,names[1])==seal and full.identity(seal)==si,"sealed tape changed during review")
    return {"status":"EXACT_SELECTED_OFFERED_PREFIX_VERIFIED","selected_prefix_verified":True,
            "selected_frames":count,"prefix_sha256":h.hexdigest(),"generation":evidence["generation"],
            "replay_alert_evaluator_frames_verified":len(found),
            "production_alert_to_evaluator_frame_identity_proven":False}


def compare_publications(original, replay, inventory, *, tolerance_seconds):
    # Match observed-at clocks, not replay decision time. Preserve decision time
    # for review and don't equate it to a production clock that wasn't recorded.
    cmp.require(type(tolerance_seconds) is int and 0<=tolerance_seconds<=600,"invalid explicit observed clock tolerance")
    present=[r.get("publication") is not None for r in replay]
    cmp.require(all(present) or not any(present),"mixed replay publication evidence contract")
    detailed=bool(replay) and all(present)
    left=[{**r,"decision_ns":r["observed_at_ns"]} for r in original]
    right=[{**r,"replay_decision_ns":r["decision_ns"],"decision_ns":r["observed_at_ns"]} for r in replay]
    # Preserve CE/PE identity in new evidence; legacy results can only match
    # contract/strike/direction/strategy and must remain limited evidence.
    parts=("CE","PE") if detailed else (None,)
    paired=[]
    used_l=set();used_r=set()
    edges=0
    for side in parts:
        a=[i for i,r in enumerate(left) if side is None or r["publication"]["option_type"]==side]
        b=[i for i,r in enumerate(right) if side is None or r["publication"]["option_type"]==side]
        pairs,_,_,n=cmp.match_alerts([left[i] for i in a],[right[i] for i in b],tolerance_seconds)
        edges+=n
        cmp.require(edges<=cmp.MAX_EDGES,"publication match edge budget exceeded")
        for i,j in pairs:
            paired.append((a[i],b[j]));used_l.add(a[i]);used_r.add(b[j])
    counts=Counter(matched=0,exact_observed_clock=0,shifted_observed_clock=0,
                   exact_publication=0,changed_publication_fields=0,legacy_unverified_fields=0,
                   original_only=0,replay_only=0)
    groups=defaultdict(Counter);matches=[]
    def group(r): return ":".join(r[k] for k in ("underlying","strategy","direction"))
    def ref(r,production):
        item={k:r[k] for k in (*IDENTITY,"event_id")}
        item["option_type"]=r["publication"]["option_type"] if r.get("publication") else None
        if production:
            item.update(current_state=r["current_state"],persisted_outbox_status=r["persisted_outbox_status"])
        else:
            item["replay_decision_ns"]=r["replay_decision_ns"]
        return item
    for i,j in sorted(paired,key=lambda x:(left[x[0]]["observed_at_ns"],left[x[0]]["event_id"])):
        a,b=left[i],right[j]
        shift=b["observed_at_ns"]-a["observed_at_ns"]
        category="exact_observed_clock" if shift==0 else "shifted_observed_clock"
        g=groups[group(a)]
        counts["matched"]+=1;counts[category]+=1;g["matched"]+=1;g[category]+=1
        changes=[]
        if detailed:
            changes=[k for k in VALUES if a["publication"][k]!=b["publication"][k]]
            if changes:
                counts["changed_publication_fields"]+=1;g["changed_publication_fields"]+=1
            elif shift==0:
                counts["exact_publication"]+=1;g["exact_publication"]+=1
        else:
            counts["legacy_unverified_fields"]+=1;g["legacy_unverified_fields"]+=1
        matches.append({"original":ref(a,True),"replay":ref(b,False),"observed_clock_shift_seconds":shift/full.NS,
                        "publication_fields_compared":detailed,"changed_fields":changes if detailed else None,
                        "field_differences":{k:{"original":a["publication"][k],"replay":b["publication"][k]} for k in changes}})
    lost=[ref(r,True) for i,r in enumerate(left) if i not in used_l]
    added=[ref(r,False) for i,r in enumerate(right) if i not in used_r]
    counts["original_only"]=len(lost);counts["replay_only"]=len(added)
    for r in lost: groups[group(r)]["original_only"]+=1
    for r in added: groups[group(r)]["replay_only"]+=1
    cmp.require(counts["matched"]+len(lost)==len(original) and counts["matched"]+len(added)==len(replay),
                "publication match accounting mismatch")
    incomplete=bool(inventory["nonconflict_rows_without_outbox"] or inventory["conflict_rows_without_outbox"])
    status=("PUBLICATION_DIFFERENCES" if lost or added or counts["shifted_observed_clock"] or counts["changed_publication_fields"]
            else "INSUFFICIENT_ORIGINAL_OR_REPLAY_PUBLICATION_EVIDENCE" if incomplete or not detailed
            else "SUPPLIED_PUBLICATIONS_AGREE")
    return {"status":status,"scope":"OUTBOX_BACKED_ORIGINAL_ACCEPTED_VS_SEALED_REPLAY_ACCEPTED",
            "original_clock":"STORED_CANDIDATE_OBSERVED_AT_NS_NOT_EVALUATOR_OR_DELIVERY_TIME",
            "match_policy":"EXACT_CONTRACT_AND_OPTION_SIDE" if detailed else "LEGACY_CONTRACT_ONLY_OPTION_SIDE_UNVERIFIED",
            "match_tolerance_seconds":tolerance_seconds,"eligible_pair_edges":edges,
            "counts":dict(counts),"groups":{k:dict(v) for k,v in sorted(groups.items())},
            "matched":matches,"original_only":lost,"replay_only":added,
            "original_snapshot_has_unlinked_rows":incomplete,"zero_alerts_is_not_parity_proof":True,
            "original_only_is_not_proven_missed_market_signal":True,"replay_only_is_not_proven_false_signal":True}


def review(root, *, alert_db, alert_db_sha256, replay_result, replay_state, manifest_sha256,
           state_sha256, tolerance_seconds):
    root=root_path(root)
    budget=Budget()
    db,ident,_=pin(root,alert_db,alert_db_sha256,budget)
    result=cmp.child(root,replay_result,directory=True)
    state=cmp.child(root,replay_state)
    completed=cmp.load_completed(result,state,manifest_pin=manifest_sha256,state_pin=state_sha256)
    budget.check()
    original,inventory=original_rows(db,completed["plan"],budget)
    link=tape_link(root,completed["plan"],completed["prefix"],completed["alerts"],budget)
    comparison=compare_publications(original,completed["alerts"],inventory,tolerance_seconds=tolerance_seconds)
    start,end=full.bounds(date.fromisoformat(completed["plan"]["session_date"]))
    comparison["replay_observed_clocks_outside_original_window"]=sum(
        not start<=r["observed_at_ns"]<end for r in completed["alerts"])
    cmp.require(full.safe_path(root,alert_db)==db and full.identity(db)==ident,"original alert snapshot changed during review")
    budget.check()
    return {"contract":CONTRACT,"status":comparison["status"],"session_date":completed["plan"]["session_date"],
            "symbols":completed["plan"]["symbols"],"replay_job_id":completed["job_id"],"replay_code_sha":completed["plan"]["code_sha"],
            "original_db_sha256":alert_db_sha256,"replay_pins":completed["pins"],"input_mode":completed["plan"]["input_mode"],
            "replay_coverage_errors":completed["coverage_errors"],"original_inventory":inventory,"tape_link":link,
            "comparison":comparison,"original_production_code_verified":False,"original_input_origin_authenticated":False,
            "full_runtime_parity":False,"production_certified":False,"original_candidate_dispositions_verified":False,
            "original_initial_state_verified":False,"replay_executed":False,"telegram_sent":0,"live_orders":0,
            "authorizes_replay_orders_or_deployment":False}
