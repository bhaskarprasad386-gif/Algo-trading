"""Manual date-specific planning of a detached IV backtest, never execution.

Only the operator supplies date, index, explicit input role and policy. This
revalidates selected bytes, not an untrusted catalog result. The actual
qualified worker must independently recheck host, boot, limits and inputs.
"""
from contextlib import ExitStack
from datetime import date
from pathlib import Path
from math import isfinite
import re

from app.backtesting import iv_archive_readiness as archive
from app.backtesting import iv_full_day as full
from app.backtesting import iv_replay_comparison as cmp
from app.backtesting import iv_replay_job as job
from app.backtesting.iv_replay_qualification import MAX_RECORD
from app.backtesting.iv_replay_release import validate_worker_record
from app.backtesting.iv_replay_receipts import MAX_BUNDLE_BYTES
from app.backtesting.iv_tape_readiness import audit_tape
from app.backtesting.iv_tape_verification import MAX_BYTES as MAX_TAPE_BYTES

CONTRACT="iv-manual-session-preflight-plan-v1"
ROLE_FIELDS=("iv_db","futures_db","native_receipts_db")
SCHEMAS={"iv_db":("option","spot"),"futures_db":("future",),"native_receipts_db":("receipts",)}


def single_name(name):
    return isinstance(name,str) and name not in ("",".","..") and Path(name).name==name


def manifest(root,name,sha,budget):
    path,ident,raw=archive.pin(root,name,sha,budget,64*1024,read=True)
    doc=cmp._strict_json(raw)
    cmp.require(isinstance(doc,dict) and set(doc)=={"contract","files","sets"}
                and doc["contract"]=="iv-archive-readiness-manifest-v1"
                and isinstance(doc["files"],list) and 1<=len(doc["files"])<=archive.MAX_FILES
                and isinstance(doc["sets"],list) and len(doc["sets"])<=archive.MAX_FILES,
                "invalid archive manifest envelope")
    files={}
    for row in doc["files"]:
        cmp.require(isinstance(row,dict) and set(row)=={"kind","name","sha256"}
                    and row["kind"] in ("SQLITE","SEALED_TAPE","TAPE_SEAL")
                    and single_name(row["name"]) and row["name"]!=name
                    and row["name"] not in files and cmp.valid_hex(row["sha256"]),
                    "invalid or duplicate archive manifest entry")
        files[row["name"]]=row
    sets={}
    for row in doc["sets"]:
        cmp.require(isinstance(row,dict) and set(row)=={"id",*ROLE_FIELDS}
                    and isinstance(row["id"],str) and re.fullmatch(r"[a-zA-Z0-9_-]{1,64}",row["id"])
                    and row["id"] not in sets,"invalid explicit archive set")
        chosen=[row[k] for k in ROLE_FIELDS if row[k] is not None]
        cmp.require(all(isinstance(v,str) and v in files and files[v]["kind"]=="SQLITE" for v in chosen)
                    and len(chosen)==len(set(chosen)),"invalid or repeated archive set roles")
        sets[row["id"]]={k:row[k] for k in ROLE_FIELDS}
    return path,ident,files,sets


def prepare(root, *, manifest_name, manifest_sha256, session_date, index, expected_code_sha,
            set_id=None, tape=None, qualification=None, qualification_sha256=None,
            allow_partial=False, require_native_receipts=False, move_bps=None):
    cmp.require(isinstance(session_date,str) and date.fromisoformat(session_date).isoformat()==session_date,
                "explicit canonical session date required")
    day=date.fromisoformat(session_date)
    cmp.require(index in (*full.SYMBOLS,"BOTH"),"NIFTY/BANKNIFTY only")
    symbols=full.SYMBOLS if index=="BOTH" else (index,)
    cmp.require(cmp.valid_hex(expected_code_sha,cmp.SHA),"explicit expected worker revision required")
    cmp.require(type(allow_partial) is bool and type(require_native_receipts) is bool,
                "explicit policy booleans required")
    cmp.require(move_bps is None or (type(move_bps) in (int,float) and isfinite(move_bps) and 0<move_bps<=1000),
                "invalid explicit research move barrier")
    # The real worker CLI parses --move-bps as float; exact job digest must
    # match its JSON plan even when a direct caller provides an integer.
    if move_bps is not None:
        move_bps=float(move_bps)
    cmp.require(bool(set_id)!=bool(tape),"choose exactly one explicit archive set or sealed tape")
    cmp.require(bool(qualification)==bool(qualification_sha256),"qualification file and pin required together")
    root=archive.root_path(root)
    budget=archive.Budget()
    mp,mi,files,sets=manifest(root,manifest_name,manifest_sha256,budget)
    paths={}; identities={}; pins={}; total=0
    def add(name,kind,limit=full.MAX_BYTES):
        nonlocal total
        cmp.require(name in files and files[name]["kind"]==kind,"selected input not explicitly pinned with correct role")
        remaining=archive.MAX_TOTAL_BYTES-total
        path,ident,_=archive.pin(root,name,files[name]["sha256"],budget,min(limit,remaining))
        total+=ident[2]
        paths[name]=path; identities[name]=ident; pins[name]=files[name]["sha256"]
    errors=[]; fatal=[]
    if tape:
        cmp.require(single_name(tape) and tape in files,"unknown selected tape")
        cmp.require(not require_native_receipts,"sealed tape contract cannot establish native receipt verification")
        add(tape,"SEALED_TAPE",MAX_TAPE_BYTES)
        seal=tape+".seal.json"
        add(seal,"TAPE_SEAL",8192)
        observed=audit_tape(paths[tape],budget=budget)
        cmp.require(observed["seal_evidence"]["session_date"]==session_date,
                    "selected tape session differs from explicitly requested date")
        for s in symbols:
            row=observed["indices"][s]
            gaps=row["missing_full_coverage_flags"]
            errors.extend(s+": incomplete offered tape "+flag+" coverage" for flag in gaps)
            d=row["diagnostics"]
            if d["native_pair_with_causal_spot_frames"]==0:
                fatal.append(s+": no causal spot and native CE/PE pair in a LIVE offered frame")
            for kind in ("expiry_before_session_frames","regressed_spot_frames","conflicting_latest_spot_frames"):
                if d[kind]:
                    fatal.append(s+": inconsistent offered tape "+kind)
        mode="VERIFIED_EVALUATOR_TAPE"
        source_args=["--tape="+tape,"--tape-sha256="+pins[tape],"--seal-sha256="+pins[seal]]
        selector={"tape":tape}
    else:
        cmp.require(isinstance(set_id,str) and set_id in sets,"unknown explicit archive set")
        roles=sets[set_id]
        cmp.require(roles["iv_db"] is not None,"selected archive set has no IV observation database")
        for role in ROLE_FIELDS:
            name=roles[role]
            if name is None:
                continue
            add(name,"SQLITE",MAX_BUNDLE_BYTES if role=="native_receipts_db" else full.MAX_BYTES)
            with ExitStack() as stack:
                db=archive.open_db(stack,paths[name],budget)
                schemas=archive.schemas(db)
                cmp.require(all(schemas[k]=="PRESENT" for k in SCHEMAS[role]),
                            "selected archive missing required schema: "+role)
        observed=archive.audit_session(paths,roles,day,budget,symbols=symbols)
        errors=observed["coverage_errors"]
        for s in symbols:
            if not observed["indices"][s]["coverage"]["joint_minutes"]:
                fatal.append(s+": no reconstructed causal spot/native CE/PE evidence")
        if require_native_receipts and not observed["native_receipt_verification"]["requirements_met"]:
            fatal.append("required exact native receipt evidence unavailable or incomplete")
        mode="RECONSTRUCTED_SAMPLER_ROWS"
        source_args=[]
        for role,file_flag,pin_flag in (("iv_db","iv-db","iv-sha256"),("futures_db","futures-db","futures-sha256"),
                                           ("native_receipts_db","native-receipts-db","native-receipts-sha256")):
            name=roles[role]
            if name is not None:
                source_args.extend(["--"+file_flag+"="+name,"--"+pin_flag+"="+pins[name]])
        selector={"set_id":set_id}
    blockers=list(fatal)
    if errors and not allow_partial:
        blockers.append("incomplete session coverage; explicit partial research authorization required")
    ctx=None; qi=None; qp=None
    if qualification is None:
        blockers.append("exact-worker no-date synthetic load qualification evidence missing")
    else:
        cmp.require(qualification not in pins and qualification!=manifest_name,
                    "qualification evidence must be a distinct detached file")
        qp,qi,raw=archive.pin(root,qualification,qualification_sha256,budget,MAX_RECORD,read=True)
        ctx,_,_=validate_worker_record(cmp._strict_json(raw),expected_code_sha)
        runtime=ctx["runtime"]
        cmp.require(set(ctx)=={"code_sha","runtime","machine_sha256","boot_sha256","kernel_release","controls"}
                    and isinstance(ctx["kernel_release"],str) and bool(ctx["kernel_release"])
                    and isinstance(runtime,dict) and set(runtime)=={"python","installed_packages_sha256"}
                    and isinstance(runtime["python"],str) and bool(runtime["python"])
                    and cmp.valid_hex(runtime["installed_packages_sha256"]),
                    "invalid detached qualification runtime identity")
    policy={"allow_partial":allow_partial,"require_native_receipts":require_native_receipts,"move_bps":move_bps}
    plan=None; expected_job_id=None; argv=None
    if ctx is not None and not blockers:
        plan={"contract":job.CONTRACT,"code_sha":expected_code_sha,"runtime":ctx["runtime"],
              "session_date":session_date,"input_mode":mode,"inputs":pins,"ordered_input_names":list(pins),
              "symbols":list(symbols),**policy,"job_label":""}
        cmp._validate_plan(plan)
        expected_job_id=job.digest(plan)
        # Arguments only, never a shell command, never --execute or --resume.
        argv=["--session="+session_date,"--index="+index,
              "--qualification-report="+qualification,"--qualification-sha256="+qualification_sha256,*source_args]
        if allow_partial:
            argv.append("--allow-partial")
        if require_native_receipts:
            argv.append("--require-native-receipts")
        if move_bps is not None:
            argv.append("--move-bps="+str(move_bps))
    for name,path in paths.items():
        cmp.require(full.safe_path(root,name)==path and full.identity(path)==identities[name],
                    "selected archive changed during planning")
    cmp.require(full.safe_path(root,manifest_name)==mp and full.identity(mp)==mi,"archive manifest changed during planning")
    if qp is not None:
        cmp.require(full.safe_path(root,qualification)==qp and full.identity(qp)==qi,"qualification changed during planning")
    budget.check()
    return {"contract":CONTRACT,"status":"BLOCKED_MANUAL_PREFLIGHT" if blockers else "READY_FOR_MANUAL_WORKER_PREFLIGHT",
            "session_date":session_date,"index":index,"symbols":list(symbols),"input_mode":mode,"selector":selector,
            "manifest_sha256":manifest_sha256,"selected_input_pins":pins,"selected_bytes":total,
            "expected_code_sha":expected_code_sha,"qualification_sha256":qualification_sha256,
            "qualification_status":"DETACHED_RECORD_CONSISTENT_TARGET_RECHECK_REQUIRED" if ctx is not None else "MISSING",
            "policy":policy,"coverage_errors":errors,"fatal_input_blockers":fatal,"blockers":blockers,
            "selected_archive_evidence":observed,"conditional_execution_plan":plan,
            "conditional_job_id":expected_job_id,"preflight_only_arguments":argv,
            "target_worker_recheck_required":True,"exact_head_ci_verified":False,
            "production_live_feed_continuity_verified":False,"runtime_parity":False,
            "auto_execution":False,"replay_executed":False,"signals_generated":False,
            "authorizes_replay_orders_or_deployment":False}
