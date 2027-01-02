"""Date-free, read-only catalog of explicitly pinned detached IV archives.

No evaluator, broker, runtime, alert store, or live-service integration.
Raw journal coverage is not evidence that historical native IV was recorded.
"""
from contextlib import ExitStack
from datetime import date
from hashlib import sha256
import os
from pathlib import Path
import re
import stat
import time

from app.backtesting import iv_full_day as full
from app.backtesting.iv_replay_comparison import _strict_json
from app.backtesting.iv_replay_coverage import MinuteEvidence, missing_ranges
from app.backtesting.iv_replay_receipts import ReceiptVerifier

CONTRACT = "iv-detached-archive-readiness-v1"
MAX_FILES = 16
MAX_SESSIONS = 12
MAX_DATES = 31
MAX_DISCOVERY_ROWS = 20_000_000
MAX_TOTAL_BYTES = 64 * 1024**3
DAY_NS = 86400 * full.NS
IST_OFFSET = 19800 * full.NS
EPOCH = date(1970, 1, 1).toordinal()
SPOT_COLUMNS = ("underlying", "source_timestamp_ns", "received_at_ns", "price")
JOURNAL_COLUMNS = ("source", "timeframe", "sequence", "timestamp_ns", "instrument", "payload_json", "payload_hash")
ROLE_SCHEMAS = {
    "option": ("iv_option_observations", full.OPTION_COLUMNS),
    "spot": ("iv_spot_observations", SPOT_COLUMNS),
    "future": ("data_catalog", JOURNAL_COLUMNS),
    "receipts": ("native_iv_receipts", ("digest", "payload")),
}
FIELD_FLAGS = ("option_native_iv", "option_oi", "option_premium", "option_volume", "option_book",
               "paired_iv_oi_premium_volume", "future_price", "future_oi", "future_volume",
               "future_book", "future_depth")


def root_path(raw):
    root = full.detached_root(raw)
    if any(root.is_relative_to(Path(p)) for p in
           ("/var/lib", "/srv/iv-replay", "/proc", "/sys", "/dev", "/etc")):
        raise ValueError("copy evidence into a separate research host directory")
    return root


class Budget:
    def __init__(self):
        self.deadline = time.monotonic() + 3600
        self.rows = 0

    def check(self):
        if time.monotonic() >= self.deadline:
            raise ValueError("archive readiness deadline exceeded")

    def progress(self):
        return int(time.monotonic() >= self.deadline)

    def row(self):
        self.rows += 1
        if self.rows > MAX_DISCOVERY_ROWS:
            raise ValueError("archive discovery row budget exceeded")
        if self.rows % 4096 == 0:
            self.check()


def pin(root, name, expected, budget, limit=full.MAX_BYTES, *, read=False):
    if not isinstance(expected, str) or not re.fullmatch(r"[0-9a-f]{64}", expected):
        raise ValueError("explicit expected SHA256 required")
    path = full.safe_path(root, name)
    before = full.identity(path)
    if before[2] > limit:
        raise ValueError("archive file byte limit exceeded")
    digest = sha256()
    raw = bytearray() if read else None
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        s = os.fstat(stream.fileno())
        if not stat.S_ISREG(s.st_mode) or s.st_nlink != 1 or (s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns) != before:
            raise ValueError("archive file changed before hashing")
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            budget.check()
            digest.update(chunk)
            if raw is not None:
                raw.extend(chunk)
            if stream.tell() > limit:
                raise ValueError("archive file byte limit exceeded")
    if full.identity(path) != before or digest.hexdigest() != expected:
        raise ValueError("archive changed or SHA256 mismatch")
    return path, before, bytes(raw) if read else None


def schemas(db):
    out = {}
    for role, (table, required) in ROLE_SCHEMAS.items():
        # Reject views, virtual tables and similarly named incompatible schemas.
        row = db.execute("SELECT type,sql FROM sqlite_master WHERE name=?", (table,)).fetchone()
        if row is None:
            out[role] = "ABSENT"
        elif row[0] != "table" or not re.match(r"^CREATE\s+TABLE\s+", row[1] or "", re.I):
            out[role] = "INCOMPATIBLE"
        else:
            columns = {r[1] for r in db.execute("PRAGMA table_info(" + table + ")")}
            out[role] = "PRESENT" if set(required) <= columns else "INCOMPATIBLE"
    return out


def discover(db, role, budget):
    queries = {
        "option": "SELECT underlying,sampled_at_ns FROM iv_option_observations WHERE underlying IN ('NIFTY','BANKNIFTY')",
        "spot": "SELECT underlying,received_at_ns FROM iv_spot_observations WHERE underlying IN ('NIFTY','BANKNIFTY')",
        "future": """SELECT json_extract(payload_json,'$.underlying'),timestamp_ns FROM data_catalog
            WHERE source='shared-index-runner' AND timeframe='tick'
            AND json_extract(payload_json,'$.instrument_type')='future'
            AND json_extract(payload_json,'$.underlying') IN ('NIFTY','BANKNIFTY')""",
    }
    days = {}
    outside = invalid = 0
    for symbol, stamp in db.execute(queries[role]):
        budget.row()
        if type(stamp) is not int or not 0 < stamp < 2**63:
            invalid += 1
            continue
        ordinal, tod = divmod(stamp + IST_OFFSET, DAY_NS)
        minute = tod // (60 * full.NS) - 555
        if not 0 <= minute < 375:
            outside += 1
            continue
        day = date.fromordinal(EPOCH + ordinal).isoformat()
        if day not in days:
            if len(days) >= MAX_DATES:
                raise ValueError("archive session discovery date limit exceeded")
            days[day] = {}
        stats = days[day].setdefault(symbol, {"raw_rows": 0, "minutes": set()})
        stats["raw_rows"] += 1
        stats["minutes"].add(minute)
    return {"clock": {"option":"SAMPLED_AT", "spot":"RECEIVED_AT", "future":"SOURCE_TIMESTAMP"}[role],
            "invalid_clock_rows": invalid, "outside_regular_session_rows": outside,
            "sessions": {d: {s: {"raw_rows": v["raw_rows"], "raw_covered_minutes": len(v["minutes"]),
                                  "raw_missing_ranges": missing_ranges([m in v["minutes"] for m in range(375)])}
                             for s,v in sorted(ss.items())} for d,ss in sorted(days.items())}}


def count_value(value):
    return type(value) is int and value >= 0


def book(row):
    return full.positive(row.get("bid")) and full.positive(row.get("ask")) and row["ask"] >= row["bid"]


class ReadinessEvidence(MinuteEvidence):
    def __init__(self, start, roster):
        super().__init__(start, roster)
        self.fields = {k:[False]*375 for k in FIELD_FLAGS}

    def flag(self, name, minute, valid):
        if minute is not None and valid:
            self.fields[name][minute] = True

    def option_row(self, row, receipt=None, *, native):
        super().option_row(row,receipt,native=native)
        m = self.bucket(row["sampled_at_ns"])
        for name, valid in (("native_iv", native), ("oi", row.get("oi") is not None),
                            ("premium", full.positive(row.get("ltp"))), ("volume", row.get("volume") is not None),
                            ("book",book(row))):
            self.flag("option_"+name,m,valid)

    def frame(self, now, rows, spot_stamp, future_stamp, *, status="LIVE"):
        super().frame(now,rows,spot_stamp,future_stamp,status=status)
        paired = {}
        if status == "LIVE":
            for r in rows:
                if (r.get("iv_input")=="BROKER_NATIVE" and count_value(r.get("oi"))
                        and count_value(r.get("volume")) and full.positive(r.get("ltp"))):
                    paired.setdefault(r["strike"],set()).add(r["option_type"])
        self.flag("paired_iv_oi_premium_volume",self.bucket(now),any(v=={"CE","PE"} for v in paired.values()))

    def future_row(self, row):
        m=self.bucket(row["timestamp_ns"])
        for name,valid in (("price",full.positive(row.get("price"))),("oi",count_value(row.get("oi"))),
                           ("volume",count_value(row.get("volume"))),("book",book(row)),
                           ("depth",book(row) and count_value(row.get("bid_qty")) and count_value(row.get("ask_qty")))):
            self.flag("future_"+name,m,valid)

    def field_report(self):
        return {"minute_clock":{"option":"VALIDATED_ROW_SAMPLE_TIME", "paired":"VALIDATED_RECONSTRUCTED_FRAME_TIME",
                                "future":"VALIDATED_FUTURES_SOURCE_TIME"},
                "covered_minutes":{k:sum(v) for k,v in self.fields.items()},
                "missing_ranges":{k:missing_ranges(v) for k,v in self.fields.items()},
                "requires_new_oi_each_minute":False,"new_signal_gate":False}


def open_db(stack, path, budget):
    db = stack.enter_context(full.database(path))
    db.set_progress_handler(budget.progress, 10000)
    # Bound individual SQLite values (journal and native receipts already have
    # narrower content limits in the actual replay readers).
    db.setlimit(full.sqlite3.SQLITE_LIMIT_LENGTH, 2 * 1024 * 1024)
    return db


def audit_session(paths, roles, day, budget, *, symbols=full.SYMBOLS):
    if tuple(symbols) not in (("NIFTY",),("BANKNIFTY",),full.SYMBOLS):
        raise ValueError("unsupported archive index scope")
    audit=full.new_audit(symbols)
    start,_=full.bounds(day)
    for s in symbols:
        audit["indices"][s]["minute_evidence"]=ReadinessEvidence(start,full.LIMITS[s])
    class Presence:
        def update(self, **kwargs):
            return None

    def future_stream(db):
        for item in full.futures_rows(db,day,symbols,audit):
            audit["indices"][item[2]]["minute_evidence"].future_row(item[-1])
            yield item

    with ExitStack() as stack:
        db=open_db(stack,paths[roles["iv_db"]],budget)
        fdb=open_db(stack,paths[roles["futures_db"]],budget) if roles["futures_db"] else None
        rdb=open_db(stack,paths[roles["native_receipts_db"]],budget) if roles["native_receipts_db"] else None
        verifier=ReceiptVerifier(rdb) if rdb is not None else None
        for _ in full.frames(db,day,symbols,audit,future_stream(fdb) if fdb is not None else (),
                             Presence() if fdb is not None else None,receipt_verifier=verifier):
            budget.check()
    report=full.coverage(audit)
    errors=full.coverage_errors(audit,require_futures=True)
    receipts=full.receipt_summary(report,symbols,bundle_supplied=roles["native_receipts_db"] is not None,required=False)
    indices={}
    for s in symbols:
        stats=report["indices"][s]
        blockers=[e for e in errors if e.startswith(s+":")]
        fields=audit["indices"][s]["minute_evidence"].field_report()
        status=("FULL_REGULAR_MINUTE_COVERAGE_RECONSTRUCTED" if not blockers else
                "PARTIAL_RECONSTRUCTED_COVERAGE" if stats["joint_minutes"] else
                "BLOCKED_NO_CAUSAL_SPOT_OR_NATIVE_PAIR")
        indices[s]={"status":status,"coverage_errors":blockers,"coverage":stats,
                    "field_coverage":fields,
                    "strict_native_receipts_ready":not blockers and stats["data_quality"]["native_receipt_contents_verified"]}
    return {"date":day.isoformat(),"indices":indices,"coverage_errors":errors,"native_receipt_verification":receipts,
            "runtime_parity":False,"signals_generated":False}


def catalog(root, manifest_name, manifest_sha256, *, deep_coverage=False):
    root=root_path(root)
    budget=Budget()
    manifest_path,manifest_identity,raw=pin(root,manifest_name,manifest_sha256,budget,64*1024,read=True)
    doc=_strict_json(raw)
    if (not isinstance(doc,dict) or set(doc)!={"contract","files","sets"} or
            doc["contract"]!="iv-archive-readiness-manifest-v1" or
            not isinstance(doc["files"],list) or not 1<=len(doc["files"])<=MAX_FILES or
            not isinstance(doc["sets"],list) or len(doc["sets"])>MAX_FILES):
        raise ValueError("invalid archive manifest envelope")
    paths={}; identities={}; files={}; total_bytes=0
    # Validate and pin all declared bytes before examining archive schema.
    for entry in doc["files"]:
        if not isinstance(entry,dict) or set(entry)!={"name","sha256","kind"} or entry["kind"] not in ("SQLITE","SEALED_TAPE","TAPE_SEAL"):
            raise ValueError("invalid archive manifest file entry")
        name=entry["name"]
        if not isinstance(name,str) or name==manifest_name or name in paths:
            raise ValueError("duplicate or invalid archive file name")
        path=full.safe_path(root,name)
        remaining=MAX_TOTAL_BYTES-total_bytes
        if path.stat().st_size>remaining:
            raise ValueError("archive total byte budget exceeded")
        path,ident,_=pin(root,name,entry["sha256"],budget,min(full.MAX_BYTES,remaining))
        total_bytes+=ident[2]
        paths[name]=path; identities[name]=ident
        files[name]={"kind":entry["kind"],"sha256":entry["sha256"],"bytes":ident[2]}
    for name,info in files.items():
        budget.check()
        if info["kind"]!="SQLITE":
            info["status"]="PINNED_BYTES_ONLY_REQUIRES_ISOLATED_TAPE_PREFLIGHT"
            continue
        with ExitStack() as stack:
            db=open_db(stack,paths[name],budget)
            info["schemas"]=schemas(db)
            info["discovery"]={r:discover(db,r,budget) for r in ("option","spot","future") if info["schemas"][r]=="PRESENT"}
            info["status"]=("IV_SAMPLED_SCHEMA_PRESENT" if all(info["schemas"][r]=="PRESENT" for r in ("option","spot")) else
                            "JOURNAL_ONLY_NO_IV_SAMPLED_SCHEMA" if info["schemas"]["future"]=="PRESENT" else
                            "RECEIPT_SCHEMA_PRESENT" if info["schemas"]["receipts"]=="PRESENT" else "NO_COMPLETE_SUPPORTED_SCHEMA")
    # Explicitly pinned tape + corresponding seal only. The seal name is
    # mandated by the existing tape contract; do not read unlisted sidecars.
    deep_count=0
    if deep_coverage:
        from app.backtesting.iv_tape_readiness import audit_tape
        for name,info in files.items():
            if info["kind"]!="SEALED_TAPE":
                continue
            seal_name=name+".seal.json"
            if seal_name not in files or files[seal_name]["kind"]!="TAPE_SEAL":
                info["status"]="BLOCKED_MISSING_PINNED_TAPE_SEAL"
                continue
            deep_count+=1
            if deep_count>MAX_SESSIONS:
                raise ValueError("deep coverage session budget exceeded; split manifest")
            info["deep_tape_readiness"]=audit_tape(paths[name],budget=budget)
            info["status"]="DEEP_TAPE_OFFERED_PREFIX_VERIFIED"
            files[seal_name]["status"]="ASSOCIATED_PINNED_SEAL_VERIFIED"
    sets=[]; seen=set()
    for item in doc["sets"]:
        if not isinstance(item,dict) or set(item)!={"id","iv_db","futures_db","native_receipts_db"}:
            raise ValueError("invalid explicit archive set")
        ident=item["id"]
        if not isinstance(ident,str) or not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}",ident) or ident in seen:
            raise ValueError("invalid or duplicate archive set id")
        seen.add(ident)
        roles={k:item[k] for k in ("iv_db","futures_db","native_receipts_db")}
        selected=[v for v in roles.values() if v is not None]
        if any(not isinstance(v,str) or v not in files or files[v]["kind"]!="SQLITE" for v in selected):
            raise ValueError("unknown or non-SQLite archive role")
        if len(selected)!=len(set(selected)):
            raise ValueError("archive roles require distinct detached copies")
        dates=sorted({d for role,name in roles.items() if name is not None
                      for source,detail in files[name]["discovery"].items()
                      if source in {"iv_db":("option","spot"),"futures_db":("future",),"native_receipts_db":()}[role]
                      for d in detail["sessions"]})
        if len(dates)>MAX_DATES:
            raise ValueError("archive set session date limit exceeded")
        missing=[]
        for role,required in (("iv_db",("option","spot")),("futures_db",("future",)),("native_receipts_db",("receipts",))):
            name=roles[role]
            if name is None:
                if role!="native_receipts_db": missing.append("MISSING_"+role.upper())
            elif any(files[name]["schemas"][r]!="PRESENT" for r in required):
                missing.append("INCOMPATIBLE_"+role.upper())
        fatal=any(x!="MISSING_FUTURES_DB" for x in missing)
        entry={"id":ident,"roles":roles,"observed_dates":dates,"schema_blockers":missing,
               "status":"BLOCKED_SCHEMA" if fatal else "DISCOVERED_NOT_DEEP_VALIDATED",
               "sessions":[]}
        if deep_coverage and not fatal:
            deep_count+=len(dates)
            if deep_count>MAX_SESSIONS:
                raise ValueError("deep coverage session budget exceeded; split manifest")
            for d in dates:
                budget.check()
                entry["sessions"].append(audit_session(paths,roles,date.fromisoformat(d),budget))
            entry["status"]="DEEP_COVERAGE_REPORTED" if dates else "NO_REGULAR_SESSION_ROWS"
        sets.append(entry)
    for name,path in paths.items():
        if full.safe_path(root,name)!=path or full.identity(path)!=identities[name]:
            raise ValueError("detached archive changed during catalog")
    if full.safe_path(root,manifest_name)!=manifest_path or full.identity(manifest_path)!=manifest_identity:
        raise ValueError("manifest changed during catalog")
    budget.check()
    return {"contract":CONTRACT,"status":"CATALOG_COMPLETE","manifest_sha256":manifest_sha256,
            "files":files,"sets":sets,"scope":list(full.SYMBOLS),"deep_coverage_requested":deep_coverage,
            "discovery_rows":budget.rows,"calendar_verified":False,"runtime_parity":False,
            "selected_replay_date":None,"replay_executed":False,"signals_generated":False,
            "authorizes_replay_orders_or_deployment":False}
