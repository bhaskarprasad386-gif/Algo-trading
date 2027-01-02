"""Manual offline execution journal; no daemon, automatic retry or scanner-state deserialization."""
from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import sys
import tempfile

CONTRACT="iv-offline-replay-job-v1"
EMPTY_DIGEST=sha256(b"").hexdigest()
MAX_LEDGER=256*1024
MAX_ARTIFACT=256*1024**2
CHECKPOINT_FRAMES=500
HEX=re.compile(r"[0-9a-f]{64}")


def canonical(data):
    return json.dumps(data,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def digest(data):
    return sha256(canonical(data)).hexdigest()


def runtime_signature():
    from importlib.metadata import distributions
    packages=sorted((d.metadata["Name"].lower(),d.version) for d in distributions() if d.metadata["Name"])
    return {"python":sys.version,"installed_packages_sha256":digest(packages)}


def fsync_dir(path):
    fd=os.open(path,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try: os.fsync(fd)
    finally: os.close(fd)


def regular(path, limit):
    info=path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink!=1 or not 0<=info.st_size<=limit:
        raise ValueError("unsafe or oversized replay job file: "+path.name)
    return info


def read_record(path):
    regular(path,MAX_LEDGER)
    with path.open("rb") as f:
        raw=f.read(MAX_LEDGER+1)
    if len(raw)>MAX_LEDGER: raise ValueError("replay job record exceeds limit")
    value=json.loads(raw)
    if not isinstance(value,dict) or set(value)!={"payload","sha256"} or digest(value["payload"])!=value["sha256"]:
        raise ValueError("replay job record integrity failed")
    return value["payload"]


def write_record(path,payload):
    data=canonical({"payload":payload,"sha256":digest(payload)})
    if len(data)>MAX_LEDGER: raise ValueError("replay job record exceeds limit")
    fd,tmp=tempfile.mkstemp(prefix=".job-record-",dir=path.parent)
    try:
        with os.fdopen(fd,"wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp,path)
        fsync_dir(path.parent)
    finally:
        if os.path.exists(tmp): os.unlink(tmp)


def file_digest(path):
    info=regular(path,MAX_ARTIFACT)
    h=sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda:f.read(1024*1024),b""): h.update(chunk)
    after=regular(path,MAX_ARTIFACT)
    if (info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns)!=(after.st_ino,after.st_size,after.st_mtime_ns,after.st_ctime_ns):
        raise ValueError("replay result changed during verification")
    return {"bytes":info.st_size,"sha256":h.hexdigest()}


def semantic_signature(report):
    """Stable projection, excluding event IDs, latency, run IDs and host metadata."""
    keys=("underlying","strategy","direction","expiry","strike","observed_at_ns","decision_ns",
          "spot","research_features","outcomes","native_receipt_frame_evidence")
    # Legacy report semantic hashes are unchanged. For newly produced
    # reports include the explicit publication projection, never its DB ID.
    signals=[{**{k:r.get(k) for k in keys},**({"publication_evidence":r["publication_evidence"]}
              if "publication_evidence" in r else {})} for r in report["signals"]]
    outcomes=[{k:v for k,v in r.items() if k!="event_id"} for r in report.get("elapsed_outcomes",[])]
    evaluation=report.get("evaluation",{})
    data={"session_date":report["session_date"],"input_mode":report["input_mode"],
          "status":report["status"],"coverage":report["coverage"],"coverage_errors":report["coverage_errors"],
          "signals":signals,"elapsed_outcomes":outcomes,"indices":evaluation.get("indices"),
          "strategy_performance":report.get("strategy_performance"),"native_receipt_verification":report.get("native_receipt_verification")}
    # Independent crossing matching stores randomly generated event IDs. Strip
    # only that ID, not matching clocks, counts or strategy identity.
    inventory=report.get("independent_session_moves")
    if inventory is not None:
        data["independent_session_moves"]={**inventory,"indices":{
            s:{w:{**counts,"moves":[{k:v for k,v in row.items() if k!="matched_event_id"}
                                  for row in counts["moves"]]} for w,counts in windows.items()}
            for s,windows in inventory["indices"].items()}}
    intelligence=report.get("signal_intelligence")
    if intelligence is not None:
        data["signal_intelligence"]={**intelligence,"accepted_signal_context":[
            {k:v for k,v in row.items() if k!="event_id"} for row in intelligence["accepted_signal_context"]]}
        # Candidate rows already exist in the evaluation report. Bind their
        # exact deterministic content without duplicating the entire dataset.
        candidate_hash=sha256()
        for row in evaluation["qualified_setup_research"]["rows"]:
            candidate_hash.update(canonical({k:v for k,v in row.items() if k!="accepted_event_id"}))
            candidate_hash.update(b"\n")
        data["qualified_candidate_semantic_sha256"]=candidate_hash.hexdigest()
    return {"contract":"iv-semantic-projection-v3","sha256":digest(data),
            "scope":"ACCEPTED_AND_QUALIFIED_TIMELINE_COVERAGE_DECISION_COUNTS_AND_OBSERVED_OUTCOMES",
            "full_runtime_parity":False}


class ReplayJob:
    """One run identity, one published result. Resume never skips engine history."""
    def __init__(self,root,plan,*,resume):
        self.root=root
        self.plan=plan
        self.id=digest(plan)
        self.directory=root/("iv-job-"+self.id)
        self.final=root/("iv-"+plan["session_date"]+"-"+self.id)
        self.resume=resume
        self.state=None

    @contextmanager
    def acquired(self):
        if self.resume:
            if not self.directory.exists():
                raise ValueError("no matching replay job to resume")
            created=False
        else:
            try:
                self.directory.mkdir(mode=0o700)
                created=True
            except FileExistsError:
                created=False
        if not stat.S_ISDIR(self.directory.lstat().st_mode):
            raise ValueError("unsafe replay job directory")
        if not created and not self.resume:
            raise ValueError("matching replay job already exists; use explicit --resume")
        if created: fsync_dir(self.root)
        lock=self.directory/"run.lock"
        fd=os.open(lock,os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o600)
        try:
            regular(lock,0)
            try: fcntl.flock(fd,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError as exc: raise ValueError("replay job already running") from exc
            path=self.directory/"state.json"
            if path.exists():
                self.state=read_record(path)
                if self.state.get("plan")!=self.plan or self.state.get("job_id")!=self.id:
                    raise ValueError("replay job plan mismatch")
                if self.state.get("phase") not in {"CREATED","PREFLIGHT_VERIFIED","EVALUATING","INPUT_CONSUMED","STAGING","COMPLETE"}:
                    raise ValueError("unknown replay job phase")
            else:
                # Recover crash before the first atomic ledger write. Nothing
                # except the lock and an unfinished atomic temp is allowed.
                if any(f.name!="run.lock" and not f.name.startswith(".job-record-") for f in self.directory.iterdir()):
                    raise ValueError("missing replay job record")
                self.state={"plan":self.plan,"job_id":self.id,"phase":"CREATED",
                            "attempt":0,"preflight":None,"prefix":{"frames":0,"sha256":EMPTY_DIGEST},
                            "stage":None}
                self.save()
            yield self
        finally: os.close(fd)

    def save(self):
        write_record(self.directory/"state.json",self.state)

    def cached_preflight(self):
        return json.loads(canonical(self.state["preflight"]))

    def checkpoint_preflight(self,report):
        self.state["preflight"]=json.loads(canonical(report))
        self.state["phase"]="PREFLIGHT_VERIFIED"
        self.save()

    def begin_attempt(self):
        self.state["attempt"]+=1
        self.state["phase"]="EVALUATING"
        self.state["stage"]=None
        self.save()

    def track(self,frames):
        """Hash every evaluated frame in sequence; persist completed prefix only.

        Earlier prefix is recomputed and compared before extending it. The
        production evaluator still consumes EVERY frame, rebuilding history,
        cooldowns and arbitration. Progress is not serialized strategy state.
        """
        self.state["phase"]="EVALUATING"
        self.save()
        old=self.state["prefix"]
        target=old["frames"]
        if type(target) is not int or not 0<=target<=50_000 or not HEX.fullmatch(old["sha256"]):
            raise ValueError("invalid stored replay prefix")
        if target==0 and old["sha256"]!=EMPTY_DIGEST:
            raise ValueError("invalid empty replay prefix")
        h=sha256(); count=0
        for frame in frames:
            count+=1
            if count>50_000: raise ValueError("replay frame limit exceeded")
            # Digest before yield so accidental evaluator mutation cannot change
            # the immutable input projection. Check prior boundary before use.
            h.update(canonical(frame)); h.update(b"\n")
            if count==target and h.hexdigest()!=old["sha256"]:
                raise ValueError("reconstructed replay prefix differs from checkpoint")
            yield frame
            # Resuming generator after yield means evaluator returned for
            # previous frame; a crash in evaluation never advances checkpoint.
            if count>target and count%CHECKPOINT_FRAMES==0:
                self.state["prefix"]={"frames":count,"sha256":h.hexdigest()}
                self.save()
        if count<target: raise ValueError("replay ended before checkpoint boundary")
        self.state["prefix"]={"frames":count,"sha256":h.hexdigest()}
        self.state["phase"]="INPUT_CONSUMED"
        self.save()

    def verify_result(self,path):
        if not stat.S_ISDIR(path.lstat().st_mode):
            raise ValueError("unsafe replay result directory")
        manifest=read_record(path/"manifest.json")
        if (manifest.get("job_id")!=self.id or manifest.get("plan_sha256")!=digest(self.plan)
                or manifest.get("prefix")!=self.state["prefix"]):
            raise ValueError("replay result identity mismatch")
        expected=manifest.get("artifacts")
        if not isinstance(expected,dict) or set(expected)!={"report.json","signals.csv"}:
            raise ValueError("invalid replay artifact manifest")
        if {p.name for p in path.iterdir()}!={"report.json","signals.csv","manifest.json"}:
            raise ValueError("unexpected replay artifacts")
        for name,check in expected.items():
            if file_digest(path/name)!=check:
                raise ValueError("replay result artifact integrity failed")
        return manifest

    def _commit_stage(self,stage):
        self.verify_result(stage)
        if self.final.exists():
            raise ValueError("result destination already exists")
        # Fixed systemd unit plus per-job kernel lock excludes another worker.
        os.rename(stage,self.final)
        fsync_dir(self.root)
        self.state["phase"]="COMPLETE"
        self.save()
        return self.final

    def recover_result(self):
        """Resume after durable stage or publication, without rerunning evaluator."""
        if self.final.exists():
            self.verify_result(self.final)
            self.state["phase"]="COMPLETE"
            self.save()
            return self.final
        if self.state["phase"]=="COMPLETE":
            raise ValueError("completed replay result missing; manual review required")
        name=self.state["stage"]
        if name is not None:
            if not re.fullmatch(r"iv-stage-"+self.id+r"-[0-9]+",name):
                raise ValueError("invalid replay stage identity")
            stage=self.root/name
            if stage.exists() and (stage/"manifest.json").exists():
                return self._commit_stage(stage)
            # Incomplete stages are retained for operator review. New attempt
            # has unique stage path and never overwrites abandoned artifacts.
        return None

    def publish(self,report,write_files):
        if self.state["phase"]!="INPUT_CONSUMED":
            raise ValueError("cannot publish incomplete replay evaluation")
        name="iv-stage-"+self.id+"-"+str(self.state["attempt"])
        stage=self.root/name
        self.state["phase"]="STAGING"
        self.state["stage"]=name
        self.save()
        stage.mkdir(mode=0o700)
        fsync_dir(self.root)
        write_files(report,stage)
        manifest={"job_id":self.id,"plan_sha256":digest(self.plan),"prefix":self.state["prefix"],
                  "semantic_sha256":report["reproducibility"]["sha256"],
                  "artifacts":{n:file_digest(stage/n) for n in ("report.json","signals.csv")}}
        # Manifest appears only after files have been fsynced by write_files.
        write_record(stage/"manifest.json",manifest)
        fsync_dir(stage)
        return self._commit_stage(stage)
