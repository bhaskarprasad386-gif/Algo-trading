"""Synthetic session-span compact recovery qualification, Linux only.

Real source journal/spool, proof reader, private SQLite and exec workers.
Not a broker replay or full market-rate certification. Run from backend.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Condition, Event, Lock
from datetime import datetime
from hashlib import sha256
from itertools import islice
import json
import math
from pathlib import Path
import os
import resource
import sys
import traceback
from tempfile import TemporaryDirectory
from time import monotonic,process_time
from zoneinfo import ZoneInfo

from app.market_data.contracts import InstrumentKey,InstrumentType,MarketDataRecord,OptionType
from app.market_data.shared_admission_roster import AdmissionRosterStamp
from app.market_data.shared_index_external_replay import ExternalFeedReplayReader
from app.scanner.early_impulse_atomic_engine_checkpoint import AtomicEngineCheckpoint,AtomicEngineConsumer
from app.scanner.early_impulse_checkpoint_supervisor import CheckpointRecoverySupervisor
from app.scanner.early_impulse_checkpoint_ipc import export_checkpoint,restore_checkpoint,CheckpointHistorySession
from app.scanner.early_impulse_durable_bootstrap import RecoveryBoundary,record_identity,MAX_BOOTSTRAP_ROWS
from app.scanner.early_impulse_history_process import HistoryProcess,HistoryTransportUnavailable
from tests.market_data.test_shared_index_external_replay import (
    _journal,_DataOnlyProjection,FeedProcessSnapshotPublisher,_ingest,_wait,_manifest_sequence,
)

INDICES=("NIFTY","BANKNIFTY")
DAY="2026-12-11"
IST=ZoneInfo("Asia/Kolkata")
BASE=int(datetime(2026,12,11,9,15,tzinfo=IST).timestamp())*10**9
SPAN_NS=(375*60-1)*10**9
GAP=MAX_BOOTSTRAP_ROWS+1
PAGE=128
INGEST_BATCH=100
BASE_PRICE={"NIFTY":26000.,"BANKNIFTY":64600.}
ROLES=("spot","future","ce","pe","other")


def require(condition,message):
    if not condition:
        raise RuntimeError(message)


def key(index,role):
    exchange="NSE" if role=="spot" else "NFO"
    return InstrumentKey(exchange,exchange,f"{index}-{role}")


def selection(index):
    return dict(underlying=index,strike=BASE_PRICE[index],
        expiry="2026-12-15" if index=="NIFTY" else "2026-12-29",
        expiry_type="WEEKLY" if index=="NIFTY" else "MONTHLY",
        ce_key=key(index,"ce").value,pe_key=key(index,"pe").value)


def records(cycles):
    """Ten source observations per cycle, five selected by each index lane."""
    for n in range(cycles):
        elapsed=n*SPAN_NS//(cycles-1)
        for i,index in enumerate(INDICES):
            pair=selection(index)
            for j,role in enumerate(ROLES):
                mono=1+elapsed+(i*len(ROLES)+j+1)*1000000
                wall=BASE+mono
                price=BASE_PRICE[index]+math.sin(n/17)*8.+n*.015
                if role=="future":
                    price+=20.+math.sin(n/11)*.4
                if role in ("ce","pe","other"):
                    price=120.+(1 if role=="ce" else -1)*math.sin(n/17)*2.+n*.001
                if role=="spot":
                    kind=InstrumentType.INDEX
                elif role=="future":
                    kind=InstrumentType.FUTURE
                else:
                    kind=InstrumentType.OPTION
                option=kind is InstrumentType.OPTION
                yield MarketDataRecord(key(index,role),f"{index}-{role}",kind,wall,
                    exchange_timestamp_ns=wall,received_at_monotonic_ns=mono,
                    received_at_wall_ns=wall,provider_sequence_number=n+1,
                    provider_session_id="session-a" if n<cycles//2 else "session-b",
                    underlying=index,expiry=pair["expiry"] if option else "2026-12-29" if role=="future" else None,
                    expiry_type=pair["expiry_type"] if option else None,
                    strike=pair["strike"]+(100 if role=="other" else 0) if option else None,
                    option_type=OptionType.PUT if role=="pe" else OptionType.CALL if option else None,
                    ltp=price,volume=1000+n*10,oi=500+n//12,
                    bid=price-.05,ask=price+.05,bid_qty=100+n%7,ask_qty=80+n%5)


def plan(index,descriptors):
    other=next(x for x in INDICES if x!=index)
    roles={key(index,"spot").value:"spot",key(index,"future").value:"future",
           key(other,"spot").value:"cross"}
    pair=selection(index)
    keys=(*roles,pair["ce_key"],pair["pe_key"])
    setup=dict(roles=roles,underlying=index,epoch=1,generation=1,mono=1,wall=BASE,selection=pair)
    return setup,{k:descriptors[k] for k in keys}


def proc_memory(pid):
    values={}
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith(("VmRSS:","VmHWM:")):
            name,amount,_=line.split()
            values[name[:-1]]=int(amount)
    require(set(values)=={"VmRSS","VmHWM"},"Linux process memory unavailable")
    return values


def file_bytes(path):
    return path.stat().st_size if path.exists() else 0


def child_cpu():
    usage=resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime+usage.ru_stime


def percentile(values,p):
    if not values:return None
    ordered=sorted(values)
    return round(ordered[max(0,math.ceil(p*len(ordered))-1)],3)


class SyntheticDiagnosticSupervisor(CheckpointRecoverySupervisor):
    """Only this synthetic harness prints underlying exception traces."""
    def _failure(self,exc):
        super()._failure(exc)
        if not isinstance(exc,HistoryTransportUnavailable) or self.snapshot()["status"]!="BACKOFF":
            print(json.dumps({"qualification_fault":type(exc).__name__,
                "durable_cursor":self.snapshot()["last_acknowledged_cursor"],
                "source_observations":self.snapshot()["source_observations"],
                "status":self.snapshot()["status"]}),file=sys.stderr,flush=True)
            traceback.print_exception(exc,file=sys.stderr)


class LocalDiagnosticTransport:
    """Same dispatcher and framing payloads, without subprocess error masking."""
    def __init__(self):
        self.session=CheckpointHistorySession()
        self.closed=False

    def request(self,command,**args):
        if self.closed:
            raise RuntimeError("diagnostic transport closed")
        # Exercise the same JSON conversion as the actual IPC boundary.
        args=json.loads(json.dumps(args,allow_nan=False))
        result=self.session.command(command,args)
        return json.loads(json.dumps(result,allow_nan=False))

    def close(self):
        self.closed=True

    @property
    def retirement_confirmed(self):
        return self.closed


def diagnose_prefix(reader,pub,directory,*,index,setup,identities,boundary,group,through):
    """Bounded synthetic-only fault localization; never replaces failed CI."""
    name=f"diagnose-{index.lower()}-g{group}"
    limit=min(through+group*PAGE,4096)
    transport=LocalDiagnosticTransport()
    consumer=None
    try:
        cp=AtomicEngineCheckpoint(directory,name,boundary=boundary,setup=setup,identities=identities)
        consumer=AtomicEngineConsumer(reader,transport,cp,boundary=boundary,setup=setup,
            identities=identities,page_size=PAGE,max_group_pages=group,group_budget_seconds=20.)
        while consumer.snapshot()["source_observations"]<limit:
            require(pub.publish_once(),"diagnostic mailbox unavailable")
            count=consumer.consume_once()
            if not count:break
            raw=export_checkpoint(transport)
            # Validate a full checkpoint restore at each durable group, using
            # a fresh dispatcher. This also locates latent restore-only bugs.
            fresh=LocalDiagnosticTransport()
            try:
                fresh.request("setup",**setup)
                restore_checkpoint(fresh,raw)
                require(export_checkpoint(fresh)==raw,"diagnostic state roundtrip changed bytes")
            finally:fresh.close()
        print(json.dumps({"diagnostic":"bounded_prefix_completed","index":index,
            "group_pages":group,"source_observations":consumer.snapshot()["source_observations"],
            "cursor":consumer.snapshot()["cursor"],"target_source_observations":limit}),
            file=sys.stderr,flush=True)
    except Exception as exc:
        print(json.dumps({"diagnostic":"bounded_prefix_fault","index":index,"group_pages":group,
            "durable_cursor":consumer.snapshot()["cursor"] if consumer else None,
            "exception_type":type(exc).__name__}),file=sys.stderr,flush=True)
        traceback.print_exception(exc,file=sys.stderr)
    finally:
        if consumer is not None:consumer.close()
        else:transport.close()


def run_lane(reader,pub,directory,*,index,setup,identities,boundary,cycles,group,inject_crash,coordination=None,streaming=False):
    name=f"{index.lower()}-g{group}"
    workers,consumers=[],[]
    clock=[0.]
    count=cycles*10
    final_cursor=count+GAP
    maxima=dict(parent_sampled_rss_kib=0,child_sampled_hwm_kib=0,db_sampled_bytes=0,
                wal_sampled_bytes=0,worker_blob_bytes=0)
    durations,commit_durations=[],[]
    recovery_ms=None
    crashed=False
    def transport():
        worker=HistoryProcess(timeout=2.)
        workers.append(worker)
        return worker
    def consumer(worker):
        cp=AtomicEngineCheckpoint(directory,name,boundary=boundary,setup=setup,identities=identities)
        result=AtomicEngineConsumer(reader,worker,cp,boundary=boundary,setup=setup,
                                    identities=identities,page_size=PAGE,max_group_pages=group,
                                    group_budget_seconds=20.)
        consumers.append(result)
        return result
    supervisor=SyntheticDiagnosticSupervisor(transport,consumer,clock=lambda:clock[0],
                                             checkpoint_mode="ATOMIC_COMPACT_ENGINE")
    started,cpu,children=monotonic(),process_time(),child_cpu()
    result=None
    def sample():
        maxima["parent_sampled_rss_kib"]=max(maxima["parent_sampled_rss_kib"],proc_memory(os.getpid())["VmRSS"])
        proc=workers[-1]._process
        if proc is not None and proc.poll() is None:
            maxima["child_sampled_hwm_kib"]=max(maxima["child_sampled_hwm_kib"],proc_memory(proc.pid)["VmHWM"])
        for field,suffix in (("db_sampled_bytes",".sqlite3"),("wal_sampled_bytes",".sqlite3-wal")):
            maxima[field]=max(maxima[field],file_bytes(directory/(name+suffix)))
    try:
        require(pub.publish_once(),"source mailbox publication failed")
        supervisor.step()
        require(supervisor.snapshot()["status"]=="RUNNING","compact setup failed")
        if coordination is not None:
            coordination.ready.wait(timeout=30.)
        # Bounded by the number of source rows, not numeric reservation holes.
        for _ in range(count+16):
            require(pub.publish_once(),"source mailbox publication failed")
            prior=supervisor.snapshot()
            if coordination is not None:
                coordination.before_step(index,prior)
            if inject_crash and not crashed and count//2<=prior["source_observations"]<count:
                sample()
                proc=workers[-1]._process
                proc.kill()
                proc.wait(timeout=3)
                if streaming:
                    coordination.after_kill(prior)
                require(supervisor.step()==0,"failed worker advanced cursor")
                state=supervisor.snapshot()
                require(state["status"]=="BACKOFF" and state["prior_retirement_confirmed"]
                        and state["last_acknowledged_cursor"]==prior["last_acknowledged_cursor"],
                        "worker crash did not preserve durable cursor: "+json.dumps(state,sort_keys=True))
                if coordination is not None:
                    coordination.during_backoff(state)
                clock[0]+=10.
                restored=monotonic()
                supervisor.step()
                recovery_ms=(monotonic()-restored)*1000
                state=supervisor.snapshot()
                require(state["status"]=="RUNNING" and state["last_acknowledged_cursor"]==prior["last_acknowledged_cursor"],
                        "compact restore did not recover exact cursor")
                crashed=True
                sample()
            tick=monotonic()
            advanced=supervisor.step()
            elapsed=(monotonic()-tick)*1000
            state=supervisor.snapshot()
            require(state["status"] in ("RUNNING","CAUGHT_UP"),"compact supervisor fenced: "+str(state["reason"]))
            if coordination is not None:
                coordination.after_step(index,prior,state,advanced)
            sample()
            if advanced:
                durations.append(elapsed)
                metrics=consumers[-1].snapshot()["checkpoint_metrics"]
                commit_durations.append(metrics["last_commit_ms"])
                # SQL length only; avoid reading/checksumming the blob for telemetry.
                size=consumers[-1].checkpoint._connection().execute(
                    "SELECT length(worker_blob) FROM compact_state WHERE singleton=1").fetchone()[0]
                maxima["worker_blob_bytes"]=max(maxima["worker_blob_bytes"],size)
            elif state["status"]=="CAUGHT_UP":
                if streaming and state["source_observations"]<count:
                    coordination.wait_for_source(state["last_acknowledged_cursor"])
                    continue
                break
        state=supervisor.snapshot()
        require(state["status"]=="CAUGHT_UP" and state["source_observations"]==count
                and state["last_acknowledged_cursor"]==final_cursor,"incomplete source replay")
        require(crashed==inject_crash and len(workers)==1+int(inject_crash),"unexpected worker lifecycle")
        require(state["live_alert_authority"] is False,"shadow must not publish")
        snap=consumers[-1].snapshot()
        require(snap["worker_observations"]==cycles*5,"selected observation mismatch")
        require(snap["generation"]==6,"provider session transition accounting mismatch")
        # At catch-up, all selected keys have seen the final generation.
        require(snap["warmup_complete"],"selected lane did not warm up")
        metrics=[c.snapshot()["checkpoint_metrics"] for c in consumers]
        before=sum(m["commits"] for m in metrics)
        for _ in range(3):
            require(supervisor.step()==0 and supervisor.snapshot()["status"]=="CAUGHT_UP","idle replay changed")
        require(sum(c.snapshot()["checkpoint_metrics"]["commits"] for c in consumers)==before,"idle checkpoint write")
        raw=export_checkpoint(workers[-1])
        saved=consumers[-1].checkpoint.load_compact()
        require(saved[1]==final_cursor and saved[4]==raw,"worker/durable state mismatch")
        sample()
        result=dict(index=index,group_pages=group,source_observations=count,selected_observations=cycles*5,
                    final_cursor=final_cursor,generation=snap["generation"],worker_starts=len(workers),
                    recoveries=state["recoveries"],restore_ms=round(recovery_ms,3) if recovery_ms is not None else None,
                    digest=sha256(raw).hexdigest(),
                    commits=before,worker_exports=sum(m["worker_exports"] for m in metrics),
                    logical_blob_bytes=sum(m["worker_blob_bytes_written"] for m in metrics),
                    group_p50_ms=percentile(durations,.5),group_p95_ms=percentile(durations,.95),
                    group_p99_ms=percentile(durations,.99),group_max_ms=percentile(durations,1.),
                    commit_p95_ms=percentile(commit_durations,.95),
                    commit_max_ms=percentile(commit_durations,1.),**maxima)
    except Exception:
        state=supervisor.snapshot()
        print(json.dumps({"qualification":"FAILED","index":index,"group_pages":group,
            "cursor":state["last_acknowledged_cursor"],"source_observations":state["source_observations"],
            "status":state["status"],"reason":state["reason"],"injected_crash":crashed}),
            file=sys.stderr,flush=True)
        supervisor.close()
        diagnose_prefix(reader,pub,directory,index=index,setup=setup,identities=identities,
                        boundary=boundary,group=group,through=state["source_observations"])
        raise
    finally:
        supervisor.close()
    require(supervisor.snapshot()["prior_retirement_confirmed"],"unconfirmed final retirement")
    result.update(wall_seconds=round(monotonic()-started,3),
                  parent_process_cpu_seconds=round(process_time()-cpu,3),
                  reaped_children_cpu_seconds=round(child_cpu()-children,3),
                  final_db_bytes=file_bytes(directory/(name+".sqlite3")),
                  final_wal_bytes=file_bytes(directory/(name+".sqlite3-wal")))
    if coordination is not None:
        # Process CPU and reaped-child CPU overlap between concurrent lanes.
        # Report these only once, at the enclosing concurrent scenario level.
        result.pop("parent_process_cpu_seconds")
        result.pop("reaped_children_cpu_seconds")
        result.pop("parent_sampled_rss_kib")
    return result


class SerializedPublisher:
    """One owner publication at a time; readers and workers remain independent."""
    def __init__(self,publisher):
        self.publisher=publisher
        self.lock=Lock()

    def publish_once(self):
        with self.lock:
            return self.publisher.publish_once()


class CrashIsolation:
    """Force a healthy peer commit while the failed lane is in BACKOFF."""
    def __init__(self,failed,count):
        self.failed=failed
        self.peer=next(index for index in INDICES if index!=failed)
        self.half=count//2
        self.ready=Barrier(2)
        self.backoff=Event()
        self.peer_advanced=Event()
        self.evidence=None
        self.failed_cursor=None

    def before_step(self,index,prior):
        if index==self.peer and prior["source_observations"]>=self.half and not self.peer_advanced.is_set():
            require(self.backoff.wait(30.),"failed lane did not reach backoff")

    def during_backoff(self,state):
        require(state["status"]=="BACKOFF","isolation must exercise actual backoff")
        self.failed_cursor=state["last_acknowledged_cursor"]
        self.backoff.set()
        require(self.peer_advanced.wait(30.),"healthy peer did not commit during backoff")

    def after_step(self,index,prior,state,advanced):
        if (index==self.peer and prior["source_observations"]>=self.half
                and self.backoff.is_set() and not self.peer_advanced.is_set()):
            require(advanced>0 and state["last_acknowledged_cursor"]>prior["last_acknowledged_cursor"]
                    and state["recoveries"]==0,"peer did not independently advance")
            self.evidence=dict(failed_index=self.failed,failed_cursor=self.failed_cursor,
                healthy_index=index,healthy_cursor_before=prior["last_acknowledged_cursor"],
                healthy_cursor_after=state["last_acknowledged_cursor"],healthy_recoveries=0)
            self.peer_advanced.set()


def concurrent_qualification(path,mailbox,pub,directory,descriptors,boundary,cycles,serial_runs):
    """Bidirectional crash isolation over a shared pre-ingested committed tape."""
    published=SerializedPublisher(pub)
    expected={r["index"]:r["digest"] for r in serial_runs if r["group_pages"]==4}
    scenarios=[]
    for failed in INDICES:
        private=directory/("concurrent-"+failed.lower())
        private.mkdir()
        coordination=CrashIsolation(failed,cycles*10)
        started,cpu,children=monotonic(),process_time(),child_cpu()
        def run(index):
            setup,identities=plan(index,descriptors)
            return run_lane(ExternalFeedReplayReader(path,mailbox),published,private,
                index=index,setup=setup,identities=identities,boundary=boundary,
                cycles=cycles,group=4,inject_crash=index==failed,coordination=coordination)
        with ThreadPoolExecutor(max_workers=2) as pool:
            tasks=[pool.submit(run,index) for index in INDICES]
            results=[task.result() for task in tasks]
        require(coordination.evidence is not None,"missing peer progress evidence")
        for result in results:
            require(result["digest"]==expected[result["index"]],"concurrent state parity mismatch")
            require(result["recoveries"]==int(result["index"]==failed),"cross-lane recovery leak")
        scenarios.append(dict(failed_index=failed,peer_progress=coordination.evidence,
            wall_seconds=round(monotonic()-started,3),
            parent_process_cpu_seconds=round(process_time()-cpu,3),
            reaped_children_cpu_seconds=round(child_cpu()-children,3),
            parity="PASS",runs=results))
    return scenarios


class GrowingSourceIsolation(CrashIsolation):
    """Single source publisher, independently paced reader lanes and bounded waits."""
    def __init__(self,failed,count,initial_cursor):
        super().__init__(failed,count)
        self.changed=Condition()
        self.published_cursor=initial_cursor
        self.first_tail=Event()
        self.peer_at_boundary=Event()
        self.worker_killed=Event()
        self.backoff_tail=Event()
        self.readers_done=Event()
        self.backoff_published_observations=0
        self.initial_cursor=initial_cursor
        self.admission_ms=[]
        self.publication_ms=[]
        self.batch_count=0
        self.peak_parent_rss_kib=0
        self.lane_cursors=dict.fromkeys(INDICES,0)
        self.peak_pending_rows=dict.fromkeys(INDICES,0)
        self.final_publication_at=None
        self.final_lane_at={}
        self.final_cursor=count+GAP

    def _sample_backlog_locked(self):
        # The one synthetic reservation hole is not a source observation.
        def rows(cursor):
            return cursor if cursor<=10 else max(10,cursor-GAP)
        published=rows(self.published_cursor)
        for index,cursor in self.lane_cursors.items():
            self.peak_pending_rows[index]=max(self.peak_pending_rows[index],
                max(0,published-rows(cursor)))

    def after_step(self,index,prior,state,advanced):
        with self.changed:
            cursor=state["last_acknowledged_cursor"]
            require(cursor>=self.lane_cursors[index],"lane cursor regressed")
            self.lane_cursors[index]=cursor
            self._sample_backlog_locked()
            if cursor==self.final_cursor:
                self.final_lane_at.setdefault(index,monotonic())
        super().after_step(index,prior,state,advanced)

    def before_step(self,index,prior):
        if index==self.peer and prior["source_observations"]>=self.half and not self.peer_advanced.is_set():
            require(prior["last_acknowledged_cursor"]==self.initial_cursor,
                "peer passed crash boundary before release")
            self.peer_at_boundary.set()
            super().before_step(index,prior)
            require(self.backoff_tail.wait(30.),"new source prefix not published during backoff")

    def after_kill(self,prior):
        # An empty source suffix does not perform an IPC request. Release
        # one committed burst only after both lanes reach the exact boundary
        # and the selected child is dead, so the next step exercises IPC.
        require(prior["last_acknowledged_cursor"]==self.initial_cursor,
            "failed lane passed crash boundary")
        require(self.peer_at_boundary.wait(30.),"peer did not reach crash boundary")
        self.worker_killed.set()
        require(self.first_tail.wait(30.),"no committed suffix available to detect worker death")

    def publish_cursor(self,cursor):
        with self.changed:
            require(cursor>self.published_cursor,"source publication did not advance")
            self.published_cursor=cursor
            if cursor==self.final_cursor:
                self.final_publication_at=monotonic()
            self._sample_backlog_locked()
            self.changed.notify_all()

    def wait_for_source(self,cursor):
        with self.changed:
            require(self.changed.wait_for(lambda:self.published_cursor>cursor,timeout=30.),
                "growing source did not advance")


class ReaderPublication:
    """Reader pump never publishes; the synthetic writer alone owns the mailbox."""
    def publish_once(self):
        return True


def growing_source_qualification(root,cycles,serial_runs):
    """Append real spool observations while detached recovery lanes are active.

    A half-tape prefix makes the crash boundary deterministic. Publish an
    initial suffix to trigger IPC failure, then a second burst during actual
    BACKOFF. Require a healthy durable commit before the failed worker
    restarts. Finish the same tape and prove parity.
    This is synthetic burst ingestion, not a broker-rate or live-owner test.
    """
    expected={r["index"]:r["digest"] for r in serial_runs if r["group_pages"]==4}
    scenarios=[]
    for failed in INDICES:
        scenario=root/("growing-"+failed.lower())
        scenario.mkdir()
        path,mailbox=scenario/"source.sqlite3",scenario/"feed.json"
        private=scenario/"private"
        private.mkdir()
        journal=_journal(path)
        journal.start()
        pub=FeedProcessSnapshotPublisher(_DataOnlyProjection(),mailbox,journal=journal)
        try:
            source=iter(records(cycles))
            first=list(islice(source,10))
            descriptors={r.instrument.value:record_identity(r) for r in first}
            stamp=AdmissionRosterStamp.for_keys("a"*32,1,descriptors,descriptor_sha256="b"*64)
            _ingest(journal,[stamp.tag(r) for r in first])
            require(_wait(lambda:_manifest_sequence(journal)==10),"initial source prefix unavailable")
            reserved=journal._sequence_coordinator.reserve_range(source="shared-index-runner",timeframe="tick",count=GAP)
            require(len(reserved)==GAP and reserved[0]==11 and reserved[-1]==10+GAP,"growing source gap mismatch")
            del reserved
            half=cycles*10//2
            cursor=10+GAP
            remaining=half-10
            while remaining:
                batch=list(islice(source,min(INGEST_BATCH,remaining)))
                require(bool(batch),"initial source truncated")
                _ingest(journal,[stamp.tag(r) for r in batch])
                cursor+=len(batch)
                remaining-=len(batch)
                require(_wait(lambda:_manifest_sequence(journal)==cursor),"initial source commit stalled")
            require(pub.publish_once(),"initial source publication failed")
            reader=ExternalFeedReplayReader(path,mailbox)
            stream=reader.proof_page(after_sequence=0,limit=1).stream_id
            boundary=RecoveryBoundary(stream,0,10,stamp,DAY)
            coordination=GrowingSourceIsolation(failed,cycles*10,cursor)
            reader_pub=ReaderPublication()
            started,cpu,children=monotonic(),process_time(),child_cpu()

            def wait_with_heartbeat(event,message):
                # Only the writer refreshes the stable committed manifest.
                # Preserve the real heartbeat fence; no reader-side bypass.
                deadline=monotonic()+30.
                while not event.wait(.25):
                    require(monotonic()<deadline,message)
                    require(pub.publish_once(),"source heartbeat publication failed")

            def write_tail():
                wait_with_heartbeat(coordination.worker_killed,"writer did not observe worker death")
                current=cursor
                while True:
                    batch=list(islice(source,INGEST_BATCH))
                    if not batch:break
                    tick=monotonic()
                    _ingest(journal,[stamp.tag(r) for r in batch])
                    current+=len(batch)
                    require(_wait(lambda:_manifest_sequence(journal)==current),"tail source commit stalled")
                    coordination.admission_ms.append((monotonic()-tick)*1000)
                    tick=monotonic()
                    require(pub.publish_once(),"growing source publication failed")
                    coordination.publication_ms.append((monotonic()-tick)*1000)
                    coordination.batch_count+=1
                    coordination.peak_parent_rss_kib=max(coordination.peak_parent_rss_kib,
                        proc_memory(os.getpid())["VmRSS"])
                    coordination.publish_cursor(current)
                    if coordination.batch_count==1:
                        coordination.first_tail.set()
                        wait_with_heartbeat(coordination.backoff,"failed worker did not enter backoff")
                    elif coordination.batch_count==2:
                        # The second commit occurs strictly after BACKOFF and
                        # before the peer releases the recovery supervisor.
                        coordination.backoff_published_observations=len(batch)
                        coordination.backoff_tail.set()
                        wait_with_heartbeat(coordination.peer_advanced,"peer did not commit during backoff")
                require(current==cycles*10+GAP,"tail source count mismatch")
                wait_with_heartbeat(coordination.readers_done,"readers did not finish final suffix")
                return current

            def run(index):
                setup,identities=plan(index,descriptors)
                return run_lane(ExternalFeedReplayReader(path,mailbox),reader_pub,private,
                    index=index,setup=setup,identities=identities,boundary=boundary,
                    cycles=cycles,group=4,inject_crash=index==failed,
                    coordination=coordination,streaming=True)

            with ThreadPoolExecutor(max_workers=3) as pool:
                writer=pool.submit(write_tail)
                tasks=[pool.submit(run,index) for index in INDICES]
                try:
                    results=[task.result() for task in tasks]
                finally:
                    coordination.readers_done.set()
                final_cursor=writer.result()
            evidence=coordination.evidence
            require(evidence is not None and evidence["failed_cursor"]==cursor
                and evidence["healthy_cursor_before"]==cursor
                and evidence["healthy_cursor_after"]>cursor,"missing growing-source isolation proof")
            require(coordination.batch_count>=2 and coordination.backoff_published_observations>0,
                "missing durable source publication during backoff")
            for result in results:
                require(result["digest"]==expected[result["index"]],"growing-source state parity mismatch")
                require(result["recoveries"]==int(result["index"]==failed),"growing-source recovery leak")
                require(result["final_cursor"]==final_cursor,"growing-source final cursor mismatch")
            require(coordination.final_publication_at is not None
                and set(coordination.final_lane_at)==set(INDICES),"missing final drain evidence")
            drain_ms={index:round(max(0.,coordination.final_lane_at[index]
                -coordination.final_publication_at)*1000,3) for index in INDICES}
            scenarios.append(dict(failed_index=failed,peer_progress=evidence,initial_cursor=cursor,
                final_cursor=final_cursor,new_source_observations=cycles*10-half,
                source_batches=coordination.batch_count,
                peak_pending_source_rows=coordination.peak_pending_rows,
                final_publication_to_durable_cursor_ms=drain_ms,
                source_admission_commit_max_ms=percentile(coordination.admission_ms,1.),
                source_observations_published_during_backoff=coordination.backoff_published_observations,
                source_admission_commit_p95_ms=percentile(coordination.admission_ms,.95),
                source_publish_p95_ms=percentile(coordination.publication_ms,.95),
                parent_rss_at_source_publication_max_kib=coordination.peak_parent_rss_kib,
                wall_seconds=round(monotonic()-started,3),
                parent_process_cpu_seconds=round(process_time()-cpu,3),
                reaped_children_cpu_seconds=round(child_cpu()-children,3),
                parity="PASS",runs=results))
        finally:
            pub.stop()
            journal.close()
    return scenarios


# Synthetic CI guardrails, deliberately distinct from VPS production SLOs.
# Measured samples and logical file sizes are not cgroup peaks or disk IOPS.
RESOURCE_LIMITS={
    "parent_rss_kib":256*1024,
    "worker_hwm_kib":128*1024,
    "worker_blob_bytes":5*1024*1024,
    "private_db_bytes":32*1024*1024,
    "private_wal_bytes":32*1024*1024,
}


def resource_qualification(serial,concurrent,growing):
    all_runs=serial+[r for scenario in concurrent+growing for r in scenario["runs"]]
    observed={
        "parent_rss_kib":max([r["parent_sampled_rss_kib"] for r in serial]
            +[s["parent_rss_at_source_publication_max_kib"] for s in growing]),
        "worker_hwm_kib":max(r["child_sampled_hwm_kib"] for r in all_runs),
        "worker_blob_bytes":max(r["worker_blob_bytes"] for r in all_runs),
        "private_db_bytes":max(max(r["db_sampled_bytes"],r["final_db_bytes"]) for r in all_runs),
        "private_wal_bytes":max(max(r["wal_sampled_bytes"],r["final_wal_bytes"]) for r in all_runs),
    }
    for field,limit in RESOURCE_LIMITS.items():
        require(0<observed[field]<=limit,
            f"synthetic resource envelope exceeded: {field}={observed[field]} limit={limit}")
    return dict(status="PASS",scope="SAMPLED_SYNTHETIC_CI_ONLY",limits=RESOURCE_LIMITS,
                observed=observed)


def benchmark(root,cycles):
    path,mailbox=root/"source.sqlite3",root/"feed.json"
    private=root/"private"
    private.mkdir()
    journal=_journal(path)
    journal.start()
    pub=FeedProcessSnapshotPublisher(_DataOnlyProjection(),mailbox,journal=journal)
    try:
        source=iter(records(cycles))
        first=[next(source) for _ in range(10)]
        descriptors={r.instrument.value:record_identity(r) for r in first}
        stamp=AdmissionRosterStamp.for_keys("a"*32,1,descriptors,descriptor_sha256="b"*64)
        _ingest(journal,[stamp.tag(r) for r in first])
        require(_wait(lambda:_manifest_sequence(journal)==10),"first committed prefix unavailable")
        reserved=journal._sequence_coordinator.reserve_range(source="shared-index-runner",timeframe="tick",count=GAP)
        require(len(reserved)==GAP and reserved[0]==11 and reserved[-1]==10+GAP,"reservation gap mismatch")
        del reserved
        pending=[]
        expected=10+GAP
        for row in source:
            pending.append(stamp.tag(row))
            if len(pending)>=INGEST_BATCH:
                _ingest(journal,pending)
                expected+=len(pending)
                pending.clear()
                require(_wait(lambda:_manifest_sequence(journal)==expected),"source admission stalled")
        if pending:
            _ingest(journal,pending)
            expected+=len(pending)
            require(_wait(lambda:_manifest_sequence(journal)==expected),"source tail unavailable")
        require(expected==cycles*10+GAP,"source count mismatch")
        require(pub.publish_once(),"source mailbox unavailable")
        reader=ExternalFeedReplayReader(path,mailbox)
        stream=reader.proof_page(after_sequence=0,limit=1).stream_id
        boundary=RecoveryBoundary(stream,0,10,stamp,DAY)
        runs=[]
        for index in INDICES:
            setup,identities=plan(index,descriptors)
            for group in (1,4):
                runs.append(run_lane(reader,pub,private,index=index,setup=setup,identities=identities,
                    boundary=boundary,cycles=cycles,group=group,inject_crash=group==4))
            single,grouped=runs[-2:]
            require(single["digest"]==grouped["digest"],"checkpoint continuation parity mismatch")
            require(grouped["commits"]<single["commits"],"grouping did not reduce transaction count")
        concurrent=concurrent_qualification(path,mailbox,pub,private,descriptors,boundary,cycles,runs)
        growing=growing_source_qualification(root,cycles,runs)
        resources=resource_qualification(runs,concurrent,growing)
        return dict(qualification="SYNTHETIC_SESSION_SPAN_ONLY",cycles=cycles,source_observations=cycles*10,
                    selected_observations_per_index=cycles*5,simulated_span_seconds=SPAN_NS//10**9,
                    reserved_sequence_gap=GAP,source_end_cursor=expected,serial_lanes=True,
                    source_ingest_batched_before_replay=True,live_alert_authority=False,
                    parity="PASS",runs=runs,concurrent_lanes=concurrent,
                    concurrent_parity="PASS",bidirectional_crash_isolation="PASS",
                    growing_source_lanes=growing,growing_source_parity="PASS",
                    growing_source_bidirectional_isolation="PASS",resource_qualification=resources)
    finally:
        pub.stop()
        journal.close()


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--cycles",type=int,default=360)
    args=parser.parse_args()
    if not 120<=args.cycles<=6000:
        parser.error("cycles must be 120..6000")
    with TemporaryDirectory(prefix="impulse-compact-benchmark-") as tmp:
        result=benchmark(Path(tmp),args.cycles)
    print(json.dumps(result,indent=2,sort_keys=True,allow_nan=False))


if __name__=="__main__":
    main()
