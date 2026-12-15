"""Private atomic compact worker + provider state and committed source cursor.

Proof-only, single caller, detached shadow. Existing journal/other checkpoint
formats are untouched. No publication authority or broker ownership.
"""
from dataclasses import asdict, replace
from hashlib import sha256
import json
from time import monotonic, thread_time_ns

from app.market_data.shared_index_external_replay import (
    ExternalConsumerCheckpoint,ExternalReplayUnavailable,ReceiptVerifiedReplayPage,
)
from app.market_data.shared_index_external_projection import _encode_state,MAX_STATE_BYTES
from .early_impulse_durable_bootstrap import RecoveryBoundary
from .early_impulse_committed_consumer import CommittedHistoryConsumer
from .early_impulse_checkpoint_ipc import export_checkpoint,restore_checkpoint,_encode
from .early_impulse_engine_state import _config,MAX_BYTES
from .early_impulse_provider_state import export_provider_state,restore_provider_state
from .early_impulse_sequence_handover import SequenceHandoverGate

CONTRACT="impulse-atomic-engine-v1"
MAX_SEQUENCE=2**63-1
MAX_GROUP_PAGES=4


def _nat(value):
    return type(value) is int and 0<=value<=MAX_SEQUENCE


def _canonical(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def _digest(metadata,worker):
    # Length prefix prevents ambiguous concatenation.
    header=_canonical(metadata)
    digest=sha256()
    digest.update(len(header).to_bytes(8,"big"))
    digest.update(header)
    digest.update(worker)
    return digest.hexdigest()


class AtomicEngineCheckpoint(ExternalConsumerCheckpoint):
    APPLICATION_ID=0x494d5043

    def __init__(self,directory,name,*,boundary,setup,identities):
        if not isinstance(boundary,RecoveryBoundary):
            raise ValueError("explicit checkpoint boundary required")
        self.boundary=boundary
        self.config=_config(setup)
        self.plan=sha256(_canonical(dict(contract=CONTRACT,boundary=asdict(boundary),
            config=self.config,identities=identities))).hexdigest()
        self.keys=frozenset(identities)
        self.initial_generation=setup["generation"]
        self.initial_mono=setup["mono"]
        super().__init__(directory,name)
        try:
            self.load_compact()
        except BaseException:
            self.close()
            raise

    def _initial_checkpoint_cursor(self):
        return self.boundary.after_sequence

    def _initialize_schema(self,db):
        super()._initialize_schema(db)
        db.execute("CREATE TABLE compact_state (singleton INTEGER PRIMARY KEY CHECK(singleton=1), "
            "contract TEXT NOT NULL, stream_id TEXT NOT NULL, sequence INTEGER NOT NULL, "
            "updated_at_ns INTEGER NOT NULL, parent_json TEXT NOT NULL, "
            "worker_blob BLOB NOT NULL, digest TEXT NOT NULL)")

    def _validate_schema(self,db):
        super()._validate_schema(db)
        db.execute("SELECT contract,stream_id,sequence,updated_at_ns,parent_json,worker_blob,digest "
                   "FROM compact_state LIMIT 0")

    def commit(self,page):
        raise ExternalReplayUnavailable("compact checkpoint requires atomic worker and provider state")

    def _validate_state(self,parent,worker,cursor,shards):
        fields={"plan","generation","mono","wall","worker_sequence","last_journal_sequence",
                "counts","decisions","source_observations","pages","committed_sequence","provider"}
        if type(parent) is not dict or set(parent)!=fields or parent["plan"]!=self.plan:
            raise ExternalReplayUnavailable("compact checkpoint plan mismatch")
        numbers=fields-{"plan","counts","provider","last_journal_sequence"}
        if any(not _nat(parent[k]) for k in numbers):
            raise ExternalReplayUnavailable("compact checkpoint counter mismatch")
        seq=parent["worker_sequence"]
        source=parent["source_observations"]
        last=parent["last_journal_sequence"]
        if (not self.boundary.after_sequence<cursor<=parent["committed_sequence"]
            or not 0<source<=cursor-self.boundary.after_sequence
            or not 0<parent["pages"]<=source
            or not 0<=parent["decisions"]<=seq<=source
            or parent["mono"]<self.initial_mono or not parent["wall"]
            or parent["generation"]<self.initial_generation
            or (seq==0 and last is not None)
            or (seq>0 and (not _nat(last) or not self.boundary.after_sequence<last<=cursor))
            or not shards or any(len(s)!=5 or not _nat(s[4]) or s[4]>cursor for s in shards)
            or max(s[1] for s in shards)!=parent["committed_sequence"]):
            raise ExternalReplayUnavailable("compact checkpoint watermark mismatch")
        counts=parent["counts"]
        if (type(counts) is not dict or set(counts)!=self.keys
            or any(not _nat(v) for v in counts.values()) or sum(counts.values())>seq):
            raise ExternalReplayUnavailable("compact checkpoint count mismatch")
        fence=restore_provider_state(parent["provider"],expected_keys=self.keys,
                                    maximum_receive_ns=parent["mono"])
        if (fence.exhausted or parent["generation"]!=self.initial_generation+
            sum(len(s.retired) for s in fence._states.values())):
            raise ExternalReplayUnavailable("compact provider generation mismatch")
        if type(worker) is not bytes or not 0<len(worker)<=MAX_BYTES:
            raise ExternalReplayUnavailable("compact worker size mismatch")
        state=json.loads(worker)
        if (_encode(state)!=worker or state.get("config")!=self.config
            or type(state.get("sequence")) is not int or state["sequence"]!=seq
            or state.get("journal_sequence")!=last
            or type(state.get("generation")) is not int or state["generation"]!=parent["generation"]
            or state.get("clocks")!=[parent["mono"],parent["wall"]]):
            raise ExternalReplayUnavailable("compact worker identity mismatch")
        return fence

    def load_compact(self):
        stream,cursor,shards=self.load()
        db=self._connection()
        meta=db.execute("SELECT stream_id,sequence,updated_at_ns,shards_json FROM checkpoint WHERE singleton=1").fetchone()
        row=db.execute("SELECT contract,stream_id,sequence,updated_at_ns,"
            "CASE WHEN length(CAST(parent_json AS BLOB))<=? THEN parent_json ELSE NULL END,"
            "CASE WHEN length(worker_blob)<=? THEN worker_blob ELSE NULL END,digest "
            "FROM compact_state WHERE singleton=1",(MAX_STATE_BYTES,MAX_BYTES)).fetchone()
        if meta is None and row is None:
            return None,0,(),None,None
        if (meta is None or row is None or row[0]!=CONTRACT or tuple(row[1:4])!=tuple(meta[:3])
            or stream!=self.boundary.stream_id or type(row[4]) is not str or type(row[5]) is not bytes):
            raise ExternalReplayUnavailable("compact state and cursor disagree")
        encoded,worker,digest=row[4:]
        if _digest([CONTRACT,*meta,encoded],worker)!=digest:
            raise ExternalReplayUnavailable("compact checkpoint checksum mismatch")
        parent=json.loads(encoded)
        if _encode_state(parent)!=encoded:
            raise ExternalReplayUnavailable("noncanonical compact parent state")
        self._validate_state(parent,worker,cursor,shards)
        return stream,cursor,shards,parent,worker

    def commit_group(self,group,consumer,export_worker):
        """Commit an already locally acknowledged group; no public ACK yet.

        The trusted consumer captured every exact gate receipt before local
        acknowledgement. This method is never an external proof decoder.
        A failure retires the complete speculative group and its worker.
        """
        if not 1<=len(group)<=MAX_GROUP_PAGES:
            raise ExternalReplayUnavailable("compact group size mismatch")
        _,old_cursor,_,prior,previous_worker=self.load_compact()
        origin=self.boundary.after_sequence if prior is None else old_cursor
        expected=origin
        rows=[]
        selected=[]
        for page,receipt in group:
            if (type(page) is not ReceiptVerifiedReplayPage
                or page.stream_id!=self.boundary.stream_id
                or page.after_sequence!=expected
                or receipt.stream_id!=page.stream_id
                or receipt.after_sequence!=page.after_sequence
                or receipt.next_sequence!=page.next_sequence
                or not 1<=len(page.observations)<=256):
                raise ExternalReplayUnavailable("compact group receipt mismatch")
            exact=tuple(o.sequence for o in page.observations
                        if o.record.instrument.value in self.keys)
            if receipt.processed_sequences!=exact:
                raise ExternalReplayUnavailable("compact group selected receipt mismatch")
            selected.extend(exact)
            rows.extend(page.observations)
            expected=page.next_sequence
        last_page=group[-1][0]
        gate=consumer.gate.snapshot()
        if (gate["pending"] or gate["phase"]=="FENCED" or gate["cursor"]!=expected
            or gate["committed_sequence"]!=last_page.committed_sequence):
            raise ExternalReplayUnavailable("compact group gate mismatch")
        # Only concatenate already verified, locally acknowledged pages.
        # No invented gap proof or filtered source rows.
        aggregate=replace(last_page,after_sequence=origin,observations=tuple(rows))
        last=(selected[-1] if selected else prior["last_journal_sequence"] if prior else None)
        parent=dict(plan=self.plan,generation=consumer._generation,mono=consumer._mono,
            wall=consumer._wall,worker_sequence=consumer._sequence,last_journal_sequence=last,
            counts=dict(consumer._counts),decisions=consumer._decisions,
            source_observations=consumer._source_observations,
            pages=consumer._pages,committed_sequence=last_page.committed_sequence,
            provider=export_provider_state(consumer._fence))
        if (consumer._sequence!=(prior["worker_sequence"] if prior else 0)+len(selected)
            or consumer._source_observations!=(prior["source_observations"] if prior else 0)+len(rows)
            or consumer._pages!=(prior["pages"] if prior else 0)+len(group)):
            raise ExternalReplayUnavailable("compact group predecessor mismatch")
        # A group with no selected rows never mutates the worker. Reuse the
        # verified predecessor blob instead of issuing another IPC export.
        reused=not selected and previous_worker is not None
        worker=previous_worker if reused else export_worker()
        self._validate_state(parent,worker,aggregate.next_sequence,aggregate.shards)
        encoded=_encode_state(parent)
        values=self._checkpoint_values(aggregate)
        stream,seq,shards_json,updated=values
        digest=_digest([CONTRACT,stream,seq,updated,shards_json,encoded],worker)
        db=self._connection()
        with db:
            self._write_checkpoint(db,values)
            self._write_compact(db,(CONTRACT,stream,seq,updated,encoded,worker,digest))
        return len(worker),reused

    @staticmethod
    def _write_compact(db,values):
        db.execute("INSERT INTO compact_state VALUES(1,?,?,?,?,?,?,?) "
            "ON CONFLICT(singleton) DO UPDATE SET contract=excluded.contract,"
            "stream_id=excluded.stream_id,sequence=excluded.sequence,updated_at_ns=excluded.updated_at_ns,"
            "parent_json=excluded.parent_json,worker_blob=excluded.worker_blob,digest=excluded.digest",values)


class AtomicEngineConsumer:
    """Opt-in detached continuous consumer; restore exact compact state before reading suffix."""

    def __init__(self,reader,transport,checkpoint,*,boundary,setup,identities,page_size=128,
                 max_group_pages=1,group_budget_seconds=5.):
        self.transport,self.checkpoint=transport,checkpoint
        self.consumer=None
        self._closed=False
        self._recovered_cursor=0
        self._group=None
        self._durable_snapshot=None
        self._commits=self._exports=self._reuses=self._worker_bytes=0
        self._last_group_pages=self._last_group_ms=self._last_group_cpu_ms=None
        self._last_commit_ms=self._max_commit_ms=None
        try:
            if (type(max_group_pages) is not int or not 1<=max_group_pages<=MAX_GROUP_PAGES
                or type(group_budget_seconds) not in (int,float)
                or not 0<group_budget_seconds<=20):
                raise ValueError("bounded compact group policy required")
            self.max_group_pages=max_group_pages
            self.group_budget_seconds=group_budget_seconds
            if (type(checkpoint) is not AtomicEngineCheckpoint or checkpoint.boundary!=boundary
                or checkpoint.config!=_config(setup)
                or checkpoint.plan!=sha256(_canonical(dict(contract=CONTRACT,boundary=asdict(boundary),
                    config=_config(setup),identities=identities))).hexdigest()
                or checkpoint.directory==reader.base.parent):
                raise ValueError("private compact checkpoint identity required")
            stream,cursor,shards,parent,worker=checkpoint.load_compact()
            self.consumer=CommittedHistoryConsumer(reader,transport,boundary=boundary,setup=setup,
                identities=identities,prior_shards=shards,page_size=page_size,
                commit_hook=self._acknowledged,require_receipt_proof=True)
            if parent is not None:
                receipt=restore_checkpoint(transport,worker)
                if (receipt["sequence"]!=parent["worker_sequence"]
                    or receipt["journal_sequence"]!=parent["last_journal_sequence"]
                    or receipt["generation"]!=parent["generation"]):
                    raise ExternalReplayUnavailable("restored worker receipt mismatch")
                c=self.consumer
                c.gate=SequenceHandoverGate(stream_id=stream,after_sequence=cursor,
                    replay_through=max(cursor,boundary.through_sequence),
                    roster=boundary.roster,identities=identities)
                c.gate._committed=parent["committed_sequence"]
                c._fence=restore_provider_state(parent["provider"],expected_keys=identities,
                                                maximum_receive_ns=parent["mono"])
                c._generation,c._mono,c._wall=parent["generation"],parent["mono"],parent["wall"]
                c._sequence,c._counts=parent["worker_sequence"],dict(parent["counts"])
                c._pages,c._decisions=parent["pages"],parent["decisions"]
                c._source_observations=parent["source_observations"]
                self._recovered_cursor=cursor
            self._durable_snapshot=self.consumer.snapshot()
        except Exception:
            self.close()
            raise

    def _acknowledged(self,page,receipt,consumer):
        if (self._group is None or len(self._group)>=self.max_group_pages
            or type(page) is not ReceiptVerifiedReplayPage
            or consumer.gate._pending!=(receipt,page.committed_sequence)):
            raise ExternalReplayUnavailable("compact staged receipt unavailable")
        self._group.append((page,receipt))

    def consume_once(self):
        if self._closed or self._group is not None:
            raise ExternalReplayUnavailable("compact consumer closed or busy")
        started,cpu=monotonic(),thread_time_ns()
        self._group=[]
        try:
            total=0
            for _ in range(self.max_group_pages):
                count=self.consumer.consume_once()
                total+=count
                if not count or monotonic()-started>=self.group_budget_seconds:
                    break
            if self._group:
                if total!=sum(len(page.observations) for page,_ in self._group):
                    raise ExternalReplayUnavailable("compact group row accounting mismatch")
                commit_started=monotonic()
                size,reused=self.checkpoint.commit_group(self._group,self.consumer,
                    lambda:export_checkpoint(self.transport))
                self._last_commit_ms=round((monotonic()-commit_started)*1000,3)
                self._max_commit_ms=max(self._last_commit_ms,self._max_commit_ms or 0.)
                self._commits+=1
                self._exports+=int(not reused)
                self._reuses+=int(reused)
                self._worker_bytes+=size
            # Only now expose the cursor to the supervisor or external status.
            self._durable_snapshot=self.consumer.snapshot()
            self._last_group_pages=len(self._group)
            return total
        except Exception:
            self.close()
            raise
        finally:
            self._group=None
            self._last_group_ms=round((monotonic()-started)*1000,3)
            self._last_group_cpu_ms=round((thread_time_ns()-cpu)/1e6,3)

    def snapshot(self):
        state=dict(self._durable_snapshot)
        if self._closed:
            state["closed"]=True
            state["warmup_complete"]=False
        return {**state,"checkpoint_mode":"ATOMIC_COMPACT_ENGINE",
                "checkpoint_plan":self.checkpoint.plan,
                "recovered_cursor":self._recovered_cursor,"closed":self._closed,
                "origin_sequence":self.checkpoint.boundary.after_sequence,
                "durable_checkpoint":True,"serialized_engine_state":True,
                "checkpoint_metrics":{"max_group_pages":self.max_group_pages,
                    "commits":self._commits,"worker_exports":self._exports,
                    "unchanged_worker_reuses":self._reuses,"worker_blob_bytes_written":self._worker_bytes,
                    "last_group_pages":self._last_group_pages,"last_group_ms":self._last_group_ms,
                    "last_parent_thread_cpu_ms":self._last_group_cpu_ms,
                    "last_commit_ms":self._last_commit_ms,"max_commit_ms":self._max_commit_ms},
                "live_alert_authority":False}

    def close(self):
        if self._closed:
            return
        self._closed=True
        try:
            if self.consumer is not None:self.consumer.close()
            else:self.transport.close()
        finally:
            self.checkpoint.close()
