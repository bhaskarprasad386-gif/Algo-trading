"""Private atomic compact worker + provider state and committed source cursor.

Proof-only, single caller, detached shadow. Existing journal/other checkpoint
formats are untouched. No publication authority or broker ownership.
"""
from dataclasses import asdict
from hashlib import sha256
import json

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


def _nat(value):
    return type(value) is int and 0<=value<=MAX_SEQUENCE


def _canonical(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def _digest(metadata,worker):
    # Length prefix prevents ambiguous concatenation.
    header=_canonical(metadata)
    return sha256(len(header).to_bytes(8,"big")+header+worker).hexdigest()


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

    def commit_acknowledged(self,page,receipt,consumer,worker):
        # Only the exact staged receipt from the single-caller consumer is
        # allowed to persist. Called after all worker receipts, before gate ACK.
        if (type(page) is not ReceiptVerifiedReplayPage
            or page.stream_id!=self.boundary.stream_id
            or consumer.gate._pending!=(receipt,page.committed_sequence)
            or receipt.after_sequence!=page.after_sequence
            or receipt.next_sequence!=page.next_sequence):
            raise ExternalReplayUnavailable("compact checkpoint requires staged verified receipt")
        _,old_cursor,_,prior,_=self.load_compact()
        last=(receipt.processed_sequences[-1] if receipt.processed_sequences else
              prior["last_journal_sequence"] if prior else None)
        parent=dict(plan=self.plan,generation=consumer._generation,mono=consumer._mono,
            wall=consumer._wall,worker_sequence=consumer._sequence,last_journal_sequence=last,
            counts=dict(consumer._counts),decisions=consumer._decisions,
            source_observations=consumer._source_observations+len(page.observations),
            pages=consumer._pages+1,committed_sequence=page.committed_sequence,
            provider=export_provider_state(consumer._fence))
        if (consumer._sequence!=(prior["worker_sequence"] if prior else 0)+len(receipt.processed_sequences)
            or consumer._source_observations!=(prior["source_observations"] if prior else 0)
            or consumer._pages!=(prior["pages"] if prior else 0)):
            raise ExternalReplayUnavailable("compact checkpoint predecessor mismatch")
        self._validate_state(parent,worker,page.next_sequence,page.shards)
        encoded=_encode_state(parent)
        values=self._checkpoint_values(page)
        stream,seq,shards_json,updated=values
        digest=_digest([CONTRACT,stream,seq,updated,shards_json,encoded],worker)
        db=self._connection()
        with db:
            self._write_checkpoint(db,values)
            self._write_compact(db,(CONTRACT,stream,seq,updated,encoded,worker,digest))

    @staticmethod
    def _write_compact(db,values):
        db.execute("INSERT INTO compact_state VALUES(1,?,?,?,?,?,?,?) "
            "ON CONFLICT(singleton) DO UPDATE SET contract=excluded.contract,"
            "stream_id=excluded.stream_id,sequence=excluded.sequence,updated_at_ns=excluded.updated_at_ns,"
            "parent_json=excluded.parent_json,worker_blob=excluded.worker_blob,digest=excluded.digest",values)


class AtomicEngineConsumer:
    """Opt-in detached continuous consumer; restore exact compact state before reading suffix."""

    def __init__(self,reader,transport,checkpoint,*,boundary,setup,identities,page_size=128):
        self.transport,self.checkpoint=transport,checkpoint
        self.consumer=None
        self._closed=False
        self._recovered_cursor=0
        try:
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
        except Exception:
            self.close()
            raise

    def _acknowledged(self,page,receipt,consumer):
        raw=export_checkpoint(self.transport)
        self.checkpoint.commit_acknowledged(page,receipt,consumer,raw)

    def consume_once(self):
        if self._closed:
            raise ExternalReplayUnavailable("compact consumer closed")
        try:
            return self.consumer.consume_once()
        except Exception:
            self.close()
            raise

    def snapshot(self):
        return {**self.consumer.snapshot(),"checkpoint_mode":"ATOMIC_COMPACT_ENGINE",
                "recovered_cursor":self._recovered_cursor,"closed":self._closed,
                "origin_sequence":self.checkpoint.boundary.after_sequence,
                "durable_checkpoint":True,"serialized_engine_state":True,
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
