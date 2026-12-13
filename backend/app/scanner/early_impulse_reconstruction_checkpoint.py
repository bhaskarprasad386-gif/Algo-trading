"""Atomic private cursor + deterministic reconstruction recipe, shadow only.

No arbitrary object deserialization, no serialized runner internals, no live
authority. Rebuild the entire bounded proven prefix before continuation.
"""
from dataclasses import asdict
from hashlib import sha256
import json
from time import monotonic

from app.market_data.shared_index_external_projection import ExternalProjectionCheckpoint
from app.market_data.shared_index_external_replay import ExternalReplayUnavailable
from .early_impulse_committed_consumer import CommittedHistoryConsumer
from .early_impulse_durable_bootstrap import MAX_BOOTSTRAP_ROWS

CONTRACT = "impulse-reconstruction-v1"
PROOF_CONTRACT = "impulse-reconstruction-proof-v1"
EMPTY_DIGEST = "0"*64


def _encoded(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=True,
                      allow_nan=False).encode("ascii")


def _fingerprint(value):
    return sha256(_encoded(value)).hexdigest()


class ReconstructionCheckpointConsumer:
    """Owns a private checkpoint lease and one explicitly bootstrapped worker.

    The persisted state is a recipe and fingerprint, not executable state.
    Only start-zero bounded prefixes are supported by this checkpoint format.
    The source must retain the entire committed prefix. A caller owns the
    transport and checkpoint only until passing them to this constructor.
    """
    def __init__(self, reader, transport, checkpoint, *, boundary, setup, identities,
                 page_size=128, recovery_budget_seconds=20., require_receipt_proof=False):
        self.checkpoint=checkpoint
        self.transport=transport
        self.consumer=None
        self._closed=False
        self._digest=EMPTY_DIGEST
        self._rebuilding=False
        self._recovered_cursor=0
        try:
            if (not isinstance(checkpoint,ExternalProjectionCheckpoint)
                or type(require_receipt_proof) is not bool
                or checkpoint.reducer_contract!=(PROOF_CONTRACT if require_receipt_proof else CONTRACT)
                or boundary.after_sequence!=0
                or not 0<recovery_budget_seconds<=60):
                raise ValueError("bounded start-zero reconstruction checkpoint required")
            if hasattr(reader,"base") and checkpoint.directory==reader.base.parent:
                raise ValueError("private checkpoint directory required")
            plan=dict(boundary=asdict(boundary),setup=setup,identities=identities)
            if require_receipt_proof:
                plan["receipt_proof_required"]=True
            self._plan=_fingerprint(plan)
            stream,cursor,shards,prior=checkpoint.load_projection()
            if cursor:
                if (stream!=boundary.stream_id or cursor>MAX_BOOTSTRAP_ROWS
                    or type(prior) is not dict or set(prior)!={"plan","prefix_digest","worker_digest"}
                    or prior["plan"]!=self._plan):
                    raise ExternalReplayUnavailable("reconstruction checkpoint identity mismatch")
            elif prior or stream is not None:
                raise ExternalReplayUnavailable("unexpected empty checkpoint state")
            self._rebuilding=bool(cursor)
            self._recipe=None
            self.consumer=CommittedHistoryConsumer(reader,transport,boundary=boundary,
                setup=setup,identities=identities,prior_shards=shards,page_size=page_size,
                commit_hook=self._acknowledged,require_receipt_proof=require_receipt_proof)
            if cursor:
                deadline=monotonic()+recovery_budget_seconds
                while self.consumer.snapshot()["cursor"]<cursor:
                    if monotonic()>=deadline:
                        raise ExternalReplayUnavailable("reconstruction budget exhausted")
                    if not self.consumer.consume_once(through_sequence=cursor):
                        raise ExternalReplayUnavailable("reconstruction prefix unavailable")
                if monotonic()>=deadline or self._recipe!=prior:
                    raise ExternalReplayUnavailable("reconstruction fingerprint mismatch")
                self._recovered_cursor=cursor
            self._rebuilding=False
        except Exception:
            self.close()
            raise

    def _acknowledged(self,page,receipt,consumer):
        if page.next_sequence>MAX_BOOTSTRAP_ROWS:
            raise ExternalReplayUnavailable("reconstruction range exhausted")
        # Canonical per-row chain is independent of page and IPC batch sizes.
        # Source raw SDK payload is not part of the detached worker input.
        digest=self._digest
        for obs in page.observations:
            record=obs.record.as_dict()
            record["payload"]={}
            row=dict(sequence=obs.sequence,record=record,
                     roster=asdict(obs.preflight_roster) if obs.preflight_roster is not None else None)
            digest=sha256(bytes.fromhex(digest)+_encoded(row)).hexdigest()
        # Snapshot is evaluated on deterministic replay clocks. The digest
        # covers the exposed worker state plus parent generation/counters;
        # it does not claim to serialize every hidden calculation variable.
        worker=self.transport.request("snapshot")
        if (worker.get("sequence")!=consumer._sequence
            or worker.get("generation")!=consumer._generation
            or worker.get("live_alert_authority") is not False):
            raise ExternalReplayUnavailable("worker checkpoint state mismatch")
        recipe={"plan":self._plan,"prefix_digest":digest,
                "worker_digest":_fingerprint(dict(worker=worker,
                    counts=consumer._counts,decisions=consumer._decisions))}
        if not self._rebuilding:
            self.checkpoint.commit_projection(page,recipe)
        self._digest=digest
        self._recipe=recipe

    def consume_once(self):
        if self._closed:
            raise ExternalReplayUnavailable("reconstruction consumer closed")
        try:
            if self.consumer.snapshot()["cursor"]>=MAX_BOOTSTRAP_ROWS:
                raise ExternalReplayUnavailable("reconstruction range exhausted")
            return self.consumer.consume_once(through_sequence=MAX_BOOTSTRAP_ROWS)
        except Exception:
            self.close()
            raise

    def snapshot(self):
        return {**self.consumer.snapshot(),"checkpoint_mode":"ATOMIC_RECONSTRUCTION_RECIPE",
                "recovered_cursor":self._recovered_cursor,"closed":self._closed,
                "durable_checkpoint":True,"serialized_engine_state":False,
                "live_alert_authority":False}

    def close(self):
        if self._closed:
            return
        self._closed=True
        try:
            if self.consumer is not None:
                self.consumer.close()
            else:
                self.transport.close()
        finally:
            self.checkpoint.close()
