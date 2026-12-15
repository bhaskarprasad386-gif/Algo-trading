"""Single-caller committed history shadow consumer, not a live adapter.

Read one verified committed page, stage its exact prefix, process selected
records on one sequenced worker and advance only after all receipts.
No persisted cursor without persisted engine state. No alert authority.
"""
from dataclasses import replace
from datetime import datetime, timezone
from time import monotonic

from app.market_data.shared_index_external_replay import ExternalReplayUnavailable, ReceiptVerifiedReplayPage
from app.market_data.shared_index_projection_lineage import (
    SequencedProjectionObservation, projection_prefix,
)
from .early_impulse_durable_bootstrap import IST, RecoveryBoundary
from .early_impulse_history_process import MAX_RECORDS
from .early_impulse_provider_session import ProviderSessionFence, SessionDecision
from .early_impulse_sequence_handover import SequenceHandoverGate, PrefixReceipt


class CommittedHistoryConsumer:
    def __init__(self, reader, transport, *, boundary, setup, identities,
                 prior_shards=(), page_size=128, budget_seconds=5., commit_hook=None,
                 require_receipt_proof=False):
        self.reader,self.transport=reader,transport
        self._closed=False
        self._fenced=False
        self._commit_hook=commit_hook
        self._require_receipt_proof=require_receipt_proof
        try:
            if (not isinstance(boundary,RecoveryBoundary)
                or type(page_size) is not int or not 1<=page_size<=256
                or not 0<budget_seconds<=60 or type(require_receipt_proof) is not bool):
                raise ValueError("bounded committed consumer required")
            keys=set(setup["roles"])
            pair=setup.get("selection")
            if pair:
                keys.update((pair["ce_key"],pair["pe_key"]))
            if keys!=set(identities):
                raise ValueError("selected identity mismatch")
            self.gate=SequenceHandoverGate(stream_id=boundary.stream_id,
                after_sequence=boundary.after_sequence,replay_through=boundary.through_sequence,
                roster=boundary.roster,identities=identities)
            self.boundary=boundary
            self._shards=tuple(prior_shards)
            self._fence=ProviderSessionFence(keys)
            self._generation=setup["generation"]
            self._mono,self._wall=setup["mono"],setup["wall"]
            self._sequence=0
            self._counts={key:0 for key in keys}
            self._pages=self._decisions=self._source_observations=0
            self.page_size,self.budget_seconds=page_size,budget_seconds
            if transport.request("setup",**setup)!={"configured":True}:
                raise ExternalReplayUnavailable("worker setup mismatch")
        except Exception:
            self._fenced=True
            self.close()
            raise

    def consume_once(self, *, through_sequence=None):
        if self._closed or self._fenced:
            raise ExternalReplayUnavailable("committed consumer retired")
        try:
            started=monotonic()
            before=self.gate.snapshot()
            cursor=before["cursor"]
            limit=self.page_size
            end=self.boundary.through_sequence if cursor<self.boundary.through_sequence else None
            if through_sequence is not None:
                if type(through_sequence) is not int or through_sequence<cursor:
                    raise ValueError("invalid explicit continuation end")
                if through_sequence==cursor:
                    return 0
                end=through_sequence if end is None else min(end,through_sequence)
            if end is not None:
                limit=min(limit,end-cursor)
            read=self.reader.proof_page if self._require_receipt_proof else self.reader.page
            page=read(after_sequence=cursor,limit=limit,
                expected_stream=self.boundary.stream_id,prior_shards=self._shards)
            if self._require_receipt_proof and type(page) is not ReceiptVerifiedReplayPage:
                raise ExternalReplayUnavailable("receipt-verified page required")
            if (page.stream_id!=self.boundary.stream_id or page.after_sequence!=cursor
                or type(page.committed_sequence) is not int
                or page.committed_sequence<before["committed_sequence"]
                or len(page.observations)>limit):
                raise ExternalReplayUnavailable("committed page provenance mismatch")
            if not page.observations:
                if page.committed_sequence!=cursor:
                    raise ExternalReplayUnavailable("unreadable committed suffix")
                self._shards=page.shards
                return 0
            if self._require_receipt_proof:
                # A row-count limit is not a numeric cursor limit with holes.
                # Only take an initial sub-prefix of the verified page. The
                # same proof reader will re-read its remaining suffix later.
                if end is not None and page.next_sequence>end:
                    kept=tuple(o for o in page.observations if o.sequence<=end)
                    if not kept or kept[-1].sequence!=end:
                        raise ExternalReplayUnavailable("explicit boundary is not a committed observation")
                    page=replace(page,observations=kept)
                selected=self.gate.stage_verified_page(page)
            else:
                observations=tuple(SequencedProjectionObservation(o.sequence,o.record,o.preflight_roster)
                                   for o in page.observations)
                prefix=projection_prefix({"stream_id":page.stream_id,"committed_sequence":page.committed_sequence},
                    cursor,page.next_sequence,observations)
                selected=self.gate.stage(prefix)
            processed=[]
            batch=[]
            def flush():
                if not batch:
                    return
                if monotonic()-started>=self.budget_seconds:
                    raise ExternalReplayUnavailable("committed page budget exhausted")
                results=self.transport.request("consume_sequenced",events=list(batch))
                if not isinstance(results,list) or len(results)!=len(batch):
                    raise ExternalReplayUnavailable("partial worker acknowledgement")
                for row,event in zip(results,batch):
                    if (type(row) is not dict or type(row.get("sequence")) is not int
                        or row["sequence"]!=event["sequence"]
                        or type(row.get("journal_sequence")) is not int
                        or row["journal_sequence"]!=event["journal_sequence"]):
                        raise ExternalReplayUnavailable("worker journal receipt mismatch")
                    processed.append(row["journal_sequence"])
                    self._decisions+=int(row["decision"] is not None)
                batch.clear()
            for obs in selected:
                r=obs.record
                received,wall=r.received_at_monotonic_ns,r.received_at_wall_ns
                if (type(received) is not int or received<=0 or type(wall) is not int or wall<=0
                    or datetime.fromtimestamp(wall//10**9,timezone.utc).astimezone(IST).date().isoformat()
                        !=self.boundary.trading_day):
                    raise ExternalReplayUnavailable("session clock mismatch")
                key=r.instrument.value
                disposition=self._fence.observe(key,r.provider_session_id,received)
                # A rejected selected row needs an explicit disposition
                # receipt before advancing over it. Not an age rejection.
                if disposition in (SessionDecision.REJECT,SessionDecision.EXHAUSTED):
                    raise ExternalReplayUnavailable("provider sequence/session proof unavailable")
                if disposition is SessionDecision.CHANGED:
                    self._generation+=1
                    self._counts=dict.fromkeys(self._counts,0)
                if received>=self._mono:
                    self._mono,self._wall=received,wall
                self._sequence+=1
                self._counts[key]+=1
                raw=r.as_dict()
                raw["payload"]={}
                batch.append(dict(sequence=self._sequence,journal_sequence=obs.sequence,
                    generation=self._generation,mono=self._mono,wall=self._wall,record=raw))
                if len(batch)==MAX_RECORDS:
                    flush()
            flush()
            if monotonic()-started>=self.budget_seconds:
                raise ExternalReplayUnavailable("committed page budget exhausted")
            receipt=PrefixReceipt(page.stream_id,cursor,page.next_sequence,tuple(processed))
            if self._commit_hook is not None:
                # The hook may persist a reconstruction recipe only after
                # all actual worker receipts have been verified. Any failure
                # retires this worker before it can process another page.
                self._commit_hook(page,receipt,self)
            self.gate.acknowledge(receipt)
            self._shards=page.shards
            self._pages+=1
            self._source_observations+=len(page.observations)
            return len(page.observations)
        except Exception:
            self._fenced=True
            self.gate.abort()
            self.close()
            raise

    def snapshot(self):
        return {**self.gate.snapshot(),"closed":self._closed,"pages":self._pages,
                "worker_observations":self._sequence,"generation":self._generation,
                "source_observations":self._source_observations,
                "receipt_proof_required":self._require_receipt_proof,
                "final_generation_counts":dict(self._counts),"historical_decisions":self._decisions,
                "warmup_complete":not self._fenced and not self._closed
                    and self.gate.snapshot()["phase"]=="CONTINUATION" and all(self._counts.values())}

    def close(self):
        if not self._closed:
            self._closed=True
            self.transport.close()
