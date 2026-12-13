"""Bounded, read-only durable bootstrap for a detached Impulse shadow.

An explicit, externally proven range is required. Never infer an owner
attachment from a journal stamp, skip a gap, or turn historical decisions
into live notifications. A successful bootstrap leaves its transport open
for shadow research; the caller owns retirement. No persisted cursor is
advanced ahead of worker state.
"""
from dataclasses import dataclass
from datetime import datetime, timezone
from time import monotonic
from zoneinfo import ZoneInfo

from app.market_data.shared_admission_roster import AdmissionRosterStamp
from app.market_data.shared_index_external_replay import ExternalReplayUnavailable
from .early_impulse_history_process import MAX_RECORDS
from .early_impulse_provider_session import ProviderSessionFence, SessionDecision

IST = ZoneInfo("Asia/Kolkata")
MAX_BOOTSTRAP_ROWS = 32768
PAGE_SIZE = 128


def record_identity(r):
    return (r.instrument.value, r.symbol, r.instrument_type.value, r.underlying,
            r.expiry, r.strike, r.option_type.value if r.option_type else None, r.expiry_type)


@dataclass(frozen=True)
class RecoveryBoundary:
    stream_id: str
    after_sequence: int
    through_sequence: int
    roster: AdmissionRosterStamp
    trading_day: str

    def __post_init__(self):
        if (not isinstance(self.stream_id, str) or not self.stream_id or len(self.stream_id)>128
            or type(self.after_sequence) is not int or type(self.through_sequence) is not int
            or not 0 <= self.after_sequence < self.through_sequence < 2**63
            or self.through_sequence-self.after_sequence > MAX_BOOTSTRAP_ROWS
            or not isinstance(self.roster, AdmissionRosterStamp)
            or self.roster.descriptor_sha256 is None):
            raise ValueError("bounded explicit recovery identity required")
        day=datetime.strptime(self.trading_day,"%Y-%m-%d").date()
        if day.isoformat()!=self.trading_day:
            raise ValueError("canonical trading day required")


def bootstrap_shadow(reader, transport, *, boundary, setup, identities,
                     prior_shards=(), budget_seconds=20.):
    """Rebuild one shadow from a caller-certified start and fixed committed end.

    identities must be the exact current research plan descriptors, including
    CE/PE if selected. This is deliberately not automatic live recovery:
    roster evidence is membership, not owner attachment; start completeness
    and the live cutover cannot be inferred from the journal alone.
    """
    try:
        if not isinstance(boundary, RecoveryBoundary) or not 0 < budget_seconds <= 60:
            raise ValueError("invalid recovery budget")
        keys=set(setup["roles"])
        pair=setup.get("selection")
        if pair is not None:
            keys.update((pair["ce_key"],pair["pe_key"]))
        if set(identities)!=keys or any(not isinstance(v,(tuple,list)) or len(v)!=8 or v[0]!=k
                                        for k,v in identities.items()):
            raise ValueError("exact recovery descriptor map required")
        fence=ProviderSessionFence(keys)
        deadline=monotonic()+budget_seconds
        cursor=boundary.after_sequence
        generation=setup["generation"]
        mono,wall=setup["mono"],setup["wall"]
        shards=tuple(prior_shards)
        sequence=0
        counts={k:0 for k in keys}
        retired=0
        decisions=0
        batch=[]
        if transport.request("setup",**setup)!={"configured":True}:
            raise ExternalReplayUnavailable("recovery setup rejected")

        def flush():
            nonlocal decisions
            if not batch:
                return
            if monotonic()>=deadline:
                raise ExternalReplayUnavailable("bootstrap budget exhausted")
            result=transport.request("consume",events=list(batch))
            if len(result)!=len(batch) or any(r["sequence"]!=e["sequence"] for r,e in zip(result,batch)):
                raise ExternalReplayUnavailable("bootstrap worker receipt mismatch")
            decisions+=sum(r["decision"] is not None for r in result)
            batch.clear()

        while cursor<boundary.through_sequence:
            if monotonic()>=deadline:
                raise ExternalReplayUnavailable("bootstrap budget exhausted")
            page=reader.page(after_sequence=cursor,limit=min(PAGE_SIZE,boundary.through_sequence-cursor),
                expected_stream=boundary.stream_id,prior_shards=shards)
            if (page.stream_id!=boundary.stream_id or page.after_sequence!=cursor
                or page.committed_sequence<boundary.through_sequence or not page.observations):
                raise ExternalReplayUnavailable("bootstrap prefix not committed")
            shards=page.shards
            for obs in page.observations:
                if obs.sequence!=cursor+1 or obs.sequence>boundary.through_sequence:
                    raise ExternalReplayUnavailable("bootstrap arrival gap or overlap")
                if obs.preflight_roster!=boundary.roster:
                    raise ExternalReplayUnavailable("bootstrap roster changed or missing")
                cursor=obs.sequence
                r=obs.record
                key=r.instrument.value
                if key not in keys:
                    continue
                if record_identity(r)!=tuple(identities[key]):
                    raise ExternalReplayUnavailable("bootstrap descriptor changed")
                received,received_wall=r.received_at_monotonic_ns,r.received_at_wall_ns
                if (type(received) is not int or received<=0 or type(received_wall) is not int
                    or received_wall<=0 or datetime.fromtimestamp(received_wall//10**9,timezone.utc)
                    .astimezone(IST).date().isoformat()!=boundary.trading_day):
                    raise ExternalReplayUnavailable("bootstrap session clock missing or changed")
                decision=fence.observe(key,r.provider_session_id,received)
                if decision is SessionDecision.EXHAUSTED:
                    raise ExternalReplayUnavailable("bootstrap provider fence exhausted")
                if decision is SessionDecision.REJECT:
                    retired+=1
                    continue
                if decision is SessionDecision.CHANGED:
                    generation+=1
                    counts={k:0 for k in keys}
                if received>=mono:
                    mono,wall=received,received_wall
                raw=r.as_dict()
                raw["payload"]={}
                sequence+=1
                counts[key]+=1
                batch.append(dict(sequence=sequence,generation=generation,mono=mono,wall=wall,record=raw))
                if len(batch)==MAX_RECORDS:
                    flush()
        flush()
        if not all(counts.values()):
            raise ExternalReplayUnavailable("bootstrap missing selected role in final generation")
        state=transport.request("snapshot")
        if (monotonic()>=deadline or state["sequence"]!=sequence or state["generation"]!=generation
            or state.get("live_alert_authority") is not False):
            raise ExternalReplayUnavailable("bootstrap terminal fence mismatch")
        return {"status":"SHADOW_REBUILT","stream_id":boundary.stream_id,
                "after_sequence":boundary.after_sequence,"through_sequence":cursor,
                "selected_observations":sequence,"provider_rejected":retired,
                "final_generation":generation,"final_generation_counts":counts,
                "historical_decisions":decisions,"worker_state":state,
                "live_alert_authority":False,"live_cutover_verified":False}
    except Exception:
        # Never reuse a partially reconstructed engine. No checkpoint or
        # notification has been written, even after a partial successful RPC.
        transport.close()
        raise
