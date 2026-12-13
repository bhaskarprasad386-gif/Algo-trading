"""Explicit in-memory gate for an unfiltered committed Impulse shadow prefix.

Not a durable checkpoint, consumer registration, owner attachment, or live
alert authority. The existing sequenced projection envelope is reused, but
ordinary prefixes must be contiguous and unfiltered. The explicit proof
reader path allows reservation holes with full suffix receipt coverage.
No timestamp inference.
"""
from dataclasses import dataclass
import re

from app.market_data.shared_index_projection_lineage import (
    SequencedProjectionPrefix, SequencedProjectionObservation, projection_prefix,
)
from app.market_data.shared_admission_roster import AdmissionRosterStamp
from app.market_data.shared_index_external_replay import (
    ExternalReplayUnavailable, ReceiptVerifiedReplayPage, ExternalObservation,
)
from .early_impulse_durable_bootstrap import record_identity

MAX_PREFIX = 256
MAX_SEQUENCE = 2**63 - 1


def _nat(value):
    return type(value) is int and 0 <= value <= MAX_SEQUENCE


@dataclass(frozen=True)
class PrefixReceipt:
    stream_id: str
    after_sequence: int
    next_sequence: int
    processed_sequences: tuple[int, ...]


class SequenceHandoverGate:
    """Single caller. Stage, process and acknowledge one prefix at a time.

    A fault retires the gate permanently. A consumer must discard any
    partially mutated worker and rebuild from a proven boundary. Receipt
    identity is a local protocol contract, not cryptographic proof of work.
    """

    def __init__(self, *, stream_id, after_sequence, replay_through, roster, identities):
        if (not isinstance(stream_id,str) or not re.fullmatch(r"[0-9a-f]{32}",stream_id)
            or not _nat(after_sequence) or not _nat(replay_through)
            or after_sequence > replay_through or not isinstance(roster,AdmissionRosterStamp)
            or roster.descriptor_sha256 is None or not 3 <= len(identities) <= 5):
            raise ValueError("invalid explicit sequence boundary")
        self._identities = {key:tuple(value) for key,value in identities.items()}
        if any(len(value)!=8 or value[0]!=key for key,value in self._identities.items()):
            raise ValueError("invalid selected identity map")
        self._stream = stream_id
        self._roster = roster
        self._cursor = after_sequence
        self._replay_through = replay_through
        self._committed = replay_through
        self._pending = None
        self._fenced = False
        self._reason = None

    def _fail(self,reason):
        self._fenced = True
        self._reason = reason
        self._pending = None
        raise ExternalReplayUnavailable(reason)

    def stage(self,prefix):
        return self._stage(prefix, receipt_verified=False)

    def stage_verified_page(self,page):
        """Accept reservation holes only from the trusted local proof reader.

        This does not authenticate arbitrary serialized pages or certify an
        owner attachment. The replay boundary must still be an exact cursor.
        """
        if self._fenced:
            raise ExternalReplayUnavailable("handover gate fenced")
        if (type(page) is not ReceiptVerifiedReplayPage
                or not page.shards
                or not _nat(page.after_sequence)
                or not isinstance(page.observations,tuple)
                or not 1<=len(page.observations)<=MAX_PREFIX
                or any(not isinstance(o,ExternalObservation) for o in page.observations)
                or any(len(entry)!=5 or not _nat(entry[4]) or entry[4]>page.after_sequence
                       for entry in page.shards)):
            self._fail("receipt-verified page required")
        try:
            observations=tuple(SequencedProjectionObservation(o.sequence,o.record,o.preflight_roster)
                               for o in page.observations)
            prefix=projection_prefix(
                {"stream_id":page.stream_id,"committed_sequence":page.committed_sequence},
                page.after_sequence,page.next_sequence,observations)
        except (RuntimeError,TypeError,ValueError,AttributeError):
            self._fail("invalid receipt-verified prefix")
        return self._stage(prefix, receipt_verified=True)

    def _stage(self,prefix,*,receipt_verified):
        if self._fenced:
            raise ExternalReplayUnavailable("handover gate fenced")
        if self._pending is not None:
            self._fail("unacknowledged prefix")
        if (not isinstance(prefix,SequencedProjectionPrefix)
            or prefix.stream_id!=self._stream
            or not all(_nat(v) for v in (prefix.after_sequence,prefix.next_sequence,prefix.committed_sequence))
            or prefix.after_sequence!=self._cursor
            or not self._cursor<prefix.next_sequence<=prefix.committed_sequence
            or prefix.committed_sequence<self._committed
            or not isinstance(prefix.observations,tuple)
            or not 1<=len(prefix.observations)<=MAX_PREFIX
            or (not receipt_verified and
                prefix.next_sequence-self._cursor!=len(prefix.observations))):
            self._fail("unproven or discontinuous committed prefix")
        # Keep replay and continuation receipts separate. The caller must
        # request a smaller prefix rather than mix the two phases.
        if self._cursor<self._replay_through<prefix.next_sequence:
            self._fail("prefix crosses explicit replay boundary")
        selected=[]
        previous=self._cursor
        for observation in prefix.observations:
            if (not isinstance(observation,SequencedProjectionObservation)
                or not _nat(observation.sequence)
                or not previous<observation.sequence<=prefix.next_sequence
                or (not receipt_verified and observation.sequence!=previous+1)
                or observation.preflight_roster!=self._roster):
                self._fail("missing arrival or changed roster")
            previous=observation.sequence
            try:
                key=observation.record.instrument.value
                if key in self._identities:
                    if record_identity(observation.record)!=self._identities[key]:
                        self._fail("selected descriptor changed")
                    selected.append(observation)
            except (AttributeError,TypeError,ValueError):
                self._fail("invalid canonical record")
        if previous!=prefix.next_sequence:
            self._fail("prefix end does not match last observation")
        expected_receipt=PrefixReceipt(self._stream,self._cursor,prefix.next_sequence,
                                        tuple(o.sequence for o in selected))
        self._pending=(expected_receipt,prefix.committed_sequence)
        return tuple(selected)

    def acknowledge(self,receipt):
        if self._fenced:
            raise ExternalReplayUnavailable("handover gate fenced")
        if (self._pending is None or type(receipt) is not PrefixReceipt
            or not _nat(receipt.after_sequence) or not _nat(receipt.next_sequence)
            or type(receipt.processed_sequences) is not tuple
            or any(not _nat(v) for v in receipt.processed_sequences)
            or receipt!=self._pending[0]):
            self._fail("worker receipt does not match staged prefix")
        self._cursor=receipt.next_sequence
        self._committed=self._pending[1]
        self._pending=None

    def abort(self):
        self._fenced=True
        self._reason="worker processing aborted"
        self._pending=None

    def snapshot(self):
        return {"stream_id":self._stream,"cursor":self._cursor,
                "committed_sequence":self._committed,
                "phase":"FENCED" if self._fenced else
                    ("REPLAY" if self._cursor<self._replay_through else "CONTINUATION"),
                "pending":self._pending is not None,"reason":self._reason,
                "live_cutover_verified":False,"live_alert_authority":False,
                "durable_checkpoint":False}
