from dataclasses import replace

import pytest

from app.market_data.shared_admission_roster import AdmissionRosterStamp
from app.market_data.shared_index_projection_lineage import SequencedProjectionObservation,projection_prefix
from app.market_data.shared_index_external_replay import ExternalReplayUnavailable
from app.scanner.early_impulse_history_process import _decode_record
from app.scanner.early_impulse_durable_bootstrap import record_identity
from app.scanner.early_impulse_sequence_handover import SequenceHandoverGate,PrefixReceipt
from tests.test_early_impulse_history_process import events

STREAM="a"*32


def fixture():
    records=[_decode_record(e["record"]) for e in events()[:6]]
    identities={r.instrument.value:record_identity(r) for r in records}
    roster=AdmissionRosterStamp.for_keys("b"*32,1,identities,descriptor_sha256="c"*64)
    rows=tuple(SequencedProjectionObservation(i,r,roster) for i,r in enumerate(records,1))
    gate=SequenceHandoverGate(stream_id=STREAM,after_sequence=0,replay_through=3,
                               roster=roster,identities=identities)
    return gate,rows


def prefix(after,end,rows,committed=6,stream=STREAM):
    return projection_prefix({"stream_id":stream,"committed_sequence":committed},after,end,rows)


def test_exact_replay_boundary_and_continuation_receipts():
    gate,rows=fixture()
    assert gate.stage(prefix(0,3,rows[:3]))==rows[:3]
    assert gate.snapshot()["cursor"]==0
    assert gate.snapshot()["phase"]=="REPLAY"
    gate.acknowledge(PrefixReceipt(STREAM,0,3,(1,2,3)))
    assert gate.snapshot()["cursor"]==3
    assert gate.snapshot()["phase"]=="CONTINUATION"
    assert gate.stage(prefix(3,6,rows[3:]))==rows[3:]
    gate.acknowledge(PrefixReceipt(STREAM,3,6,(4,5,6)))
    assert gate.snapshot()["cursor"]==6
    assert not gate.snapshot()["live_cutover_verified"]


@pytest.mark.parametrize("fault",["hole","overlap","stream","cross","roster","identity","regression"])
def test_unproven_prefix_never_advances_cursor(fault):
    gate,rows=fixture()
    if fault=="hole":
        bad=prefix(0,3,(rows[0],rows[2]))
    elif fault=="overlap":
        bad=prefix(1,3,rows[1:3])
    elif fault=="stream":
        bad=prefix(0,3,rows[:3],stream="d"*32)
    elif fault=="cross":
        bad=prefix(0,4,rows[:4])
    elif fault=="roster":
        bad=prefix(0,3,(rows[0],replace(rows[1],preflight_roster=None),rows[2]))
    elif fault=="identity":
        bad=prefix(0,3,(rows[0],replace(rows[1],record=replace(rows[1].record,symbol="wrong")),rows[2]))
    else:
        gate.stage(prefix(0,3,rows[:3]))
        gate.acknowledge(PrefixReceipt(STREAM,0,3,(1,2,3)))
        bad=prefix(3,4,rows[3:4],committed=4)
    before=gate.snapshot()["cursor"]
    with pytest.raises(ExternalReplayUnavailable):
        gate.stage(bad)
    assert gate.snapshot()["cursor"]==before
    assert gate.snapshot()["phase"]=="FENCED"


@pytest.mark.parametrize("fault",["partial_receipt","duplicate_stage","abort"])
def test_partial_worker_result_fences_without_cursor_advancement(fault):
    gate,rows=fixture()
    gate.stage(prefix(0,3,rows[:3]))
    if fault=="abort":
        gate.abort()
    else:
        with pytest.raises(ExternalReplayUnavailable):
            if fault=="partial_receipt":
                gate.acknowledge(PrefixReceipt(STREAM,0,3,(1,2)))
            else:
                gate.stage(prefix(0,3,rows[:3]))
    assert gate.snapshot()["cursor"]==0
    assert gate.snapshot()["phase"]=="FENCED"
    with pytest.raises(ExternalReplayUnavailable):
        gate.stage(prefix(0,3,rows[:3]))


def test_unverified_page_cannot_claim_reserved_gap():
    from app.market_data.shared_index_external_replay import ExternalReplayPage,ExternalObservation
    gate,rows=fixture()
    plain=ExternalReplayPage(STREAM,6,0,tuple(ExternalObservation(r.sequence,r.record,r.preflight_roster)
                                          for r in (rows[0],rows[2])),
                            (("journal.sqlite3",6,1,2,0),))
    with pytest.raises(ExternalReplayUnavailable,match="receipt-verified"):
        gate.stage_verified_page(plain)
    assert gate.snapshot()["cursor"]==0
    assert gate.snapshot()["phase"]=="FENCED"
