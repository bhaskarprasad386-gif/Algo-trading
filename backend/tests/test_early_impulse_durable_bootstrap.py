from dataclasses import replace
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
import pytest

from app.market_data.shared_admission_roster import AdmissionRosterStamp
from app.market_data.shared_index_external_replay import ExternalObservation,ExternalReplayPage,ExternalReplayUnavailable
from app.scanner.early_impulse_history_process import HistoryProcess,_decode_record
from app.scanner.early_impulse_durable_bootstrap import RecoveryBoundary,bootstrap_shadow,record_identity
from tests.test_early_impulse_history_process import SETUP,events,BASE


def fixture():
    records=[_decode_record(e["record"]) for e in events()]
    stamp=AdmissionRosterStamp.for_keys("a"*32,1,SETUP["roles"],descriptor_sha256="b"*64)
    day=datetime.fromtimestamp(BASE//10**9,timezone.utc).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
    boundary=RecoveryBoundary("stream",0,len(records),stamp,day)
    identities={r.instrument.value:record_identity(r) for r in records}
    obs=[ExternalObservation(i,r,stamp) for i,r in enumerate(records,1)]
    return obs,boundary,identities


class Reader:
    def __init__(self,observations):
        self.observations=observations
        self.calls=[]
    def page(self,*,after_sequence,limit,expected_stream,prior_shards):
        self.calls.append(after_sequence)
        rows=tuple(r for r in self.observations if r.sequence>after_sequence)[:limit]
        return ExternalReplayPage(expected_stream,self.observations[-1].sequence,after_sequence,rows,())


def test_durable_recovery_rebuilds_two_independent_workers_exactly():
    rows,boundary,identities=fixture()
    results=[]
    for _ in range(2):
        worker=HistoryProcess(timeout=1.)
        reader=Reader(rows)
        try:
            result=bootstrap_shadow(reader,worker,boundary=boundary,setup=SETUP,identities=identities)
            assert result["selected_observations"]==len(rows)
            assert result["through_sequence"]==len(rows)
            assert result["final_generation"]==4
            assert result["historical_decisions"]>0
            assert result["live_cutover_verified"] is False
            assert result["worker_state"]["basis_computations"]>0
            assert all(n<=120 for n in result["worker_state"]["history_sizes"].values())
            assert reader.calls==[0,128,256]
            results.append(result)
        finally:worker.close()
    assert results[0]==results[1]


@pytest.mark.parametrize("fault",["gap","roster","identity","clock"])
def test_durable_recovery_fault_retires_partial_worker(fault):
    rows,boundary,identities=fixture()
    if fault=="gap":del rows[130]
    elif fault=="roster":rows[130]=replace(rows[130],preflight_roster=None)
    elif fault=="identity":rows[130]=replace(rows[130],record=replace(rows[130].record,symbol="wrong"))
    else:rows[130]=replace(rows[130],record=replace(rows[130].record,received_at_wall_ns=None))
    worker=HistoryProcess(timeout=1.)
    try:
        with pytest.raises(ExternalReplayUnavailable):
            bootstrap_shadow(Reader(rows),worker,boundary=boundary,setup=SETUP,identities=identities)
        assert worker.closed and worker.retirement_confirmed
    finally:worker.close()
