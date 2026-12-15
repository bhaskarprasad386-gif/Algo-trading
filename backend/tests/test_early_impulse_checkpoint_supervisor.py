import pytest

from app.scanner.early_impulse_checkpoint_supervisor import CheckpointRecoverySupervisor
from app.scanner.early_impulse_history_process import HistoryProcess, HistoryTransportUnavailable
from app.scanner.early_impulse_reconstruction_checkpoint import ReconstructionCheckpointConsumer
from tests.test_early_impulse_reconstruction_checkpoint import ManifestReader,open_cp
from tests.test_early_impulse_committed_consumer import fixture
from tests.test_early_impulse_history_process import SETUP


def test_killed_real_child_rebuilds_private_checkpoint_before_continuation(tmp_path):
    reader,boundary,identities=fixture()
    clock=[0.]
    workers=[]
    def transport():
        worker=HistoryProcess(timeout=1.)
        workers.append(worker)
        return worker
    def consumer(worker):
        return ReconstructionCheckpointConsumer(ManifestReader(reader),worker,
            open_cp(tmp_path),boundary=boundary,setup=SETUP,identities=identities,page_size=20)
    supervisor=CheckpointRecoverySupervisor(transport,consumer,clock=lambda:clock[0])
    try:
        assert supervisor.step()==0
        assert supervisor.step()==20
        workers[0]._process.kill()
        workers[0]._process.wait(timeout=2)
        assert supervisor.step()==0
        assert supervisor.snapshot()["status"]=="BACKOFF"
        assert supervisor.snapshot()["last_acknowledged_cursor"]==20
        assert workers[0].retirement_confirmed
        assert supervisor.step()==0 and len(workers)==1
        clock[0]=1.
        assert supervisor.step()==0 and len(workers)==2
        assert supervisor.snapshot()["status"]=="RUNNING"
        assert supervisor.snapshot()["last_acknowledged_cursor"]==20
        assert supervisor.step()==16
        assert supervisor.snapshot()["last_acknowledged_cursor"]==36
        assert supervisor.step()==0
        assert supervisor.snapshot()["status"]=="CAUGHT_UP"
        reader.maximum=60
        assert supervisor.step()==20
        assert supervisor.step()==4
        assert supervisor.snapshot()["last_acknowledged_cursor"]==60
        assert not supervisor.snapshot()["live_alert_authority"]
    finally:supervisor.close()


class Transport:
    def __init__(self,confirmed=True):
        self.retirement_confirmed=confirmed
    def close(self):pass


@pytest.mark.parametrize("error,confirmed,reason",[
    (HistoryTransportUnavailable("interrupted"),False,"RETIREMENT_UNCONFIRMED"),
    (ValueError("invalid provenance"),True,"NONRETRYABLE_RECOVERY_FAULT"),
])
def test_ambiguous_or_nonretryable_fault_never_restarts(error,confirmed,reason):
    transports=[]
    def make():
        worker=Transport(confirmed)
        transports.append(worker)
        return worker
    def fail(worker):raise error
    s=CheckpointRecoverySupervisor(make,fail)
    try:
        assert s.step()==0
        assert s.snapshot()["status"]=="FENCED"
        assert s.snapshot()["reason"]==reason
        assert s.step()==0 and len(transports)==1
    finally:s.close()


def test_retry_budget_is_lifetime_bounded_and_stop_cancels_pending_attempt():
    clock=[0.]
    def fail(worker):raise HistoryTransportUnavailable("interrupted")
    s=CheckpointRecoverySupervisor(Transport,fail,max_recoveries=2,clock=lambda:clock[0])
    try:
        s.step()
        assert s.snapshot()["status"]=="BACKOFF"
        clock[0]=1.
        s.step()
        assert s.snapshot()["retry_in_seconds"]==2.
        clock[0]=3.
        s.step()
        assert s.snapshot()["reason"]=="RECOVERY_BUDGET_EXHAUSTED"
        assert s.snapshot()["attempts"]==3
        clock[0]=100.
        s.step()
        assert s.snapshot()["attempts"]==3
    finally:s.close()
    other=CheckpointRecoverySupervisor(Transport,fail,clock=lambda:clock[0])
    other.step()
    other.close()
    clock[0]+=100.
    other.step()
    assert other.snapshot()["attempts"]==1
    assert other.snapshot()["status"]=="STOPPED"
