import sqlite3
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
import pytest

from app.market_data.shared_admission_roster import AdmissionRosterStamp
from app.market_data.shared_index_external_replay import ExternalFeedReplayReader,ExternalReplayUnavailable
from app.scanner.early_impulse_atomic_engine_checkpoint import AtomicEngineCheckpoint,AtomicEngineConsumer
from app.scanner.early_impulse_checkpoint_ipc import export_checkpoint
from app.scanner.early_impulse_durable_bootstrap import RecoveryBoundary,record_identity
from app.scanner.early_impulse_history_process import HistoryProcess,_decode_record
from tests.test_early_impulse_history_process import events,SETUP,BASE
from tests.market_data.test_shared_index_external_replay import (
    _journal,_DataOnlyProjection,FeedProcessSnapshotPublisher,_ingest,_wait,_manifest_sequence,
)


def test_compact_atomic_checkpoint_real_journal_crash_and_transaction_rollback(tmp_path):
    path,mailbox=tmp_path/"source.sqlite3",tmp_path/"feed.json"
    private=tmp_path/"private"
    private.mkdir()
    journal=_journal(path)
    journal.start()
    pub=FeedProcessSnapshotPublisher(_DataOnlyProjection(),mailbox,journal=journal)
    worker=consumer=None
    try:
        records=[_decode_record(e["record"]) for e in events()[:36]]
        identities={r.instrument.value:record_identity(r) for r in records}
        stamp=AdmissionRosterStamp.for_keys("a"*32,1,identities,descriptor_sha256="b"*64)
        _ingest(journal,[stamp.tag(r) for r in records[:3]])
        assert _wait(lambda:_manifest_sequence(journal)==3)
        assert journal._sequence_coordinator.reserve_range(source="shared-index-runner",timeframe="tick",count=3)==(4,5,6)
        _ingest(journal,[stamp.tag(r) for r in records[3:]])
        assert _wait(lambda:_manifest_sequence(journal)==39)
        assert pub.publish_once()
        reader=ExternalFeedReplayReader(path,mailbox)
        page=reader.proof_page(after_sequence=0,limit=1)
        day=datetime.fromtimestamp(BASE//10**9,timezone.utc).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
        boundary=RecoveryBoundary(page.stream_id,0,7,stamp,day)
        def open_consumer(name):
            w=HistoryProcess(timeout=2.)
            cp=AtomicEngineCheckpoint(private,name,boundary=boundary,setup=SETUP,identities=identities)
            c=AtomicEngineConsumer(reader,w,cp,boundary=boundary,setup=SETUP,
                                   identities=identities,page_size=8)
            return w,c
        worker,consumer=open_consumer("compact")
        assert consumer.consume_once()==4
        assert consumer.snapshot()["cursor"]==7
        before=consumer.checkpoint.load_compact()
        assert before[3]["source_observations"]==4
        assert before[4]==export_checkpoint(worker)
        # Fail between the cursor update and worker-state update. Both must roll back.
        def fail(db,values):
            raise sqlite3.OperationalError("injected compact write failure")
        consumer.checkpoint._write_compact=fail
        with pytest.raises(sqlite3.OperationalError,match="injected"):
            consumer.consume_once()
        assert worker.retirement_confirmed
        with AtomicEngineCheckpoint(private,"compact",boundary=boundary,setup=SETUP,identities=identities) as cp:
            assert cp.load_compact()==before
        worker,consumer=open_consumer("compact")
        assert consumer.snapshot()["recovered_cursor"]==7
        assert export_checkpoint(worker)==before[4]
        assert consumer.consume_once()==8
        worker._process.kill()
        worker._process.wait(timeout=2)
        with pytest.raises(RuntimeError):
            consumer.consume_once()
        worker,consumer=open_consumer("compact")
        assert consumer.snapshot()["recovered_cursor"]==15
        assert consumer.snapshot()["source_observations"]==12
        while consumer.consume_once():pass
        assert consumer.snapshot()["cursor"]==39
        assert consumer.snapshot()["source_observations"]==36
        final=export_checkpoint(worker)
        assert not consumer.snapshot()["live_alert_authority"]
        consumer.close()
        # Compare with uninterrupted consumer using same committed source.
        worker,consumer=open_consumer("reference")
        while consumer.consume_once():pass
        assert export_checkpoint(worker)==final
        consumer.close()
        with sqlite3.connect(private/"compact.sqlite3") as db:
            db.execute("UPDATE compact_state SET digest=?",("0"*64,))
        with pytest.raises(ExternalReplayUnavailable,match="checksum"):
            AtomicEngineCheckpoint(private,"compact",boundary=boundary,setup=SETUP,identities=identities)
    finally:
        if consumer is not None:consumer.close()
        elif worker is not None:worker.close()
        pub.stop()
        journal.close()


def test_grouped_compact_supervisor_recovers_exact_durable_prefix_and_reduces_exports(tmp_path):
    from app.scanner.early_impulse_checkpoint_supervisor import CheckpointRecoverySupervisor
    path,mailbox=tmp_path/"group.sqlite3",tmp_path/"feed.json"
    private=tmp_path/"private"
    private.mkdir()
    journal=_journal(path)
    journal.start()
    pub=FeedProcessSnapshotPublisher(_DataOnlyProjection(),mailbox,journal=journal)
    workers=[]
    consumers=[]
    supervisor=None
    reference=None
    clock=[0.]
    try:
        records=[_decode_record(e["record"]) for e in events()[:60]]
        identities={r.instrument.value:record_identity(r) for r in records}
        stamp=AdmissionRosterStamp.for_keys("a"*32,1,identities,descriptor_sha256="b"*64)
        _ingest(journal,[stamp.tag(r) for r in records[:3]])
        assert _wait(lambda:_manifest_sequence(journal)==3)
        assert journal._sequence_coordinator.reserve_range(source="shared-index-runner",timeframe="tick",count=3)==(4,5,6)
        _ingest(journal,[stamp.tag(r) for r in records[3:]])
        assert _wait(lambda:_manifest_sequence(journal)==63)
        assert pub.publish_once()
        reader=ExternalFeedReplayReader(path,mailbox)
        day=datetime.fromtimestamp(BASE//10**9,timezone.utc).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
        boundary=RecoveryBoundary(reader.proof_page(after_sequence=0,limit=1).stream_id,0,7,stamp,day)
        def transport():
            w=HistoryProcess(timeout=2.)
            workers.append(w)
            return w
        def make(w,name="group",group=3):
            cp=AtomicEngineCheckpoint(private,name,boundary=boundary,setup=SETUP,identities=identities)
            c=AtomicEngineConsumer(reader,w,cp,boundary=boundary,setup=SETUP,identities=identities,
                                   page_size=8,max_group_pages=group,group_budget_seconds=20.)
            consumers.append(c)
            return c
        supervisor=CheckpointRecoverySupervisor(transport,make,clock=lambda:clock[0],
                                                 checkpoint_mode="ATOMIC_COMPACT_ENGINE")
        assert supervisor.step()==0
        assert supervisor.step()==20
        assert supervisor.snapshot()["last_acknowledged_cursor"]==23
        m=consumers[-1].snapshot()["checkpoint_metrics"]
        assert m["commits"]==m["worker_exports"]==1 and m["last_group_pages"]==3
        assert consumers[-1].checkpoint.load_compact()[1]==23
        # Kill mid-group, after one more local page was processed. No new
        # durable cursor can escape until the entire group commits.
        w=workers[-1]
        request=w.request
        def fail_next_page(command,**args):
            if command=="consume_sequenced" and args["events"][0]["sequence"]>28:
                w._process.kill()
                w._process.wait(timeout=2)
            return request(command,**args)
        w.request=fail_next_page
        assert supervisor.step()==0
        assert supervisor.snapshot()["status"]=="BACKOFF"
        assert supervisor.snapshot()["last_acknowledged_cursor"]==23
        assert consumers[-1].snapshot()["cursor"]==23
        with AtomicEngineCheckpoint(private,"group",boundary=boundary,setup=SETUP,identities=identities) as cp:
            assert cp.load_compact()[1]==23
        clock[0]=1.
        assert supervisor.step()==0
        assert supervisor.snapshot()["status"]=="RUNNING"
        assert supervisor.snapshot()["last_acknowledged_cursor"]==23
        assert supervisor.step()==24
        assert supervisor.step()==16
        assert supervisor.step()==0
        assert supervisor.snapshot()["status"]=="CAUGHT_UP"
        assert supervisor.snapshot()["last_acknowledged_cursor"]==63
        assert supervisor.snapshot()["source_observations"]==60
        assert len(workers)==2
        final=export_checkpoint(workers[-1])
        grouped_commits=sum(c.snapshot()["checkpoint_metrics"]["commits"] for c in consumers)
        assert grouped_commits==3
        supervisor.close()
        w=HistoryProcess(timeout=2.)
        reference=make(w,"single",1)
        while reference.consume_once():pass
        assert export_checkpoint(w)==final
        assert reference.snapshot()["checkpoint_metrics"]["commits"]==8
        assert reference.snapshot()["checkpoint_metrics"]["worker_exports"]==8
    finally:
        if supervisor is not None:supervisor.close()
        if reference is not None:reference.close()
        pub.stop()
        journal.close()


def test_unselected_proof_page_reuses_worker_bytes_and_idle_never_commits(tmp_path):
    from dataclasses import replace
    from app.market_data.contracts import InstrumentKey,InstrumentType,OptionType
    path,mailbox=tmp_path/"unselected.sqlite3",tmp_path/"feed.json"
    private=tmp_path/"private"
    private.mkdir()
    journal=_journal(path)
    journal.start()
    pub=FeedProcessSnapshotPublisher(_DataOnlyProjection(),mailbox,journal=journal)
    worker=consumer=None
    try:
        records=[_decode_record(e["record"]) for e in events()[:12]]
        core=records[:3]
        identities={r.instrument.value:record_identity(r) for r in core}
        extra_key=InstrumentKey("NFO","NFO","unselected-option")
        extra=[replace(records[i],instrument=extra_key,symbol="NIFTY-OTHER-CE",
                       instrument_type=InstrumentType.OPTION,expiry="2026-12-15",
                       expiry_type="WEEKLY",strike=26000.,option_type=OptionType.CALL)
               for i in (3,6,9)]
        stamp=AdmissionRosterStamp.for_keys("a"*32,1,[*identities,extra_key.value],
                                           descriptor_sha256="b"*64)
        _ingest(journal,[stamp.tag(r) for r in core+extra])
        assert _wait(lambda:_manifest_sequence(journal)==6)
        assert pub.publish_once()
        reader=ExternalFeedReplayReader(path,mailbox)
        day=datetime.fromtimestamp(BASE//10**9,timezone.utc).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
        boundary=RecoveryBoundary(reader.proof_page(after_sequence=0,limit=1).stream_id,0,3,stamp,day)
        worker=HistoryProcess(timeout=2.)
        cp=AtomicEngineCheckpoint(private,"unselected",boundary=boundary,setup=SETUP,identities=identities)
        consumer=AtomicEngineConsumer(reader,worker,cp,boundary=boundary,setup=SETUP,
                                      identities=identities,page_size=3)
        assert consumer.consume_once()==3
        before=cp.load_compact()
        calls=worker.requests
        assert consumer.consume_once()==3
        assert worker.requests==calls
        after=cp.load_compact()
        assert after[1]==6 and after[4]==before[4]
        assert after[3]["worker_sequence"]==3 and after[3]["last_journal_sequence"]==3
        assert after[3]["source_observations"]==6
        assert consumer.consume_once()==0
        assert worker.requests==calls
        metrics=consumer.snapshot()["checkpoint_metrics"]
        assert metrics["commits"]==2 and metrics["worker_exports"]==1
        assert metrics["unchanged_worker_reuses"]==1 and metrics["last_group_pages"]==0
        assert cp.load_compact()==after
    finally:
        if consumer is not None:consumer.close()
        elif worker is not None:worker.close()
        pub.stop()
        journal.close()


def test_compact_service_retirement_restore_and_ambiguous_disconnect(tmp_path):
    """Real Unix socket + real journal; no systemd or live-authority claim."""
    import os
    import socket
    from app.scanner.early_impulse_checkpoint_supervisor import CheckpointRecoverySupervisor
    from app.scanner.early_impulse_history_service import HistoryServiceClient
    from tests.test_early_impulse_history_service import listener

    path,mailbox=tmp_path/"service-source.sqlite3",tmp_path/"feed.json"
    private=tmp_path/"private"
    private.mkdir()
    journal=_journal(path)
    journal.start()
    pub=FeedProcessSnapshotPublisher(_DataOnlyProjection(),mailbox,journal=journal)
    supervisors=[]
    clients=[]
    servers=[]
    consumers=[]
    try:
        records=[_decode_record(e["record"]) for e in events()[:36]]
        identities={r.instrument.value:record_identity(r) for r in records}
        stamp=AdmissionRosterStamp.for_keys("a"*32,1,identities,descriptor_sha256="b"*64)
        _ingest(journal,[stamp.tag(r) for r in records])
        assert _wait(lambda:_manifest_sequence(journal)==36)
        assert pub.publish_once()
        reader=ExternalFeedReplayReader(path,mailbox)
        day=datetime.fromtimestamp(BASE//10**9,timezone.utc).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
        boundary=RecoveryBoundary(reader.proof_page(after_sequence=0,limit=1).stream_id,0,3,stamp,day)

        def checkpoint():
            return AtomicEngineCheckpoint(private,"service",boundary=boundary,setup=SETUP,identities=identities)

        def open_supervisor(name):
            directory=tmp_path/name
            directory.mkdir()
            sock_path,thread,errors=listener(directory)
            servers.append((thread,errors))
            def transport():
                client=HistoryServiceClient(path=sock_path,expected_uid=os.getuid(),timeout=2.)
                clients.append(client)
                return client
            def consumer(client):
                result=AtomicEngineConsumer(reader,client,checkpoint(),boundary=boundary,
                    setup=SETUP,identities=identities,page_size=8)
                consumers.append(result)
                return result
            supervisor=CheckpointRecoverySupervisor(transport,consumer,
                checkpoint_mode="ATOMIC_COMPACT_ENGINE",clock=lambda:100.)
            supervisors.append(supervisor)
            return supervisor

        first=open_supervisor("first")
        assert first.step()==0
        assert first.snapshot()["status"]=="RUNNING"
        assert pub.publish_once()
        assert first.step()==3
        assert first.step()==8
        saved=consumers[-1].checkpoint.load_compact()
        assert saved[1]==11 and saved[4]==export_checkpoint(clients[-1])
        first.close()
        assert first.snapshot()["prior_retirement_confirmed"]
        assert clients[-1].retirement_confirmed
        servers[-1][0].join(3)
        assert not servers[-1][0].is_alive() and not servers[-1][1]

        # Explicit new supervisor after confirmed graceful retirement.
        second=open_supervisor("second")
        assert pub.publish_once()
        assert second.step()==0
        assert second.snapshot()["status"]=="RUNNING"
        assert second.snapshot()["last_acknowledged_cursor"]==11
        assert export_checkpoint(clients[-1])==saved[4]
        assert second.step()==8
        saved=consumers[-1].checkpoint.load_compact()
        assert saved[1]==19
        # Actual connection interruption, not an injected supervisor exception.
        # EOF alone is not a retirement ACK from the independent service.
        clients[-1]._socket.shutdown(socket.SHUT_RDWR)
        assert pub.publish_once()
        assert second.step()==0
        state=second.snapshot()
        assert state["status"]=="FENCED"
        assert state["reason"]=="RETIREMENT_UNCONFIRMED"
        assert state["last_acknowledged_cursor"]==19
        assert not state["prior_retirement_confirmed"]
        assert not state["live_alert_authority"]
        for _ in range(3):
            assert second.step()==0
        assert len(clients)==2 and second.snapshot()["attempts"]==1
        with checkpoint() as cp:
            assert cp.load_compact()==saved
    finally:
        for supervisor in supervisors:
            supervisor.close()
        for client in clients:
            client.close()
        for thread,errors in servers:
            thread.join(3)
        pub.stop()
        journal.close()
    assert all(not thread.is_alive() and not errors for thread,errors in servers)
