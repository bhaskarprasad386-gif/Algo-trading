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
