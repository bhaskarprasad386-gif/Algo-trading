from dataclasses import replace
from datetime import datetime,timezone
from zoneinfo import ZoneInfo

import pytest

from app.market_data.shared_admission_roster import AdmissionRosterStamp
from app.market_data.shared_index_external_replay import ExternalObservation,ExternalReplayPage,ExternalReplayUnavailable
from app.scanner.early_impulse_history_process import HistoryProcess,_decode_record
from app.scanner.early_impulse_committed_consumer import CommittedHistoryConsumer
from app.scanner.early_impulse_durable_bootstrap import RecoveryBoundary,record_identity
from tests.test_early_impulse_history_process import SETUP,events,BASE


class Reader:
    def __init__(self,rows):
        self.rows=rows
        self.maximum=36
    def page(self,*,after_sequence,limit,expected_stream,prior_shards):
        rows=tuple(o for o in self.rows if after_sequence<o.sequence<=self.maximum)[:limit]
        return ExternalReplayPage(expected_stream,self.maximum,after_sequence,rows,())


def fixture():
    records=[_decode_record(e["record"]) for e in events()[:60]]
    identities={r.instrument.value:record_identity(r) for r in records}
    roster=AdmissionRosterStamp.for_keys("b"*32,1,identities,descriptor_sha256="c"*64)
    day=datetime.fromtimestamp(BASE//10**9,timezone.utc).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
    boundary=RecoveryBoundary("a"*32,0,36,roster,day)
    reader=Reader([ExternalObservation(n,r,roster) for n,r in enumerate(records,1)])
    return reader,boundary,identities


def test_real_worker_retains_state_across_committed_replay_and_continuation():
    reader,boundary,identities=fixture()
    worker=HistoryProcess(timeout=1.)
    consumer=CommittedHistoryConsumer(reader,worker,boundary=boundary,setup=SETUP,
                                     identities=identities,page_size=20)
    try:
        assert consumer.consume_once()==20
        assert consumer.consume_once()==16
        assert consumer.consume_once()==0
        before=consumer.snapshot()
        assert before["cursor"]==36 and before["warmup_complete"]
        assert worker.request("snapshot")["sequence"]==36
        reader.maximum=60
        assert consumer.consume_once()==20
        assert consumer.consume_once()==4
        assert consumer.consume_once()==0
        after=consumer.snapshot()
        assert after["cursor"]==60 and after["worker_observations"]==60
        assert after["phase"]=="CONTINUATION" and after["warmup_complete"]
        assert worker.request("snapshot")["sequence"]==60
        assert worker.starts==1
        assert not after["live_alert_authority"]
    finally:
        consumer.close()


def test_real_worker_fault_mid_page_preserves_last_acknowledged_cursor():
    reader,boundary,identities=fixture()
    worker=HistoryProcess(timeout=1.)
    consumer=CommittedHistoryConsumer(reader,worker,boundary=boundary,setup=SETUP,
                                      identities=identities,page_size=20)
    original=worker.request
    def corrupt(command,**args):
        result=original(command,**args)
        if command=="consume_sequenced" and args["events"][-1]["sequence"]>16:
            result[-1]["journal_sequence"]+=1
        return result
    worker.request=corrupt
    try:
        with pytest.raises(ExternalReplayUnavailable,match="receipt"):
            consumer.consume_once()
        assert consumer.snapshot()["cursor"]==0
        assert consumer.snapshot()["phase"]=="FENCED"
        assert worker.closed
        with pytest.raises(ExternalReplayUnavailable,match="retired"):
            consumer.consume_once()
    finally:
        consumer.close()


def test_selected_worker_journal_sequence_cannot_repeat():
    reader,boundary,identities=fixture()
    worker=HistoryProcess(timeout=1.)
    try:
        worker.request("setup",**SETUP)
        first=dict(events()[0],journal_sequence=100)
        assert worker.request("consume_sequenced",events=[first])[0]["journal_sequence"]==100
        second=dict(events()[1],journal_sequence=100)
        with pytest.raises(RuntimeError,match="fenced"):
            worker.request("consume_sequenced",events=[second])
    finally:
        worker.close()
