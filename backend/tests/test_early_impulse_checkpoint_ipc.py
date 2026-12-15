import json
import os
import pytest

from app.scanner.early_impulse_checkpoint_ipc import (
    CheckpointHistorySession,CHUNK_BYTES,export_checkpoint,restore_checkpoint,
    _manifest,_chunk,
)
from app.scanner.early_impulse_history_process import HistoryProcess,MAX_RECORDS
from app.scanner.early_impulse_history_service import HistoryServiceClient
from tests.test_early_impulse_history_process import SETUP,events
from tests.test_early_impulse_history_service import listener


def consume(worker,rows):
    results=[]
    for i in range(0,len(rows),MAX_RECORDS):
        results.extend(worker.request("consume_sequenced",events=rows[i:i+MAX_RECORDS]))
    return results


def trace():
    return [dict(e,journal_sequence=e["sequence"]+100,generation=1,
                 record={**e["record"],"provider_session_id":"s1"}) for e in events()]


def test_real_subprocess_multiframe_checkpoint_fresh_restore():
    a,b=HistoryProcess(timeout=2.),HistoryProcess(timeout=2.)
    rows=trace()
    try:
        a.request("setup",**SETUP)
        consume(a,rows[:250])
        raw=export_checkpoint(a)
        assert len(raw)>CHUNK_BYTES
        b.request("setup",**SETUP)
        receipt=restore_checkpoint(b,raw)
        assert receipt["sequence"]==250 and receipt["journal_sequence"]==350
        assert not receipt["live_alert_authority"]
        assert b.request("snapshot")==a.request("snapshot")
        assert export_checkpoint(b)==raw
        assert consume(b,rows[250:])==consume(a,rows[250:])
        assert b.request("snapshot")==a.request("snapshot")
        assert export_checkpoint(b)==export_checkpoint(a)
    finally:
        a.close()
        b.close()


def test_authenticated_service_checkpoint_roundtrip(tmp_path):
    path,thread,errors=listener(tmp_path)
    a=HistoryServiceClient(path=path,expected_uid=os.getuid(),timeout=2.)
    rows=trace()
    try:
        a.request("setup",**SETUP)
        consume(a,rows[:36])
        raw=export_checkpoint(a)
        expected=consume(a,rows[36:48])
    finally:
        a.close()
        thread.join(3)
    assert a.retirement_confirmed and not thread.is_alive() and not errors
    second=tmp_path/"second"
    second.mkdir()
    path,thread,errors=listener(second)
    b=HistoryServiceClient(path=path,expected_uid=os.getuid(),timeout=2.)
    try:
        b.request("setup",**SETUP)
        restore_checkpoint(b,raw)
        assert consume(b,rows[36:48])==expected
    finally:
        b.close()
        thread.join(3)
    assert b.retirement_confirmed and not thread.is_alive() and not errors


@pytest.mark.parametrize("fault",["offset","interleave","digest","incomplete","oversize"])
def test_partial_or_invalid_restore_permanently_fences(fault):
    source=CheckpointHistorySession()
    source.command("setup",SETUP)
    source.command("consume_sequenced",{"events":trace()[:3]})
    manifest=source.command("export_begin",{})
    raw=source._raw
    target=CheckpointHistorySession()
    target.command("setup",SETUP)
    with pytest.raises(ValueError):
        if fault=="oversize":
            target.command("restore_begin",{"size":10**9,"sha256":"0"*64})
        else:
            target.command("restore_begin",dict(manifest,sha256="0"*64) if fault=="digest" else manifest)
            if fault=="offset":target.command("restore_chunk",dict(_chunk(raw,0),offset=1))
            elif fault=="interleave":target.command("snapshot",{})
            elif fault=="incomplete":target.command("restore_finish",{})
            else:
                for offset in range(0,len(raw),CHUNK_BYTES):
                    target.command("restore_chunk",_chunk(raw,offset))
                target.command("restore_finish",{})
    assert target.engine.sequence==0
    with pytest.raises(ValueError,match="fenced"):target.command("snapshot",{})


def test_real_process_cannot_restore_over_processed_history():
    a=HistoryProcess(timeout=2.)
    try:
        a.request("setup",**SETUP)
        consume(a,trace()[:3])
        raw=export_checkpoint(a)
        with pytest.raises(RuntimeError,match="fenced"):
            restore_checkpoint(a,raw)
        assert a.closed and a.retirement_confirmed
    finally:a.close()
