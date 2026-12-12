from dataclasses import replace
import pytest
from app.scanner.early_impulse_durable_outbox import DurableImpulseOutbox

D="a"*64
SESSION="2026-12-11"


def open_box(path,**kwargs):
    return DurableImpulseOutbox(path,destination=kwargs.pop("destination",D),
                                session=kwargs.pop("session",SESSION),**kwargs)


def add(box,n,stage="ENTRY",symbol="NIFTY"):
    return box.enqueue(format(n,"064x"),symbol,stage,"scanner alert",n)


def test_committed_pending_survives_restart_unknown_attempt_not_retried(tmp_path):
    path=tmp_path/"impulse.db"
    box=open_box(path)
    assert add(box,1)=="COMMITTED"
    assert add(box,2,symbol="BANKNIFTY")=="COMMITTED"
    claim=box.claim()
    assert claim.event_id==format(1,"064x")
    assert box.claim() is None
    box.close()
    box=open_box(path)
    try:
        assert box.status()["unknown"]==1
        assert add(box,1)=="DUPLICATE"
        second=box.claim()
        assert second.event_id==format(2,"064x")
        assert not box.finish(claim,"SENT")
        assert not box.finish(replace(second,attempt_id="old"),"SENT")
        assert box.finish(second,"SENT")
        assert not box.finish(second,"SENT")
        assert box.claim() is None
        assert box.status()["sent"]==1
    finally:box.close()


def test_priority_bounds_and_pending_warning_supersession(tmp_path):
    box=open_box(tmp_path/"x.db",capacity=1,warning_capacity=1)
    try:
        assert add(box,1,"WARNING")=="COMMITTED"
        assert add(box,2,"WARNING")=="OVERFLOW"
        assert add(box,3)=="COMMITTED"
        assert box.status()["cancelled"]==1
        assert add(box,2,"WARNING")=="SUPERSEDED"
        assert add(box,4,"WARNING","BANKNIFTY")=="COMMITTED"
        assert add(box,5)=="OVERFLOW"
        entry=box.claim()
        assert entry.stage=="ENTRY"
        assert box.finish(entry,"REJECTED")
        warning=box.claim()
        assert warning.stage=="WARNING"
        assert box.finish(warning,"UNKNOWN")
        assert box.claim() is None
    finally:box.close()


@pytest.mark.parametrize("changes",[{"destination":"b"*64},{"session":"2026-12-12"}])
def test_identity_change_cancels_pending(tmp_path,changes):
    path=tmp_path/"x.db"
    box=open_box(path)
    add(box,1)
    add(box,2,"WARNING")
    box.close()
    box=open_box(path,**changes)
    try:
        assert box.claim() is None
        assert box.status()["cancelled"]==2
    finally:box.close()


def test_same_identity_restart_retires_warning_and_single_owner(tmp_path):
    path=tmp_path/"x.db"
    box=open_box(path)
    try:
        add(box,1,"WARNING")
        with pytest.raises(BlockingIOError):open_box(path)
    finally:box.close()
    box=open_box(path)
    try:
        assert box.claim() is None and box.status()["cancelled"]==1
    finally:box.close()


def test_terminal_storage_bounded(tmp_path):
    box=open_box(tmp_path/"x.db",terminal_capacity=2)
    try:
        for n in range(1,10):
            assert add(box,n)=="COMMITTED"
            assert box.finish(box.claim(),"SENT")
        assert box.db.execute("SELECT count(*) FROM alerts").fetchone()[0]==2
        assert box.status()["sent"]==9
        assert add(box,9)=="DUPLICATE"
    finally:box.close()
