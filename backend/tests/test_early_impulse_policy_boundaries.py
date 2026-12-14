import pytest
from app.scanner.early_impulse_signal_store import EarlyImpulseSignalStore
from app.scanner.early_impulse_confirmation import is_confirmed
from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner
from app.scanner.early_impulse_alerts import EarlyImpulseAlerts
from app.scanner.early_impulse_durable_outbox import DurableImpulseOutbox
from tests.test_early_impulse_confirmation import sample,evaluate_confirmation
from tests.test_early_impulse_durable_delivery import Notifier,worker,wait,signal

def confirmed():
    f,p,oi=sample()
    return evaluate_confirmation(dict(score=None,features={}),f,p,"NIFTY",oi)

def test_strict_store_and_injected_store_policy():
    a=confirmed()
    assert is_confirmed(a)
    s=EarlyImpulseSignalStore(confirmation_only=True)
    for bad in (signal(1),dict(a,decision_policy=None),dict(a,underlying="MCX"),
                dict(a,pressure_sequence=0),dict(a,noise_floor=.1),
                dict(a,stage="PRE_IMPULSE_WARNING")):
        with pytest.raises(ValueError):
            s.publish(bad,now=1)
    assert s.publish(a,now=1)
    with pytest.raises(ValueError):
        EarlyImpulseSignalStore().publish(a,now=1)
    with pytest.raises(ValueError):
        EarlyImpulseLiveRunner(signal_store=EarlyImpulseSignalStore(),
            confirmation_only=True,latest_available=True,impulse_lifecycle=True)

def test_memory_sender_rejects_legacy_even_at_score_100():
    n=Notifier()
    n.release.set()
    w=EarlyImpulseAlerts(n,"test",confirmation_only=True)
    w.start()
    try:
        w.offer(dict(signal(1),score=100))
        w.offer(dict(confirmed(),stage="PRE_IMPULSE_WARNING"))
        assert w.snapshot()["invalid"]==2
        w.offer(confirmed())
        assert wait(lambda:w.snapshot()["sent"]==1)
        assert len(n.messages)==1 and "CONFIRMED BUY" in n.messages[0]
        assert "Score" not in n.messages[0]
    finally:w.stop()

def test_durable_policy_switch_retires_old_pending_rows(tmp_path):
    n=Notifier()
    w=worker(tmp_path,n,session_open=lambda:False)
    w.start()
    try:
        assert wait(lambda:w.snapshot()["running"])
        w.offer(signal(1))
        assert wait(lambda:w.snapshot()["durable"].get("committed")==1)
    finally:w.stop()
    n.release.set()
    new=worker(tmp_path,n,confirmation_only=True)
    new.start()
    try:
        assert wait(lambda:new.snapshot()["durable"].get("cancelled")==1)
        new.offer(dict(signal(2),score=100))
        assert new.snapshot()["invalid"]==1
        a=dict(confirmed(),timestamp=signal(3)["timestamp"],delivery_identity=signal(3)["delivery_identity"])
        new.offer(a)
        assert wait(lambda:new.snapshot()["sent"]==1)
        assert len(n.messages)==1 and "CONFIRMED BUY" in n.messages[0]
    finally:new.stop()

def test_legacy_database_without_policy_metadata_is_fenced(tmp_path):
    path=tmp_path/"alerts.db"
    box=DurableImpulseOutbox(path,destination="a"*64,session="2026-12-11")
    try:
        assert box.enqueue("1"*64,"NIFTY","ENTRY","legacy score",1)=="COMMITTED"
        with box.db:
            box.db.execute("DELETE FROM meta WHERE key='decision_policy'")
    finally:box.close()
    box=DurableImpulseOutbox(path,destination="a"*64,session="2026-12-11",confirmation_only=True)
    try:
        assert box.claim() is None
        assert box.status()["cancelled"]==1
        with pytest.raises(ValueError):
            box.enqueue("2"*64,"NIFTY","WARNING","warning",2)
    finally:box.close()
