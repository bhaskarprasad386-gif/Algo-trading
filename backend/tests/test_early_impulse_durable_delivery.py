from datetime import datetime
from threading import Event
from time import monotonic,sleep
from types import SimpleNamespace

from app.scanner.early_impulse_durable_delivery import DurableImpulseDelivery


class Notifier:
    configured=True
    config=SimpleNamespace(bot_token="test")
    def __init__(self):
        self.entered=Event()
        self.release=Event()
        self.messages=[]
    def send_text(self,chat,message):
        self.entered.set()
        self.release.wait(3)
        self.messages.append(message)
        return True


def wait(predicate):
    deadline=monotonic()+4
    while monotonic()<deadline:
        if predicate():return True
        sleep(.01)
    return bool(predicate())


def signal(n,symbol="NIFTY"):
    return dict(underlying=symbol,direction="BUY",score=85,entry=100.,invalidation=98.,
                target_1=104.,timestamp="2026-12-11T04:00:00+00:00",
                delivery_identity=(1,1,n,"future","provider"))


def worker(tmp_path,notifier,**kw):
    return DurableImpulseDelivery(notifier,"test",path=str(tmp_path/"alerts.db"),
        session=lambda:"2026-12-11",session_open=kw.pop("session_open",lambda:True),**kw)


def test_writer_commits_while_network_is_blocked(tmp_path):
    n=Notifier();w=worker(tmp_path,n)
    w.start()
    try:
        assert wait(lambda:w.snapshot()["running"])
        w.offer(signal(1))
        assert n.entered.wait(2)
        w.offer(signal(2,"BANKNIFTY"))
        assert wait(lambda:w.snapshot()["durable"].get("committed")==2)
        assert len(n.messages)==0
        n.release.set()
        assert wait(lambda:w.snapshot()["sent"]==2)
        w.offer(signal(2,"BANKNIFTY"))
        assert wait(lambda:w.snapshot().get("admission_duplicate")==1)
    finally:n.release.set();w.stop()


def test_pending_entry_survives_stop_and_same_session_restart(tmp_path):
    n=Notifier();w=worker(tmp_path,n,session_open=lambda:False)
    w.start()
    assert wait(lambda:w.snapshot()["running"])
    w.offer(signal(1))
    assert wait(lambda:w.snapshot()["durable"].get("committed")==1)
    w.stop()
    assert not n.messages
    n.release.set()
    other=worker(tmp_path,n)
    other.start()
    try:
        assert wait(lambda:other.snapshot()["sent"]==1)
        assert len(n.messages)==1
    finally:other.stop()


def test_missing_path_fails_closed(tmp_path):
    w=DurableImpulseDelivery(Notifier(),"test",path="",session_open=lambda:True)
    w.start()
    assert not w.snapshot()["running"]
    assert w.snapshot()["fault"]=="NOT_CONFIGURED"
    w.offer(signal(1))
    assert w.snapshot()["disabled"]==1
    w.stop()
