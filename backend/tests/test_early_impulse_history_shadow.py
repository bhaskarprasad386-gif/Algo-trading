from threading import Event
from time import monotonic,sleep
from app.scanner.early_impulse_history_shadow import HistoryShadow
from app.scanner.early_impulse_history_process import _decode_record
from tests.test_early_impulse_history_process import SETUP, events


def wait(predicate):
    end=monotonic()+5
    while monotonic()<end:
        if predicate():return True
        sleep(.005)
    return bool(predicate())


class Blocked:
    retirement_confirmed=True
    def __init__(self):
        self.entered=Event()
        self.release=Event()
    def request(self,command,**kwargs):
        if command=="setup":return {"configured":True}
        self.entered.set()
        assert self.release.wait(4)
        return [dict(sequence=e["sequence"],decision={},shadow_entry=True,shadow_warning=False)
                for e in kwargs["events"]]
    def close(self):pass


def offer(worker,event,gen=1):
    return worker.offer(_decode_record(event["record"]),gen,event["mono"],event["wall"])


def test_blocked_shadow_fences_on_capacity_without_blocking_offer():
    transport=Blocked()
    worker=HistoryShadow(**SETUP,capacity=2,transport_factory=lambda:transport)
    worker.start()
    try:
        rows=events()
        assert offer(worker,rows[0])
        assert transport.entered.wait(2)
        assert offer(worker,rows[1])
        assert not offer(worker,rows[2])
        s=worker.snapshot()
        assert s["reason"]=="CAPACITY_EXHAUSTED" and s["overflow"]==1
        assert s["highwater"]==2 and s["dropped"]==1
        transport.release.set()
        assert wait(lambda:worker.retired)
        assert worker.snapshot()["retired_results"]==1
        assert worker.snapshot()["shadow_entries"]==0
    finally:
        transport.release.set()
        worker.request_stop()


def test_inflight_generation_result_cannot_be_published_in_new_generation():
    transport=Blocked()
    worker=HistoryShadow(**SETUP,transport_factory=lambda:transport)
    worker.start()
    try:
        rows=events()
        assert offer(worker,rows[0])
        assert transport.entered.wait(2)
        assert worker.advance_generation(3)
        assert offer(worker,rows[1],3)
        transport.release.set()
        assert wait(lambda:worker.snapshot()["processed"]==2)
        s=worker.snapshot()
        assert s["retired_results"]==1 and s["shadow_entries"]==1
        assert s["generation"]==3 and not s["live_alert_authority"]
    finally:
        transport.release.set()
        worker.request_stop()
        assert wait(lambda:worker.retired)
