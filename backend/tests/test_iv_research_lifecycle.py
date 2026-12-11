from datetime import datetime
from zoneinfo import ZoneInfo

import pytest

from app.scanner.iv_skew_flip.alerts.research_lifecycle import ResearchSessionLifecycle

IST=ZoneInfo("Asia/Kolkata")


def stamp(day,hour,minute=0):
    return int(datetime.fromisoformat(f"{day}T{hour:02}:{minute:02}:00").replace(tzinfo=IST).timestamp())*10**9


class Capture:
    def __init__(self,client,*,session_date):
        self.session_date=session_date
        self.running=False
        self.hold=False
        self.offers=0

    def start(self):
        self.running=True

    def close(self,*,timeout):
        if not self.hold:
            self.running=False
        return self.snapshot()

    def offer(self,**kwargs):
        self.offers+=1
        return True

    def snapshot(self):
        return {"session_date":self.session_date,"offered":self.offers,"durability_verified":False}


def test_rotation_explicit_calendar_and_no_same_day_reopen():
    now=[stamp("2026-12-11",9)]
    manager=ResearchSessionLifecycle(lambda:None,sessions=["2026-12-11","2026-12-14"],
        clock_ns=lambda:now[0],capture_factory=Capture)
    manager._step()
    assert manager.snapshot()["active"] is None
    now[0]=stamp("2026-12-11",10)
    manager._step()
    first=manager._active[0]
    assert manager.offer(now_ns=now[0])
    assert not manager.offer(now_ns=stamp("2026-12-10",10))
    with manager._lock:
        assert not manager.offer(now_ns=now[0])
    now[0]=stamp("2026-12-11",15,30)
    manager._step()
    assert not first.running and manager.snapshot()["active"] is None
    now[0]=stamp("2026-12-11",14)
    manager._step()
    assert manager.snapshot()["state"]=="SESSION_ALREADY_ATTEMPTED"
    now[0]=stamp("2026-12-12",10)
    manager._step()
    assert manager.snapshot()["active"] is None
    now[0]=stamp("2026-12-14",10)
    manager._step()
    assert manager._active[0] is not first
    assert manager.snapshot()["history"][0]["offered"]==1
    assert not manager.snapshot()["training_ready"]
    manager._retire()


def test_old_generation_fenced_until_retirement():
    now=[stamp("2026-12-11",10)]
    manager=ResearchSessionLifecycle(lambda:None,sessions=["2026-12-11","2026-12-14"],
        clock_ns=lambda:now[0],capture_factory=Capture)
    manager._step()
    first=manager._active[0]
    first.hold=True
    now[0]=stamp("2026-12-14",10)
    manager._step()
    assert manager.snapshot()["state"]=="RETIRE_PENDING"
    assert not manager.offer(now_ns=now[0])
    first.hold=False
    manager._step()
    assert manager._active[0] is not first
    manager._retire()


def test_unknown_or_duplicate_calendar_rejected():
    with pytest.raises(ValueError):
        ResearchSessionLifecycle(lambda:None,sessions=[])
    with pytest.raises(ValueError):
        ResearchSessionLifecycle(lambda:None,sessions=["2026-12-11","2026-12-11"])
