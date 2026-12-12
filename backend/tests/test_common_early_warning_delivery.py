from app.scanner.early_impulse_lifecycle import ImpulseLifecycle
from app.scanner.early_impulse_alerts import alert_text
from app.scanner.vptx_telegram import Outbox, alert_message
import pytest


def test_impulse_warning_is_unconfirmed_and_structurally_deduplicated():
    life = ImpulseLifecycle()
    life.observe_spot(100.)
    signal = {"underlying":"NIFTY","direction":"BUY","score":80,"entry":100.,
              "invalidation":95.,"target_1":105.,"eligible":True}
    assert not life.evaluate(signal)
    assert life.admit_warning(signal)
    assert not life.admit_warning(signal)
    life.fence()
    life.observe_spot(100.)
    life.evaluate(signal)
    assert not life.admit_warning(signal)
    text = alert_text({**signal,"stage":"PRE_IMPULSE_WARNING"})
    assert "UNCONFIRMED" in text and "Not an entry" in text


def event(n, status="ARMED"):
    return {"ordinal":n,"underlying":"NIFTY","pattern":"V_REVERSAL","direction":"BUY",
            "status":status,"group_id":str(n)*64,"source_at_ms":1000+n,"observed_at_ms":2000+n,
            "reference_price":100. if status=="ARMED" else 102.,
            "micro_pivot":101.,"entry_limit":104.,"invalidation_price":98.}


def frame(events):
    return {"version":1,"source":__import__("app.scanner.vptx_telegram",fromlist=["SOURCE"]).SOURCE,
            "scanner_only":True,"order_routing_enabled":False,
            "notification_stream":{"id":"a"*32,"last_ordinal":events[-1]["ordinal"] if events else 0,
                                   "events":events}}


def test_vptx_opt_in_warning_no_duplicate_and_entry_priority(tmp_path):
    box = Outbox(tmp_path/"out.db",allow_warnings=True)
    try:
        box.ingest(frame([]),configured=True)
        box.ingest(frame([event(1)]),configured=True)
        box.ingest(frame([event(1)]),configured=True)
        assert box.status(True,True,0)["warnings_queued"]==1
        box.ingest(frame([event(1),event(2,"TRIGGERED")]),configured=True)
        item=box.claim(100.)
        assert item[0]==event(2)["group_id"]
        assert "EARLY ENTRY" in item[1]
        box.finish(item,("SENT",0),101.)
        assert box.status(True,True,0)["delivery_latency_ms"]["last_attempt_to_ack_ms"]==1000
        assert box.claim(102.) is None
        assert box.status(True,True,0)["cancelled_prearm"] == 1
    finally:
        box.close()


def test_default_still_rejects_warning_message():
    with pytest.raises(ValueError):
        alert_message([event(1)])
    assert "Not an entry" in alert_message([event(1)],allow_warning=True)


def test_positioning_warning_requires_no_oi_label_and_pending_warning_retires(tmp_path):
    from tests.test_positioning_telegram import event as pevent, frame as pframe
    from app.scanner.short_covering_long_unwinding.positioning_telegram import PositioningOutbox
    box=PositioningOutbox(tmp_path/"positioning.db",allow_warnings=True)
    try:
        box.ingest(pframe(),configured=True)
        warning=pevent(1,state="PRE_IMPULSE")
        box.ingest(pframe([warning]),configured=True)
        assert box.status(True,True,0)["warnings_queued"]==1
        box.ingest(pframe([warning,pevent(2)]),configured=True)
        item=box.claim(100.)
        assert item is not None and "TRIGGERED" in item[1]
        box.finish(item,("SENT",0),101.)
        assert box.claim(102.) is None
        assert box.status(True,True,0)["cancelled_prearm"]==1
    finally:
        box.close()
