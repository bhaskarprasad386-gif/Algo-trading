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


def test_telegram_notifier_classifies_ok_429_4xx_and_transport_errors(monkeypatch):
    import io
    import json
    from urllib import error
    import app.notifications.telegram as tg_module
    from app.notifications.telegram import TelegramConfig, TelegramNotifier

    notifier = TelegramNotifier(TelegramConfig(bot_token="tok", enabled=True))

    class FakeResp:
        def __init__(self, status, body):
            self.status = status
            self._body = body
        def read(self):
            return self._body
        def __enter__(self):
            return self
        def __exit__(self, *args):
            return False

    monkeypatch.setattr(tg_module.request, "urlopen", lambda req, timeout=5: FakeResp(200, b'{"ok": false, "error_code": 400}'))
    res = notifier.send_result("123", "hello")
    assert res.ok is False and res.status == "REJECTED"

    monkeypatch.setattr(tg_module.request, "urlopen", lambda req, timeout=5: FakeResp(200, b'{"ok": true}'))
    res = notifier.send_result("123", "hello")
    assert res.ok is True and res.status == "SENT"

    def raise_429(req, timeout=5):
        raise error.HTTPError(req.full_url, 429, "Too Many Requests", {}, io.BytesIO(json.dumps({"ok": False, "parameters": {"retry_after": 12}}).encode()))

    monkeypatch.setattr(tg_module.request, "urlopen", raise_429)
    res = notifier.send_result("123", "hello")
    assert res.ok is False and res.status == "RETRY" and res.retry_after_seconds == 12.0 and res.error == "TELEGRAM_RATE_LIMITED"

    def raise_403(req, timeout=5):
        raise error.HTTPError(req.full_url, 403, "Forbidden", {}, io.BytesIO(b'{"ok": false}'))

    monkeypatch.setattr(tg_module.request, "urlopen", raise_403)
    res = notifier.send_result("123", "hello")
    assert res.ok is False and res.status == "REJECTED"

    monkeypatch.setattr(tg_module.request, "urlopen", lambda req, timeout=5: (_ for _ in ()).throw(TimeoutError("timed out")))
    res = notifier.send_result("123", "hello")
    assert res.ok is False and res.status == "UNKNOWN"


def test_durable_impulse_delivery_maps_rejected_and_preserves_exact_ns(tmp_path):
    from app.notifications.telegram import TelegramSendResult

    class RejectingNotifier:
        configured = True
        config = SimpleNamespace(bot_token="test")
        def send_result(self, chat, message):
            return TelegramSendResult(ok=False, status="REJECTED", http_status=400, error="TELEGRAM_HTTP_400")
        def send_text(self, chat, message):
            return False

    w = worker(tmp_path, RejectingNotifier())
    w.start()
    try:
        assert wait(lambda: w.snapshot()["running"])
        sig = signal(1)
        sig["timestamp"] = "2026-12-11T04:00:00.123456+00:00"
        w.offer(sig)
        assert wait(lambda: w.snapshot()["durable"].get("rejected") == 1)
    finally:
        w.stop()
