"""Telegram must never block the scanner's bounded alert admission."""
from threading import Event
from time import monotonic, sleep

from app.scanner.early_impulse_alerts import EarlyImpulseAlerts


def signal(index="NIFTY"):
    return {"underlying": index, "direction": "BUY", "score": 85, "grade": "A",
            "entry": 100., "invalidation": 98., "target_1": 104.}


class Notifier:
    configured = True
    def __init__(self):
        self.entered, self.release = Event(), Event()
        self.messages = []

    def send_text(self, chat, message):
        self.entered.set()
        self.release.wait(2)
        self.messages.append((chat, message))
        return True


def test_alert_sender_is_bounded_and_does_not_block_feed():
    notifier = Notifier()
    worker = EarlyImpulseAlerts(notifier, "test", capacity=1)
    worker.start()
    try:
        worker.offer(signal())
        assert notifier.entered.wait(1)
        worker.offer(signal("BANKNIFTY"))
        worker.offer(signal())
        assert worker.snapshot()["overflow"] == 1
        notifier.release.set()
        deadline = monotonic()+2
        while worker.snapshot()["sent"] < 2 and monotonic() < deadline:
            sleep(.005)
        assert worker.snapshot()["sent"] == 2
        assert "NIFTY" in notifier.messages[0][1]
        assert "BANKNIFTY" in notifier.messages[1][1]
        assert all("No order placed" in row[1] for row in notifier.messages)
    finally:
        notifier.release.set()
        worker.stop()


def test_invalid_or_unconfigured_alert_does_not_send():
    notifier = Notifier()
    worker = EarlyImpulseAlerts(notifier, "")
    worker.start()
    try:
        worker.offer(signal())
        assert worker.snapshot()["disabled"] == 1
        assert worker.snapshot()["pending"] == 0
    finally:
        worker.stop()


def test_health_queue_is_separate_from_signal_capacity():
    notifier = Notifier()
    worker = EarlyImpulseAlerts(notifier, "test", capacity=1)
    worker.start()
    try:
        worker.offer(signal())
        assert notifier.entered.wait(1)
        worker.offer(signal("BANKNIFTY"))
        for i in range(8):
            assert worker.offer_health(f"HEALTH {i}")
        assert not worker.offer_health("overflow")
        assert worker.snapshot()["health_overflow"] == 1
        assert worker.snapshot()["overflow"] == 0
        notifier.release.set()
        deadline = monotonic()+3
        while worker.snapshot()["health_sent"] < 8 and monotonic() < deadline:
            sleep(.005)
        assert worker.snapshot()["sent"] == 2
        assert worker.snapshot()["health_sent"] == 8
        assert "BANKNIFTY" in notifier.messages[1][1]
    finally:
        notifier.release.set()
        worker.stop()
