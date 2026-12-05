from app.analytics.producer import BestEffortAnalyticsProducer
from app.analytics.unix_ipc import UnixAnalyticsClient


def test_best_effort_producer_counts_kernel_rejection_without_retry(tmp_path, monkeypatch):
    client = UnixAnalyticsClient(str(tmp_path / "missing.sock"), expected_server_uid=0)
    producer = BestEffortAnalyticsProducer(client)
    calls = []
    monkeypatch.setattr(client, "submit", lambda payload: calls.append(payload) or None)
    assert producer.submit({"kind": "model_iv"}) is False
    assert calls == [{"kind": "model_iv"}]
    assert producer.snapshot() == {"submitted": 0, "rejected": 1, "errors": 0}


def test_best_effort_producer_contains_unexpected_ipc_error(tmp_path, monkeypatch):
    client = UnixAnalyticsClient(str(tmp_path / "missing.sock"), expected_server_uid=0)
    producer = BestEffortAnalyticsProducer(client)

    def fail(_payload):
        raise OSError("socket failure")

    monkeypatch.setattr(client, "submit", fail)
    assert producer.submit({"kind": "model_iv"}) is False
    assert producer.snapshot() == {"submitted": 0, "rejected": 1, "errors": 1}


def test_best_effort_producer_counts_successful_one_way_acceptance(tmp_path, monkeypatch):
    client = UnixAnalyticsClient(str(tmp_path / "missing.sock"), expected_server_uid=0)
    producer = BestEffortAnalyticsProducer(client)
    monkeypatch.setattr(client, "submit", lambda _payload: "accepted-job")
    assert producer.submit({"kind": "model_iv"}) is True
    assert producer.snapshot() == {"submitted": 1, "rejected": 0, "errors": 0}
