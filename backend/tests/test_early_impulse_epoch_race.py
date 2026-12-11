"""The adapter must observe a runner generation change before using a queued tick."""
from app.scanner.early_impulse_shared_runner_adapter import EarlyImpulseSharedRunnerAdapter


def test_runner_epoch_change_between_readiness_reads_retires_old_consumer():
    class Runner:
        def __init__(self):
            self.reads = 0
        def readiness_snapshot(self):
            self.reads += 1
            if self.reads == 1:
                return {"enabled": True, "run_generation": 4}
            return {"enabled": True, "run_generation": 5}

    class LocalFeed:
        def __init__(self):
            self.cleared = []
        def clear_consumer(self, consumer):
            self.cleared.append(consumer)
        def snapshot(self):
            return {"consumer_count": 0}

    runner = Runner()
    local = LocalFeed()
    adapter = EarlyImpulseSharedRunnerAdapter(runner, local)
    adapter._epoch = 4
    adapter._roles = {
        "NSE:NSE:26000": "spot", "NFO:NFO:12345": "future", "NSE:NSE:26009": "cross",
    }
    adapter.signal_runner.configure_roles(adapter._roles)
    adapter.feed = object()
    adapter._option_keys = ("NFO:NFO:1",)
    adapter._option_quotes = {"NFO:NFO:1": {"ltp": 100.0}}
    adapter.signal_runner.enable()

    class Record:
        received_at_monotonic_ns = 1
        exchange_timestamp_ns = 1

    adapter._process_record(Record(), 2, adapter._callback_generation)

    assert runner.reads == 2
    assert local.cleared == ["early-impulse-pro:shared-runner"]
    assert adapter.feed is None
    assert adapter._epoch == 5
    assert adapter._option_keys == ()
    assert adapter._option_quotes == {}
    assert adapter.signal_runner.snapshot()["enabled"] is False
