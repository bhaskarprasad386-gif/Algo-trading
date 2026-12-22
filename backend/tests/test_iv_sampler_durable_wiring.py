from threading import RLock

from app.scanner.iv_skew_flip.sampler import IVOneSecondSampler


class FakePipeline:
    def __init__(self):
        self.calls = []

    def stage(self, samples, *, acknowledge_source):
        self.calls.append(list(samples))
        acknowledge_source()
        return "STAGED"


def test_sampler_durable_hook_requires_pipeline():
    sampler = object.__new__(IVOneSecondSampler)

    try:
        sampler.configure_durable_history(None)
    except ValueError as exc:
        assert "IV_DURABLE_PIPELINE_REQUIRED" in str(exc)
    else:
        raise AssertionError("Expected ValueError")


def test_sampler_durable_hook_stages_before_ack():
    sampler = object.__new__(IVOneSecondSampler)
    # __new__ bypasses the sampler constructor; initialize the real guard.
    sampler._sample_lock = RLock()
    sampler._thread = None
    pipeline = FakePipeline()
    sampler.configure_durable_history(pipeline)

    acknowledged = []
    result = sampler._stage_durable_history(
        [{"token": "123", "source_timestamp_ns": 100}],
        acknowledge_source=lambda: acknowledged.append(True),
    )

    assert result == "STAGED"
    assert len(pipeline.calls) == 1
    assert acknowledged == [True]


def test_sampler_durable_hook_does_not_auto_enable():
    sampler = object.__new__(IVOneSecondSampler)

    try:
        sampler._stage_durable_history([], lambda: None)
    except RuntimeError as exc:
        assert "IV_DURABLE_PIPELINE_NOT_CONFIGURED" in str(exc)
    else:
        raise AssertionError("Expected RuntimeError")
