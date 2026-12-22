from pathlib import Path

from app.scanner.iv_skew_flip.durable_spool import DurableIVSpool
from app.scanner.iv_skew_flip.spool_integration import DurableIVHistoryPipeline


def test_duplicate_replay_counts_as_durably_staged(tmp_path):
    spool = DurableIVSpool(str(tmp_path / "iv.db"))
    pipeline = DurableIVHistoryPipeline(
        spool=spool,
        session_factory=lambda: None,
    )

    row = {
        "token": "123",
        "source_timestamp_ns": 100,
    }

    first = pipeline.stage([row], acknowledge_source=lambda: None)
    replay = pipeline.stage([row], acknowledge_source=lambda: None)

    assert first.staged == 1
    assert first.already_staged == 0
    assert replay.staged == 0
    assert replay.already_staged == 1
    assert replay.staged + replay.already_staged == 1
    assert spool.pending_count() == 1


def test_sampler_uses_complete_stage_accounting():
    sampler = (
        Path(__file__).resolve().parents[1]
        / "app/scanner/iv_skew_flip/sampler.py"
    ).read_text()

    assert "result.staged + result.already_staged" in sampler
