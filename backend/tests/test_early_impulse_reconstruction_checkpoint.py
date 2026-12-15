from dataclasses import replace
import pytest

from app.market_data.shared_index_external_projection import ExternalProjectionCheckpoint
from app.market_data.shared_index_external_replay import ExternalReplayPage, ExternalReplayUnavailable
from app.scanner.early_impulse_history_process import HistoryProcess
from app.scanner.early_impulse_reconstruction_checkpoint import ReconstructionCheckpointConsumer,CONTRACT
from tests.test_early_impulse_committed_consumer import fixture
from tests.test_early_impulse_history_process import SETUP


class ManifestReader:
    def __init__(self,reader):
        self.reader=reader
    def page(self,**kwargs):
        page=self.reader.page(**kwargs)
        return ExternalReplayPage(page.stream_id,page.committed_sequence,page.after_sequence,
            page.observations,(("journal.sqlite3",page.committed_sequence,1,2,None),))


def open_cp(tmp_path):
    return ExternalProjectionCheckpoint(tmp_path,"impulse-rebuild",reducer_contract=CONTRACT)


def open_worker(tmp_path,reader,boundary,identities,**kwargs):
    return ReconstructionCheckpointConsumer(ManifestReader(reader),HistoryProcess(timeout=1.),
        open_cp(tmp_path),boundary=boundary,setup=SETUP,identities=identities,**kwargs)


def test_atomic_recipe_reopens_rebuilds_and_continues_with_new_page_size(tmp_path):
    reader,boundary,identities=fixture()
    first=open_worker(tmp_path,reader,boundary,identities,page_size=20)
    try:
        assert first.consume_once()==20
        assert first.consume_once()==16
        before=first.transport.request("snapshot")
        stream,cursor,shards,recipe=first.checkpoint.load_projection()
        assert cursor==36 and stream==boundary.stream_id
        assert set(recipe)=={"plan","prefix_digest","worker_digest"}
    finally:first.close()
    second=open_worker(tmp_path,reader,boundary,identities,page_size=7)
    try:
        assert second.snapshot()["recovered_cursor"]==36
        assert second.transport.request("snapshot")==before
        reader.maximum=60
        while second.consume_once():pass
        assert second.snapshot()["cursor"]==60
        assert second.checkpoint.load_projection()[1]==60
        assert not second.snapshot()["serialized_engine_state"]
    finally:second.close()


def test_checkpoint_transaction_failure_preserves_previous_recipe(tmp_path,monkeypatch):
    reader,boundary,identities=fixture()
    first=open_worker(tmp_path,reader,boundary,identities,page_size=20)
    try:
        assert first.consume_once()==20
        before=first.checkpoint.load_projection()
        def fail(*args):
            raise RuntimeError("injected projection commit failure")
        monkeypatch.setattr(first.checkpoint,"_write_projection",fail)
        with pytest.raises(RuntimeError,match="injected"):
            first.consume_once()
        assert first.transport.closed
        assert first.consumer.snapshot()["cursor"]==20
    finally:first.close()
    with open_cp(tmp_path) as cp:
        assert cp.load_projection()==before


def test_changed_replay_input_cannot_resume_checkpoint(tmp_path):
    reader,boundary,identities=fixture()
    first=open_worker(tmp_path,reader,boundary,identities,page_size=20)
    try:
        first.consume_once()
    finally:first.close()
    old=reader.rows[2]
    reader.rows[2]=replace(old,record=replace(old.record,ltp=old.record.ltp+1))
    with pytest.raises(ExternalReplayUnavailable,match="fingerprint"):
        open_worker(tmp_path,reader,boundary,identities,page_size=7)
    with open_cp(tmp_path) as cp:
        assert cp.load_projection()[1]==20
