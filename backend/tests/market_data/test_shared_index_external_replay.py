"""Qualification of external durable consumer isolation with real SQLite/spool."""
from dataclasses import replace
import json
import multiprocessing
import os
from pathlib import Path
import sqlite3
from threading import Event
from time import monotonic, sleep, time_ns

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_event_transport import LANES
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_process_snapshot import FeedProcessSnapshotPublisher
from app.market_data.shared_index_external_replay import (
    ExternalConsumerCheckpoint, ExternalDurableConsumer, ExternalFeedReplayReader,
    ExternalReplayUnavailable,
)


class _DataOnlyProjection:
    def capture_process_export(self):
        return {
            "enabled": False, "initial_option_bootstrap_done": False, "run_generation": 0,
            "durable_admission_failed": False, "records": (), "descriptors": (),
            "lanes": {lane: {"status": "STOPPED", "generation": 0, "local_loss_events": 0}
                      for lane in LANES},
        }


def _journal(path):
    return SharedIndexObservationJournal(
        str(path), spool_path=str(path) + ".spool",
        external_replay_enabled=True, spool_batch_wait_seconds=.003,
    )


def _record(i, ts):
    return MarketDataRecord(
        InstrumentKey("NSE", "NSE", str(99001 + i % 2)),
        ("NIFTY", "BANKNIFTY")[i % 2], InstrumentType.INDEX, ts,
        exchange_timestamp_ns=ts, ltp=22000. + i,
        underlying=("NIFTY", "BANKNIFTY")[i % 2],
        payload={"private_sdk_data": "not exposed"},
    )


def _wait(predicate, timeout=20.):
    end = monotonic() + timeout
    while monotonic() < end:
        if predicate():
            return True
        sleep(.02)
    return False


def _ingest(journal, records):
    for record in records:
        assert journal.admit_with_sequence(record)[0]


def _manifest_sequence(journal):
    manifest = journal.try_external_replay_manifest()
    return manifest["committed_sequence"] if manifest is not None else 0


def test_spooled_proof_replay_preserves_option_expiry_descriptor(tmp_path):
    """Real spool -> SQLite -> verified replay must preserve selected identity."""
    from app.market_data.contracts import OptionType
    from app.market_data.shared_admission_roster import AdmissionRosterStamp
    from app.scanner.early_impulse_durable_bootstrap import record_identity

    path = tmp_path / "journal.sqlite3"
    mailbox = tmp_path / "feed.json"
    now = time_ns()
    records = [
        MarketDataRecord(
            InstrumentKey("NFO", "NFO", str(99010 + i)),
            f"{index}-{side.value}", InstrumentType.OPTION, now + i,
            underlying=index, expiry=expiry, expiry_type=expiry_type,
            strike=strike, option_type=side, ltp=100.,
        )
        for i, (index, expiry, expiry_type, strike, side) in enumerate((
            ("NIFTY", "2026-12-15", "WEEKLY", 26000., OptionType.CALL),
            ("BANKNIFTY", "2026-12-29", "MONTHLY", 64600., OptionType.PUT),
            ("NIFTY", "2026-12-15", None, 26100., OptionType.PUT),
        ))
    ]
    identities = {r.instrument.value: record_identity(r) for r in records}
    stamp = AdmissionRosterStamp.for_keys(
        "a" * 32, 1, identities, descriptor_sha256="b" * 64,
    )
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        _ingest(journal, [stamp.tag(r) for r in records])
        assert _wait(lambda: _manifest_sequence(journal) == len(records))
        assert pub.publish_once()
        reader = ExternalFeedReplayReader(path, mailbox)
        for page in (reader.page(after_sequence=0), reader.proof_page(after_sequence=0)):
            assert [o.sequence for o in page.observations] == [1, 2, 3]
            assert [record_identity(o.record) for o in page.observations] == [
                record_identity(r) for r in records
            ]
            assert all(o.preflight_roster == stamp for o in page.observations)
            assert all(not o.record.payload for o in page.observations)
    finally:
        pub.stop()
        journal.close()


def test_committed_prefix_delayed_cross_day_and_restart(tmp_path):
    path = tmp_path / "journal.sqlite3"
    mailbox = tmp_path / "feed.json"
    private = tmp_path / "consumer"
    private.mkdir()
    now = time_ns()
    day = 86_400_000_000_000
    # Equal and out-of-order source timestamps are separate observations.
    records = [_record(i, ts) for i, ts in enumerate((now, now - day, now, now - 2*day, now - day))]
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    reader = ExternalFeedReplayReader(path, mailbox)
    try:
        _ingest(journal, records)
        assert _wait(lambda: _manifest_sequence(journal) >= 5)
        assert pub.publish_once()
        with ExternalConsumerCheckpoint(private, "external") as cp:
            consumer = ExternalDurableConsumer(reader, cp, page_size=2)
            seen = []
            while consumer.consume_once(lambda page: seen.extend(page.observations) or True):
                pass
            assert [item.sequence for item in seen] == list(range(1, 6))
            assert [item.record.timestamp_ns for item in seen] == [r.timestamp_ns for r in records]
            assert all(not item.record.payload for item in seen)
            stream, cursor, shards = cp.load()
            assert cursor == 5 and len(shards) == 3
    finally:
        pub.stop()
        journal.close()

    # A new owner/publisher uses the same persisted stream identity and baseline.
    reopened = _journal(path)
    reopened.start()
    new_pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=reopened)
    try:
        assert _manifest_sequence(reopened) == cursor
        _ingest(reopened, [_record(8, now - 2*day)])
        assert _wait(lambda: _manifest_sequence(reopened) > cursor)
        assert new_pub.publish_once()
        with ExternalConsumerCheckpoint(private, "external") as cp:
            consumer = ExternalDurableConsumer(reader, cp, page_size=2)
            observed = []
            assert consumer.consume_once(lambda page: observed.extend(page.observations) or True) == 1
            assert observed[0].record.timestamp_ns == now - 2*day
            assert cp.load()[0] == stream and cp.load()[1] == cursor + 1
            assert consumer.consume_once(lambda _page: True) == 0
            # Detect manual removal/replacement even after the consumer caught up.
            raw = json.loads(mailbox.read_text())
            raw["replay_manifest"]["shards"][0]["inode"] += 1
            mailbox.write_text(json.dumps(raw))
            with pytest.raises(ExternalReplayUnavailable, match="history changed|removed or replaced"):
                consumer.consume_once(lambda _: True)
            assert cp.load()[1] == cursor + 1
    finally:
        new_pub.stop()
        reopened.close()


def test_reservation_and_spool_ack_never_advance_read_prefix(tmp_path, monkeypatch):
    path = tmp_path / "journal.sqlite3"
    mailbox = tmp_path / "feed.json"
    journal = _journal(path)
    release = Event()
    entered = Event()
    original = journal._serialized_repository.write_observations_if_identity_absent_batch

    def blocked(batch):
        entered.set()
        assert release.wait(10)
        return original(batch)

    monkeypatch.setattr(journal._serialized_repository, "write_observations_if_identity_absent_batch", blocked)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        _ingest(journal, [_record(0, time_ns())])
        assert entered.wait(10)
        # Spool fsync and sequence reservation may already have happened, but
        # the event shard transaction has been deliberately blocked.
        assert journal.latest_reserved_sequence() >= 1
        assert _manifest_sequence(journal) == 0
        assert pub.publish_once()
        reader = ExternalFeedReplayReader(path, mailbox)
        page = reader.page(after_sequence=0)
        assert page.committed_sequence == 0 and page.observations == ()
        release.set()
        assert _wait(lambda: _manifest_sequence(journal) == 1)
        assert pub.publish_once()
        assert [r.sequence for r in reader.page(after_sequence=0).observations] == [1]
    finally:
        release.set()
        pub.stop()
        journal.close()


def test_checkpoint_fail_closed_on_missing_ack_and_unrelated_db(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    path = source / "journal.sqlite3"
    mailbox = source / "feed.json"
    private = tmp_path / "private"
    private.mkdir()
    unrelated = private / "unrelated.sqlite3"
    with sqlite3.connect(unrelated) as db:
        db.execute("CREATE TABLE keep_me(value TEXT)")
        db.execute("INSERT INTO keep_me VALUES('intact')")
    before = unrelated.read_bytes()
    with pytest.raises(ExternalReplayUnavailable, match="unrelated"):
        ExternalConsumerCheckpoint(private, "unrelated")
    assert unrelated.read_bytes() == before
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        _ingest(journal, [_record(0, time_ns())])
        assert _wait(lambda: _manifest_sequence(journal) == 1)
        assert pub.publish_once()
        with ExternalConsumerCheckpoint(private, "test") as cp:
            with pytest.raises(BlockingIOError):
                ExternalConsumerCheckpoint(private, "test")
            consumer = ExternalDurableConsumer(ExternalFeedReplayReader(path, mailbox), cp)
            with pytest.raises(ExternalReplayUnavailable, match="acknowledge"):
                consumer.consume_once(lambda _page: False)
            assert cp.load()[1] == 0
            with pytest.raises(RuntimeError, match="failed"):
                def fail(_page):
                    raise RuntimeError("failed")
                consumer.consume_once(fail)
            assert cp.load()[1] == 0
            assert consumer.consume_once(lambda _page: True) == 1
            assert cp.load()[1] == 1
            assert (private / "test.sqlite3").stat().st_mode & 0o777 == 0o600
    finally:
        pub.stop()
        journal.close()


def _worker(source, private, name, stop, ready, processed, crash_during_handler=False):
    """Real independently spawned read-only process with idempotent durable sink."""
    source, private = Path(source), Path(private)
    reader = ExternalFeedReplayReader(source / "journal.sqlite3", source / "feed.json")
    # Sink is separate from the checkpoint and idempotent by arrival sequence.
    with ExternalConsumerCheckpoint(private, name) as checkpoint:
        db = sqlite3.connect(private / f"{name}-sink.sqlite3")
        db.execute("CREATE TABLE IF NOT EXISTS seen(sequence INTEGER PRIMARY KEY)")
        db.commit()
        consumer = ExternalDurableConsumer(reader, checkpoint, page_size=32)

        # Hold a bounded private working set while the intentionally slow
        # worker runs; it is not allocated in the feed owner.
        private_working_set = bytearray(32 * 1024 * 1024) if crash_during_handler else None
        if private_working_set is not None:
            for offset in range(0, len(private_working_set), 4096):
                private_working_set[offset] = 1  # physically touch each memory page

        def handle(page):
            with db:
                db.executemany("INSERT OR IGNORE INTO seen VALUES(?)",
                               ((item.sequence,) for item in page.observations))
            if crash_during_handler:
                # A durable side effect succeeded, but the checkpoint has not.
                ready.set()
                while not stop.is_set():
                    private_working_set[0] = (private_working_set[0] + 1) % 256
                    # CPU-heavy handler. Does not hold a source DB connection.
                    sum(i*i for i in range(20000))
                return False
            return True

        if not crash_during_handler:
            ready.set()
        try:
            while not stop.is_set():
                try:
                    if not consumer.consume_once(handle):
                        stop.wait(.05)
                    processed.value = checkpoint.load()[1]
                except ExternalReplayUnavailable:
                    stop.wait(.05)
        finally:
            db.close()


def test_spawned_crash_replay_and_independent_consumer_progress(tmp_path):
    source, private = tmp_path / "source", tmp_path / "private"
    source.mkdir()
    private.mkdir()
    journal = _journal(source / "journal.sqlite3")
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), source / "feed.json",
                                       journal=journal, interval_seconds=.1)
    pub.start()
    ctx = multiprocessing.get_context("spawn")
    stop, ready_slow, ready_fast = ctx.Event(), ctx.Event(), ctx.Event()
    slow_progress, fast_progress = ctx.Value("q", 0), ctx.Value("q", 0)
    slow = ctx.Process(target=_worker, args=(str(source), str(private), "slow", stop,
                                             ready_slow, slow_progress, True))
    fast = ctx.Process(target=_worker, args=(str(source), str(private), "fast", stop,
                                             ready_fast, fast_progress))
    restarted = None
    try:
        ts = time_ns()
        _ingest(journal, [_record(i, ts + i) for i in range(40)])
        slow.start()
        fast.start()
        assert ready_slow.wait(25) and ready_fast.wait(25)
        assert slow.pid != fast.pid != os.getpid()
        assert slow_progress.value == 0
        # Keep advancing the real spool while a peer burns CPU.
        sent = 40
        for i in range(40, 440):
            _ingest(journal, [_record(i, ts + i - (86_400_000_000_000 if i % 17 == 0 else 0))])
            sent += 1
        assert _wait(lambda: journal.recorder_snapshot()["sqlite_committed"] == sent)
        assert _wait(lambda: fast_progress.value == sent)
        assert slow_progress.value == 0
        slow.kill()
        slow.join(10)
        assert slow.exitcode != 0
        # Supervisor restart: the same identity reacquires its OS lease,
        # replays the unacknowledged page, deduplicates durable side effects.
        ready_restarted = ctx.Event()
        restarted = ctx.Process(target=_worker, args=(str(source), str(private), "slow",
                                    stop, ready_restarted, slow_progress))
        restarted.start()
        assert ready_restarted.wait(20)
        assert _wait(lambda: slow_progress.value == sent)
        assert fast_progress.value == sent
        for name in ("fast", "slow"):
            with sqlite3.connect(private / f"{name}-sink.sqlite3") as db:
                assert db.execute("SELECT COUNT(*),MIN(sequence),MAX(sequence) FROM seen").fetchone() == (sent, 1, sent)
        print(f"external replay: {sent}/{sent} durable, two independent consumers, crash replay idempotent")
    finally:
        stop.set()
        for process in (slow, fast, restarted):
            if process is None or process.pid is None:
                continue
            process.join(10)
            if process.is_alive():
                process.kill()
                process.join(5)
        pub.stop()
        journal.close()


def test_uncertain_commit_fences_external_prefix_until_owner_restart(tmp_path, monkeypatch):
    """A post-commit failure cannot publish a later high watermark over a hole."""
    path = tmp_path / "journal.sqlite3"
    mailbox = tmp_path / "feed.json"
    journal = _journal(path)
    journal.start()
    original = journal._serialized_repository.write_observations_if_identity_absent_batch
    now = time_ns()
    try:
        _ingest(journal, [_record(0, now)])
        assert _wait(lambda: _manifest_sequence(journal) == 1)
        def partial(batch):
            original(batch[:1])
            raise RuntimeError("simulated exception after shard commit")
        monkeypatch.setattr(journal._serialized_repository, "write_observations_if_identity_absent_batch", partial)
        _ingest(journal, [_record(1, now - 86_400_000_000_000)])
        assert _wait(lambda: journal.recorder_snapshot()["failed"])
        assert journal.try_external_replay_manifest() is None
        monkeypatch.setattr(journal._serialized_repository, "write_observations_if_identity_absent_batch", original)
        assert _wait(journal.retry_spool_recorder)
        assert _wait(lambda: journal.recorder_snapshot()["sqlite_duplicates"] >= 1)
        _ingest(journal, [_record(2, now + 1)])
        assert _wait(lambda: journal.recorder_snapshot()["sqlite_committed"] >= 2)
        # Internal durable recovery continues; external advancement stays
        # fenced because an earlier transaction had uncertain visibility.
        assert journal.try_external_replay_manifest() is None
    finally:
        journal.close()
    restarted = _journal(path)
    restarted.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=restarted)
    try:
        assert pub.publish_once()
        observations = ExternalFeedReplayReader(path, mailbox).page(after_sequence=0).observations
        assert len(observations) == 3
        assert [item.record.timestamp_ns for item in observations] == [now, now - 86_400_000_000_000, now + 1]
        assert len({o.sequence for o in observations}) == 3
    finally:
        pub.stop()
        restarted.close()


def test_external_reader_byte_bound_and_corrupted_row_no_checkpoint(tmp_path, monkeypatch):
    import app.market_data.shared_index_external_replay as module
    source, private = tmp_path / "source", tmp_path / "private"
    source.mkdir()
    private.mkdir()
    path, mailbox = source / "journal.sqlite3", source / "feed.json"
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        ts = time_ns()
        _ingest(journal, [replace(_record(i, ts+i), payload={"large": "x" * 4000})
                          for i in range(4)])
        assert _wait(lambda: _manifest_sequence(journal) == 4)
        assert pub.publish_once()
        monkeypatch.setattr(module, "MAX_PAGE_BYTES", 7000)
        reader = ExternalFeedReplayReader(path, mailbox)
        with ExternalConsumerCheckpoint(private, "bounded") as cp:
            consumer = ExternalDurableConsumer(reader, cp, page_size=4)
            assert consumer.consume_once(lambda page: len(page.observations) == 1) == 1
            assert cp.load()[1] == 1
            assert consumer.consume_once(lambda page: len(page.observations) == 1) == 1
            assert cp.load()[1] == 2
            # Test-only tamper of a durable row, retaining the original digest.
            manifest = journal.try_external_replay_manifest()
            shard = source / manifest["shards"][0]["name"]
            with sqlite3.connect(shard) as db:
                db.execute("UPDATE data_catalog SET payload_json='{}' WHERE sequence=3")
            assert pub.publish_once()
            with pytest.raises(ExternalReplayUnavailable, match="checksum"):
                consumer.consume_once(lambda _: True)
            assert cp.load()[1] == 2
    finally:
        pub.stop()
        journal.close()


@pytest.mark.parametrize("fault,match", [
    ("delete-observation", "missing/changed committed row"),
    ("delete-receipt", "broken replay receipt chain"),
    ("delete-tail-receipt", "tail missing"),
    ("modify-row-and-hash", "missing/changed committed row"),
    ("remove-schema", "missing receipt schema"),
])
def test_receipts_fence_silent_interior_loss_before_handler(tmp_path, fault, match):
    """A committed prefix maximum alone cannot detect these failures."""
    from hashlib import sha256
    path, mailbox = tmp_path / "journal.sqlite3", tmp_path / "feed.json"
    private = tmp_path / "private"
    private.mkdir()
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        ts = time_ns()
        _ingest(journal, [_record(i, ts+i) for i in range(6)])
        assert _wait(lambda: _manifest_sequence(journal) == 6)
        assert pub.publish_once()
        manifest = journal.try_external_replay_manifest()
        entry = manifest["shards"][0]
        assert entry["proof_floor"] == 0
        with ExternalConsumerCheckpoint(private, "proof") as cp:
            consumer = ExternalDurableConsumer(ExternalFeedReplayReader(path, mailbox), cp, page_size=1)
            assert consumer.consume_once(lambda _: True) == 1
            assert cp.load()[1] == 1
            with sqlite3.connect(tmp_path / entry["name"]) as db:
                if fault == "delete-observation":
                    db.execute("DELETE FROM data_catalog WHERE sequence=2")
                elif fault == "delete-receipt":
                    db.execute("DELETE FROM shared_replay_receipts WHERE sequence=2")
                elif fault == "delete-tail-receipt":
                    db.execute("DELETE FROM shared_replay_receipts WHERE sequence=6")
                elif fault == "modify-row-and-hash":
                    db.execute("UPDATE data_catalog SET payload_json=?,payload_hash=? WHERE sequence=2",
                               ("{}", sha256(b"{}").hexdigest()))
                elif fault == "remove-schema":
                    db.execute("DROP TRIGGER shared_replay_receipt_insert")
            called = []
            with pytest.raises(ExternalReplayUnavailable, match=match):
                consumer.consume_once(lambda page: called.append(page) or True)
            assert not called
            assert cp.load()[1] == 1
    finally:
        pub.stop()
        journal.close()


def test_receipts_accept_real_allocator_gaps_and_legacy_upgrade(tmp_path):
    path, mailbox = tmp_path / "journal.sqlite3", tmp_path / "feed.json"
    private = tmp_path / "private"
    private.mkdir()
    ts = time_ns()
    # Production-default journal has no receipt table or trigger.
    plain = SharedIndexObservationJournal(str(path), spool_path=str(path) + ".spool")
    plain.start()
    try:
        _ingest(plain, [_record(i, ts+i) for i in range(3)])
        assert _wait(lambda: plain.recorder_snapshot()["sqlite_committed"] == 3)
        shard = next(tmp_path.glob("journal_????_??_??.sqlite3"))
        with sqlite3.connect(shard) as db:
            assert db.execute("SELECT 1 FROM sqlite_master WHERE name='shared_replay_receipts'").fetchone() is None
    finally:
        plain.close()
    # Existing history stays readable but explicitly not receipt-certified.
    journal = _journal(path)
    journal.start()
    publisher = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        # Crash-like pre-reservations leave permitted gaps in global arrival IDs.
        assert journal._sequence_coordinator.reserve_range(source="shared-index-runner", timeframe="tick", count=3) == (4,5,6)
        _ingest(journal, [_record(8, ts-86_400_000_000_000), _record(9, ts+5), _record(10, ts+6)])
        assert _wait(lambda: _manifest_sequence(journal) == 9)
        assert publisher.publish_once()
        manifest = journal.try_external_replay_manifest()
        assert sorted(entry["proof_floor"] for entry in manifest["shards"]) == [0, 3]
        reader=ExternalFeedReplayReader(path,mailbox)
        with pytest.raises(ExternalReplayUnavailable,match="legacy receipt coverage"):
            reader.proof_page(after_sequence=0)
        certified=reader.proof_page(after_sequence=3)
        assert [o.sequence for o in certified.observations]==[7,8,9]
        with ExternalConsumerCheckpoint(private, "upgrade") as cp:
            seen = []
            consumer = ExternalDurableConsumer(ExternalFeedReplayReader(path, mailbox), cp, page_size=2)
            while consumer.consume_once(lambda page: seen.extend(item.sequence for item in page.observations) or True):
                pass
            assert seen == [1,2,3,7,8,9]
            assert cp.load()[1] == 9
            assert all(len(entry) == 5 for entry in cp.load()[2])
            raw = json.loads(mailbox.read_text())
            for entry in raw["replay_manifest"]["shards"]:
                entry.pop("proof_floor")
            mailbox.write_text(json.dumps(raw))
            with pytest.raises(ExternalReplayUnavailable, match="history changed"):
                consumer.consume_once(lambda _: True)
    finally:
        publisher.stop()
        journal.close()


def test_receipt_writes_rollback_with_observation_transaction(tmp_path):
    from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord
    from app.backtesting.shared_replay_receipts import META, RECEIPTS
    db = HistoricalCatalog(str(tmp_path / "shard.sqlite3"), synchronous="FULL", shared_replay_receipts=True)
    try:
        # Same transaction contains sequence regression on the second row.
        records = [(HistoricalRecord("shared-index-runner", "NSE:NSE:1", "tick", 100+i, {"i": i}, seq),
                    1000+i, None, None, 0) for i, seq in enumerate((2,1))]
        with pytest.raises(sqlite3.IntegrityError, match="sequence regression"):
            db.ingest_observations_if_identity_absent_batch(records)
        assert db._db.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0] == 0
        assert db._db.execute("SELECT COUNT(*) FROM callback_observation_identity").fetchone()[0] == 0
        assert db._db.execute(f"SELECT COUNT(*) FROM {RECEIPTS}").fetchone()[0] == 0
        assert db._db.execute(f"SELECT tail FROM {META}").fetchone()[0] == 0
        assert db.ingest_observations_if_identity_absent_batch(records[:1]) == (True,)
        assert db._db.execute(f"SELECT sequence,previous_sequence FROM {RECEIPTS}").fetchone() == (2,0)
    finally:
        db.close()


def test_external_read_planes_do_not_import_angel_sdk():
    import subprocess
    import sys
    result = subprocess.run([sys.executable, "-c", """
import sys
from app.market_data.shared_index_external_replay import ExternalFeedReplayReader
from app.market_data.external_projection_api import create_app
for name in sys.modules:
    assert not name.startswith(("SmartApi", "app.brokers", "app.market_data.websocket")), name
"""], capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stderr


def test_receipt_manifest_for_relative_journal_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    journal = _journal(Path("journal.sqlite3"))
    journal.start()
    try:
        _ingest(journal, [_record(0, time_ns())])
        assert _wait(lambda: _manifest_sequence(journal) == 1)
    finally:
        journal.close()
    restarted = _journal(Path("journal.sqlite3"))
    restarted.start()
    try:
        manifest = restarted.try_external_replay_manifest()
        assert manifest is not None and manifest["committed_sequence"] == 1
        assert manifest["shards"][0]["proof_floor"] == 0
    finally:
        restarted.close()


def test_deleted_tail_cannot_be_blessed_by_owner_restart(tmp_path):
    path = tmp_path / "journal.sqlite3"
    journal = _journal(path)
    journal.start()
    try:
        _ingest(journal, [_record(0, time_ns())])
        assert _wait(lambda: _manifest_sequence(journal) == 1)
        shard = tmp_path / journal.try_external_replay_manifest()["shards"][0]["name"]
    finally:
        journal.close()
    # Even an apparently empty shard must not disappear from a rebuilt proof.
    with sqlite3.connect(shard) as db:
        db.execute("DELETE FROM data_catalog")
    restarted = _journal(path)
    restarted.start()
    try:
        assert restarted.try_external_replay_manifest() is None
        # Optional external replay is fenced, not the canonical spool owner.
        _ingest(restarted, [_record(1, time_ns())])
        assert _wait(lambda: restarted.recorder_snapshot()["sqlite_committed"] >= 1)
        assert restarted.try_external_replay_manifest() is None
    finally:
        restarted.close()


def test_independent_roster_fences_entire_removed_shard_even_for_fresh_reader(tmp_path):
    path, mailbox = tmp_path / "journal.sqlite3", tmp_path / "feed.json"
    ts = time_ns()
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        _ingest(journal, [_record(0, ts), _record(1, ts-86_400_000_000_000)])
        assert _wait(lambda: _manifest_sequence(journal) == 2)
        assert pub.publish_once()
        manifest = journal.try_external_replay_manifest()
        assert manifest["roster_version"] == 1
        assert len(manifest["shards"]) == 2
        victim = tmp_path / manifest["shards"][0]["name"]
    finally:
        pub.stop()
        journal.close()
    victim.rename(victim.with_suffix(".removed"))
    # No old consumer checkpoint is needed to recognize the gap.
    restarted = _journal(path)
    restarted.start()
    new_pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=restarted)
    try:
        assert restarted.try_external_replay_manifest() is None
        assert new_pub.publish_once()
        with pytest.raises(ExternalReplayUnavailable):
            ExternalFeedReplayReader(path, mailbox).page(after_sequence=0)
        # Canonical spool can continue while optional replay is fenced.
        _ingest(restarted, [_record(2, ts+1)])
        assert _wait(lambda: restarted.recorder_snapshot()["sqlite_committed"] >= 1)
    finally:
        new_pub.stop()
        restarted.close()
    victim.with_suffix(".removed").rename(victim)
    # No automatic reset, even if inventory reappears.
    again = _journal(path)
    again.start()
    try:
        assert again.try_external_replay_manifest() is None
    finally:
        again.close()


def test_roster_intent_is_durable_before_first_shard_commit(tmp_path, monkeypatch):
    path = tmp_path / "journal.sqlite3"
    journal = _journal(path)
    journal.start()
    entered = Event()
    try:
        def fail_first(batch):
            with sqlite3.connect(tmp_path / "journal_arrival_sequence.sqlite3") as db:
                rows = db.execute("SELECT name FROM shared_replay_shard_roster").fetchall()
            assert len(rows) == 1
            with sqlite3.connect(tmp_path / rows[0][0]) as db:
                assert db.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0] == 0
            entered.set()
            raise RuntimeError("injected failure before first commit")
        monkeypatch.setattr(journal._serialized_repository, "write_observations_if_identity_absent_batch", fail_first)
        _ingest(journal, [_record(0, time_ns())])
        assert entered.wait(10)
        assert _wait(lambda: journal.recorder_snapshot()["failed"])
        assert journal.try_external_replay_manifest() is None
    finally:
        journal.close()
    with sqlite3.connect(tmp_path / "journal_arrival_sequence.sqlite3") as db:
        assert db.execute("SELECT COUNT(*) FROM shared_replay_shard_roster").fetchone()[0] == 1


def test_roster_checks_registered_empty_intents_and_protocol_downgrade(tmp_path):
    path, mailbox = tmp_path / "journal.sqlite3", tmp_path / "feed.json"
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        _ingest(journal, [_record(0, time_ns())])
        assert _wait(lambda: _manifest_sequence(journal) == 1)
        assert pub.publish_once()
        raw = json.loads(mailbox.read_text())
        raw["replay_manifest"].pop("roster_version")
        mailbox.write_text(json.dumps(raw))
        with pytest.raises(ExternalReplayUnavailable, match="downgraded"):
            ExternalFeedReplayReader(path, mailbox).page(after_sequence=0)
    finally:
        pub.stop()
        journal.close()


def _crash_before_first_shard_write(source, entered):
    journal = _journal(Path(source) / "journal.sqlite3")
    def block(batch):
        entered.set()
        Event().wait()
    journal._serialized_repository.write_observations_if_identity_absent_batch = block
    journal.start()
    _ingest(journal, [_record(0, time_ns())])
    Event().wait()


def test_spawned_crash_after_roster_intent_recovers_spool(tmp_path):
    ctx = multiprocessing.get_context("spawn")
    entered = ctx.Event()
    child = ctx.Process(target=_crash_before_first_shard_write, args=(str(tmp_path), entered))
    child.start()
    try:
        assert entered.wait(20)
        with sqlite3.connect(tmp_path / "journal_arrival_sequence.sqlite3") as db:
            name, = db.execute("SELECT name FROM shared_replay_shard_roster").fetchone()
        with sqlite3.connect(tmp_path / name) as db:
            assert db.execute("SELECT COUNT(*) FROM data_catalog").fetchone()[0] == 0
        child.kill()
        child.join(5)
        assert child.exitcode != 0
    finally:
        if child.is_alive():
            child.kill()
            child.join(5)
    recovered = _journal(tmp_path / "journal.sqlite3")
    recovered.start()
    publisher = FeedProcessSnapshotPublisher(_DataOnlyProjection(), tmp_path / "snapshot.json",
                                             journal=recovered)
    try:
        assert _wait(lambda: _manifest_sequence(recovered) > 0)
        assert publisher.publish_once()
        reader = ExternalFeedReplayReader(tmp_path / "journal.sqlite3", tmp_path / "snapshot.json")
        page = reader.page(after_sequence=0)
        assert len(page.observations) == 1  # unused reservation is a legitimate gap
        assert page.observations[0].sequence == 2
        assert recovered.try_external_replay_manifest()["roster_version"] == 1
    finally:
        publisher.stop()
        recovered.close()


def _count_projection(page, prior):
    return {"count": prior.get("count", 0) + len(page.observations), "last": page.next_sequence}


def _projection_crash_worker(path, mailbox, private, phase):
    from app.market_data.shared_index_external_projection import ExternalProjectionCheckpoint, ExternalProjectionConsumer
    with ExternalProjectionCheckpoint(private, "atomic", reducer_contract="count-v1") as checkpoint:
        if phase == "before":
            def crash(*_args):
                os._exit(77)
            checkpoint._write_projection = crash
        else:
            original = checkpoint.commit_projection
            def crash(page, state):
                original(page, state)
                os._exit(78)
            checkpoint.commit_projection = crash
        ExternalProjectionConsumer(ExternalFeedReplayReader(path, mailbox), checkpoint,
                                   page_size=2).consume_once(_count_projection)


def test_atomic_projection_crash_restart_and_reader(tmp_path):
    from app.market_data.shared_index_external_projection import (
        ExternalProjectionCheckpoint, ExternalProjectionConsumer, read_projection_snapshot,
    )
    path, mailbox, private = tmp_path / "journal.sqlite3", tmp_path / "feed.json", tmp_path / "consumer"
    private.mkdir()
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        now = time_ns()
        _ingest(journal, [_record(i, now - (i % 2)*86_400_000_000_000) for i in range(5)])
        assert _wait(lambda: _manifest_sequence(journal) == 5)
        assert pub.publish_once()
        reader = ExternalFeedReplayReader(path, mailbox)
        db = private / "atomic.sqlite3"
        with ExternalProjectionCheckpoint(private, "atomic", reducer_contract="count-v1") as cp:
            with pytest.raises(ExternalReplayUnavailable, match="modes disagree"):
                ExternalDurableConsumer(reader, cp)
            consumer = ExternalProjectionConsumer(reader, cp, page_size=2)
            def first(page, prior):
                assert not cp._connection().in_transaction
                return _count_projection(page, prior)
            assert consumer.consume_once(first) == 2
            snapshot = read_projection_snapshot(db, reducer_contract="count-v1")
            assert snapshot.sequence == 2 and snapshot.state == {"count": 2, "last": 2}
            def failed(page, prior):
                prior["count"] = 999
                raise RuntimeError("compute failed")
            with pytest.raises(RuntimeError, match="compute failed"):
                consumer.consume_once(failed)
            assert read_projection_snapshot(db, reducer_contract="count-v1") == snapshot
        for phase, expected_exit, expected_count in (("before", 77, 2), ("after", 78, 4)):
            assert pub.publish_once()
            child = multiprocessing.get_context("spawn").Process(
                target=_projection_crash_worker, args=(path, mailbox, private, phase))
            child.start()
            try:
                child.join(15)
                assert child.exitcode == expected_exit
            finally:
                if child.is_alive():
                    child.kill()
                    child.join()
            snap = read_projection_snapshot(db, reducer_contract="count-v1")
            assert snap.sequence == expected_count and snap.state == {"count": expected_count, "last": expected_count}
        with ExternalProjectionCheckpoint(private, "atomic", reducer_contract="count-v1") as cp:
            consumer = ExternalProjectionConsumer(reader, cp)
            assert consumer.consume_once(_count_projection) == 1
            assert consumer.consume_once(_count_projection) == 0
            assert cp.load_projection()[3] == {"count": 5, "last": 5}
        with pytest.raises(ExternalReplayUnavailable, match="contract mismatch"):
            ExternalProjectionCheckpoint(private, "atomic", reducer_contract="count-v2")
        with pytest.raises(ExternalReplayUnavailable, match="unrelated"):
            ExternalConsumerCheckpoint(private, "atomic")
        with ExternalConsumerCheckpoint(private, "legacy"):
            pass
        with pytest.raises(ExternalReplayUnavailable, match="unrelated"):
            ExternalProjectionCheckpoint(private, "legacy", reducer_contract="count-v1")
        # Detect malicious/corrupted state without consuming another page.
        with sqlite3.connect(db) as conn:
            conn.execute("UPDATE projection_state SET state_json='{}'")
        with pytest.raises(ExternalReplayUnavailable, match="checksum"):
            read_projection_snapshot(db, reducer_contract="count-v1")
        with pytest.raises(ExternalReplayUnavailable, match="checksum"):
            ExternalProjectionCheckpoint(private, "atomic", reducer_contract="count-v1")
    finally:
        pub.stop()
        journal.close()


def test_projection_invalid_state_rolls_back_and_retry(tmp_path, monkeypatch):
    from app.market_data.shared_index_external_projection import (
        ExternalProjectionCheckpoint, ExternalProjectionConsumer, read_projection_snapshot,
        MAX_STATE_BYTES,
    )
    path, mailbox, private = tmp_path / "journal.sqlite3", tmp_path / "feed.json", tmp_path / "consumer"
    private.mkdir()
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        _ingest(journal, [_record(0, time_ns())])
        assert _wait(lambda: _manifest_sequence(journal) == 1)
        assert pub.publish_once()
        with ExternalProjectionCheckpoint(private, "atomic", reducer_contract="count-v1") as cp:
            consumer = ExternalProjectionConsumer(ExternalFeedReplayReader(path, mailbox), cp)
            state = {}
            for _ in range(33):
                state = {"nest": state}
            for invalid in (True, {"float": float("nan")}, {"tuple": (1,)},
                            {"large": "x" * MAX_STATE_BYTES}, {"n": 2**63}, state):
                with pytest.raises(ExternalReplayUnavailable):
                    consumer.consume_once(lambda page, prior: invalid)
                assert cp.load_projection()[1:] == (0, (), {})
            with monkeypatch.context() as patch:
                def fail(*args):
                    raise RuntimeError("private write failed")
                patch.setattr(cp, "_write_projection", fail)
                with pytest.raises(RuntimeError, match="private write failed"):
                    consumer.consume_once(_count_projection)
                assert cp.load_projection()[1:] == (0, (), {})
                assert read_projection_snapshot(private / "atomic.sqlite3", reducer_contract="count-v1") is None
            assert consumer.consume_once(_count_projection) == 1
            assert cp.load_projection()[3] == {"count": 1, "last": 1}
    finally:
        pub.stop()
        journal.close()


def test_external_cpu_budget_accounts_process_time_and_repays_debt(monkeypatch):
    import app.core.process_cpu_budget as budget_module
    import app.market_data.shared_index_external_replay as replay
    clocks = {"wall": 0, "cpu": 0}
    monkeypatch.setattr(budget_module, "monotonic_ns", lambda: clocks["wall"])
    monkeypatch.setattr(budget_module, "process_time_ns", lambda: clocks["cpu"])
    budget = replay.ExternalWorkerCPUBudget(.25)
    assert budget.delay_seconds() == 0
    # Initial burst credit 125 ms; 200 ms CPU in 200 ms wall creates 25 ms debt.
    clocks.update(wall=200_000_000, cpu=200_000_000)
    assert budget.delay_seconds() == pytest.approx(.1)
    assert budget.snapshot()["cpu_debt_ns"] == 25_000_000
    clocks["wall"] += 100_000_000
    assert budget.delay_seconds() == 0
    # Idle does not create an unbounded startup burst.
    clocks["wall"] += 10_000_000_000
    assert budget.delay_seconds() == 0
    clocks["cpu"] += 500_000_000
    clocks["wall"] += 500_000_000
    assert budget.delay_seconds() == pytest.approx(.1)
    assert budget.snapshot()["cpu_debt_ns"] == 250_000_000
    for _ in range(9):
        clocks["wall"] += 100_000_000
        assert budget.delay_seconds() > 0
    clocks["wall"] += 100_000_000
    assert budget.delay_seconds() == 0
    assert budget.snapshot()["process_cpu_ns"] == 700_000_000
    for value in (True, 0, .049, 1.01, float("nan"), float("inf"), "0.25"):
        with pytest.raises(ValueError):
            replay.ExternalWorkerCPUBudget(value)


@pytest.mark.parametrize("adaptive", [False, True])
def test_budgeted_replay_waits_between_pages_without_skipping_and_pulses_watchdog(tmp_path, monkeypatch, adaptive):
    import app.core.process_cpu_budget as budget_module
    path, mailbox, private = tmp_path / "journal.sqlite3", tmp_path / "feed.json", tmp_path / "consumer"
    private.mkdir()
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    clock = {"wall": 0, "cpu": 0}
    monkeypatch.setattr(budget_module, "monotonic_ns", lambda: clock["wall"])
    monkeypatch.setattr(budget_module, "process_time_ns", lambda: clock["cpu"])
    monkeypatch.setattr(budget_module, "read_linux_cpu_pressure", lambda: 20.0)

    class SimulatedStop:
        stopped = False
        def is_set(self):
            return self.stopped
        def wait(self, seconds):
            clock["wall"] += round(seconds * 1e9)
            return self.stopped

    stop = SimulatedStop()
    seen, phases = [], []
    try:
        _ingest(journal, [_record(i, time_ns()) for i in range(3)])
        assert _wait(lambda: _manifest_sequence(journal) == 3)
        assert pub.publish_once()
        with ExternalConsumerCheckpoint(private, "budget") as cp:
            consumer = ExternalDurableConsumer(ExternalFeedReplayReader(path, mailbox), cp, page_size=1)

            def handle(page):
                seen.extend(item.sequence for item in page.observations)
                clock["cpu"] += 200_000_000
                clock["wall"] += 200_000_000
                return True

            def pulse():
                phases.append(consumer.phase)
                if consumer.delivered == 3:
                    stop.stopped = True
                # Protect this test from accidental unbounded looping.
                if len(phases) >= 100:
                    stop.stopped = True

            consumer.run_forever(handle, stop, cpu_budget_fraction=.25, progress_callback=pulse,
                                 adaptive_min_cpu_fraction=.10 if adaptive else None)
            assert seen == [1, 2, 3]
            assert cp.load()[1] == 3
            assert phases.count("CPU_BUDGET_WAIT") >= 2
            assert consumer.snapshot()["cpu_budget"]["pause_requests"] >= 2
            budget = consumer.snapshot()["cpu_budget"]
            assert budget["fraction_of_one_core"] == (.10 if adaptive else .25)
            assert budget["pressure_state"] == ("PRESSURED" if adaptive else "FIXED")
            assert consumer.failures == 0
    finally:
        pub.stop()
        journal.close()


def test_set_based_payload_queries_preserve_global_fifo_across_shards(tmp_path, monkeypatch):
    from contextlib import contextmanager
    import app.market_data.shared_index_external_replay as module

    path, mailbox = tmp_path / "journal.sqlite3", tmp_path / "feed.json"
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        now = time_ns()
        records = [_record(i, now - (i % 3) * 86_400_000_000_000 + i) for i in range(300)]
        for start in range(0, len(records), 64):
            journal.admit_spool_batch(tuple(records[start:start + 64]))
        assert _wait(lambda: _manifest_sequence(journal) == 300)
        assert pub.publish_once()
        queries = []
        read = module._readonly

        @contextmanager
        def traced(path, deadline):
            with read(path, deadline) as db:
                db.set_trace_callback(lambda sql: queries.append(sql) if sql.lstrip().startswith("WITH requested") else None)
                yield db

        monkeypatch.setattr(module, "_readonly", traced)
        reader = ExternalFeedReplayReader(path, mailbox)
        first = reader.page(after_sequence=0)
        assert len(first.observations) == 256
        assert len(queries) == 6  # two payload queries per each of three shards
        second = reader.page(after_sequence=first.next_sequence)
        assert len(queries) == 12
        seen = first.observations + second.observations
        assert [x.sequence for x in seen] == list(range(1, 301))
        assert [x.record for x in seen] == [replace(r, payload={}) for r in records]
    finally:
        pub.stop()
        journal.close()


@pytest.mark.parametrize("fault", ["grow", "delete", "same-size"])
def test_row_changes_between_bounded_size_and_decode_fail_before_handler(tmp_path, monkeypatch, fault):
    from contextlib import contextmanager
    from hashlib import sha256
    import app.market_data.shared_index_external_replay as module

    path, mailbox = tmp_path / "journal.sqlite3", tmp_path / "feed.json"
    private = tmp_path / "private"
    private.mkdir()
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        _ingest(journal, [_record(i, time_ns()) for i in range(3)])
        assert _wait(lambda: _manifest_sequence(journal) == 3)
        assert pub.publish_once()
        shard = tmp_path / journal.try_external_replay_manifest()["shards"][0]["name"]
        original = module._readonly
        visits = 0

        @contextmanager
        def tamper(path, deadline):
            nonlocal visits
            if Path(path) == shard:
                visits += 1
                if visits == 3:  # proof, size, then bounded decode
                    with sqlite3.connect(shard) as db:
                        if fault == "grow":
                            db.execute("UPDATE data_catalog SET payload_json=? WHERE sequence=2",
                                       ("x" * (module.MAX_ROW_BYTES + 1),))
                        elif fault == "delete":
                            db.execute("DELETE FROM data_catalog WHERE sequence=2")
                        else:
                            raw = db.execute("SELECT payload_json FROM data_catalog WHERE sequence=2").fetchone()[0]
                            changed = raw.replace("private_sdk_data", "private_sdk_datz")
                            assert changed != raw and len(changed) == len(raw)
                            db.execute("UPDATE data_catalog SET payload_json=?,payload_hash=? WHERE sequence=2",
                                       (changed, sha256(changed.encode()).hexdigest()))
            with original(path, deadline) as db:
                yield db

        monkeypatch.setattr(module, "_readonly", tamper)
        with ExternalConsumerCheckpoint(private, "tamper") as cp:
            consumer = ExternalDurableConsumer(ExternalFeedReplayReader(path, mailbox), cp)
            called = []
            with pytest.raises(ExternalReplayUnavailable, match="changed during replay|differs from receipt"):
                consumer.consume_once(lambda page: called.append(page) or True)
            assert visits == 3 and not called and cp.load()[1] == 0
    finally:
        pub.stop()
        journal.close()


def test_manifest_cache_revalidates_liveness_changed_bytes_and_durable_roster(tmp_path, monkeypatch):
    import app.market_data.shared_index_process_snapshot as module

    path, mailbox = tmp_path / "journal.sqlite3", tmp_path / "feed.json"
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        _ingest(journal, [_record(0, time_ns())])
        assert _wait(lambda: _manifest_sequence(journal) == 1)
        assert pub.publish_once()
        encoded = mailbox.read_bytes()
        decode = module._decode
        calls = []

        def counted(*args, **kwargs):
            calls.append(1)
            return decode(*args, **kwargs)

        monkeypatch.setattr(module, "_decode", counted)
        reader = ExternalFeedReplayReader(path, mailbox)
        assert reader.page(after_sequence=0).next_sequence == 1
        assert reader.page(after_sequence=0).next_sequence == 1
        assert len(calls) == 1
        # Changed bytes in the unrelated lane portion still require full validation.
        raw = json.loads(encoded)
        raw["lanes"][LANES[0]]["status"] = "INVALID"
        mailbox.write_text(json.dumps(raw))
        with pytest.raises(ExternalReplayUnavailable):
            reader.page(after_sequence=0)
        mailbox.write_bytes(encoded)
        assert reader.page(after_sequence=0).next_sequence == 1
        assert len(calls) == 3
        with monkeypatch.context() as patch:
            patch.setattr(module, "_process_start_ticks", lambda _: -1)
            with pytest.raises(ExternalReplayUnavailable):
                reader.page(after_sequence=0)
        assert reader.page(after_sequence=0).next_sequence == 1
        with monkeypatch.context() as patch:
            patch.setattr(module, "monotonic_ns",
                          lambda: raw["capture_monotonic_ns"] + 4_000_000_000)
            with pytest.raises(ExternalReplayUnavailable):
                reader.page(after_sequence=0)
        assert reader.page(after_sequence=0).next_sequence == 1
        n = len(calls)
        shard = tmp_path / journal.try_external_replay_manifest()["shards"][0]["name"]
        shard.rename(shard.with_suffix(".retired"))
        with pytest.raises(ExternalReplayUnavailable):
            reader.page(after_sequence=0)
        assert len(calls) == n  # roster still checked on byte-identical cache hit
        shard.with_suffix(".retired").rename(shard)
    finally:
        pub.stop()
        journal.close()


def test_preflight_roster_evidence_survives_spool_commit_and_replay(tmp_path):
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
    from app.market_data.shared_admission_roster import FIELD, AdmissionRosterStamp

    path = tmp_path / "journal.sqlite3"
    mailbox = tmp_path / "feed.json"
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    state = SharedIndexMarketDataState(admit=journal.admit_with_sequence, capture_admission_roster=True)
    now = time_ns()
    first, second, delayed = (_record(0, now), _record(2, now), _record(4, now-100))
    other = _record(1, now)
    try:
        state.retain_instruments((first.instrument, other.instrument))
        assert state.on_record(first)
        state.retain_instruments((other.instrument, first.instrument))  # identical membership
        assert state.on_record(second)
        assert FIELD not in state.latest(first.instrument.value).payload
        state.retain_instruments((first.instrument,))
        assert state.on_record(delayed)
        assert journal.admit_with_sequence(_record(8, now+1))[0]  # legacy unstamped
        assert _wait(lambda: _manifest_sequence(journal) >= 4)
        assert pub.publish_once()
        rows = ExternalFeedReplayReader(path, mailbox).page(after_sequence=0).observations
        assert len(rows) == 4
        a, b, c, legacy = rows
        assert a.preflight_roster == b.preflight_roster
        assert a.preflight_roster.revision == 1 and a.preflight_roster.key_count == 2
        assert c.preflight_roster.revision == 2 and c.preflight_roster.key_count == 1
        assert c.preflight_roster.epoch == a.preflight_roster.epoch
        assert c.preflight_roster == AdmissionRosterStamp.for_keys(
            c.preflight_roster.epoch, 2, (first.instrument.value,))
        assert c.record.timestamp_ns == now-100
        assert legacy.preflight_roster is None
        assert all(not row.record.payload for row in rows)
    finally:
        pub.stop()
        journal.close()


def _iv_decision_crash_worker(path, mailbox, private, roster_directory, capture_directory,
                              stream_id, decision, phase):
    from app.market_data.admission_roster_dictionary import AdmissionRosterDictionary
    from app.scanner.iv_skew_flip.native_iv_capture import NativeIVCaptureStore
    from app.scanner.iv_skew_flip.external_sampler_transaction import open_shadow_iv_decision_sampler

    def explicit(page):
        assert page.stream_id == stream_id
        return {o.sequence: decision for o in page.observations if o.sequence == decision.sequence}

    consumer, cp, reducer = open_shadow_iv_decision_sampler(
        ExternalFeedReplayReader(path, mailbox), private,
        AdmissionRosterDictionary(roster_directory),
        capture_store=NativeIVCaptureStore(capture_directory), decision_provider=explicit, page_size=2,
    )
    with cp:
        if phase == "before":
            original = cp._write_decisions
            def crash(db, rows):
                original(db, rows)
                assert db.in_transaction and len(rows) == 2
                os._exit(81)  # all SQL issued, no COMMIT, no Python cleanup
            cp._write_decisions = crash
        elif phase == "after":
            original = cp.commit_projection
            def crash(page, state):
                original(page, state)
                assert not cp._connection().in_transaction
                os._exit(82)  # durable commit, before consume_once reports success
            cp.commit_projection = crash
        else:
            raise AssertionError("unknown crash phase")
        consumer.consume_once(reducer)
        raise AssertionError("crash boundary not reached")


def test_spawned_iv_decision_crash_before_and_after_commit_real_journal(tmp_path):
    """Real journal/spool + private FULL-sync WAL, no mocked transaction."""
    from app.market_data.admission_roster_dictionary import AdmissionRosterDictionary
    from app.market_data.contracts import OptionType
    from app.market_data.registry import InstrumentDescriptor
    from app.market_data.shared_admission_roster import AdmissionRosterStamp
    from app.scanner.iv_skew_flip.broker_iv import BrokerIVValue
    from app.scanner.iv_skew_flip.native_iv_capture import NativeIVCaptureStore
    from app.scanner.iv_skew_flip.sampler import OptionMetricSample
    from app.scanner.iv_skew_flip.universe import ResolvedOptionContract, ResolvedOptionUniverse
    from app.scanner.iv_skew_flip.external_sampler_transaction import (
        ExplicitNativeDecision, observation_digest, open_shadow_iv_decision_sampler,
    )
    path, mailbox = tmp_path/"journal.sqlite3", tmp_path/"feed.json"
    private, rosters, captures = [tmp_path/name for name in ("private","rosters","captures")]
    for directory in (private, rosters, captures):
        directory.mkdir()
    dictionary = AdmissionRosterDictionary(rosters)
    capture_store = NativeIVCaptureStore(captures)
    now = time_ns()
    spot_key = InstrumentKey("NSE","NSE","99926000")
    option_key = InstrumentKey("NFO","NFO","12345")
    expiry = "2026-12-15"
    spot = InstrumentDescriptor(spot_key,"NIFTY","index","NSE","NSE",underlying="NIFTY")
    option = InstrumentDescriptor(option_key,"NIFTYCE","option","NFO","NFO",
        expiry=expiry,strike=25000.,option_type="CE",lot_size=25,underlying="NIFTY",expiry_type="WEEKLY")
    stamp = AdmissionRosterStamp.for_keys("a"*32,1,(spot_key.value,option_key.value),
        descriptor_sha256=dictionary.register((spot,option)))
    spot_record = MarketDataRecord(spot_key,"NIFTY",InstrumentType.INDEX,now,
        exchange_timestamp_ns=now,underlying="NIFTY",ltp=25000.)
    quote = MarketDataRecord(option_key,"NIFTYCE",InstrumentType.OPTION,now,
        exchange_timestamp_ns=now,underlying="NIFTY",expiry=expiry,strike=25000.,
        option_type=OptionType.CALL,lot_size=25,ltp=10.,oi=100)
    changed = replace(quote,ltp=11.)
    contract = ResolvedOptionContract("NIFTYCE",option_key.token,"NFO",expiry,25000.,"CE",25)
    universe = ResolvedOptionUniverse("NIFTY","WEEKLY",expiry,"NSE","NFO",50.,25000.,
                                      (25000.,),(contract,))
    capture = capture_store("b"*32,1,"NIFTY_WEEKLY",1,universe,now,now+1,(
        BrokerIVValue("NIFTY",expiry,25000.,"CE",option_key.token,.1425,now+1),
    ))
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(),mailbox,journal=journal)
    try:
        _ingest(journal,[stamp.tag(record) for record in (spot_record,quote,changed)])
        assert _wait(lambda: _manifest_sequence(journal)==3)
        assert pub.publish_once()
        reader = ExternalFeedReplayReader(path,mailbox)
        source_page = reader.page(after_sequence=0)
        assert [o.sequence for o in source_page.observations]==[1,2,3]
        assert source_page.observations[1].record.timestamp_ns == source_page.observations[2].record.timestamp_ns
        assert [o.record.ltp for o in source_page.observations[1:]]==[10.,11.]
        # Explicit synthetic decision fixture, not inferred native IV for
        # the second same-timestamp event.
        sample = OptionMetricSample(token=option_key.token,underlying="NIFTY",expiry=expiry,
            strike=25000.,option_type="CE",sampled_at_ns=now+2,source_timestamp_ns=now,
            spot_timestamp_ns=now,spot_price=25000.,oi=100,mark=10.,ltp=10.,iv=14.25,
            iv_input="BROKER_NATIVE",iv_source="ANGEL_ONE",iv_timestamp_ns=now+1,
            native_iv_capture_digest=capture)
        stream = source_page.stream_id
        decision = ExplicitNativeDecision(stream,2,observation_digest(stream,source_page.observations[1]),sample)

        def open_consumer():
            return open_shadow_iv_decision_sampler(reader,private,dictionary,
                capture_store=capture_store,page_size=1)

        consumer,cp,reducer = open_consumer()
        with cp:
            assert consumer.consume_once(reducer)==1  # existing durable predecessor
            baseline = cp.load_projection()
            assert baseline[1]==1
        for phase,exitcode,cursor in (("before",81,1),("after",82,3)):
            assert pub.publish_once()
            child = multiprocessing.get_context("spawn").Process(
                target=_iv_decision_crash_worker,
                args=(path,mailbox,private,rosters,captures,stream,decision,phase))
            child.start()
            try:
                child.join(20)
                assert child.exitcode==exitcode
            finally:
                if child.is_alive():
                    child.kill()
                    child.join(5)
            consumer,cp,reducer = open_consumer()
            with cp:
                actual=cp.load_projection()
                assert actual[1]==cursor
                if phase=="before":
                    assert actual==baseline
                    assert cp.read_decision(stream,2) is None
                    assert cp.read_decision(stream,3) is None
                else:
                    first=cp.read_decision(stream,2)
                    second=cp.read_decision(stream,3)
                    assert first["native"]["receipt"]["digest"]==capture
                    assert first["native"]["iv_percent"]==14.25
                    assert second["native"]["status"]=="NO_EXPLICIT_NATIVE_DECISION"
                    assert first["observation_sha256"]!=second["observation_sha256"]
                    assert first["spot"]["sequence"]==second["spot"]["sequence"]==1
                    assert actual[3]["audit"]["chains"]["NIFTY"]["count"]==2
                    assert [r["ltp"] for r in actual[3]["recent"]["NIFTY"]]==[10.,11.]
                    assert pub.publish_once()
                    assert consumer.consume_once(reducer)==0
                    assert cp.load_projection()==actual
                    assert cp.read_decision(stream,2)==first
                    assert cp.read_decision(stream,3)==second
                    assert cp._connection().execute("SELECT COUNT(*) FROM sample_decision").fetchone()==(2,)
        assert journal.try_external_replay_manifest()["committed_sequence"]==3
    finally:
        pub.stop()
        journal.close()


def test_impulse_bootstrap_reads_actual_committed_journal_without_writes(tmp_path):
    from app.market_data.shared_admission_roster import AdmissionRosterStamp
    from app.scanner.early_impulse_history_process import HistoryProcess, _decode_record
    from app.scanner.early_impulse_durable_bootstrap import RecoveryBoundary, bootstrap_shadow, record_identity
    from tests.test_early_impulse_history_process import SETUP, events, BASE
    from datetime import datetime, timezone
    from zoneinfo import ZoneInfo

    path=tmp_path/"impulse.sqlite3"
    mailbox=tmp_path/"impulse-feed.json"
    journal=_journal(path)
    journal.start()
    pub=FeedProcessSnapshotPublisher(_DataOnlyProjection(),mailbox,journal=journal)
    worker=HistoryProcess(timeout=1.)
    try:
        records=[_decode_record(e["record"]) for e in events()[:36]]
        stamp=AdmissionRosterStamp.for_keys("a"*32,1,SETUP["roles"],descriptor_sha256="b"*64)
        _ingest(journal,[stamp.tag(r) for r in records])
        assert _wait(lambda:_manifest_sequence(journal)>=len(records))
        assert pub.publish_once()
        reader=ExternalFeedReplayReader(path,mailbox)
        page=reader.page(after_sequence=0,limit=1)
        day=datetime.fromtimestamp(BASE//10**9,timezone.utc).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
        boundary=RecoveryBoundary(page.stream_id,0,len(records),stamp,day)
        result=bootstrap_shadow(reader,worker,boundary=boundary,setup=SETUP,
            identities={r.instrument.value:record_identity(r) for r in records},prior_shards=page.shards)
        assert result["selected_observations"]==len(records)
        assert result["live_alert_authority"] is False
        assert _manifest_sequence(journal)==len(records)
    finally:
        worker.close()
        pub.stop()
        journal.close()


def test_strict_receipt_page_and_handover_accept_real_reservations_but_not_lost_rows(tmp_path):
    from app.market_data.shared_admission_roster import AdmissionRosterStamp
    from app.market_data.shared_index_external_replay import ReceiptVerifiedReplayPage
    from app.scanner.early_impulse_sequence_handover import SequenceHandoverGate,PrefixReceipt
    from app.scanner.early_impulse_durable_bootstrap import record_identity
    from app.scanner.early_impulse_history_process import _decode_record
    from tests.test_early_impulse_history_process import events,SETUP

    path,mailbox=tmp_path/"gap.sqlite3",tmp_path/"feed.json"
    journal=_journal(path)
    journal.start()
    pub=FeedProcessSnapshotPublisher(_DataOnlyProjection(),mailbox,journal=journal)
    try:
        records=[_decode_record(e["record"]) for e in events()[:6]]
        identities={r.instrument.value:record_identity(r) for r in records}
        stamp=AdmissionRosterStamp.for_keys("a"*32,1,SETUP["roles"],descriptor_sha256="b"*64)
        _ingest(journal,[stamp.tag(r) for r in records[:3]])
        assert _wait(lambda:_manifest_sequence(journal)==3)
        assert journal._sequence_coordinator.reserve_range(source="shared-index-runner",timeframe="tick",count=3)==(4,5,6)
        _ingest(journal,[stamp.tag(r) for r in records[3:]])
        assert _wait(lambda:_manifest_sequence(journal)==9)
        assert pub.publish_once()
        reader=ExternalFeedReplayReader(path,mailbox)
        first=reader.proof_page(after_sequence=0,limit=3)
        assert type(first) is ReceiptVerifiedReplayPage
        assert [o.sequence for o in first.observations]==[1,2,3]
        gate=SequenceHandoverGate(stream_id=first.stream_id,after_sequence=0,replay_through=3,
                                  roster=stamp,identities=identities)
        assert [o.sequence for o in gate.stage_verified_page(first)]==[1,2,3]
        gate.acknowledge(PrefixReceipt(first.stream_id,0,3,(1,2,3)))
        second=reader.proof_page(after_sequence=3,expected_stream=first.stream_id,prior_shards=first.shards)
        assert [o.sequence for o in gate.stage_verified_page(second)]==[7,8,9]
        assert gate.snapshot()["cursor"]==3
        gate.acknowledge(PrefixReceipt(first.stream_id,3,9,(7,8,9)))
        assert gate.snapshot()["cursor"]==9
        assert not gate.snapshot()["live_alert_authority"]
        entry=journal.try_external_replay_manifest()["shards"][0]
        with sqlite3.connect(tmp_path/entry["name"]) as db:
            db.execute("DELETE FROM shared_replay_receipts WHERE sequence=8")
        with pytest.raises(ExternalReplayUnavailable,match="broken replay receipt chain"):
            reader.proof_page(after_sequence=3,expected_stream=first.stream_id,prior_shards=first.shards)
    finally:
        pub.stop()
        journal.close()


def test_proof_checkpoint_supervisor_rebuilds_real_journal_across_reserved_gap(tmp_path):
    from datetime import datetime,timezone
    from zoneinfo import ZoneInfo
    from app.market_data.shared_admission_roster import AdmissionRosterStamp
    from app.market_data.shared_index_external_projection import ExternalProjectionCheckpoint
    from app.scanner.early_impulse_durable_bootstrap import RecoveryBoundary,record_identity
    from app.scanner.early_impulse_history_process import HistoryProcess,_decode_record
    from app.scanner.early_impulse_reconstruction_checkpoint import ReconstructionCheckpointConsumer,PROOF_CONTRACT
    from app.scanner.early_impulse_checkpoint_supervisor import CheckpointRecoverySupervisor
    from tests.test_early_impulse_history_process import events,SETUP,BASE

    path,mailbox=tmp_path/"proof-recovery.sqlite3",tmp_path/"feed.json"
    private=tmp_path/"private"
    private.mkdir()
    journal=_journal(path)
    journal.start()
    pub=FeedProcessSnapshotPublisher(_DataOnlyProjection(),mailbox,journal=journal)
    supervisor=None
    workers=[]
    clock=[0.]
    try:
        records=[_decode_record(e["record"]) for e in events()[:12]]
        identities={r.instrument.value:record_identity(r) for r in records}
        stamp=AdmissionRosterStamp.for_keys("a"*32,1,SETUP["roles"],descriptor_sha256="b"*64)
        _ingest(journal,[stamp.tag(r) for r in records[:3]])
        assert _wait(lambda:_manifest_sequence(journal)==3)
        assert journal._sequence_coordinator.reserve_range(source="shared-index-runner",timeframe="tick",count=3)==(4,5,6)
        _ingest(journal,[stamp.tag(r) for r in records[3:]])
        assert _wait(lambda:_manifest_sequence(journal)==15)
        assert pub.publish_once()
        reader=ExternalFeedReplayReader(path,mailbox)
        page=reader.proof_page(after_sequence=0,limit=1)
        day=datetime.fromtimestamp(BASE//10**9,timezone.utc).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
        boundary=RecoveryBoundary(page.stream_id,0,7,stamp,day)
        def transport():
            w=HistoryProcess(timeout=1.)
            workers.append(w)
            return w
        def consumer(w):
            cp=ExternalProjectionCheckpoint(private,"proof",reducer_contract=PROOF_CONTRACT)
            return ReconstructionCheckpointConsumer(reader,w,cp,boundary=boundary,
                setup=SETUP,identities=identities,page_size=8,require_receipt_proof=True)
        supervisor=CheckpointRecoverySupervisor(transport,consumer,clock=lambda:clock[0])
        assert supervisor.step()==0
        # Numeric boundary 7 contains four actual rows, not seven.
        assert supervisor.step()==4
        assert supervisor.snapshot()["last_acknowledged_cursor"]==7
        assert supervisor.snapshot()["source_observations"]==4
        workers[0]._process.kill()
        workers[0]._process.wait(timeout=2)
        assert supervisor.step()==0
        assert supervisor.snapshot()["status"]=="BACKOFF"
        clock[0]=1.
        assert pub.publish_once()
        assert supervisor.step()==0
        assert supervisor.snapshot()["last_acknowledged_cursor"]==7
        assert supervisor.snapshot()["source_observations"]==4
        assert supervisor.step()==8
        assert supervisor.snapshot()["last_acknowledged_cursor"]==15
        assert supervisor.snapshot()["source_observations"]==12
        assert supervisor.step()==0
        assert supervisor.snapshot()["status"]=="CAUGHT_UP"
        assert supervisor.snapshot()["live_alert_authority"] is False
        assert len(workers)==2
    finally:
        if supervisor is not None:supervisor.close()
        pub.stop()
        journal.close()
    with ExternalProjectionCheckpoint(private,"proof",reducer_contract=PROOF_CONTRACT) as cp:
        assert cp.load_projection()[1]==15


def test_session_origin_checkpoint_real_journal_is_scoped_and_recoverable(tmp_path):
    from datetime import datetime,timezone
    from zoneinfo import ZoneInfo
    from app.market_data.shared_admission_roster import AdmissionRosterStamp
    from app.scanner.early_impulse_durable_bootstrap import RecoveryBoundary,record_identity,MAX_BOOTSTRAP_ROWS
    from app.scanner.early_impulse_history_process import HistoryProcess,_decode_record
    from app.scanner.early_impulse_reconstruction_checkpoint import (
        ReconstructionCheckpointConsumer,SessionReconstructionCheckpoint,
    )
    from app.scanner.early_impulse_checkpoint_supervisor import CheckpointRecoverySupervisor
    from tests.test_early_impulse_history_process import events,SETUP,BASE

    path,mailbox=tmp_path/"session.sqlite3",tmp_path/"feed.json"
    private=tmp_path/"private"
    private.mkdir()
    journal=_journal(path)
    journal.start()
    pub=FeedProcessSnapshotPublisher(_DataOnlyProjection(),mailbox,journal=journal)
    supervisor=None
    workers=[]
    clock=[0.]
    try:
        records=[_decode_record(e["record"]) for e in events()[:12]]
        identities={r.instrument.value:record_identity(r) for r in records}
        stamp=AdmissionRosterStamp.for_keys("a"*32,1,SETUP["roles"],descriptor_sha256="b"*64)
        # Simulate a long-lived arrival ledger. No old data is silently
        # treated as new-session evidence: the caller supplies the origin.
        origin=journal._sequence_coordinator.reserve_range(
            source="shared-index-runner",timeframe="tick",count=MAX_BOOTSTRAP_ROWS+10)[-1]
        _ingest(journal,[stamp.tag(r) for r in records])
        assert _wait(lambda:_manifest_sequence(journal)==origin+12)
        assert pub.publish_once()
        reader=ExternalFeedReplayReader(path,mailbox)
        page=reader.proof_page(after_sequence=origin,limit=1)
        day=datetime.fromtimestamp(BASE//10**9,timezone.utc).astimezone(ZoneInfo("Asia/Kolkata")).date().isoformat()
        boundary=RecoveryBoundary(page.stream_id,origin,origin+6,stamp,day)
        def transport():
            w=HistoryProcess(timeout=1.)
            workers.append(w)
            return w
        def consumer(w):
            cp=SessionReconstructionCheckpoint(private,"session",boundary=boundary)
            return ReconstructionCheckpointConsumer(reader,w,cp,boundary=boundary,
                setup=SETUP,identities=identities,page_size=8,require_receipt_proof=True)
        supervisor=CheckpointRecoverySupervisor(transport,consumer,clock=lambda:clock[0])
        assert supervisor.step()==0
        assert supervisor.snapshot()["last_acknowledged_cursor"]==origin
        assert supervisor.snapshot()["source_observations"]==0
        assert supervisor.step()==6
        assert supervisor.snapshot()["last_acknowledged_cursor"]==origin+6
        workers[0]._process.kill()
        workers[0]._process.wait(timeout=2)
        assert supervisor.step()==0
        assert supervisor.snapshot()["status"]=="BACKOFF"
        clock[0]=1.
        assert pub.publish_once()
        assert supervisor.step()==0
        assert supervisor.snapshot()["last_acknowledged_cursor"]==origin+6
        assert supervisor.step()==6
        assert supervisor.snapshot()["source_observations"]==12
        assert supervisor.snapshot()["last_acknowledged_cursor"]==origin+12
        assert supervisor.snapshot()["live_alert_authority"] is False
    finally:
        if supervisor is not None:supervisor.close()
        pub.stop()
        journal.close()
    with SessionReconstructionCheckpoint(private,"session",boundary=boundary) as cp:
        assert cp.load_projection()[1]==origin+12
        assert cp.load_projection()[0]==boundary.stream_id


def test_scanner_shadow_spot_future_projection_atomic_restart(tmp_path):
    from app.scanner.external_spot_future_projection import (
        CONTRACT, WINDOW, open_shadow_projection, reduce_spot_future,
    )
    from app.market_data.shared_index_external_projection import read_projection_snapshot

    path, mailbox, private = tmp_path / "journal.sqlite3", tmp_path / "feed.json", tmp_path / "scanner"
    private.mkdir()
    journal = _journal(path)
    journal.start()
    pub = FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)
    try:
        now = time_ns()
        day = 86_400_000_000_000
        records = [_record(0, now - (i % 2) * day) for i in range(WINDOW + 5)]
        # Preserve unique callback identity even when the source timestamp repeats.
        records = [replace(record, received_at_wall_ns=now + i, provider_sequence_number=i + 1,
                           provider_session_id="scanner-shadow-test", ltp=22000. + i)
                   for i, record in enumerate(records)]
        _ingest(journal, records)
        assert _wait(lambda: _manifest_sequence(journal) == len(records))
        assert pub.publish_once()
        reader = ExternalFeedReplayReader(path, mailbox)
        consumer, checkpoint = open_shadow_projection(reader, private, page_size=8)
        db = private / "scanner-spot-future-shadow.sqlite3"
        with checkpoint:
            assert consumer.consume_once(reduce_spot_future) == 8
            saved = read_projection_snapshot(db, reducer_contract=CONTRACT)
            assert saved.sequence == 8
            def fail(page, prior):
                reduce_spot_future(page, prior)
                raise RuntimeError("injected reducer failure")
            with pytest.raises(RuntimeError, match="injected"):
                consumer.consume_once(fail)
            assert read_projection_snapshot(db, reducer_contract=CONTRACT) == saved
        assert pub.publish_once()
        consumer, checkpoint = open_shadow_projection(reader, private, page_size=8)
        with checkpoint:
            while consumer.consume_once(reduce_spot_future):
                pass
            snap = read_projection_snapshot(db, reducer_contract=CONTRACT)
            assert snap.sequence == len(records)
            assert snap.state["observations"] == len(records)
            lane = snap.state["lanes"]["NIFTY:index"]
            assert lane["observations"] == len(records)
            assert [r["journal_sequence"] for r in lane["rows"]] == list(range(len(records)-WINDOW+1, len(records)+1))
            assert [r["canonical_ns"] for r in lane["rows"]] == [r.timestamp_ns for r in records[-WINDOW:]]
            assert snap.state["options_skipped"] == 0
            assert sum(v["observations"] for v in snap.state["lanes"].values()) == len(records)
    finally:
        pub.stop()
        journal.close()


def test_scanner_shadow_projection_skip_options_and_keep_legacy_proof_explicit():
    from app.scanner.external_spot_future_projection import reduce_spot_future
    from app.market_data.contracts import OptionType
    from app.market_data.shared_index_external_replay import ExternalReplayPage, ExternalObservation

    now = time_ns()
    option = MarketDataRecord(InstrumentKey("NFO", "NFO", "12345"), "NIFTYOPT",
                              InstrumentType.OPTION, now, ltp=100., underlying="NIFTY",
                              strike=22000., option_type=OptionType.CALL, expiry="2026-12-29")
    future = MarketDataRecord(InstrumentKey("NFO", "NFO", "12346"), "BANKNIFTYFUT",
                              InstrumentType.FUTURE, now-100, ltp=50000., underlying="BANKNIFTY",
                              expiry="2026-12-29")
    page = ExternalReplayPage("a"*32, 3, 0, (ExternalObservation(1, _record(0, now)),
                             ExternalObservation(2, option), ExternalObservation(3, future)),
                             (("legacy.sqlite3", 3, 1, 2, None),))
    result = reduce_spot_future(page, {})
    assert result["observations"] == 3 and result["options_skipped"] == 1
    assert result["receipt_only"] is False
    assert result["lanes"]["BANKNIFTY:future"]["rows"][0]["journal_sequence"] == 3
    assert result["lanes"]["NIFTY:index"]["observations"] == 1
    bad = replace(page, after_sequence=2)
    with pytest.raises(ExternalReplayUnavailable, match="predecessor"):
        reduce_spot_future(bad, result)


def test_production_spool_sequence_reservation_tail_is_not_replayed_or_reused(tmp_path):
    from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder

    path = tmp_path / "journal.sqlite3"
    mailbox = tmp_path / "feed.json"
    stamp = time_ns()

    def open_owner():
        journal = SharedIndexObservationJournal(
            str(path), spool_path=str(path) + ".spool",
            external_replay_enabled=True,
            spool_checkpoint_interval_seconds=SharedIndexSpoolRecorder.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS,
        )
        journal.start()
        return journal, FeedProcessSnapshotPublisher(_DataOnlyProjection(), mailbox, journal=journal)

    journal, publisher = open_owner()
    reader = ExternalFeedReplayReader(path, mailbox)
    try:
        _ingest(journal, [_record(i, stamp + i) for i in range(3)])
        assert _wait(lambda: _manifest_sequence(journal) == 3)
        assert journal.latest_reserved_sequence() == 4096
        assert publisher.publish_once()
        first = reader.proof_page(after_sequence=0)
        assert [row.sequence for row in first.observations] == [1, 2, 3]
    finally:
        publisher.stop()
        journal.close()

    journal, publisher = open_owner()
    try:
        _ingest(journal, [_record(3, stamp + 3)])
        assert _wait(lambda: _manifest_sequence(journal) == 4097)
        assert journal.latest_reserved_sequence() == 8192
        assert publisher.publish_once()
        page = reader.proof_page(
            after_sequence=3, expected_stream=first.stream_id, prior_shards=first.shards)
        assert [row.sequence for row in page.observations] == [4097]
        assert page.observations[0].record.timestamp_ns == stamp + 3
    finally:
        publisher.stop()
        journal.close()
