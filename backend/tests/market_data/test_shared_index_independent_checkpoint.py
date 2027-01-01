"""Deterministic regression: slow recovery cursor I/O must not stall SQL progress."""
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, sleep, time_ns
import unittest
from unittest.mock import patch

from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_spool_recorder import SpoolRecorderError
from benchmarks.benchmark_shared_index_production_paced import record


def wait_for(predicate, timeout=5):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return
        sleep(.005)
    raise AssertionError("condition timed out")


class IndependentCheckpointTests(unittest.TestCase):
    def make_journal(self, root, segmented=False):
        path = str(Path(root) / "journal.sqlite3")
        return SharedIndexObservationJournal(
            path, spool_path=path + ".spool", spool_checkpoint_interval_seconds=.25,
            spool_segmented=segmented, external_replay_enabled=segmented,
            spool_segment_bytes=64 * 1024,
            _spool_exclusive_append=True, spool_append_batch_wait_seconds=0,
        )

    @staticmethod
    def append(journal, start, end):
        for first in range(start, end, 64):
            journal.admit_spool_batch(tuple(
                replace(record("spot", 0), provider_session_id="test",
                        provider_sequence_number=i)
                for i in range(first, min(first + 64, end))
            ))

    def test_slow_cursor_has_bounded_independent_sql_progress(self):
        for segmented in (False, True):
            with self.subTest(segmented=segmented), TemporaryDirectory() as root:
                journal = self.make_journal(root, segmented)
                recorder = journal._spool_recorder
                entered, release = Event(), Event()
                save = recorder._save_checkpoint

                def slow(offset):
                    if not entered.is_set():
                        entered.set()
                        if not release.wait(10):
                            raise RuntimeError("checkpoint test gate timed out")
                    save(offset)

                recorder._save_checkpoint = slow
                try:
                    self.append(journal, 1, 513)
                    journal.start()
                    self.assertTrue(entered.wait(5))
                    self.assertEqual(recorder._load_checkpoint(), 0)
                    self.append(journal, 513, 1153)
                    # Commit up to the existing 1023-frame recovery-debt
                    # limit while the first cursor fsync is intentionally blocked.
                    wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 1023)
                    wait_for(lambda: recorder.snapshot()["checkpoint_independent_bound_waits"] > 0)
                    snap = recorder.snapshot()
                    self.assertEqual(snap["checkpoint_dirty_frames"], 1023)
                    self.assertEqual(snap["checkpoint_offset"], 0)
                    self.assertEqual(snap["spool_appended"], 1152)
                    if segmented:
                        self.assertGreater(snap["spool"]["segments"], 1)
                        self.assertEqual(recorder.spool.start_offset, 0)
                    self.assertGreater(snap["checkpoint_independent_overlap_frames"], 0)
                    self.assertFalse(snap["failed"])
                    release.set()
                    wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 1152)
                    if segmented:
                        wait_for(lambda: recorder.spool.start_offset > 0)
                    events = journal.replay_all_arrivals_page(limit=2000)["events"]
                    self.assertEqual([e.payload["provider_sequence_number"] for e in events],
                                     list(range(1, 1153)))
                finally:
                    release.set()
                    journal.close()
                self.assertFalse(recorder._checkpoint_thread.is_alive())
                self.assertEqual(recorder._load_checkpoint(), recorder._cursor)

    def test_pressured_cursor_drains_ready_prefix_without_exceeding_recovery_debt(self):
        with TemporaryDirectory() as root:
            journal = self.make_journal(root, segmented=True)
            recorder = journal._spool_recorder
            entered, release = Event(), Event()
            save = recorder._save_checkpoint
            def slow(offset):
                if not entered.is_set():
                    entered.set()
                    if not release.wait(10):
                        raise RuntimeError("checkpoint test gate timed out")
                save(offset)
            recorder._save_checkpoint = slow
            try:
                self.append(journal, 1, 513)
                journal.start()
                self.assertTrue(entered.wait(5))
                # Exercise the decision under the recorder mutex; no
                # durable I/O is performed inside this critical section.
                with recorder._lock:
                    recorder._observe_storage_pressure_locked(350_000_000, phase="wal_checkpoint")
                    self.assertEqual(recorder._commit_limit_while_checkpoint_locked(),
                                     min(512, 1023 - recorder._checkpoint_dirty_frames))
                    prior_wal_debt = recorder._wal_dirty_frames
                    recorder._wal_dirty_frames = recorder.WAL_CHECKPOINT_THRESHOLD_FRAMES
                    self.assertIsNone(recorder._wal_checkpoint_due_at_locked())
                    recorder._wal_dirty_frames = recorder.WAL_CHECKPOINT_MAX_DEFER_FRAMES
                    self.assertIsNotNone(recorder._wal_checkpoint_due_at_locked())
                    recorder._wal_dirty_frames = prior_wal_debt
                # The current checkpoint is blocked; populate as early as
                # possible, then verify the unchanged hard debt bound.
                self.append(journal, 513, 1153)
                wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 1023)
                self.assertEqual(recorder.snapshot()["checkpoint_dirty_frames"], 1023)
                self.assertEqual(recorder.snapshot()["checkpoint_offset"], 0)
                self.assertEqual(recorder.snapshot()["storage_pressure_slow_wal_checkpoint_count"], 1)
                with recorder._lock:
                    self.assertEqual(recorder._commit_limit_while_checkpoint_locked(), 0)
                release.set()
                wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 1152)
                events = journal.replay_all_arrivals_page(limit=2000)["events"]
                self.assertEqual([e.payload["provider_sequence_number"] for e in events], list(range(1, 1153)))
            finally:
                release.set()
                journal.close()

    def test_completed_wal_checkpoint_coalesces_first_durable_prefix(self):
        from app.market_data import shared_index_spool_recorder as module
        with TemporaryDirectory() as root:
            journal = self.make_journal(root)
            recorder = journal._spool_recorder
            original = recorder._wal_checkpoint
            try:
                recorder._wal_checkpoint = lambda: (0, 100, 100)
                recorder._wal_dirty_frames = 4000
                recorder._wal_checkpoint_inflight = True
                with patch.object(module, "monotonic_ns", side_effect=[10, 350_000_010]):
                    recorder._run_wal_checkpoint(4000)
                self.assertEqual(recorder.snapshot()["storage_pressure_slow_wal_checkpoint_count"], 1)
                with recorder._lock, patch.object(module, "monotonic", return_value=20.):
                    recorder._last_storage_pressure_at = 20.
                    recorder._last_durable_append_at = 20.
                    self.assertIsNone(recorder._checkpoint_dirty_since)
                    self.assertEqual(recorder._effective_commit_wait_locked(), .048)
                    self.assertEqual(recorder._collection_target_locked(512), 256)
                    # An existing dirty watermark still caps the collection.
                    recorder._checkpoint_dirty_since = 19.755
                    recorder._checkpoint_dirty_frames = 1
                    self.assertAlmostEqual(recorder._effective_commit_wait_locked(), .005)
                    recorder._checkpoint_dirty_since = None
                    recorder._checkpoint_dirty_frames = 0
            finally:
                recorder._wal_checkpoint = original
                journal.close()

    def test_durable_collection_ends_on_ready_target_or_checkpoint_deadline(self):
        from app.market_data import shared_index_spool_recorder as module
        with TemporaryDirectory() as root:
            journal = self.make_journal(root)
            recorder = journal._spool_recorder
            try:
                now = time_ns()
                frame = (0, 1, {"record": {"received_at_wall_ns": now - 800_000_000}, "received_at_ns": now})
                clock = [20.]
                def publish_target(_timeout):
                    with recorder._lock:
                        recorder._metrics["spool_appended"] = 7
                with patch.object(module, "monotonic", side_effect=lambda: clock[0]), patch.object(
                        recorder._wake, "wait", side_effect=publish_target) as waiter:
                    recorder._wait_for_durable_collection([frame], .048, 8, 0)
                    waiter.assert_called_once()
                self.assertEqual(recorder.snapshot()["commit_collection_target_ready_count"], 1)
                # A new storage stall must NOT force an early small commit.
                # The monotonic cap is absolute; a checkpoint may shorten it.
                with recorder._lock:
                    recorder._metrics["historical_materialization_count"] = 7
                    recorder._checkpoint_dirty_since = 19.74
                    recorder._checkpoint_dirty_frames = 7
                def slow_append(timeout):
                    with recorder._lock:
                        recorder._observe_storage_pressure_locked(350_000_000, phase="append")
                    clock[0] += timeout
                # Make checkpoint due in 25ms (including the allowed append
                # yield), independently of the historical wall-clock age.
                with patch.object(module, "monotonic", side_effect=lambda: clock[0]), patch.object(
                        recorder, "_checkpoint_due_at_locked", return_value=20.025), patch.object(
                        recorder._wake, "wait", side_effect=slow_append) as waiter:
                    recorder._wait_for_durable_collection([frame], .048, 8, 7)
                    waiter.assert_called_once()
                    self.assertAlmostEqual(waiter.call_args.args[0], .025)
                self.assertEqual(recorder.snapshot()["commit_collection_new_pressure_exit_count"], 0)
                self.assertEqual(recorder.snapshot()["storage_pressure_slow_append_count"], 1)
            finally:
                # Synthetic scheduler counters must not create recovery debt
                # or a fictitious checkpoint during close.
                with recorder._lock:
                    recorder._metrics["spool_appended"] = 0
                    recorder._metrics["historical_materialization_count"] = 0
                    recorder._checkpoint_dirty_since = None
                    recorder._checkpoint_dirty_frames = 0
                journal.close()

    def test_receive_ledger_fsync_does_not_lock_cached_ordered_sequence(self):
        with TemporaryDirectory() as root:
            ledger = SQLiteArrivalSequenceCoordinator(Path(root) / "journal.sqlite3")
            received, release, event_done = Event(), Event(), Event()
            errors, ordered, receive_ranges = [], [], []
            identity = {"source": "shared-index-receive-identity", "timeframe": "tick"}
            arrival = {"source": "shared-index-runner", "timeframe": "tick"}
            def stall_commit(sql):
                if sql == "COMMIT":
                    received.set()
                    release.wait(5)

            def reserve():
                try:
                    receive_ranges.append(ledger.reserve_range(**identity, count=64))
                except Exception as exc:
                    errors.append(exc)

            def commit():
                try:
                    ledger.run_serialized_batch(**arrival, count=64,
                        operation=lambda rows: ordered.extend(rows), reservation_block_size=4096)
                except Exception as exc:
                    errors.append(exc)
                finally:
                    event_done.set()

            receipt_worker = Thread(target=reserve)
            event_worker = Thread(target=commit)
            try:
                first = ledger.reserve_range(**identity, count=64)
                ledger.run_serialized_batch(**arrival, count=64,
                    operation=lambda rows: ordered.extend(rows), reservation_block_size=4096)
                # Trace fires inside SQLite on COMMIT while the receive
                # connection holds its transaction and its Python mutex.
                ledger._receive_connection.set_trace_callback(stall_commit)
                receipt_worker.start()
                self.assertTrue(received.wait(2))
                event_worker.start()
                self.assertTrue(event_done.wait(2), "cached ordered allocation waited for receive fsync")
                self.assertEqual(ordered, list(range(1, 129)))
                release.set()
                receipt_worker.join(5)
                self.assertFalse(errors)
                self.assertEqual(receive_ranges, [tuple(range(first[-1] + 1, first[-1] + 65))])
            finally:
                release.set()
                for worker in (receipt_worker, event_worker):
                    if worker.ident is not None:
                        worker.join(5)
                ledger.close()

    def test_slow_receive_prefetch_does_not_stall_materialization_or_ack(self):
        with TemporaryDirectory() as root:
            path = str(Path(root) / "journal.sqlite3")
            journal = SharedIndexObservationJournal(
                path, spool_path=path + ".spool", spool_checkpoint_interval_seconds=.25,
                _spool_exclusive_append=True, _spool_live_only=True)
            recorder = journal._spool_recorder
            ledger = journal._sequence_coordinator
            entered, release = Event(), Event()
            original = ledger.reserve_range

            def slow(**kwargs):
                entered.set()
                if not release.wait(10):
                    raise RuntimeError("receive reservation test timed out")
                return original(**kwargs)
            try:
                # Burn unused IDs until the prefetch threshold is reached,
                # but retain enough already-durable IDs for the append group.
                recorder._reserve_receive_identities(3072)
                ledger.reserve_range = slow
                self.append(journal, 1, 129)
                journal.start()
                self.assertTrue(entered.wait(5))
                self.append(journal, 129, 641)
                wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 640)
                snap = recorder.snapshot()
                self.assertEqual(snap["spool_appended"], 640)
                self.assertTrue(snap["receive_identity_prefetch_inflight"])
                self.assertEqual(snap["identity_prefetch_started"], 1)
                self.assertEqual(snap["receive_identity_standby_ids"], 0)
                # Shutdown must retain ownership of the in-flight ledger
                # transaction instead of closing its connection underneath it.
                with self.assertRaises(TimeoutError):
                    journal.close(timeout=.1)
                self.assertIsNotNone(ledger._connection)
                release.set()
                journal.close()
                self.assertFalse(recorder._identity_prefetch_thread.is_alive())
            finally:
                release.set()
                journal.close()

    def test_uncertain_receive_prefetch_fences_and_burns_reserved_ids(self):
        with TemporaryDirectory() as root:
            path = str(Path(root) / "journal.sqlite3")
            journal = SharedIndexObservationJournal(
                path, spool_path=path + ".spool", spool_checkpoint_interval_seconds=.25,
                _spool_exclusive_append=True, _spool_live_only=True)
            recorder = journal._spool_recorder
            ledger = journal._sequence_coordinator
            original = ledger.reserve_range
            reserved = []

            def fail_after_commit(**kwargs):
                reserved.extend(original(**kwargs))
                raise OSError("uncertain receive range completion")
            try:
                recorder._reserve_receive_identities(3072)
                self.append(journal, 1, 65)
                ledger.reserve_range = fail_after_commit
                journal.start()
                wait_for(lambda: recorder.snapshot()["failed"] and not recorder.snapshot()["running"]
                         and not recorder.snapshot()["receive_identity_prefetch_inflight"])
                self.assertEqual(recorder.snapshot()["identity_prefetch_errors"], 1)
                self.assertEqual(len(reserved), 4096)
                with self.assertRaises(SpoolRecorderError):
                    self.append(journal, 65, 66)
                ledger.reserve_range = original
                self.assertTrue(journal.retry_spool_recorder())
                self.append(journal, 65, 66)
                wait_for(lambda: len(journal.replay_all_arrivals_page(limit=100)["events"]) == 65)
                # The reserved but uncertain standby range was never returned
                # to the append allocator. A later durable block is disjoint.
                wait_for(lambda: recorder.snapshot()["receive_identity_standby_ids"] == 4096)
                self.assertGreater(recorder._identity_standby[0], reserved[-1])
                events = journal.replay_all_arrivals_page(limit=100)["events"]
                self.assertEqual([e.payload["provider_sequence_number"] for e in events],
                                 list(range(1, 66)))
            finally:
                journal.close()

    def test_history_collection_ignores_wall_age_but_retains_absolute_bound(self):
        from app.market_data import shared_index_spool_recorder as module
        with TemporaryDirectory() as root:
            journal = self.make_journal(root)
            recorder = journal._spool_recorder
            try:
                now = 10_000_000_000
                for ingress_age, receipt_age in ((800_000_000, 2_000_000),
                    (800_000_000, 13_000_000), (100_000_000, 2_000_000),
                    (490_000_000, 1_000_000), (-1, 0), (1, 2)):
                    with self.subTest(ingress_age=ingress_age, receipt_age=receipt_age):
                        frame = (0, 1, {"record": {"received_at_wall_ns": now - ingress_age},
                                       "received_at_ns": now - receipt_age})
                        clock = [20.]
                        def advance(timeout):
                            clock[0] += timeout
                        with patch.object(module, "monotonic", side_effect=lambda: clock[0]), patch.object(
                                recorder._wake, "wait", side_effect=advance) as waiter:
                            recorder._wait_for_durable_collection([frame], .048, 8, 0)
                            waiter.assert_called_once()
                            self.assertAlmostEqual(waiter.call_args.args[0], .048)
            finally:
                journal.close()

    def test_late_ingress_coalesces_new_durable_prefix_without_hiding_violations(self):
        with TemporaryDirectory() as root:
            journal = self.make_journal(root)
            recorder = journal._spool_recorder
            entered, release = Event(), Event()
            waits = []

            def collect(_frames, seconds, _target, _appended):
                if not waits:
                    waits.append(seconds)
                    entered.set()
                    if not release.wait(5):
                        raise RuntimeError("collection test gate timed out")
                return None

            def late_record(i):
                return replace(record("spot", 0), provider_session_id="late-test",
                               provider_sequence_number=i, received_at_wall_ns=time_ns() - 1_000_000_000)
            recorder._wait_for_durable_collection = collect
            try:
                # Prime and start the materializer before the small late
                # append; the existing pressured window applies to first prefix.
                journal.start()
                wait_for(lambda: recorder.snapshot()["running"])
                with recorder._lock:
                    recorder._observe_storage_pressure_locked(40_000_000, phase="commit")
                # This test exercises coalescing of a newly durable prefix,
                # not the wall-clock receipt-age policy. The dedicated
                # _late_ingress_recovery_wait tests cover the real 12ms cap.
                # Pin a deterministic positive allowance here so slow CI
                # filesystem fsyncs cannot consume the entire receipt budget
                # before the materializer reaches the collection hook.
                recorder._late_ingress_recovery_wait = (
                    lambda frames, wait: min(wait, .010)
                )
                journal.admit_spool_batch((late_record(1),))
                self.assertTrue(entered.wait(2))
                self.assertGreater(waits[0], 0.)
                self.assertEqual(waits[0], .048)
                journal.admit_spool_batch((late_record(2),))
                release.set()
                wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 2)
                snap = recorder.snapshot()
                self.assertEqual(snap["commit_late_ingress_recovery_batches"], 0)
                self.assertEqual(snap["commit_late_ingress_recovery_frames"], 0)
                self.assertEqual(snap["batches"], 1)
                # Both original ingress timestamps genuinely breached 500 ms.
                self.assertEqual(snap["historical_materialization_over_budget_count"], 2)
                self.assertEqual(snap["historical_materialization_ingress_timestamp_count"], 2)
                events = journal.replay_all_arrivals_page(limit=10)["events"]
                self.assertEqual([e.payload["provider_sequence_number"] for e in events], [1, 2])
            finally:
                release.set()
                journal.close()

    def test_first_pressured_embedded_prefix_amortizes_full_sync_without_waiting_for_sql_ack(self):
        # Exercise the legacy (non-exclusive) durable writer: all appended
        # records receive real fsync-backed receipts while the historical
        # worker is deliberately paused in its first collection.
        with TemporaryDirectory() as root:
            path = str(Path(root) / "journal.sqlite3")
            journal = SharedIndexObservationJournal(
                path, spool_path=path + ".spool",
                spool_checkpoint_interval_seconds=.25,
                external_replay_enabled=True,
            )
            recorder = journal._spool_recorder
            entered, release = Event(), Event()
            selected, committed_sizes = [], []
            original_wait, original_commit = recorder._wait_for_durable_collection, recorder._commit_batch

            def collect(frames, seconds, target, appended):
                if not selected:
                    selected.append((seconds, target))
                    entered.set()
                    if not release.wait(5):
                        raise RuntimeError("collection test gate timed out")
                return original_wait(frames, seconds, target, appended)

            def commit(rows):
                committed_sizes.append(len(rows))
                return original_commit(rows)

            recorder._wait_for_durable_collection = collect
            recorder._commit_batch = commit
            try:
                self.append(journal, 1, 65)
                with recorder._lock:
                    recorder._observe_storage_pressure_locked(100_000_000, phase="append")
                # Keep the observed pressure and active ingress evidence
                # stable through startup; never stub fsync, receipts,
                # durable reads or the journal transaction.
                with patch.object(recorder, "_append_recently_active_locked", return_value=True), patch.object(
                        recorder, "_storage_pressure_recent_locked", return_value=True):
                    journal.start()
                    self.assertTrue(entered.wait(3))
                    self.assertEqual(selected, [(.048, 256)])
                    self.append(journal, 65, 257)
                    self.assertEqual(recorder.snapshot()["spool_appended"], 256)
                    self.assertEqual(recorder.snapshot()["sqlite_committed"], 0)
                    release.set()
                    wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 256)
                self.assertEqual(committed_sizes, [256])
                events = journal.replay_all_arrivals_page(limit=512)["events"]
                self.assertEqual([e.payload["provider_sequence_number"] for e in events],
                                 list(range(1, 257)))
            finally:
                release.set()
                journal.close()

    def test_legacy_single_receipts_use_bounded_same_key_catchup_only_on_backlog(self):
        from app.market_data.shared_index_admission_continuation import (
            AdmissionTicket, DeferredAdmission, DeferredBatchAdmission,
        )
        from app.market_data.shared_index_event_transport import (
            SharedIndexEventTransport, PRODUCTION_MICROBATCH_LIMITS,
            PRODUCTION_CONTINUATION_LIMITS, production_partition_counts,
        )
        for continuation in (False, True):
            with self.subTest(continuation=continuation):
                first = AdmissionTicket()
                group_receipt = AdmissionTicket()
                first_entered, group_entered = Event(), Event()
                singles, groups, delivered = [], [], []
                def single(event):
                    seq = event.record.provider_sequence_number
                    singles.append(seq)
                    ticket = first if seq == 1 else AdmissionTicket()
                    if seq != 1:
                        ticket._resolve()
                    def resume(fence):
                        ticket.result(0)
                        if fence is None:
                            delivered.append(seq)
                        return fence is None
                    first_entered.set()
                    if continuation:
                        return DeferredAdmission(ticket, resume)
                    ticket.result(5)
                    return resume(None)
                def batch(events):
                    sequences = tuple(event.record.provider_sequence_number for event in events)
                    self.assertGreater(len(sequences), 1)
                    groups.append(sequences)
                    ticket = group_receipt if len(groups) == 1 else AdmissionTicket()
                    if len(groups) != 1:
                        ticket._resolve()
                    def resume(index, fence):
                        ticket.result(0)
                        if fence is None:
                            delivered.append(sequences[index])
                        return fence is None
                    group_entered.set()
                    return DeferredBatchAdmission(ticket, (True,) * len(events), resume)
                transport = SharedIndexEventTransport(
                    single, keyed_dispatch=True,
                    partition_counts=production_partition_counts(continuation_admission=continuation),
                    continuation_limits=PRODUCTION_CONTINUATION_LIMITS if continuation else None,
                    batch_handler=batch if continuation else None,
                    synchronous_batch_handler=batch if not continuation else None,
                    microbatch_limits=PRODUCTION_MICROBATCH_LIMITS,
                    backlog_batch_only=True)
                def enqueue(seq):
                    tick = replace(record("futures", 0), provider_session_id="catchup",
                                   provider_sequence_number=seq, received_at_wall_ns=time_ns())
                    self.assertTrue(transport.enqueue(tick))
                transport.start()
                try:
                    enqueue(1)
                    self.assertTrue(first_entered.wait(2))
                    for seq in range(2, 25):
                        enqueue(seq)
                    sleep(.020)  # deliberately exceed existing 8ms backlog age
                    self.assertEqual(delivered, [])
                    first._resolve()
                    self.assertTrue(group_entered.wait(2))
                    self.assertEqual(delivered, [1])
                    self.assertEqual(groups[0], tuple(range(2, 18)))
                    group_receipt._resolve()
                    wait_for(lambda: len(delivered) == 24)
                    self.assertEqual(delivered, list(range(1, 25)))
                    self.assertEqual(singles, [1])
                    self.assertEqual(groups, [tuple(range(2, 18)), tuple(range(18, 25))])
                    enqueue(25)
                    wait_for(lambda: len(delivered) == 25)
                    self.assertEqual(singles, [1, 25])
                    snap = transport.snapshot()["lanes"]["futures"]
                    self.assertEqual(snap["catchup_claims"], 2)
                    self.assertEqual(snap["microbatch_max_size"], 16)
                    self.assertEqual(snap["queue_reserve_capacity"], 0)
                    self.assertEqual(snap["handler_errors"], 0)
                finally:
                    if not first.done():
                        first._resolve()
                    if not group_receipt.done():
                        group_receipt._resolve()
                    self.assertTrue(transport.stop(timeout=5))

    def test_legacy_fresh_continuations_keep_their_own_receipts(self):
        from app.market_data.shared_index_admission_continuation import AdmissionTicket, DeferredAdmission
        from app.market_data.shared_index_event_transport import SharedIndexEventTransport

        receipts = {}
        seen = []
        def single(event):
            key = event.instrument_key
            ticket = AdmissionTicket()
            def resume(fence):
                ticket.result(0)
                if fence is None:
                    seen.append(key)
                return fence is None
            receipts[key] = ticket
            return DeferredAdmission(ticket, resume)
        def unexpected_batch(_events):
            raise AssertionError("no backlog exists")
        partitions = {lane: 1 for lane in ("spot", "options", "futures")}
        limit = dict.fromkeys(partitions, 2)
        transport = SharedIndexEventTransport(
            single, keyed_dispatch=True, partition_counts=partitions,
            continuation_limits=limit, batch_handler=unexpected_batch,
            microbatch_limits=limit, backlog_batch_only=True)
        transport.start()
        try:
            first, second = record("futures", 0), record("futures", 1)
            self.assertTrue(transport.enqueue(first))
            self.assertTrue(transport.enqueue(second))
            wait_for(lambda: len(receipts) == 2)
            self.assertEqual(seen, [])
            # One lane worker has submitted both continuations. Neither
            # closure may accidentally refer to the other's receipt.
            receipts[first.instrument.value]._resolve()
            wait_for(lambda: len(seen) == 1)
            self.assertEqual(seen, [first.instrument.value])
            self.assertFalse(receipts[second.instrument.value].done())
            receipts[second.instrument.value]._resolve()
            wait_for(lambda: len(seen) == 2)
            self.assertEqual(seen, [first.instrument.value, second.instrument.value])
            self.assertEqual(transport.snapshot()["lanes"]["futures"]["handler_errors"], 0)
        finally:
            for ticket in receipts.values():
                if not ticket.done():
                    ticket._resolve()
            self.assertTrue(transport.stop(timeout=5))

    def test_failed_cursor_fences_and_retry_is_idempotent(self):
        with TemporaryDirectory() as root:
            journal = self.make_journal(root)
            recorder = journal._spool_recorder
            entered, release = Event(), Event()
            save = recorder._save_checkpoint
            def fail(offset):
                entered.set()
                if not release.wait(10):
                    raise RuntimeError("checkpoint test gate timed out")
                raise OSError("injected cursor fsync failure")
            recorder._save_checkpoint = fail
            try:
                self.append(journal, 1, 513)
                journal.start()
                self.assertTrue(entered.wait(5))
                self.append(journal, 513, 641)
                wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 640)
                release.set()
                wait_for(lambda: recorder.snapshot()["failed"] and not recorder.snapshot()["running"]
                         and not recorder._checkpoint_thread.is_alive())
                self.assertEqual(recorder._load_checkpoint(), 0)
                self.assertEqual(recorder.snapshot()["checkpoint_offset"], 0)
                with self.assertRaises(SpoolRecorderError):
                    self.append(journal, 641, 642)
                recorder._save_checkpoint = save
                self.assertTrue(journal.retry_spool_recorder())
                wait_for(lambda: recorder.snapshot()["sqlite_duplicates"] == 640)
                self.append(journal, 641, 642)
                events = lambda: journal.replay_all_arrivals_page(limit=1000)["events"]
                wait_for(lambda: len(events()) == 641)
                self.assertEqual([e.payload["provider_sequence_number"] for e in events()],
                                 list(range(1, 642)))
            finally:
                release.set()
                journal.close()

    def test_wal_checkpoint_bounds_trigger_at_4096_and_8192_observations(self):
        with TemporaryDirectory() as root:
            journal = self.make_journal(root)
            recorder = journal._spool_recorder
            try:
                self.assertEqual(recorder.WAL_CHECKPOINT_THRESHOLD_FRAMES, 4096)
                self.assertEqual(recorder.WAL_CHECKPOINT_MAX_DEFER_FRAMES, 8192)
                with recorder._lock:
                    recorder._wal_dirty_frames = 4095
                    self.assertIsNone(recorder._wal_checkpoint_due_at_locked())
                    recorder._wal_dirty_frames = 4096
                    recorder._append_in_flight = 1
                    self.assertIsNone(recorder._wal_checkpoint_due_at_locked())
                    recorder._wal_dirty_frames = 8192
                    self.assertIsNotNone(recorder._wal_checkpoint_due_at_locked())
                    recorder._append_in_flight = 0
                    recorder._wal_dirty_frames = 0
            finally:
                journal.close()

    def test_overlapping_checkpoint_preserves_backlog_batch_size_and_recovery_debt_bound(self):
        with TemporaryDirectory() as root:
            journal = self.make_journal(root)
            recorder = journal._spool_recorder
            try:
                with recorder._lock:
                    recorder._checkpoint_dirty_frames = 512
                    recorder._previous_commit_full = False
                    self.assertEqual(recorder._commit_limit_while_checkpoint_locked(), 128)
                    recorder._previous_commit_full = True
                    self.assertEqual(recorder._commit_limit_while_checkpoint_locked(), 256)
                    recorder._observe_storage_pressure_locked(50_000_000, phase="commit")
                    self.assertEqual(recorder._commit_limit_while_checkpoint_locked(), 511)
                    recorder._checkpoint_dirty_frames = 1023
                    self.assertEqual(recorder._commit_limit_while_checkpoint_locked(), 0)
            finally:
                journal.close()

    def test_materializer_drains_ready_durable_suffix_when_collection_wait_is_zero(self):
        with TemporaryDirectory() as root:
            journal = self.make_journal(root)
            recorder = journal._spool_recorder
            read_entered, release_read = Event(), Event()
            orig_read = recorder._read_batch

            def slow_first_read(*, after_offset=None, limit=None):
                frames = orig_read(after_offset=after_offset, limit=limit)
                if frames and not read_entered.is_set():
                    read_entered.set()
                    if not release_read.wait(5):
                        raise RuntimeError("read gate timed out")
                return frames

            recorder._read_batch = slow_first_read
            try:
                self.append(journal, 1, 11)
                with recorder._lock:
                    recorder._observe_storage_pressure_locked(400_000_000, phase="commit")
                journal.start()
                self.assertTrue(read_entered.wait(5))
                self.append(journal, 11, 21)
                release_read.set()
                wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 20)
                snap = recorder.snapshot()
                self.assertEqual(snap["batches"], 1)
                self.assertEqual(snap["commit_coalesced_batches"], 1)
                self.assertEqual(snap["commit_coalesced_frames"], 10)
                events = journal.replay_all_arrivals_page(limit=100)["events"]
                self.assertEqual([e.payload["provider_sequence_number"] for e in events],
                                 list(range(1, 21)))
            finally:
                release_read.set()
                journal.close()


if __name__ == "__main__":
    unittest.main()
