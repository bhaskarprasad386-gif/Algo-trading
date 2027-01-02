"""Paced synthetic 52-instrument load using production queue/spool defaults.

Embedded legacy profiles measure normalized enqueue -> durable state publication.
Every isolated recorder-process profile also runs the real primary projection
and measures normalized receipt -> healthy primary consumer callback completion,
including synchronous admission and concurrent external replay/API pressure.
Neither measures broker network, strategy rules or Telegram latency. A
deliberately blocked consumer must not affect the healthy consumer or history.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import ExitStack, closing
from dataclasses import replace
import json
import multiprocessing
import os
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, monotonic_ns, sleep, time_ns

from benchmarks.shared_index_queue_delay_evidence import queue_delay_evidence
from benchmarks.shared_index_primary_live_qualification import (
    PrimaryLiveLatencyAudit, gate_profile_delivery, requires_independent_primary,
)
from benchmarks.shared_index_http_pressure import (
    COUNTER_COUNT, INGRESS_OFFSET, SERVER_CPU_NS, CLIENT_CPU_NS, api_pressure_client, freeze_ingress, serve_pressure_app,
)

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub
from app.market_data.primary_live_projection import PrimaryLiveProjection, offer_primary_and_intelligence
from app.market_data.shared_index_admission_continuation import MAX_OPTIONS_CATCHUP_MICROBATCH_SIZE, DeferredBatchAdmission
from app.market_data.shared_index_event_transport import SharedIndexEventTransport, LANES, production_partition_counts, PRODUCTION_CONTINUATION_LIMITS, PRODUCTION_MICROBATCH_LIMITS
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder


def record(lane, i):
    symbol = ("NIFTY", "BANKNIFTY")[i % 2]
    if lane == "options":
        k = i % 48
        symbol = "NIFTY" if k < 26 else "BANKNIFTY"
        return MarketDataRecord(
            InstrumentKey("NFO", "NFO", str(2000 + k)), f"{symbol}-OPT-{k}",
            InstrumentType.OPTION, time_ns(), ltp=100 + k, oi=10000 + i,
            volume=20000 + i, underlying=symbol, expiry="2026-12-29",
            strike=25000 + (k // 2) * 50,
            option_type=OptionType.CALL if k % 2 else OptionType.PUT,
        )
    if lane == "spot":
        return MarketDataRecord(
            InstrumentKey("NSE", "NSE", str(100 + i % 2)), symbol,
            InstrumentType.INDEX, time_ns(), ltp=25000 + i % 100, underlying=symbol,
        )
    return MarketDataRecord(
        InstrumentKey("NFO", "NFO", str(300 + i % 2)), symbol + "-FUT",
        InstrumentType.FUTURE, time_ns(), ltp=25000 + i % 100,
        oi=10000 + i, volume=20000 + i, underlying=symbol, expiry="2026-12-29",
    )


def wait_for(predicate, timeout=20.0):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        sleep(.02)
    return bool(predicate())


def percentile(values, q):
    if not values:
        raise RuntimeError("lane did not process any observations")
    return round(sorted(values)[int((len(values) - 1) * q)], 3)


def producer_pacing_evidence(samples, interval_seconds):
    """Producer schedule delay is distinct from enqueue-to-publication latency."""
    if not samples:
        return {"sample_count": 0}
    lateness_ms = [max(0., (actual - scheduled) * 1000) for scheduled, actual in samples]
    return {
        "sample_count": len(samples),
        "scheduled_interval_ms": round(interval_seconds * 1000, 3),
        "schedule_lag_p95_ms": percentile(lateness_ms, .95),
        "schedule_lag_p99_ms": percentile(lateness_ms, .99),
        "schedule_lag_max_ms": max(lateness_ms),
        "more_than_one_interval_late": sum(lag > interval_seconds * 1000 for lag in lateness_ms),
        "actual_producer_span_seconds": round(samples[-1][1] - samples[0][1], 6),
    }


def host_pressure_evidence():
    """Optional Linux host PSI observation; never substitute zero for missing data."""
    result = {}
    for resource in ("cpu", "io", "memory"):
        try:
            rows = Path("/proc/pressure", resource).read_text().splitlines()
            some = next(row for row in rows if row.startswith("some "))
            fields = dict(field.split("=", 1) for field in some.split()[1:])
            total = int(fields["total"])
            avg10 = float(fields["avg10"])
            if total < 0 or not isfinite(avg10) or not 0 <= avg10 <= 100:
                raise ValueError("invalid PSI")
            result[resource] = {"avg10": avg10, "total_us": total}
        except (OSError, ValueError, KeyError, StopIteration):
            result[resource] = None
    return result


def settle_runner_setup():
    """Bound pre-ingress setup interference. Always run the full workload once."""
    before = host_pressure_evidence()["io"]
    previous = before
    quiet = 0
    started = monotonic()
    samples = 0
    # Sample fresh PSI deltas, not the rolling average of pip/checkout.
    # Missing PSI or a persistently busy device still runs every gate.
    while previous is not None and quiet < 3 and samples < 30:
        sleep(1)
        current = host_pressure_evidence()["io"]
        samples += 1
        if current is None:
            previous = None
            break
        delta = current["total_us"] - previous["total_us"]
        quiet = quiet + 1 if 0 <= delta < 10_000 else 0
        previous = current
    return {"before": before, "after": previous, "samples": samples,
            "elapsed_seconds": round(monotonic() - started, 3), "settled": quiet == 3}


def paired_tail_evidence(samples, budget_ms):
    """Post-drain attribution for the exact events in the total-latency tail.

    Handler elapsed includes durable admission/continuation waits; it is not
    CPU time. Marginal p99 values from different events cannot be added.
    This report does not change the existing percentile gate.
    """
    if not samples:
        raise RuntimeError("lane did not process any observations")
    ordered = sorted(samples, key=lambda item: item[0])
    rank = int((len(ordered) - 1) * .99)
    tail = ordered[rank:]
    over = [item for item in ordered if item[0] > budget_ms]
    total, dispatch, handler = ordered[rank]
    def split(rows):
        return {
            "events": len(rows),
            "dispatch_dominant": sum(dispatch > handler for _, dispatch, handler in rows),
            "handler_elapsed_dominant": sum(handler > dispatch for _, dispatch, handler in rows),
            "equal": sum(dispatch == handler for _, dispatch, handler in rows),
            "dispatch_alone_over_budget": sum(dispatch > budget_ms for _, dispatch, _ in rows),
            "handler_elapsed_alone_over_budget": sum(handler > budget_ms for _, _, handler in rows),
        }
    return {
        "sample_count": len(samples),
        "total_p99_event": {"total_ms": round(total, 3),
                            "dispatch_ms": round(dispatch, 3),
                            "handler_elapsed_ms": round(handler, 3)},
        "total_p99_tail": split(tail),
        "over_budget": split(over),
        "handler_semantics": "ELAPSED_INCLUDING_DURABLE_ADMISSION_AND_CONTINUATIONS",
        "attribution_scope": "PAIRED_EVENT_TIMING_NOT_CAUSAL_IO_PROOF",
    }


class _BenchmarkProjection:
    def capture_process_export(self):
        return {
            "enabled": False, "initial_option_bootstrap_done": False, "run_generation": 0,
            "durable_admission_failed": False, "records": (), "descriptors": (),
            "lanes": {lane: {"status": "STOPPED", "generation": 0, "local_loss_events": 0}
                      for lane in LANES},
        }


def _benchmark_descriptors():
    from app.market_data.registry import InstrumentDescriptor
    roster = [record(lane, i) for lane, count in (("spot", 2), ("futures", 2), ("options", 48))
              for i in range(count)]
    return tuple(InstrumentDescriptor(
        key=r.instrument, symbol=r.symbol, instrument_type=r.instrument_type.value,
        exchange=r.instrument.exchange, segment=r.instrument.segment,
        expiry=r.expiry, strike=r.strike, option_type=r.option_type.value if r.option_type else None,
        underlying=r.underlying,
        expiry_type=("WEEKLY" if r.underlying == "NIFTY" else "MONTHLY") if r.option_type else None,
    ) for r in roster)


class _LiveBenchmarkProjection:
    """Use the actual latest-state roster; no synthetic history copies."""
    def __init__(self, state, transport):
        self.state, self.transport = state, transport
        self.descriptors = _benchmark_descriptors()
        self.keys = tuple(d.key.value for d in self.descriptors)

    def capture_process_export(self):
        captured = self.state.try_export_latest(self.keys)
        lanes = self.transport.try_export_lane_statuses()
        if captured is None or lanes is None:
            return None
        records, failed = captured
        return {"enabled": True, "initial_option_bootstrap_done": True, "run_generation": 1,
                "durable_admission_failed": failed, "records": records,
                "descriptors": self.descriptors, "lanes": lanes}


def _api_pressure_worker(mailbox, port, ready, stop, counters, cpu_fraction, min_cpu_fraction, allocation_dir=None, policy=None):
    import asyncio
    from app.market_data.external_projection_api import create_app

    with ExitStack() as stack:
        shared_client = None
        if policy is not None:
            from app.core.shared_cpu_budget import SharedCPUClient
            shared_client = stack.enter_context(SharedCPUClient(allocation_dir, policy, "api"))
        app = create_app(mailbox, cpu_budget_fraction=cpu_fraction, adaptive_min_cpu_fraction=min_cpu_fraction,
                         shared_cpu_client=shared_client)
        asyncio.run(serve_pressure_app(app, port, ready, stop, counters))


def _external_worker(db, mailbox, checkpoint_dir, name, ready, stop, progress, heavy, cpu_fraction, budget_pauses, min_cpu_fraction=None, budget_stats=None, allocation_dir=None, policy=None):
    from app.market_data.shared_index_external_replay import (
        ExternalConsumerCheckpoint, ExternalDurableConsumer, ExternalFeedReplayReader,
        ExternalReplayUnavailable, ExternalWorkerCPUBudget,
    )
    from app.market_data.shared_index_external_projection import ExternalProjectionCheckpoint, ExternalProjectionConsumer
    lease = (ExternalProjectionCheckpoint(checkpoint_dir, name, reducer_contract="synthetic-count-v1")
             if heavy else ExternalConsumerCheckpoint(checkpoint_dir, name))
    with ExitStack() as stack:
        checkpoint = stack.enter_context(lease)
        shared_client = None
        if policy is not None:
            from app.core.shared_cpu_budget import SharedCPUClient
            shared_client = stack.enter_context(SharedCPUClient(allocation_dir, policy, name))
        consumer_type = ExternalProjectionConsumer if heavy else ExternalDurableConsumer
        consumer = consumer_type(ExternalFeedReplayReader(db, mailbox), checkpoint, page_size=256)
        budget = ExternalWorkerCPUBudget(cpu_fraction, min_fraction=min_cpu_fraction, shared_client=shared_client) if cpu_fraction is not None else None
        ready.set()
        def materialize(page, prior=None):
            # CPU-heavy but separate OS process, on top of real SQL/hash decode.
            if heavy:
                sum(i*i for i in range(100000))
            if any(second.sequence <= first.sequence for first, second in
                   zip(page.observations, page.observations[1:])):
                raise AssertionError("non-monotonic external replay")
            return {"delivered": prior.get("delivered", 0) + len(page.observations)} if heavy else True
        while not stop.is_set():
            if shared_client is not None:
                budget.set_demand(consumer.cpu_demand())
            pause = budget.delay_seconds() if budget is not None else 0.
            if budget is not None and min_cpu_fraction is not None:
                sample = budget.snapshot()
                with budget_stats.get_lock():
                    budget_stats[:4] = [round(sample["fraction_of_one_core"] * 10000),
                                       sample["pressure_samples"], sample["pressure_failures"],
                                       sample["budget_changes"]]
                    if shared_client is not None:
                        budget_stats[4] = sample["shared_samples"]
                        budget_stats[5] = sample["shared_failures"]
                        budget_stats[6] = max(budget_stats[6], budget_stats[0])
            if pause:
                budget_pauses.value += 1
                stop.wait(pause)
                continue
            try:
                consumed = consumer.consume_once(materialize)
                progress.value += consumed
                if not consumed:
                    stop.wait(.05)
            except ExternalReplayUnavailable:
                stop.wait(.05)


def _allocation_worker(directory, policy, ready, stop, counters, synthetic_pressure):
    from app.core.shared_cpu_budget import SharedCPUCoordinator
    started = monotonic()

    def simulated_pressure():
        # Test only: deterministic healthy, high, then unavailable samples.
        # Actual competing replay/API CPU and durable ingress still run.
        phase = (monotonic() - started) % 24
        if phase < 16:
            return 0.0
        if phase < 20:
            return 20.0
        raise OSError("benchmark injected PSI unavailable")

    with SharedCPUCoordinator(directory, policy,
                              pressure_reader=simulated_pressure if synthetic_pressure else None) as allocator:
        last = None
        while not stop.is_set():
            plan = allocator.publish_once()
            if plan is not None and plan["sample_ns"] != last:
                last = plan["sample_ns"]
                grants = plan["grants"]
                assert sum(grants.values()) <= plan["capacity_bps"] <= policy.total
                with counters.get_lock():
                    counters[0] += 1
                    counters[1] = max(counters[1], sum(grants.values()))
                    counters[2] = max(counters[2], plan["capacity_bps"])
                    counters[3] += int(plan["state"] == "HEALTHY")
                    counters[4] += int(plan["state"] == "PRESSURED")
                    counters[5] += int(plan["state"] == "UNAVAILABLE")
                    for i, slot in enumerate(("fast", "cpu-heavy", "api")):
                        counters[6+i] = max(counters[6+i], grants[slot])
                ready.set()
            stop.wait(.25)


def run(rate: int, seconds: float, p99_budget_ms: float, *, external_consumers: bool = False,
        api_pressure: bool = False, checkpoint_delay_ms: float = 0.0,
        external_cpu_fraction: float | None = None, api_cpu_fraction: float | None = None,
        external_min_cpu_fraction: float | None = None, api_min_cpu_fraction: float | None = None,
        recorder_process: bool = False, continuation_admission: bool = False, microbatch_admission: bool = False, coarse_source_time: bool = False, segmented_spool: bool = False,
        aggregate_cpu_bps: int | None = None, synthetic_shared_pressure: bool = False) -> dict:
    policy = None
    if synthetic_shared_pressure and aggregate_cpu_bps is None:
        raise ValueError("synthetic pressure requires shared allocation")
    if aggregate_cpu_bps is not None:
        from app.core.shared_cpu_budget import AllocationPolicy
        if not external_consumers or not api_pressure or any(v is None for v in (
                external_cpu_fraction, external_min_cpu_fraction, api_cpu_fraction, api_min_cpu_fraction)):
            raise ValueError("aggregate allocation requires both CPU-budgeted replay workers and API")
        def limits(floor, ceiling):
            return {"floor_bps": round(floor*10000), "ceiling_bps": round(ceiling*10000), "weight": 1}
        policy = AllocationPolicy.from_dict({"total_bps": aggregate_cpu_bps, "workers": {
            "fast": limits(external_min_cpu_fraction, external_cpu_fraction),
            "cpu-heavy": limits(external_min_cpu_fraction, external_cpu_fraction),
            "api": limits(api_min_cpu_fraction, api_cpu_fraction),
        }})
    if segmented_spool and not microbatch_admission:
        raise ValueError("segmented spool qualification requires microbatch admission")
    if coarse_source_time and not microbatch_admission:
        raise ValueError("coarse source-time qualification requires microbatch admission")
    if microbatch_admission and not continuation_admission:
        raise ValueError("microbatch admission requires continuation admission")
    if continuation_admission and not (external_consumers or recorder_process):
        raise ValueError("continuation qualification requires external or isolated live-only durable FIFO verification")
    if ((api_min_cpu_fraction is not None and api_cpu_fraction is None)
            or (external_min_cpu_fraction is not None and external_cpu_fraction is None)):
        raise ValueError("adaptive pacing requires its configured CPU ceiling")
    if api_cpu_fraction is not None:
        from app.core.process_cpu_budget import ProcessCPUBudget
        if not api_pressure:
            raise ValueError("API CPU budget requires API pressure")
        ProcessCPUBudget(api_cpu_fraction, min_fraction=api_min_cpu_fraction)
    if external_cpu_fraction is not None:
        from app.market_data.shared_index_external_replay import ExternalWorkerCPUBudget
        if not external_consumers:
            raise ValueError("CPU budget requires external consumers")
        ExternalWorkerCPUBudget(external_cpu_fraction, min_fraction=external_min_cpu_fraction)
    if not isfinite(checkpoint_delay_ms) or not 0 <= checkpoint_delay_ms <= 100:
        raise ValueError("checkpoint delay must be between 0 and 100 ms")
    with TemporaryDirectory(prefix="shared-core-paced-") as root:
        db = str(Path(root) / "journal.sqlite3")
        journal_cls = SharedIndexObservationJournal
        extra = {}
        if recorder_process:
            if not external_consumers and (not continuation_admission or segmented_spool):
                raise ValueError("live-only process qualification requires continuations and original spool format")
            from app.market_data.shared_index_recorder_process import SharedIndexRecorderProcess
            journal_cls = SharedIndexRecorderProcess
            extra["checkpoint_delay_ms"] = checkpoint_delay_ms
            extra["live_only"] = not external_consumers
        journal = journal_cls(
            db, queue_capacity=10000, batch_size=250, flush_seconds=.25,
            put_timeout_seconds=2, spool_path=db + ".spool",
            spool_max_bytes=1024 * 1024 * 1024,
            spool_checkpoint_interval_seconds=SharedIndexSpoolRecorder.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS,
            external_replay_enabled=external_consumers, spool_segmented=segmented_spool, **extra,
        )
        if checkpoint_delay_ms and not recorder_process:
            # Explicit benchmark-only injection. Delay the real fsynced
            # checkpoint, not the callback, to test competing background I/O.
            recorder = journal._spool_recorder
            save_checkpoint = recorder._save_checkpoint
            def delayed_checkpoint(offset):
                sleep(checkpoint_delay_ms / 1000)
                return save_checkpoint(offset)
            recorder._save_checkpoint = delayed_checkpoint
        from app.market_data.shared_index_admission_continuation import DeferredAdmission, DeferredBatchAdmission
        # Exercise the production fallback in both recorder modes. Isolated
        # legacy profiles group only already-aged backlog; fresh work keeps
        # its single-event admission path.
        synchronous_backlog_batching = not continuation_admission
        backlog_batch_only = recorder_process and not microbatch_admission
        state = SharedIndexMarketDataState(admit=journal.admit_with_sequence,
                                          submit_admission=journal.submit_admission if continuation_admission else None,
                                          submit_batch_admission=journal.submit_batch_admission if (continuation_admission and (microbatch_admission or backlog_batch_only)) else None,
                                          submit_sync_batch_admission=journal.submit_batch_admission if synchronous_backlog_batching else None)
        # Recorder isolation is the policy boundary, not the presence of
        # continuations or external replay. Even the synchronous fallback
        # must qualify the actual primary callback independently of fsync.
        independent_primary = requires_independent_primary(recorder_process=recorder_process)
        primary_audit = PrimaryLiveLatencyAudit() if independent_primary else None
        primary = None
        # One atomic list append retains the phase pairing across lane workers.
        # All attribution and sorting happen after the measured run.
        paired_latencies = defaultdict(list)
        rejected = defaultdict(int)
        accepted = defaultdict(int)
        fast = []
        expected_by_key, live_by_key = defaultdict(list), defaultdict(list)
        def identity(item):
            return (item.timestamp_ns, item.provider_session_id, item.provider_sequence_number,
                    item.ltp, item.oi, item.volume)
        def fast_consume(item):
            if independent_primary or continuation_admission or synchronous_backlog_batching:
                live_by_key[item.instrument.value].append(identity(item))
            fast.append(item.timestamp_ns)
            if primary_audit is not None:
                primary_audit.record_completion(item)
        release_slow = Event()
        hub = SharedIndexConsumerHub()
        hub.register("fast-reader", fast_consume, capacity=2048, primary_live=independent_primary)
        hub.register("blocked-reader", lambda _item: release_slow.wait(30), capacity=16,
                     primary_live=independent_primary)
        if independent_primary:
            # Exactly the production raw state + primary consumer path.
            # The durable state below remains independent and still receives
            # every event through the original ACK/materialization pipeline.
            primary = PrimaryLiveProjection(
                lambda: SharedIndexMarketDataState(publish_shared_cache=False),
                lambda item, generation: hub.publish(item, primary_live=True),
            )
            primary.configure(1, _benchmark_descriptors())

        def handle(event):
            started_ns = monotonic_ns()
            admission = state.begin_record(event.record)
            if isinstance(admission, DeferredAdmission):
                def resume(fence_reason):
                    return finish(event, started_ns, admission.resume(fence_reason))
                return DeferredAdmission(admission.ticket, resume)
            return finish(event, started_ns, admission)

        def handle_batch(events):
            started_ns = monotonic_ns()
            admission = state.begin_batch(tuple(event.record for event in events))
            if not isinstance(admission, DeferredBatchAdmission):
                raise RuntimeError("unique synthetic microbatch declined before admission")
            def resume_one(index, fence_reason):
                accepted = admission.resume_one(index, fence_reason)
                if fence_reason is not None:
                    return accepted  # durable-but-not-live fence accounting
                return finish(events[index], started_ns, accepted)
            return DeferredBatchAdmission(admission.ticket, admission.admitted, resume_one)

        def finish(event, started_ns, accepted):
            if not accepted:
                raise RuntimeError("live state rejected a unique synthetic event")
            sequence = state.take_admission_sequence(event.record)
            if not independent_primary:
                hub.publish(event.record, journal_sequence=sequence)
            ended_ns = monotonic_ns()
            paired_latencies[event.lane].append(((ended_ns - event.enqueued_at_ns) / 1e6,
                                                 (started_ns - event.enqueued_at_ns) / 1e6,
                                                 (ended_ns - started_ns) / 1e6,
                                                 event.instrument_key, event.enqueued_at_ns))
            return True

        transport = SharedIndexEventTransport(
            handle, partition_counts=production_partition_counts(continuation_admission=continuation_admission), keyed_dispatch=True,
            continuation_limits=PRODUCTION_CONTINUATION_LIMITS if continuation_admission else None,
            batch_handler=handle_batch if (continuation_admission and (microbatch_admission or backlog_batch_only)) else None,
            synchronous_batch_handler=handle_batch if synchronous_backlog_batching else None,
            microbatch_limits=PRODUCTION_MICROBATCH_LIMITS if (microbatch_admission or synchronous_backlog_batching or backlog_batch_only) else None,
            backlog_batch_only=backlog_batch_only,
            on_live_ingress=(lambda event: offer_primary_and_intelligence(primary, None, event))
            if independent_primary else None)
        journal.start()
        hub.start()
        if primary is not None:
            primary.start()
        transport.start()
        start = monotonic() + .1
        producer_errors = []
        targets = {lane: int(rate * fraction * seconds)
                   for lane, fraction in (("spot", .05), ("futures", .10), ("options", .85))}
        expected = sum(targets.values())
        producer_pacing = {lane: [] for lane in targets}

        def produce(lane, count):
            try:
                for i in range(count):
                    scheduled = start + i * seconds / count
                    remaining = scheduled - monotonic()
                    if remaining > 0:
                        sleep(remaining)
                    producer_pacing[lane].append((scheduled, monotonic()))
                    tick = replace(record(lane, i), received_at_wall_ns=time_ns(),
                                   received_at_monotonic_ns=monotonic_ns() if independent_primary else None)
                    if coarse_source_time:
                        stamp = tick.timestamp_ns // 1_000_000_000 * 1_000_000_000
                        # Model coarse exchange timestamps and positive per-key
                        # sequences on derivatives. Index frames have no
                        # valid provider sequence; distinct quotes at one
                        # timestamp are intentionally retained.
                        tick = replace(tick, timestamp_ns=stamp, exchange_timestamp_ns=stamp,
                                       provider_session_id="benchmark:3:0:1",
                                       provider_sequence_number=None if lane == "spot" else i // (48 if lane == "options" else 2) + 1,
                                       ltp=25000 + i / 10000 if lane == "spot" else tick.ltp)
                    if independent_primary or continuation_admission or synchronous_backlog_batching:
                        expected_by_key[tick.instrument.value].append(identity(tick))
                    if transport.enqueue(tick, owner_generation=1 if independent_primary else 0):
                        accepted[lane] += 1
                    else:
                        rejected[lane] += 1
            except Exception as exc:
                producer_errors.append(str(exc))

        threads = [Thread(target=produce, args=(lane, count), daemon=True)
                   for lane, count in targets.items()]
        publisher = None
        external_workers = []
        external_progress = []
        external_budget_pauses = []
        external_budget_stats = []
        external_stop = None
        api_worker = api_client = api_window_start = None
        api_counters = None
        allocation_worker = allocation_counters = allocation_dir = None
        try:
            if external_consumers or api_pressure:
                from app.market_data.shared_index_process_snapshot import FeedProcessSnapshotPublisher
                mailbox = str(Path(root) / "mailbox.json")
                checkpoints = Path(root) / "external-checkpoints"
                checkpoints.mkdir()
                publisher = FeedProcessSnapshotPublisher(
                    _LiveBenchmarkProjection(state, transport) if api_pressure else _BenchmarkProjection(),
                    mailbox, interval_seconds=.25, journal=journal,
                )
                publisher.start()
                ctx = multiprocessing.get_context("spawn")
                external_stop = ctx.Event()
                if policy is not None:
                    allocation_dir = str(Path(root) / "allocation")
                    Path(allocation_dir).mkdir()
                    allocator_ready = ctx.Event()
                    allocation_counters = ctx.Array("q", 9)
                    allocation_worker = ctx.Process(target=_allocation_worker, args=(
                        allocation_dir, policy, allocator_ready, external_stop, allocation_counters,
                        synthetic_shared_pressure))
                    external_workers.append(allocation_worker)
                    allocation_worker.start()
                    if not allocator_ready.wait(30):
                        raise RuntimeError("CPU allocation coordinator did not start")
                for name, heavy in (("fast", False), ("cpu-heavy", True)) if external_consumers else ():
                    ready = ctx.Event()
                    progress = ctx.Value("q", 0)
                    budget_pauses = ctx.Value("q", 0)
                    budget_stats = ctx.Array("q", 7 if policy is not None else 4)
                    child = ctx.Process(target=_external_worker, args=(
                        db, mailbox, str(checkpoints), name, ready, external_stop, progress, heavy,
                        external_cpu_fraction, budget_pauses, external_min_cpu_fraction, budget_stats,
                        allocation_dir, policy,
                    ))
                    external_workers.append(child)
                    external_progress.append(progress)
                    external_budget_pauses.append(budget_pauses)
                    external_budget_stats.append(budget_stats)
                    child.start()
                    if not ready.wait(30):
                        raise RuntimeError("external consumer worker did not start")
                if api_pressure:
                    api_ready = ctx.Event()
                    server_ready = ctx.Event()
                    port = ctx.Value("i", 0)
                    api_window_start = ctx.Value("d", 0.)
                    api_counters = ctx.Array("q", COUNTER_COUNT)
                    api_worker = ctx.Process(target=_api_pressure_worker,
                                             args=(mailbox, port, server_ready, external_stop, api_counters, api_cpu_fraction, api_min_cpu_fraction, allocation_dir, policy))
                    external_workers.append(api_worker)
                    api_worker.start()
                    if not server_ready.wait(30) or not api_worker.is_alive():
                        raise RuntimeError("projection HTTP server did not start")
                    api_client = ctx.Process(target=api_pressure_client,
                                             args=(port.value, api_ready, external_stop, api_counters, api_window_start))
                    external_workers.append(api_client)
                    api_client.start()
                    if not api_ready.wait(30) or not api_client.is_alive():
                        raise RuntimeError("projection API pressure client did not start")
                    if not wait_for(lambda: api_counters[SERVER_CPU_NS] > 0
                                    and api_counters[CLIENT_CPU_NS] > 0, 5):
                        raise RuntimeError("projection process CPU evidence not initialized")
                start = monotonic() + .1
                if api_pressure:
                    with api_counters.get_lock():
                        api_cpu_start = (api_counters[SERVER_CPU_NS], api_counters[CLIENT_CPU_NS])
                        api_window_start.value = start
            pressure_before = host_pressure_evidence()
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(seconds + 5)
            if any(thread.is_alive() for thread in threads) or producer_errors:
                raise RuntimeError(f"paced producer failed: {producer_errors}")
            # After all producers exit, a rejected event is irreversible in
            # this unique-event benchmark. Do not spend the full catch-up
            # deadline waiting for an impossible expected count. Preserve
            # the failure gate and report counters observed at this instant.
            # Freeze API throughput at the end of paced ingress, before any
            # durable/replay catch-up. Drain time must never inflate the rate.
            api_ingress_counts = None
            api_ingress_elapsed = None
            api_cpu_evidence = None
            if api_pressure:
                if not api_worker.is_alive() or not api_client.is_alive():
                    raise RuntimeError("projection HTTP server/client exited during ingress")
                with api_counters.get_lock():
                    api_ingress_counts, api_ingress_elapsed = freeze_ingress(api_counters, api_window_start)
                    api_cpu_end = (api_counters[SERVER_CPU_NS], api_counters[CLIENT_CPU_NS])
                affinity_count = None
                if hasattr(os, "sched_getaffinity"):
                    expected_affinity = os.sched_getaffinity(0)
                    if (os.sched_getaffinity(api_worker.pid) != expected_affinity
                            or os.sched_getaffinity(api_client.pid) != expected_affinity):
                        raise RuntimeError("projection HTTP fixture escaped benchmark CPU affinity")
                    affinity_count = len(expected_affinity)
                api_cpu_evidence = {
                    "scope": "SAMPLED_PROCESS_CPU_NOT_CAUSAL_ATTRIBUTION",
                    "client_implementation": "stdlib-persistent-http1",
                    "server_cpu_core_fraction": round(max(0, api_cpu_end[0] - api_cpu_start[0]) / (1e9 * api_ingress_elapsed), 4),
                    "client_cpu_core_fraction": round(max(0, api_cpu_end[1] - api_cpu_start[1]) / (1e9 * api_ingress_elapsed), 4),
                    "server_affinity_count": affinity_count,
                    "client_affinity_count": affinity_count,
                    "successful_requests": api_ingress_counts[0],
                    "complete_roster_responses": api_ingress_counts[1],
                    "unavailable_responses": api_ingress_counts[2],
                    "liveness_success": api_ingress_counts[3],
                }
            pressure_after = host_pressure_evidence()
            pacing = {lane: producer_pacing_evidence(producer_pacing[lane], seconds / count)
                      for lane, count in targets.items() if count}
            host_pressure = {"scope": "LINUX_HOST_WIDE_NOT_CAUSAL_ATTRIBUTION",
                             "before": pressure_before, "after_producers": pressure_after}
            rejected_total = sum(rejected.values())
            if rejected_total or not wait_for(lambda: state.snapshot()["accepted_ticks"] == expected):
                lane_info = transport.snapshot()["lanes"]
                diagnostics = {lane: {k: v for k, v in info.items() if k != "partitions"}
                               for lane, info in lane_info.items()}
                recorder_status = journal.recorder_snapshot()
                evidence = {
                    "result": "FAIL", "reason": "INGRESS_REJECTED" if rejected_total else "LIVE_DRAIN_TIMEOUT",
                    "expected": expected, "accepted": sum(accepted.values()), "rejected": rejected_total,
                    "state_ticks": state.snapshot()["accepted_ticks"],
                    "producer_pacing": pacing, "host_pressure": host_pressure,
                    "api_pressure_evidence": api_cpu_evidence,
                    "durable_committed_at_observation": recorder_status.get("sqlite_committed"),
                    # Bounded structured write/queue evidence even if ingress
                    # is fenced before the regular latency report exists.
                    "recorder_io": {key: recorder_status.get(key) for key in (
                        "spool_appended", "append_fsync_count", "append_fsync_total_ns",
                        "append_fsync_max_ns", "append_ack_max_ns", "append_queue_high_watermark",
                        "batches", "sqlite_commit_max_ns", "checkpoint_sync_max_ns",
                        "commit_pressure_collection_batches", "commit_pressure_collection_frames")},
                    # The nonblocking recorder snapshot may return a cached
                    # spool sample while physical I/O holds its lock. Never
                    # present those stale counts as current observations.
                    "physical_fsync_snapshot_consistent": recorder_status.get("spool_snapshot_consistent"),
                    "physical_fsync_evidence": {key: (recorder_status.get("spool") or {}).get(key)
                        for key in ("fsync_count", "fsync_max_ns", "fsync_over_25ms_count",
                                    "fsync_over_100ms_count", "fsync_over_250ms_count", "fsync_over_500ms_count")},
                    "recorder_process": recorder_process, "embedded_receipts": continuation_admission and not recorder_process, "continuation_admission": continuation_admission,
                    "microbatch_admission": microbatch_admission, "synchronous_backlog_batching": synchronous_backlog_batching, "backlog_batch_only": backlog_batch_only, "segmented_spool": segmented_spool,
                    "lanes": {lane: {key: info.get(key) for key in (
                        "status", "queue_capacity", "queue_high_watermark", "queue_reserve_capacity",
                        "queue_reserve_high_watermark", "catchup_claims", "catchup_events",
                        "oldest_queued_age_ns", "overflow_events", "overflow_rejected", "overflow_discarded", "local_delivery_loss_events",
                        "accepted", "processed", "in_flight", "queue_depth")} for lane, info in lane_info.items()},
                }
                print("ADMISSION_FAILURE_EVIDENCE=" + json.dumps(evidence, sort_keys=True), flush=True)
                raise RuntimeError(f"live state incomplete: accepted={accepted}, rejected={rejected}, "
                                   f"state_ticks={evidence['state_ticks']}, "
                                   f"recorder={recorder_status}, lanes={diagnostics}")
            if not wait_for(lambda: len(fast) == expected):
                if primary is not None:
                    print("PRIMARY_DELIVERY_FAILURE_EVIDENCE=" + json.dumps({
                        "expected": expected, "delivered": len(fast),
                        "projection": primary.snapshot(),
                        "consumer": hub.snapshot()["consumers"]["fast-reader"],
                    }, sort_keys=True), flush=True)
                raise RuntimeError("healthy consumer did not receive every live event")
            if primary is not None and not wait_for(lambda: (
                    primary.snapshot()["processed"] == expected
                    and hub.snapshot()["consumers"]["fast-reader"]["processed"] == expected)):
                raise RuntimeError("primary callback completion did not reconcile every event")
            if not wait_for(lambda: journal.recorder_snapshot()["sqlite_committed"] == expected):
                raise RuntimeError("durable journal did not reconcile every event")
            if external_consumers and not wait_for(
                    lambda: all(progress.value == expected for progress in external_progress), 30):
                # Keep strict catch-up deadline, but attribute the failure
                # instead of losing the achieved ingress/durability counts.
                raise RuntimeError(
                    f"external consumer replay did not reconcile every event: "
                    f"expected={expected}, live={len(fast)}, "
                    f"replayed={[progress.value for progress in external_progress]}, "
                    f"budget_pauses={[p.value for p in external_budget_pauses]}, "
                    f"reader_processes_alive={[worker.is_alive() for worker in external_workers[:len(external_progress)]]}, "
                    f"lane_p99_ms={dict((lane, percentile([row[0] for row in values], .99)) for lane, values in paired_latencies.items() if values)}, "
                    f"recorder={journal.recorder_snapshot()}"
                )
            if continuation_admission or synchronous_backlog_batching:
                if not wait_for(lambda: all(info["in_flight"] == 0 for info in transport.snapshot()["lanes"].values())):
                    raise RuntimeError("durable grouped ownership did not drain")
            # The state counter advances before the final timing append.
            # Reconcile measured samples rather than silently omit the tail.
            if not wait_for(lambda: all(len(paired_latencies[lane]) == count
                                        for lane, count in targets.items())):
                raise RuntimeError("paired latency samples did not reconcile with accepted events")
            lanes = transport.snapshot()["lanes"]
            if continuation_admission:
                for lane, info in lanes.items():
                    assert info["deferred_admissions"] == info["deferred_resumed"] == accepted[lane], info
                    assert info["deferred_in_flight"] == info["deferred_fenced"] == 0, info
                    assert info["deferred_highwater"] <= info["active_event_capacity"], info
                    if microbatch_admission or backlog_batch_only:
                        assert info["microbatch_events"] == accepted[lane], info
                        limit = PRODUCTION_MICROBATCH_LIMITS[lane]
                        # Larger claims are legal only for the already-queued
                        # production option catch-up path, never timed batching.
                        if microbatch_admission and lane == "options" and info["catchup_claims"]:
                            assert info["catchup_events"] > limit, info
                            assert info["catchup_microbatch_limit"] == MAX_OPTIONS_CATCHUP_MICROBATCH_SIZE, info
                            limit = MAX_OPTIONS_CATCHUP_MICROBATCH_SIZE
                        assert info["microbatch_max_size"] <= limit, info
            if synchronous_backlog_batching:
                for lane, info in lanes.items():
                    assert info["deferred_admissions"] == info["deferred_resumed"] == 0, info
                    assert info["microbatch_events"] == accepted[lane], info
                    assert info["microbatch_max_size"] <= PRODUCTION_MICROBATCH_LIMITS[lane], info
            recorder = journal.recorder_snapshot()
            report = {
                "tick_rate": rate, "duration_seconds": seconds, "expected": expected,
                "producer_pacing": pacing, "host_pressure": host_pressure,
                "cpu_affinity_count": len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
                "accepted": sum(accepted.values()), "rejected": sum(rejected.values()),
                "healthy_consumer_delivered": len(fast), "durable_committed": expected,
                "checkpoint_delay_ms": checkpoint_delay_ms,
                "recorder_process": recorder_process,
                "embedded_receipts": continuation_admission and not recorder_process,
                "continuation_admission": continuation_admission,
                "microbatch_admission": microbatch_admission,
                "synchronous_backlog_batching": synchronous_backlog_batching,
                "backlog_batch_only": backlog_batch_only,
                "coarse_source_time": coarse_source_time,
                "segmented_spool": segmented_spool,
                "recorder_process_pid": recorder.get("process_pid"),
                "recorder_ipc": {key: value for key, value in recorder.items() if key.startswith("ipc_")},
                "recorder_io": {
                    "commit_batches": recorder["batches"],
                    "checkpoint_writes": recorder["checkpoint_writes"],
                    "checkpoint_append_pressure_deferrals": recorder.get("checkpoint_append_pressure_deferrals", 0),
                    "checkpoint_dirty_frames": recorder["checkpoint_dirty_frames"],
                    "checkpoint_execution": recorder.get("checkpoint_execution"),
                    "checkpoint_independent_started": recorder.get("checkpoint_independent_started", 0),
                    "checkpoint_independent_overlap_frames": recorder.get("checkpoint_independent_overlap_frames", 0),
                    "checkpoint_independent_bound_waits": recorder.get("checkpoint_independent_bound_waits", 0),
                    "checkpoint_worker_error": recorder.get("checkpoint_worker_error"),
                    "checkpoint_lag_bytes": recorder["checkpoint_lag_bytes"],
                    "sqlite_pending_bytes": recorder["sqlite_pending_bytes"],
                    "checkpoint_interval_seconds": recorder["checkpoint_interval_seconds"],
                    "max_commit_batch": recorder["max_batch_size"],
                    "commit_backlog_expanded_batches": recorder.get("commit_backlog_expanded_batches", 0),
                    "commit_pressure_collection_batches": recorder.get("commit_pressure_collection_batches", 0),
                    "commit_pressure_collection_frames": recorder.get("commit_pressure_collection_frames", 0),
                    "commit_backlog_extra_frames": recorder.get("commit_backlog_extra_frames", 0),
                    "commit_storage_pressure_expanded_batches": recorder.get("commit_storage_pressure_expanded_batches", 0),
                    "commit_storage_pressure_extra_frames": recorder.get("commit_storage_pressure_extra_frames", 0),
                    "storage_pressure_slow_append_count": recorder.get("storage_pressure_slow_append_count", 0),
                    "storage_pressure_slow_commit_count": recorder.get("storage_pressure_slow_commit_count", 0),
                    "storage_pressure_slow_checkpoint_count": recorder.get("storage_pressure_slow_checkpoint_count", 0),
                    "storage_pressure_slow_wal_checkpoint_count": recorder.get("storage_pressure_slow_wal_checkpoint_count", 0),
                    "commit_collection_target_ready_count": recorder.get("commit_collection_target_ready_count", 0),
                    "commit_collection_new_pressure_exit_count": recorder.get("commit_collection_new_pressure_exit_count", 0),
                    "wal_checkpoint_cursor_overlap_deferrals": recorder.get("wal_checkpoint_cursor_overlap_deferrals", 0),
                    "coalesced_frames": recorder["commit_coalesced_frames"],
                    "append_fsyncs": recorder["append_fsync_count"],
                    "append_collection_window_ms": (
                        round(recorder["append_batch_wait_seconds"] * 1000, 3)
                        if recorder.get("append_batch_wait_seconds") is not None else None),
                    "append_frames_per_fsync": (
                        round(recorder["spool_appended"] / recorder["append_fsync_count"], 3)
                        if recorder["append_fsync_count"] and "spool_appended" in recorder else None),
                    "append_max_group_frames": recorder.get("max_spool_append_batch_size"),
                    "append_pressure_collection_batches": recorder.get("append_pressure_collection_batches", 0),
                    "append_pressure_collection_records": recorder.get("append_pressure_collection_records", 0),
                    "replay_read_pages": recorder["replay_pages_read"],
                    "replay_read_max_ms": round(recorder["replay_read_max_ns"] / 1e6, 3),
                    "replay_isolation": recorder["spool"]["replay_isolation"],
                    "identity_reservations": recorder["identity_reservation_count"],
                    "identity_block_size": recorder["receive_identity_block_size"],
                    "append_fsync_max_ms": round(recorder["append_fsync_max_ns"] / 1e6, 3),
                    "append_ack_max_ms": round(recorder["append_ack_max_ns"] / 1e6, 3),
                    "append_execution": recorder.get("append_execution"),
                    "sqlite_commit_max_ms": round(recorder["sqlite_commit_max_ns"] / 1e6, 3),
                    "wal_checkpoint_execution": recorder.get("wal_checkpoint_execution"),
                    "wal_checkpoint_count": recorder.get("wal_checkpoint_count"),
                    "wal_checkpoint_partial_count": recorder.get("wal_checkpoint_partial_count"),
                    "wal_checkpoint_error_count": recorder.get("wal_checkpoint_error_count"),
                    "wal_checkpoint_error": recorder.get("wal_checkpoint_error"),
                    "wal_checkpoint_observation_debt": recorder.get("wal_checkpoint_observation_debt"),
                    "wal_checkpoint_max_ms": recorder.get("wal_checkpoint_max_ms"),
                    "commit_ingress_age_collection_shortened": recorder.get("commit_ingress_age_collection_shortened"),
                    "checkpoint_sync_max_ms": round(recorder["checkpoint_sync_max_ns"] / 1e6, 3),
                    "identity_reservation_max_ms": round(recorder["identity_reservation_max_ns"] / 1e6, 3),
                    "segment_reclaims": recorder.get("spool_segment_reclaims", 0),
                    "spool_bytes_reclaimed": recorder.get("spool_bytes_reclaimed", 0),
                    "compaction_pressure_deferrals": recorder.get("spool_compaction_pressure_deferrals", 0),
                    "legacy_compaction_count": recorder.get("legacy_compaction_count", 0),
                    "legacy_compaction_deferred_count": recorder.get("legacy_compaction_deferred_count", 0),
                    "legacy_compaction_error_count": recorder.get("legacy_compaction_error_count", 0),
                    "status_sample_max_ms": round(recorder.get("status_sample_max_ns", 0) / 1e6, 3),
                    "append_queue_wait_max_ms": round(recorder["append_queue_wait_max_ns"] / 1e6, 3),
                    # Same-thread CPU clocks distinguish executed work from
                    # elapsed time; the residual includes I/O, locks and scheduling.
                    "background_phase_timing": {
                        phase: {key: recorder.get(f"{phase}_{key}")
                                for key in ("total_ns", "max_ns", "cpu_total_ns", "cpu_max_ns")}
                        for phase in ("replay_read", "sqlite_commit", "checkpoint_sync", "legacy_compaction")
                    },
                    "spool_phases": {key: value for key, value in recorder["spool"].items()
                                     if key.endswith(("_ns", "_count")) or key.startswith(("segment", "logical_", "stored_", "pinned_"))},
                },
                "lanes": {lane: {
                    "status": info["status"],
                    "queue_highwater": info["queue_high_watermark"],
                    "queue_capacity": info["queue_capacity"],
                    "queue_reserve_high_watermark": info["queue_reserve_high_watermark"],
                    "catchup_claims": info.get("catchup_claims", 0),
                    "catchup_events": info.get("catchup_events", 0),
                    "partitions": info["partitions"], "dispatch_policy": info["dispatch_policy"],
                    "active_key_capacity": info.get("active_key_capacity"),
                    "active_event_capacity": info.get("active_event_capacity"),
                    "microbatch_claims": info["microbatch_claims"],
                    "microbatch_multi_claims": info["microbatch_multi_claims"],
                    "microbatch_max_size": info["microbatch_max_size"],
                    "deferred_admissions": info["deferred_admissions"],
                    "deferred_highwater": info["deferred_highwater"],
                    "deferred_resumed": info["deferred_resumed"],
                    "deferred_in_flight": info["deferred_in_flight"],
                    "deferred_fenced": info["deferred_fenced"],
                    "completion_dispatches": info.get("completion_dispatches", 0),
                    "completion_wait_max_ms": round(info.get("completion_wait_max_ns", 0) / 1e6, 3),
                    "fair_new_claims": info.get("fair_new_claims", 0),
                    "p50_ms": percentile([row[0] for row in paired_latencies[lane]], .50),
                    "p95_ms": percentile([row[0] for row in paired_latencies[lane]], .95),
                    "p99_ms": percentile([row[0] for row in paired_latencies[lane]], .99),
                    "p999_ms": percentile([row[0] for row in paired_latencies[lane]], .999),
                    "dispatch_p99_ms": percentile([row[1] for row in paired_latencies[lane]], .99),
                    "handler_p99_ms": percentile([row[2] for row in paired_latencies[lane]], .99),
                    "max_ms": percentile([row[0] for row in paired_latencies[lane]], 1),
                    "paired_tail_evidence": paired_tail_evidence([row[:3] for row in paired_latencies[lane]], p99_budget_ms),
                    "queue_delay_evidence": queue_delay_evidence(paired_latencies[lane], p99_budget_ms),
                } for lane, info in lanes.items()},
            }
            # Sample only after paced ingress/drain, not on the live path.
            report["journal_admission_phases"] = journal.snapshot()["admission"]["phases"]
            # File length is an end-of-run observation, not checkpoint latency
            # or a high-water mark. Do not run a checkpoint to gather evidence.
            wal_sizes = {}
            for path in sorted(Path(root).glob("journal*.sqlite3-wal")):
                try:
                    wal_sizes[path.name] = path.stat().st_size
                except FileNotFoundError:
                    continue
            report["journal_wal_bytes_at_drain"] = wal_sizes
            if external_consumers:
                report["external_durable_delivered"] = [progress.value for progress in external_progress]
                report["external_consumer_processes"] = len(external_progress)
                report["external_cpu_budget_fraction"] = external_cpu_fraction
                report["external_cpu_budget_pause_requests"] = [p.value for p in external_budget_pauses]
                if external_min_cpu_fraction is not None:
                    report["external_cpu_budget_min_fraction"] = external_min_cpu_fraction
                    report["external_adaptive_budget"] = [
                        dict(zip(("effective_fraction_bps", "samples", "failures", "changes", "shared_samples", "shared_failures", "max_observed_fraction_bps"), list(s)))
                        for s in external_budget_stats]
                from app.market_data.shared_index_external_projection import read_projection_snapshot
                projected = read_projection_snapshot(checkpoints / "cpu-heavy.sqlite3",
                                                     reducer_contract="synthetic-count-v1")
                assert projected is not None and projected.state == {"delivered": expected}
                report["external_atomic_projection_consumers"] = 1
                report["external_projection_checkpoint_sequence"] = projected.sequence
            if api_pressure:
                if not wait_for(lambda: api_counters[1] > 0 and api_counters[3] > 0, 5):
                    raise RuntimeError("projection API did not serve complete roster and liveness")
                assert api_worker.is_alive() and api_client.is_alive()
                with api_counters.get_lock():
                    served, full_roster, unavailable, live, pause_requests, budget_timeouts, effective, samples, failures, changes, refresh_deferrals, shared_samples, shared_failures, max_fraction = list(api_counters[:INGRESS_OFFSET])
                # Admission is qualified only during paced ingress, never
                # during post-ingress recorder and external-consumer drain.
                ingress_served = api_ingress_counts[0]
                ingress_elapsed = api_ingress_elapsed
                required = max(20, int(seconds * 50))
                ingress_rate = ingress_served / ingress_elapsed
                if (ingress_served < required or ingress_rate < 50
                        or api_ingress_counts[1] == 0 or api_ingress_counts[3] == 0):
                    print("API_PRESSURE_FAILURE_EVIDENCE=" + json.dumps({
                        "served_during_ingress": ingress_served,
                        "served_at_drain": served,
                        "required": required,
                        "ingress_elapsed_seconds": round(ingress_elapsed, 3),
                        "ingress_success_per_second": round(ingress_rate, 3),
                        "complete_roster_during_ingress": api_ingress_counts[1],
                        "unavailable_during_ingress": api_ingress_counts[2],
                        "liveness_during_ingress": api_ingress_counts[3],
                        "pause_requests_during_ingress": api_ingress_counts[4],
                        "budget_timeouts_during_ingress": api_ingress_counts[5],
                        "producer_pacing": pacing,
                        "host_pressure": host_pressure, "lanes": report["lanes"],
                        "api_pressure_evidence": api_cpu_evidence,
                    }, sort_keys=True), flush=True)
                    raise AssertionError("insufficient API pressure")
                report["api_pressure"] = {"processes": 1,
                                          "ingress_successful_requests": ingress_served,
                                          "ingress_elapsed_seconds": round(ingress_elapsed, 3),
                                          "ingress_success_per_second": round(ingress_rate, 3),
                                          "ingress_complete_roster_responses": api_ingress_counts[1],
                                          "ingress_unavailable_responses": api_ingress_counts[2],
                                          "ingress_liveness_success": api_ingress_counts[3],
                                          "successful_requests": served,
                                          "complete_roster_responses": full_roster,
                                          "unavailable_responses": unavailable, "liveness_success": live,
                                          "cpu_budget_fraction": api_cpu_fraction,
                                          "cpu_budget_pause_requests": pause_requests,
                                          "cpu_budget_wait_timeouts": budget_timeouts,
                                          "refresh_deferrals": refresh_deferrals,
                                          "transport": "loopback HTTP, independent spawned server and load client",
                                          "client_processes": 1,
                                          "process_cpu_evidence": api_cpu_evidence}
                if api_min_cpu_fraction is not None:
                    report["api_pressure"].update({"adaptive_min_fraction": api_min_cpu_fraction,
                        "effective_fraction_bps": effective, "pressure_samples": samples,
                        "pressure_failures": failures, "budget_changes": changes})
                if policy is not None:
                    report["api_pressure"].update({"shared_samples": shared_samples,
                        "shared_failures": shared_failures, "max_observed_fraction_bps": max_fraction})
            if policy is not None:
                assert allocation_worker.is_alive()
                with allocation_counters.get_lock():
                    count, max_grants, max_capacity, healthy, pressured, unavailable_psi, *max_slots = list(allocation_counters)
                assert count > 0 and max_grants <= policy.total and max_capacity <= policy.total
                assert all(stats[4] > 0 for stats in external_budget_stats) and shared_samples > 0
                if synthetic_shared_pressure and seconds >= 25:
                    assert healthy > 0 and pressured > 0 and unavailable_psi > 0
                    assert max_capacity == policy.total and max_grants > policy.floors
                report["aggregate_cpu_allocation"] = {"policy_total_bps": policy.total,
                    "floor_sum_bps": policy.floors, "max_grant_sum_bps": max_grants,
                    "max_capacity_bps": max_capacity, "samples": count, "healthy_samples": healthy,
                    "pressured_samples": pressured, "unavailable_samples": unavailable_psi,
                    "max_grants_by_slot_bps": dict(zip(("fast", "cpu-heavy", "api"), max_slots)),
                    "synthetic_pressure": synthetic_shared_pressure}
            if independent_primary or continuation_admission or synchronous_backlog_batching:
                # Count alone cannot detect a duplicate replacing a missing tick.
                # Check exact per-key FIFO identities in the live consumer and
                # committed-prefix external reader *after* paced ingress ends.
                assert live_by_key == expected_by_key, "live per-key sequence mismatch"
                actual = defaultdict(list)
                if external_consumers:
                    from app.market_data.shared_index_external_replay import ExternalFeedReplayReader, ExternalReplayUnavailable
                    reader = ExternalFeedReplayReader(db, mailbox)
                    cursor = 0
                    deadline = monotonic() + 45
                    while cursor < expected:
                        if monotonic() >= deadline:
                            raise RuntimeError("exact durable sequence verification deadline exceeded")
                        try:
                            page = reader.page(after_sequence=cursor)
                        except ExternalReplayUnavailable:
                            sleep(.02)
                            continue
                        if not page.observations:
                            sleep(.02)
                            continue
                        for observation in page.observations:
                            actual[observation.record.instrument.value].append(identity(observation.record))
                        cursor = page.next_sequence
                else:
                    # Post-ingress read-only exact verification. No external
                    # replay workers or manifests ran during live delivery.
                    import sqlite3
                    durable_rows = []
                    for shard in Path(root).glob("journal_????_??_??.sqlite3"):
                        with sqlite3.connect(shard.as_uri() + "?mode=ro", uri=True) as reader:
                            durable_rows.extend(reader.execute(
                                "SELECT sequence, instrument, timestamp_ns, payload_json "
                                "FROM data_catalog WHERE source='shared-index-runner'"))
                    for sequence, instrument, stamp, encoded in sorted(durable_rows):
                        payload = json.loads(encoded)
                        actual[instrument].append((stamp, payload.get("provider_session_id"),
                            payload.get("provider_sequence_number"), payload.get("ltp"),
                            payload.get("oi"), payload.get("volume")))
                    assert journal.try_external_replay_manifest() is None
                    assert len(durable_rows) == expected
                    report["external_replay_enabled"] = False
                    report["durable_fifo_verification"] = "POST_INGRESS_READ_ONLY_SQLITE"
                assert actual == expected_by_key, "durable per-key sequence mismatch"
                report["exact_live_fifo_by_key"] = report["exact_durable_fifo_by_key"] = True
            # Audit every historical frame and ingress clock for durability and
            # completeness; materialization latency is diagnostic only and
            # must never gate the isolated live scanner release.
            history = {
                "latency_budget_ms": None,  # archival SQLite materialization is asynchronous
                "count": recorder.get("historical_materialization_count"),
                "ingress_timestamp_count": recorder.get("historical_materialization_ingress_timestamp_count"),
                "over_budget_count": recorder.get("historical_materialization_over_budget_count"),
                "invalid_clock_count": recorder.get("historical_materialization_clock_invalid_count"),
                "max_ns": recorder.get("historical_materialization_max_ns"),
                "measurement": "INGRESS_RECEIVE_WALL_TO_SQLITE_COMMIT",
            }
            report["historical_materialization"] = history
            slow = hub.snapshot()["consumers"]["blocked-reader"]
            report["blocked_consumer_fenced"] = slow["status"] == "FAILED"
            assert report["accepted"] == expected and report["rejected"] == 0
            assert report["blocked_consumer_fenced"]
            report["p99_budget_ms"] = p99_budget_ms
            report["lanes_latency_scope"] = "NORMALIZED_ENQUEUE_TO_DURABLE_STATE_PUBLICATION"
            report["latency_gate_scope"] = ("PRIMARY_RECEIVE_TO_CONSUMER_COMPLETION_STRICT_MAX"
                                             if independent_primary else "LEGACY_DURABLE_STATE_P99")
            primary_result = None
            if primary is not None:
                primary_result = primary_audit.qualify(
                    targets, p99_budget_ms, projection=primary.snapshot(),
                    consumer=hub.snapshot()["consumers"]["fast-reader"])
                report["primary_live_latency"] = primary_result
            # No recorder-process variant can accidentally fall back to
            # durable P99 gating. The gate independently requires the real
            # callback evidence AND all durable receipts for those profiles.
            violations = gate_profile_delivery(
                report["lanes"], p99_budget_ms, recorder_process=recorder_process,
                primary_audit=primary_result, recorder=recorder, expected=expected)
            history_ok = (
                type(history["count"]) is int and history["count"] == expected
                and type(history["ingress_timestamp_count"]) is int
                and history["ingress_timestamp_count"] == expected
                and type(history["over_budget_count"]) is int
                and 0 <= history["over_budget_count"] <= expected
                and type(history["invalid_clock_count"]) is int
                and history["invalid_clock_count"] == 0
                and type(history["max_ns"]) is int and history["max_ns"] >= 0
            )
            if not history_ok:
                violations.append("historical_materialization")
            if violations:
                report["result"] = "FAIL"
                report["latency_gate_violations"] = violations
                print("LATENCY_FAILURE_EVIDENCE=" + json.dumps(report, sort_keys=True), flush=True)
                raise AssertionError(report)
            return {**report, "result": "PASS"}
        finally:
            if external_stop is not None:
                external_stop.set()
            for child in external_workers:
                if child.pid is None:
                    continue
                child.join(5)
                if child.is_alive():
                    child.kill()
                    child.join(5)
            if publisher is not None:
                publisher.stop()
            release_slow.set()
            transport.stop()
            if primary is not None:
                primary.stop(timeout=2)
            hub.stop(drain=False)
            journal.close()


def run_lane_fault(rate: int, seconds: float, p99_budget_ms: float, *, recorder_process: bool = False) -> dict:
    """Qualify production admission profiles during old-handler retirement.

    Keep the fault before admission, the same paced load, and the full
    fsync-before-publication contract. The embedded production fallback uses
    bounded already-queued microbatches; testing only on_record() here would
    force one fsync round trip per key per callback, unlike that fallback.
    The isolated live-only profile additionally exercises the child recorder
    and continuation receipt path under the identical fault and latency gate.
    """
    with TemporaryDirectory(prefix="shared-core-lane-fault-") as root:
        db = str(Path(root) / "journal.sqlite3")
        journal_cls = SharedIndexObservationJournal
        extra = {}
        if recorder_process:
            from app.market_data.shared_index_recorder_process import SharedIndexRecorderProcess
            journal_cls = SharedIndexRecorderProcess
            extra["live_only"] = True
        profile = ("PRODUCTION_ISOLATED_LIVE_ONLY" if recorder_process
                   else "PRODUCTION_SYNCHRONOUS_BACKLOG")
        journal = journal_cls(
            db, queue_capacity=10000, batch_size=250, flush_seconds=.25,
            put_timeout_seconds=2, spool_path=db + ".spool",
            spool_max_bytes=1024 * 1024 * 1024,
            spool_checkpoint_interval_seconds=SharedIndexSpoolRecorder.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS,
            external_replay_enabled=False, **extra,
        )
        state = SharedIndexMarketDataState(
            admit=journal.admit_with_sequence,
            submit_admission=journal.submit_admission if recorder_process else None,
            submit_batch_admission=journal.submit_batch_admission if recorder_process else None,
            submit_sync_batch_admission=journal.submit_batch_admission if not recorder_process else None,
        )
        hub = SharedIndexConsumerHub()
        entered, release = Event(), Event()
        blocker = record("options", 0)
        delivered = defaultdict(int)
        latencies = defaultdict(list)
        rejected = defaultdict(int)
        errors = []
        producer_threads = []
        expected_by_key, live_by_key, durable_by_key = defaultdict(list), defaultdict(list), defaultdict(list)

        def identity(item):
            return (item.timestamp_ns, item.provider_session_id, item.provider_sequence_number,
                    item.ltp, item.oi, item.volume)

        def consume(item):
            live_by_key[item.instrument.value].append(identity(item))
            delivered[item.instrument_type.value] += 1

        hub.register("healthy-reader", consume, capacity=4096)

        def handle(_event):
            raise RuntimeError("lane-fault qualification must use the production batch handler")

        def handle_batch(events):
            if any(event.record is blocker for event in events):
                # The fault still occurs before durable admission, and the
                # same old worker holds the original key throughout.
                assert len(events) == 1 and events[0].record is blocker
                entered.set()
                if not release.wait(15):
                    raise RuntimeError("fault injection release timed out")
            admission = state.begin_batch(tuple(event.record for event in events))
            if not isinstance(admission, DeferredBatchAdmission):
                raise RuntimeError("unique lane-fault microbatch declined before admission")

            def resume_one(index, fence_reason):
                event = events[index]
                accepted = admission.resume_one(index, fence_reason)
                if fence_reason is not None:
                    # Retired receipt stays durable but must not publish live.
                    assert event.record is blocker and not accepted
                    assert fence_reason == "lane_recovering"
                    return False
                if not accepted:
                    raise RuntimeError("state rejected unique observation")
                hub.publish(event.record, journal_sequence=state.take_admission_sequence(event.record))
                if event.lane != "options":
                    latencies[event.lane].append((monotonic_ns() - event.enqueued_at_ns) / 1e6)
                return True

            return DeferredBatchAdmission(admission.ticket, admission.admitted, resume_one)

        # Production queue capacity; short watchdog threshold only for this
        # deterministic injected failure, not a market-data freshness policy.
        transport = SharedIndexEventTransport(
            handle, partition_counts=production_partition_counts(continuation_admission=recorder_process),
            keyed_dispatch=True, handler_stall_seconds=.05,
            continuation_limits=PRODUCTION_CONTINUATION_LIMITS if recorder_process else None,
            batch_handler=handle_batch if recorder_process else None,
            synchronous_batch_handler=handle_batch if not recorder_process else None,
            microbatch_limits=PRODUCTION_MICROBATCH_LIMITS,
        )
        journal.start()
        hub.start()
        transport.start()
        targets = {"spot": int(rate * seconds / 2), "futures": int(rate * seconds / 2)}
        expected = sum(targets.values())
        queued_fault_events = 32
        post_recovery = 64
        try:
            assert transport.enqueue(blocker)
            durable_by_key[blocker.instrument.value].append(identity(blocker))
            assert entered.wait(2)
            for i in range(1, queued_fault_events + 1):
                # Same instrument guarantees these events wait on the same
                # stalled key even though other option workers are alive.
                assert transport.enqueue(record("options", i * 48))
            assert wait_for(lambda: transport.snapshot()["lanes"]["options"]["status"] == "DEGRADED_HANDLER_STALL", 2)
            initial = transport.snapshot()["lanes"]
            start = monotonic() + .05
            pressure_before = host_pressure_evidence()

            def produce(lane, count):
                try:
                    for i in range(count):
                        remaining = start + i * seconds / count - monotonic()
                        if remaining > 0:
                            sleep(remaining)
                        item = record(lane, i)
                        if not transport.enqueue(item):
                            rejected[lane] += 1
                        else:
                            expected_by_key[item.instrument.value].append(identity(item))
                            durable_by_key[item.instrument.value].append(identity(item))
                except Exception as exc:
                    errors.append(str(exc))

            for lane, count in targets.items():
                producer = Thread(target=produce, args=(lane, count), daemon=True)
                producer.start()
                producer_threads.append(producer)
            assert transport.recover_lane("options", timeout=.02)["status"] == "PENDING_OLD_WORKERS"
            assert not transport.enqueue(record("options", 48 * (queued_fault_events + 1)))
            assert wait_for(lambda: delivered["index"] + delivered["future"] >= min(100, expected // 4), 3)
            during_block = delivered["index"] + delivered["future"]
            assert transport.recover_lane("options", timeout=.02)["status"] == "PENDING_OLD_WORKERS"
            assert transport.snapshot()["lanes"]["options"]["lane_generation"] == initial["options"]["lane_generation"]
            release.set()
            assert transport.recover_lane("options", timeout=2)["status"] == "RECOVERED"
            for i in range(post_recovery):
                item = record("options", 10_000 + i)
                assert transport.enqueue(item)
                expected_by_key[item.instrument.value].append(identity(item))
                durable_by_key[item.instrument.value].append(identity(item))
            for producer in producer_threads:
                producer.join(seconds + 5)
            assert not errors and not any(producer.is_alive() for producer in producer_threads), errors
            assert not sum(rejected.values()), rejected
            assert wait_for(lambda: delivered["index"] == targets["spot"] and delivered["future"] == targets["futures"])
            # The old generation's in-flight receipt must commit but not
            # publish. All 64 post-recovery observations must still arrive.
            assert wait_for(lambda: delivered["option"] == post_recovery)
            assert wait_for(lambda: journal.recorder_snapshot()["sqlite_committed"] == expected + post_recovery + 1)
            assert wait_for(lambda: all(
                lane["queue_depth"] == lane["in_flight"] == 0
                for lane in transport.snapshot()["lanes"].values()))
            assert live_by_key == expected_by_key, "lane-fault live FIFO identity mismatch"
            # Verify exact durable identities after ingress, without starting
            # any replay/recovery consumer. Count alone misses substitutions.
            import sqlite3
            durable_rows = []
            for shard in Path(root).glob("journal_????_??_??.sqlite3"):
                with closing(sqlite3.connect(shard.as_uri() + "?mode=ro", uri=True)) as reader:
                    durable_rows.extend(reader.execute(
                        "SELECT sequence, instrument, timestamp_ns, payload_json "
                        "FROM data_catalog WHERE source='shared-index-runner'"))
            actual = defaultdict(list)
            for sequence, instrument, stamp, encoded in sorted(durable_rows):
                payload = json.loads(encoded)
                actual[instrument].append((stamp, payload.get("provider_session_id"),
                    payload.get("provider_sequence_number"), payload.get("ltp"),
                    payload.get("oi"), payload.get("volume")))
            assert len(durable_rows) == expected + post_recovery + 1
            assert actual == durable_by_key, "lane-fault durable FIFO identity mismatch"
            assert journal.try_external_replay_manifest() is None
            lanes = transport.snapshot()["lanes"]
            assert lanes["options"]["recovery_completed"] == 1
            assert lanes["options"]["lane_generation"] == initial["options"]["lane_generation"] + 1
            # 32 intentionally discarded pending callbacks, one fenced
            # enqueue, and the one durable-but-not-live retired receipt.
            assert lanes["options"]["recovery_rejected"] == 1
            assert lanes["options"]["recovery_discarded"] == queued_fault_events + 1
            assert lanes["options"]["local_delivery_loss_events"] == queued_fault_events + 2
            assert state.snapshot()["journaled_not_live_published_by_reason"]["lane_recovering"] == 1
            assert all(lanes[lane]["microbatch_events"] == targets[lane]
                       and lanes[lane]["deferred_admissions"] == (targets[lane] if recorder_process else 0)
                       and lanes[lane]["deferred_resumed"] == (targets[lane] if recorder_process else 0)
                       and lanes[lane]["microbatch_max_size"] <= PRODUCTION_MICROBATCH_LIMITS[lane]
                       for lane in targets), lanes
            assert all(lanes[lane]["status"] == "RUNNING" and
                       lanes[lane]["lane_generation"] == initial[lane]["lane_generation"] and
                       lanes[lane]["local_delivery_loss_events"] == 0
                       for lane in targets), lanes
            assert all(len(latencies[lane]) == targets[lane] for lane in targets)
            healthy_p99 = {lane: percentile(latencies[lane], .99) for lane in targets}
            if any(value > p99_budget_ms for value in healthy_p99.values()):
                # A lane-local failure does not explain correlated healthy-lane
                # tail latency. Preserve the hard gate and emit bounded recorder
                # and host evidence for the exact failing run.
                recorder = journal.recorder_snapshot()
                evidence = {
                    "result": "FAIL", "scenario": "STALLED_OPTIONS_LANE_RECOVERY",
                    "healthy_p99_ms": healthy_p99, "p99_budget_ms": p99_budget_ms,
                    "healthy_expected": expected, "healthy_delivered": expected,
                    "admission_profile": profile,
                    "exact_live_fifo_by_key": True, "exact_durable_fifo_by_key": True,
                    "retired_receipt_durable_not_live": 1,
                    "durable_committed": recorder.get("sqlite_committed"),
                    "recorder_io": {key: recorder.get(key) for key in (
                        "append_fsync_count", "append_fsync_max_ns", "append_ack_max_ns",
                        "max_spool_append_batch_size", "sqlite_commit_max_ns", "checkpoint_sync_max_ns")},
                    "physical_fsync_evidence": {key: recorder["spool"].get(key, 0) for key in (
                        "fsync_count", "fsync_max_ns", "fsync_over_25ms_count",
                        "fsync_over_100ms_count", "fsync_over_250ms_count", "fsync_over_500ms_count")},
                    "healthy_lanes": {lane: {key: lanes[lane].get(key) for key in (
                        "status", "lane_generation", "local_delivery_loss_events",
                        "queue_high_watermark", "max_queue_lag_ns", "microbatch_events",
                        "microbatch_multi_claims", "microbatch_max_size")} for lane in targets},
                    "host_pressure": {"scope": "LINUX_HOST_WIDE_NOT_CAUSAL_ATTRIBUTION",
                                      "before": pressure_before, "after": host_pressure_evidence()},
                }
                print("LANE_FAULT_LATENCY_FAILURE_EVIDENCE=" + json.dumps(evidence, sort_keys=True), flush=True)
                raise AssertionError(healthy_p99)
            return {
                "result": "PASS", "scenario": "STALLED_OPTIONS_LANE_RECOVERY",
                "healthy_tick_rate": rate, "duration_seconds": seconds,
                "healthy_expected": expected, "healthy_delivered": expected,
                "healthy_events_delivered_while_options_blocked": during_block,
                "healthy_rejected": sum(rejected.values()), "healthy_p99_ms": healthy_p99,
                "healthy_lane_generations_unchanged": True,
                "options_local_loss_explicit": lanes["options"]["local_delivery_loss_events"],
                "options_post_recovery_delivered": post_recovery,
                "durable_committed_total": expected + post_recovery + 1,
                "no_overlapping_worker_generation": True,
                "admission_profile": profile,
                "exact_live_fifo_by_key": True, "exact_durable_fifo_by_key": True,
                "retired_receipt_durable_not_live": 1,
                "append_fsync_count": journal.recorder_snapshot()["append_fsync_count"],
                "healthy_microbatch_max_size": {lane: lanes[lane]["microbatch_max_size"] for lane in targets},
            }
        finally:
            release.set()
            for producer in producer_threads:
                producer.join(seconds + 5)
            transport.stop()
            hub.stop(drain=False)
            journal.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--rate", type=int, default=1000)
    parser.add_argument("--seconds", type=float, default=4.0)
    parser.add_argument("--p99-budget-ms", type=float, default=500.0)
    parser.add_argument("--lane-fault", action="store_true", help="exercise lane-local recovery under healthy paced load")
    parser.add_argument("--external-consumers", action="store_true", help="run two independent durable replay processes during ingress")
    parser.add_argument("--api-pressure", action="store_true", help="drive the independent read-only API process under paced ingress")
    parser.add_argument("--checkpoint-delay-ms", type=float, default=0.0, help="benchmark-only artificial delay before real checkpoint fsync")
    parser.add_argument("--external-cpu-fraction", type=float, default=None, help="optional cooperative CPU budget per external worker")
    parser.add_argument("--api-cpu-fraction", type=float, default=None, help="optional read-only API process CPU budget")
    parser.add_argument("--external-min-cpu-fraction", type=float, default=None, help="opt-in external worker adaptive floor")
    parser.add_argument("--api-min-cpu-fraction", type=float, default=None, help="opt-in API adaptive floor")
    parser.add_argument("--recorder-process", action="store_true", help="use the exclusive spawned recorder owner")
    parser.add_argument("--continuation-admission", action="store_true", help="nonblocking receipt handoff with bounded retained keys")
    parser.add_argument("--microbatch-admission", action="store_true", help="bounded ordered same-key durable groups")
    parser.add_argument("--segmented-spool", action="store_true", help="qualify immutable sealed segment reclamation")
    parser.add_argument("--coarse-source-time", action="store_true", help="qualify equal exchange timestamps and derivative provider sequences")
    parser.add_argument("--aggregate-cpu-bps", type=int, default=None,
                        help="opt-in aggregate cooperative background CPU cap (basis points of one core)")
    parser.add_argument("--synthetic-shared-pressure", action="store_true",
                        help="benchmark-only deterministic healthy/high/missing pressure transitions")
    parser.add_argument("--cpu-cores", type=int, default=None,
                        help="constrain this benchmark and its spawned processes to N available Linux CPUs")
    args = parser.parse_args()
    if args.cpu_cores is not None:
        if not hasattr(os, "sched_getaffinity") or not hasattr(os, "sched_setaffinity"):
            parser.error("CPU affinity qualification requires Linux affinity support")
        available = sorted(os.sched_getaffinity(0))
        if not 1 <= args.cpu_cores <= len(available):
            parser.error("requested CPU affinity exceeds available CPUs")
        os.sched_setaffinity(0, set(available[:args.cpu_cores]))
    if args.rate < 100 or args.seconds < 1 or args.p99_budget_ms <= 0:
        parser.error("rate >=100, seconds >=1 and a positive latency budget required")
    if args.lane_fault and args.seconds < 2:
        parser.error("lane-fault test requires at least 2 seconds")
    if args.segmented_spool and not args.microbatch_admission:
        parser.error("segmented spool requires --microbatch-admission")
    if args.coarse_source_time and not args.microbatch_admission:
        parser.error("coarse source-time requires --microbatch-admission")
    if args.microbatch_admission and not args.continuation_admission:
        parser.error("microbatch admission requires --continuation-admission")
    if args.continuation_admission and not (args.external_consumers or args.recorder_process):
        parser.error("continuation qualification requires --external-consumers or --recorder-process")
    if args.lane_fault and (args.recorder_process or args.continuation_admission or args.microbatch_admission or args.external_consumers or args.api_pressure or args.checkpoint_delay_ms or args.external_cpu_fraction is not None or args.api_cpu_fraction is not None or args.external_min_cpu_fraction is not None or args.api_min_cpu_fraction is not None or args.aggregate_cpu_bps is not None or args.synthetic_shared_pressure):
        parser.error("select one fault/stress mode")
    if os.environ.get("GITHUB_ACTIONS") == "true":
        print("RUNNER_SETUP_IO=" + json.dumps(settle_runner_setup(), sort_keys=True), flush=True)
    if args.lane_fault:
        # Preserve the full workload and 500ms qualification in both real
        # admission profiles. No retries, no best-of selection, either failure
        # fails the entire job. Emit completed evidence before the next run.
        fallback = run_lane_fault(args.rate, args.seconds, args.p99_budget_ms)
        print("LANE_FAULT_PROFILE_EVIDENCE=" + json.dumps(fallback, sort_keys=True), flush=True)
        isolated = run_lane_fault(args.rate, args.seconds, args.p99_budget_ms, recorder_process=True)
        result = {**fallback, "isolated_live_only": isolated}
    else:
        result = run(args.rate, args.seconds, args.p99_budget_ms, external_consumers=args.external_consumers, api_pressure=args.api_pressure, checkpoint_delay_ms=args.checkpoint_delay_ms, external_cpu_fraction=args.external_cpu_fraction, api_cpu_fraction=args.api_cpu_fraction, external_min_cpu_fraction=args.external_min_cpu_fraction, api_min_cpu_fraction=args.api_min_cpu_fraction, recorder_process=args.recorder_process, continuation_admission=args.continuation_admission, microbatch_admission=args.microbatch_admission, coarse_source_time=args.coarse_source_time, segmented_spool=args.segmented_spool, aggregate_cpu_bps=args.aggregate_cpu_bps, synthetic_shared_pressure=args.synthetic_shared_pressure)
    print(json.dumps(result, sort_keys=True))


