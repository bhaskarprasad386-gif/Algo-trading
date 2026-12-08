"""Paced synthetic 52-instrument load using production queue/spool defaults.

Measures normalized enqueue -> durable live-state publication, not broker
network latency. A deliberately blocked consumer must not affect fast consumers
or cause rejected/dropped market-data observations.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import ExitStack
from dataclasses import replace
import json
import multiprocessing
import os
from math import isfinite
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic, monotonic_ns, sleep, time_ns

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub
from app.market_data.shared_index_event_transport import SharedIndexEventTransport, LANES, PRODUCTION_PARTITION_COUNTS, PRODUCTION_CONTINUATION_LIMITS, PRODUCTION_MICROBATCH_LIMITS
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


class _BenchmarkProjection:
    def capture_process_export(self):
        return {
            "enabled": False, "initial_option_bootstrap_done": False, "run_generation": 0,
            "durable_admission_failed": False, "records": (), "descriptors": (),
            "lanes": {lane: {"status": "STOPPED", "generation": 0, "local_loss_events": 0}
                      for lane in LANES},
        }


class _LiveBenchmarkProjection:
    """Use the actual latest-state roster; no synthetic history copies."""
    def __init__(self, state, transport):
        from app.market_data.registry import InstrumentDescriptor
        self.state, self.transport = state, transport
        roster = [record(lane, i) for lane, count in (("spot", 2), ("futures", 2), ("options", 48))
                  for i in range(count)]
        self.descriptors = tuple(InstrumentDescriptor(
            key=r.instrument, symbol=r.symbol, instrument_type=r.instrument_type.value,
            exchange=r.instrument.exchange, segment=r.instrument.segment,
            expiry=r.expiry, strike=r.strike, option_type=r.option_type.value if r.option_type else None,
            underlying=r.underlying,
            expiry_type=("WEEKLY" if r.underlying == "NIFTY" else "MONTHLY") if r.option_type else None,
        ) for r in roster)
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


def _api_pressure_worker(mailbox, ready, stop, counters, cpu_fraction, min_cpu_fraction, allocation_dir=None, policy=None):
    import asyncio
    import httpx
    from app.market_data.external_projection_api import create_app

    async def exercise(shared_client):
        app = create_app(mailbox, cpu_budget_fraction=cpu_fraction, adaptive_min_cpu_fraction=min_cpu_fraction,
                         shared_cpu_client=shared_client)
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://local") as client:
                async def poll():
                    while not stop.is_set():
                        response = await client.get("/api/v1/market-data/external/latest")
                        if response.status_code == 200:
                            data = response.json()
                            assert data["live_orders"] == "OFF"
                            with counters.get_lock():
                                counters[0] += 1
                                counters[1] += int(len(data["records"]) == 52)
                            ready.set()
                        elif response.status_code == 503:
                            with counters.get_lock():
                                counters[2] += 1
                        else:
                            raise RuntimeError(f"unexpected API response {response.status_code}")
                        await asyncio.sleep(.005)

                async def health():
                    while not stop.is_set():
                        response = await client.get("/health/live")
                        assert response.status_code == 200
                        with counters.get_lock():
                            counters[3] += 1
                            pacing = app.state.projection_cpu_budget
                            if pacing is not None:
                                sample = pacing.snapshot()
                                counters[4] = sample["pause_requests"]
                                counters[5] = sample["wait_timeouts"]
                                counters[6] = round(sample["fraction_of_one_core"] * 10000)
                                counters[7] = sample["pressure_samples"]
                                counters[8] = sample["pressure_failures"]
                                counters[9] = sample["budget_changes"]
                                counters[10] = sample["refresh_deferrals"]
                                if shared_client is not None:
                                    counters[11] = sample["shared_samples"]
                                    counters[12] = sample["shared_failures"]
                                    counters[13] = max(counters[13], counters[6])
                        await asyncio.sleep(.05)

                await asyncio.gather(*(poll() for _ in range(8)), health())

    with ExitStack() as stack:
        shared_client = None
        if policy is not None:
            from app.core.shared_cpu_budget import SharedCPUClient
            shared_client = stack.enter_context(SharedCPUClient(allocation_dir, policy, "api"))
        asyncio.run(exercise(shared_client))


def _external_worker(db, mailbox, checkpoint_dir, name, ready, stop, progress, heavy, cpu_fraction, budget_pauses, min_cpu_fraction, budget_stats, allocation_dir=None, policy=None):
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
    if continuation_admission and not recorder_process:
        raise ValueError("continuation admission requires isolated recorder")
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
            if not external_consumers:
                raise ValueError("process recorder requires external replay consumers")
            from app.market_data.shared_index_recorder_process import SharedIndexRecorderProcess
            journal_cls = SharedIndexRecorderProcess
            extra["checkpoint_delay_ms"] = checkpoint_delay_ms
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
        state = SharedIndexMarketDataState(admit=journal.admit_with_sequence,
                                          submit_admission=journal.submit_admission if continuation_admission else None,
                                          submit_batch_admission=journal.submit_batch_admission if microbatch_admission else None)
        latencies = defaultdict(list)
        dispatch_latencies = defaultdict(list)
        handler_latencies = defaultdict(list)
        rejected = defaultdict(int)
        accepted = defaultdict(int)
        fast = []
        expected_by_key, live_by_key = defaultdict(list), defaultdict(list)
        def identity(item):
            return (item.timestamp_ns, item.provider_session_id, item.provider_sequence_number,
                    item.ltp, item.oi, item.volume)
        def fast_consume(item):
            if continuation_admission:
                live_by_key[item.instrument.value].append(identity(item))
            fast.append(item.timestamp_ns)
        release_slow = Event()
        hub = SharedIndexConsumerHub()
        hub.register("fast-reader", fast_consume, capacity=2048)
        hub.register("blocked-reader", lambda _item: release_slow.wait(30), capacity=16)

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
            hub.publish(event.record, journal_sequence=state.take_admission_sequence(event.record))
            ended_ns = monotonic_ns()
            latencies[event.lane].append((ended_ns - event.enqueued_at_ns) / 1e6)
            dispatch_latencies[event.lane].append((started_ns - event.enqueued_at_ns) / 1e6)
            handler_latencies[event.lane].append((ended_ns - started_ns) / 1e6)
            return True

        transport = SharedIndexEventTransport(
            handle, partition_counts=PRODUCTION_PARTITION_COUNTS, keyed_dispatch=True,
            continuation_limits=PRODUCTION_CONTINUATION_LIMITS if continuation_admission else None,
            batch_handler=handle_batch if microbatch_admission else None,
            microbatch_limits=PRODUCTION_MICROBATCH_LIMITS if microbatch_admission else None)
        journal.start()
        hub.start()
        transport.start()
        start = monotonic() + .1
        producer_errors = []
        targets = {lane: int(rate * fraction * seconds)
                   for lane, fraction in (("spot", .05), ("futures", .10), ("options", .85))}
        expected = sum(targets.values())

        def produce(lane, count):
            try:
                for i in range(count):
                    remaining = start + i * seconds / count - monotonic()
                    if remaining > 0:
                        sleep(remaining)
                    tick = record(lane, i)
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
                    if continuation_admission:
                        expected_by_key[tick.instrument.value].append(identity(tick))
                    if transport.enqueue(tick):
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
        api_worker = None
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
                    api_counters = ctx.Array("q", 14)
                    api_worker = ctx.Process(target=_api_pressure_worker,
                                             args=(mailbox, api_ready, external_stop, api_counters, api_cpu_fraction, api_min_cpu_fraction, allocation_dir, policy))
                    external_workers.append(api_worker)
                    api_worker.start()
                    if not api_ready.wait(30):
                        raise RuntimeError("projection API pressure worker did not start")
                start = monotonic() + .1
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(seconds + 5)
            if any(thread.is_alive() for thread in threads) or producer_errors:
                raise RuntimeError(f"paced producer failed: {producer_errors}")
            if not wait_for(lambda: state.snapshot()["accepted_ticks"] == expected):
                lane_info = transport.snapshot()["lanes"]
                diagnostics = {lane: {k: v for k, v in info.items() if k != "partitions"}
                               for lane, info in lane_info.items()}
                raise RuntimeError(f"live state incomplete: accepted={accepted}, rejected={rejected}, "
                                   f"state_ticks={state.snapshot()['accepted_ticks']}, "
                                   f"recorder={journal.recorder_snapshot()}, lanes={diagnostics}")
            if not wait_for(lambda: len(fast) == expected):
                raise RuntimeError("healthy consumer did not receive every live event")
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
                    f"lane_p99_ms={dict((lane, percentile(values, .99)) for lane, values in latencies.items())}, "
                    f"recorder={journal.recorder_snapshot()}"
                )
            if continuation_admission:
                if not wait_for(lambda: all(info["in_flight"] == 0 for info in transport.snapshot()["lanes"].values())):
                    raise RuntimeError("continuation ownership did not drain")
            lanes = transport.snapshot()["lanes"]
            if continuation_admission:
                for lane, info in lanes.items():
                    assert info["deferred_admissions"] == info["deferred_resumed"] == accepted[lane], info
                    assert info["deferred_in_flight"] == info["deferred_fenced"] == 0, info
                    assert info["deferred_highwater"] <= info["active_event_capacity"], info
                    if microbatch_admission:
                        assert info["microbatch_events"] == accepted[lane], info
                        assert info["microbatch_max_size"] <= PRODUCTION_MICROBATCH_LIMITS[lane], info
            recorder = journal.recorder_snapshot()
            report = {
                "tick_rate": rate, "duration_seconds": seconds, "expected": expected,
                "cpu_affinity_count": len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else None,
                "accepted": sum(accepted.values()), "rejected": sum(rejected.values()),
                "healthy_consumer_delivered": len(fast), "durable_committed": expected,
                "checkpoint_delay_ms": checkpoint_delay_ms,
                "recorder_process": recorder_process,
                "continuation_admission": continuation_admission,
                "microbatch_admission": microbatch_admission,
                "coarse_source_time": coarse_source_time,
                "segmented_spool": segmented_spool,
                "recorder_process_pid": recorder.get("process_pid"),
                "recorder_ipc": {key: value for key, value in recorder.items() if key.startswith("ipc_")},
                "recorder_io": {
                    "commit_batches": recorder["batches"],
                    "checkpoint_writes": recorder["checkpoint_writes"],
                    "checkpoint_dirty_frames": recorder["checkpoint_dirty_frames"],
                    "checkpoint_lag_bytes": recorder["checkpoint_lag_bytes"],
                    "sqlite_pending_bytes": recorder["sqlite_pending_bytes"],
                    "checkpoint_interval_seconds": recorder["checkpoint_interval_seconds"],
                    "max_commit_batch": recorder["max_batch_size"],
                    "coalesced_frames": recorder["commit_coalesced_frames"],
                    "append_fsyncs": recorder["append_fsync_count"],
                    "replay_read_pages": recorder["replay_pages_read"],
                    "replay_read_max_ms": round(recorder["replay_read_max_ns"] / 1e6, 3),
                    "replay_isolation": recorder["spool"]["replay_isolation"],
                    "identity_reservations": recorder["identity_reservation_count"],
                    "identity_block_size": recorder["receive_identity_block_size"],
                    "append_fsync_max_ms": round(recorder["append_fsync_max_ns"] / 1e6, 3),
                    "append_ack_max_ms": round(recorder["append_ack_max_ns"] / 1e6, 3),
                    "append_execution": recorder.get("append_execution"),
                    "sqlite_commit_max_ms": round(recorder["sqlite_commit_max_ns"] / 1e6, 3),
                    "checkpoint_sync_max_ms": round(recorder["checkpoint_sync_max_ns"] / 1e6, 3),
                    "identity_reservation_max_ms": round(recorder["identity_reservation_max_ns"] / 1e6, 3),
                    "segment_reclaims": recorder.get("spool_segment_reclaims", 0),
                    "spool_bytes_reclaimed": recorder.get("spool_bytes_reclaimed", 0),
                    "status_sample_max_ms": round(recorder.get("status_sample_max_ns", 0) / 1e6, 3),
                    "append_queue_wait_max_ms": round(recorder["append_queue_wait_max_ns"] / 1e6, 3),
                    "spool_phases": {key: value for key, value in recorder["spool"].items()
                                     if key.endswith(("_ns", "_count")) or key.startswith(("segment", "logical_", "stored_", "pinned_"))},
                },
                "lanes": {lane: {
                    "status": info["status"],
                    "queue_highwater": info["queue_high_watermark"],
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
                    "p95_ms": percentile(latencies[lane], .95),
                    "p99_ms": percentile(latencies[lane], .99),
                    "dispatch_p99_ms": percentile(dispatch_latencies[lane], .99),
                    "handler_p99_ms": percentile(handler_latencies[lane], .99),
                    "max_ms": percentile(latencies[lane], 1),
                } for lane, info in lanes.items()},
            }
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
                assert api_worker.is_alive()
                with api_counters.get_lock():
                    served, full_roster, unavailable, live, pause_requests, budget_timeouts, effective, samples, failures, changes, refresh_deferrals, shared_samples, shared_failures, max_fraction = list(api_counters)
                assert served >= max(20, int(seconds*50)), "insufficient API pressure"
                report["api_pressure"] = {"processes": 1, "successful_requests": served,
                                          "complete_roster_responses": full_roster,
                                          "unavailable_responses": unavailable, "liveness_success": live,
                                          "cpu_budget_fraction": api_cpu_fraction,
                                          "cpu_budget_pause_requests": pause_requests,
                                          "cpu_budget_wait_timeouts": budget_timeouts,
                                          "refresh_deferrals": refresh_deferrals,
                                          "transport": "in-process ASGI inside independent spawned process"}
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
            if continuation_admission:
                # Count alone cannot detect a duplicate replacing a missing tick.
                # Check exact per-key FIFO identities in the live consumer and
                # committed-prefix external reader *after* paced ingress ends.
                assert live_by_key == expected_by_key, "live per-key sequence mismatch"
                from app.market_data.shared_index_external_replay import ExternalFeedReplayReader, ExternalReplayUnavailable
                reader = ExternalFeedReplayReader(db, mailbox)
                actual = defaultdict(list)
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
                assert actual == expected_by_key, "durable per-key sequence mismatch"
                report["exact_live_fifo_by_key"] = report["exact_durable_fifo_by_key"] = True
            slow = hub.snapshot()["consumers"]["blocked-reader"]
            report["blocked_consumer_fenced"] = slow["status"] == "FAILED"
            assert report["accepted"] == expected and report["rejected"] == 0
            assert report["blocked_consumer_fenced"]
            assert all(info["status"] == "RUNNING" and info["p99_ms"] <= p99_budget_ms
                       for info in report["lanes"].values()), report
            return {**report, "result": "PASS", "p99_budget_ms": p99_budget_ms}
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
            hub.stop(drain=False)
            journal.close()


def run_lane_fault(rate: int, seconds: float, p99_budget_ms: float) -> dict:
    """Prove healthy-lane durable delivery during old-handler retirement."""
    with TemporaryDirectory(prefix="shared-core-lane-fault-") as root:
        db = str(Path(root) / "journal.sqlite3")
        journal = SharedIndexObservationJournal(
            db, queue_capacity=10000, batch_size=250, flush_seconds=.25,
            put_timeout_seconds=2, spool_path=db + ".spool",
            spool_max_bytes=1024 * 1024 * 1024,
            spool_checkpoint_interval_seconds=SharedIndexSpoolRecorder.PRODUCTION_CHECKPOINT_INTERVAL_SECONDS,
        )
        state = SharedIndexMarketDataState(admit=journal.admit_with_sequence)
        hub = SharedIndexConsumerHub()
        entered, release = Event(), Event()
        blocker = record("options", 0)
        delivered = defaultdict(int)
        latencies = defaultdict(list)
        rejected = defaultdict(int)
        errors = []
        producer_threads = []
        hub.register("healthy-reader", lambda item: delivered.__setitem__(
            item.instrument_type.value, delivered[item.instrument_type.value] + 1
        ), capacity=4096)

        def handle(event):
            if event.record is blocker:
                entered.set()
                if not release.wait(15):
                    raise RuntimeError("fault injection release timed out")
            if not state.on_record(event.record):
                raise RuntimeError("state rejected unique observation")
            hub.publish(event.record, journal_sequence=state.take_admission_sequence(event.record))
            if event.lane != "options":
                latencies[event.lane].append((monotonic_ns() - event.enqueued_at_ns) / 1e6)
            return True

        # Production queue capacity; short watchdog threshold only for this
        # deterministic injected failure, not a market-data freshness policy.
        transport = SharedIndexEventTransport(handle, partition_counts=PRODUCTION_PARTITION_COUNTS, keyed_dispatch=True, handler_stall_seconds=.05)
        journal.start()
        hub.start()
        transport.start()
        targets = {"spot": int(rate * seconds / 2), "futures": int(rate * seconds / 2)}
        expected = sum(targets.values())
        queued_fault_events = 32
        post_recovery = 64
        try:
            assert transport.enqueue(blocker)
            assert entered.wait(2)
            for i in range(1, queued_fault_events + 1):
                # Same instrument guarantees these events wait on the same
                # stalled key even though other option workers are alive.
                assert transport.enqueue(record("options", i * 48))
            assert wait_for(lambda: transport.snapshot()["lanes"]["options"]["status"] == "DEGRADED_HANDLER_STALL", 2)
            initial = transport.snapshot()["lanes"]
            start = monotonic() + .05

            def produce(lane, count):
                try:
                    for i in range(count):
                        remaining = start + i * seconds / count - monotonic()
                        if remaining > 0:
                            sleep(remaining)
                        if not transport.enqueue(record(lane, i)):
                            rejected[lane] += 1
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
                assert transport.enqueue(record("options", 10_000 + i))
            for producer in producer_threads:
                producer.join(seconds + 5)
            assert not errors and not any(producer.is_alive() for producer in producer_threads), errors
            assert not sum(rejected.values()), rejected
            assert wait_for(lambda: delivered["index"] == targets["spot"] and delivered["future"] == targets["futures"])
            assert wait_for(lambda: delivered["option"] == post_recovery + 1)
            assert wait_for(lambda: journal.recorder_snapshot()["sqlite_committed"] == expected + post_recovery + 1)
            lanes = transport.snapshot()["lanes"]
            assert lanes["options"]["recovery_completed"] == 1
            assert lanes["options"]["lane_generation"] == initial["options"]["lane_generation"] + 1
            assert lanes["options"]["local_delivery_loss_events"] == queued_fault_events + 1
            assert all(lanes[lane]["status"] == "RUNNING" and
                       lanes[lane]["lane_generation"] == initial[lane]["lane_generation"] and
                       lanes[lane]["local_delivery_loss_events"] == 0
                       for lane in targets), lanes
            healthy_p99 = {lane: percentile(latencies[lane], .99) for lane in targets}
            assert all(value <= p99_budget_ms for value in healthy_p99.values()), healthy_p99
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
    parser.add_argument("--p99-budget-ms", type=float, default=250.0)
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
    if args.continuation_admission and not args.recorder_process:
        parser.error("continuation admission requires --recorder-process")
    if args.lane_fault and (args.recorder_process or args.external_consumers or args.api_pressure or args.checkpoint_delay_ms or args.external_cpu_fraction is not None or args.api_cpu_fraction is not None or args.external_min_cpu_fraction is not None or args.api_min_cpu_fraction is not None or args.aggregate_cpu_bps is not None or args.synthetic_shared_pressure):
        parser.error("select one fault/stress mode")
    result = (run_lane_fault(args.rate, args.seconds, args.p99_budget_ms) if args.lane_fault
              else run(args.rate, args.seconds, args.p99_budget_ms, external_consumers=args.external_consumers, api_pressure=args.api_pressure, checkpoint_delay_ms=args.checkpoint_delay_ms, external_cpu_fraction=args.external_cpu_fraction, api_cpu_fraction=args.api_cpu_fraction, external_min_cpu_fraction=args.external_min_cpu_fraction, api_min_cpu_fraction=args.api_min_cpu_fraction, recorder_process=args.recorder_process, continuation_admission=args.continuation_admission, microbatch_admission=args.microbatch_admission, coarse_source_time=args.coarse_source_time, segmented_spool=args.segmented_spool, aggregate_cpu_bps=args.aggregate_cpu_bps, synthetic_shared_pressure=args.synthetic_shared_pressure))
    print(json.dumps(result, sort_keys=True))
