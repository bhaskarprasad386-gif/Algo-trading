# PR #872 — Batch 0: Deep Audit and Baseline Freeze

**Status:** Source audit and baseline contract documented. Target-VPS baseline capture is BLOCKED/PENDING until read-only runtime evidence is supplied and reviewed. Batch 0 is not declared closed.

## 1. Scope and safety boundary

This is audit and measurement-contract work only. It does not change broker ownership, subscriptions, callback behavior, journal semantics, scanner formulas, thresholds, expiry selection, strike coverage, quote eligibility, freshness policy or cadence. It does not connect analytics to Shared Runner, IV runtime, scanner locks, critical database pools, order routing or application startup. It does not install/start analytics, change VPS services, merge, deploy or restart production.

Shared Runner remains the sole broker socket/subscription owner. Under resource pressure, analytics must be throttled, rejected or stopped before feed/scanner work is delayed.

## 2. Frozen invariants

| Area | Locked contract |
|---|---|
| Broker ownership | Shared Runner is the only broker socket and subscription owner |
| NIFTY | Latest eligible Weekly expiry; ATM ±6 strikes = 13 strikes / 26 CE-PE contracts |
| BANKNIFTY | Latest eligible Monthly expiry; ATM ±5 strikes = 11 strikes / 22 CE-PE contracts |
| Strategy | Existing IV Skew Flip formulas, thresholds, confluence and signal conditions unchanged |
| Quote rules | Existing source/quote eligibility, timestamp interpretation, history and freshness policy unchanged |
| Sampling | Existing one-second sampler unchanged |
| Evaluation | Existing 60-second evaluation cadence unchanged |
| Late observations | Preserve late broker observations in history/diagnostics; no silent deletion or new strategy time gates |
| Trading | No order placement; live trading remains OFF |
| Retired runners | Box Spread and other retired live runners remain OFF |

Any change to these invariants requires explicit owner approval. Do not solve contention by narrowing coverage, weakening history, changing signal rules or skipping scanner cycles.

## 3. End-to-end ownership map

1. Angel One SmartAPI socket and generation-aware callback.
2. Existing per-shard bounded callback adapter.
3. Common WebSocket routing, token/exchange validation and canonical normalization.
4. Shared Runner three logical registrations: spot, options and futures.
5. Runner callback lease and generation checks.
6. Shared live-state preflight and observation-journal admission.
7. Journal admission queue/writer, arrival-sequence coordination and process lock.
8. Daily-shard SQLite/WAL transaction and replay identity.
9. Live state/history/cache mutation and ordered observer/publication.
10. IV read-only spot/options/futures adapters.
11. One-second IV sampler.
12. IV runtime refresh and existing 60-second strategy evaluation.
13. Persistence, Telegram outbox/notification and Page Push/UI publication.

### Existing physical lanes

| Socket group | Instrument ownership |
|---|---|
| mode=3, shard=0 | NIFTY spot + NIFTY Weekly options |
| mode=3, shard=1 | BANKNIFTY spot + BANKNIFTY Monthly options |
| mode=3, shard=2 | NIFTY + BANKNIFTY index futures |

No analytics consumer may create another broker owner, duplicate subscription roster or bypass Shared Runner.

## 4. Synchronization and blocking boundaries

- Per-shard callback adapter: bounded FIFO worker and generation fencing.
- Common WebSocket manager: manager/reconciliation locks and socket-generation state.
- Runner lifecycle: lifecycle lock, in-flight callback lease and OFF-generation drain.
- Shared state: state lock and ordered observer condition/tickets.
- Journal: bounded admission queue, one writer, acknowledgement wait and write-mode locks.
- Sequence allocation: process-shared file lock and allocator transaction.
- Repository/catalog: serialized SQLite write path and daily-shard transaction.
- IV sampler: sampler-cycle/state synchronization plus history restore/persist/prune dependencies.
- IV runtime: refresh/evaluation scheduling and existing 60-second gate.
- Notifications/UI: separate outbox and Page Push publication/consumer recovery paths.

Thread separation and bounded queues alone do not prove end-to-end latency isolation. Runtime wait/hold distributions must be measured on the target host.

## 5. Risk register and ownership

| ID | Finding | Evidence | Follow-up |
|---|---|---|---|
| R1 | Normalized lanes converge on shared state and durable journal | Source audit | Batch 2/3: define acceptance/admission semantics |
| R2 | Callback-visible journal admission waits for durable acknowledgement | Source audit | Measure caller-visible wait; preserve reconciliation |
| R3 | Sequence allocator has process-shared serialization | Source audit | Measure lock wait/hold and allocator/write phases |
| R4 | Queue depth may exclude writer in-flight batch | Source audit | Define queued, in-flight and total-outstanding counts |
| R5 | WAL synchronous policy does not prove strongest power-loss durability | Source audit | Batch 3: choose failure model and test crash/disk/I/O cases |
| R6 | Journal admission and live-state acceptance are distinct; rotation/duplicate/capacity races can separate them | Source audit | Batch 2: explicit journaled-but-not-live counters and race tests |
| R7 | Sampler persistence/restore/prune and shared DB checkout can delay a cycle | Source audit | Measure sampler phases and DB checkout/queue latency |
| R8 | Configured 60-second cadence does not guarantee evaluation starts/finishes on time | Source audit | Measure due/start/completion/duration |
| R9 | Broker-IV cache/fetch lifecycle needs separate latency/freshness evidence | Audit gap | Trace and measure before analytics consumers |
| R10 | Telegram outbox and Page Push have independent queues and recovery paths | Source audit | Measure queue delay and publication lag |
| R11 | CI stress timings are not target-VPS production evidence | Evidence limitation | Keep CI and VPS evidence separate |
| R12 | Analytics identity, cgroup-v2, filesystem/network policy and producer permissions are not verified on target VPS | Host evidence absent | Batch 1/10; analytics stays disabled |

Do not replace SQLite/WAL, sequence coordination, WebSocket manager or Shared Runner based only on benchmark symptoms. Do not add Kafka/Redis, another broker socket, synthetic ticks, strategy time gates or order routing as an audit shortcut.

## 6. Baseline measurement contract

Capture a stable no-analytics baseline on the exact deployed revision and target VPS during a representative market session. Minimum duration: 15 continuous minutes. Retain raw logs/snapshots and timestamps, not only rounded summaries.

| Domain | Required measurements |
|---|---|
| Host | CPU/load, available memory, process RSS, swap deltas, disk read/write deltas, I/O wait, context switches |
| Feed | Per-group state/generation, reconnects/failures, ticks/raw frames, normalized emitted/delivered, delivery ratio/rates |
| Callback | Queue depth/high-watermark, queue wait, duration p50/p95/p99/max, slow count, overflow/retirement/fencing |
| Event transport | Per-lane/partition depth, lag, oldest-event age, accepted/rejected/overflow, handler duration, in-flight count |
| Journal | Queue wait, caller-visible admission latency, queued/in-flight/total outstanding, rejects/timeouts, batch size, commit duration, writer errors |
| Locks | Sequence lock wait/hold, allocator time, repository/catalog lock wait/hold |
| State | Preflight, state-lock wait/hold, live accepted, journaled-but-not-live, observer wait/delivery, cache/publish errors |
| IV sampler | Scheduled/start times, cycle duration, scheduling delay, quote reads, restore/persist/prune duration, missed/late cycles |
| IV evaluation | Due/start/completion times, scheduling delay, duration, completed/skipped/failed counts |
| Broker IV | Request count, latency p50/p95/p99/max, cache hit/miss, stale/failure counts, source timestamp age |
| Database | Pool checkout/queue wait, transaction duration, checked-out/overflow connections, timeout/errors |
| Notifications/UI | Outbox depth/oldest age, queue delay, send duration/errors, Page Push publication and client recovery lag |
| Scanner | Desired state, runner readiness, spot freshness, option fresh/total counts, selected expiry/strike coverage, last sample/evaluation |

Measurement rules:
- Use monotonic clocks for durations/queue lag; retain source and receive timestamps separately.
- Report p50/p95/p99/max and sample counts; include p99.9 for high-volume paths when statistically meaningful.
- Use phase-local deltas, not lifetime totals. Preserve raw start/end counters.
- Correlate provider session/sequence identity when available; never invent provider sequence.
- Do not add synchronous logging, network calls or DB queries to broker callbacks.
- Mark unavailable metrics NOT EXPOSED / INSTRUMENTATION GAP, never zero.
- Do not compare unlike market sessions/feed volumes without qualification.
- Synthetic CI measurements are not a production baseline.

## 7. Artifact and tolerance contract

Required baseline artifacts:
1. baseline-runtime.json, at least 900 seconds, no analytics workload.
2. Raw feed/callback/journal/scanner/host snapshots for the same interval.
3. baseline-metric-gaps.md listing unavailable metrics, owners and safe instrumentation plan.
4. baseline-manifest.json with repository, PR, exact deployed SHA, host label, kernel, Python, CPU/RAM, cgroup version, market session, timezone-aware start/end, tool versions, metric sources and artifact checksums.

The existing offline VPS validator compares operator-captured baseline/pressure/recovery artifacts; it is not a collector and does not connect to VPS. A successful validator exit is an observed comparison, not production certification.

No pressure run is part of Batch 0. Before later pressure/recovery tests, require verified dedicated analytics identity/cgroup, explicit maintenance window and rollback operator, baseline first, and written owner-approved tolerances. Do not invent numeric production limits. Owner approval must cover callback p99, feed delivery/tick retention, queue depth, admission p99/rejections, IV sampling/evaluation delay, broker-IV/DB/notification latency, host CPU/memory/swap/disk, worker CPU/RAM/OOM/restarts, quote coverage and recovery window.

## 8. Batch 0 exit checklist

### Source/design evidence
- [x] Shared Runner ownership and three physical/logical lanes mapped.
- [x] Callback → normalization → runner → state → journal → SQLite/replay path documented.
- [x] Lock, queue, acknowledgement and observer boundaries inventoried.
- [x] Active/inactive consumers classified.
- [x] IV sampler/evaluator, broker-IV, persistence, notifications and UI dependencies identified.
- [x] Bottlenecks, failure modes, durability qualifications and follow-up owners recorded.
- [x] Scanner invariants and prohibited shortcuts frozen.
- [x] Metric definitions, clocks, percentiles, counter semantics and artifact contract specified.
- [x] No-analytics baseline capture procedure and evidence limitations specified.

### Target-host evidence
- [ ] Exact deployed revision and host/session identity recorded.
- [ ] At least 15 minutes of representative no-analytics baseline captured.
- [ ] Raw artifacts, manifest and checksums retained.
- [ ] Runtime metric gaps reconciled against actual VPS output.
- [ ] Owner reviewed baseline comparability and metric definitions.

Batch 0 is COMPLETE only when both sections are evidenced. Until then the correct status is: SOURCE AUDIT COMPLETE; BASELINE CONTRACT COMPLETE; TARGET-VPS BASELINE BLOCKED/PENDING; BATCH 0 NOT CLOSED.

## 9. Next actions

1. Obtain read-only target-VPS diagnostics and exact deployed revision/host/session identity.
2. Capture baseline without changing services or adding callback-path instrumentation.
3. Reconcile runtime output against the measurement contract and list unavailable fields.
4. Add only minimal safe off-path observability in its owning later batch.
5. Review raw artifacts and freeze baseline; owner approves tolerances before pressure tests.
6. Close Batch 0 only after all target-host evidence is reviewed.

## 10. Evidence boundary

This is a source-level audit and capture specification. It is not proof that VPS was accessed, a 15-minute baseline was collected, cgroup-v2 controls were enforced, analytics pressure was run, or production latency isolation was certified. Those claims require raw target-host evidence tied to the exact deployed revision.


## 11. Additional source-trace findings — IV runtime, sampler and auxiliary paths

This section records a second-pass inspection of the current PR branch source. These are source-level observations, not runtime latency measurements.

### IV runtime orchestration

- `IVSkewFlipRuntime._run()` executes `refresh_once()` on its own runtime thread using a monotonic next-run schedule. The configured refresh interval is constrained to 1–3 seconds.
- `refresh_once()` performs universe refresh for both active chains, basis refresh, equity-pressure refresh, Early Move evaluation, the 60-second `_maybe_evaluate()` gate, snapshot construction and the page-update callback before returning to the scheduling loop.
- `_maybe_evaluate()` invokes the per-symbol evaluators synchronously on this same runtime thread when the 60-second gate is due. The configured interval is a gate, not a guarantee of exact start/completion timing. A slow evaluation or other refresh work can delay the next refresh iteration.
- `_evaluate_early_move()` runs on each refresh cycle and checks full option-universe coverage before evaluating. On state transitions it calls `_persist_early_move_event()`, which opens a `SessionLocal`, queries for an existing event, inserts and commits synchronously on the runtime thread. This is not on the broker SDK callback thread, but it can extend the runtime refresh cycle.
- The page-update callback is also invoked inline at the end of `refresh_once()`. Exceptions are swallowed to protect the loop, but a slow callback can still delay completion; measure callback duration and ensure its implementation is bounded/non-blocking.
- The refresh loop catches exceptions and retries on the next bounded cadence. It advances the monotonic target by the configured interval and resets the target after a sufficiently long overrun. Actual scheduling delay and missed/overrun cycles therefore need explicit telemetry.

**Batch 0 measurement additions:** record refresh scheduled/start/end, per-stage durations (universe refresh, basis, equity pressure, early move, 60-second evaluation, snapshot, page callback), overrun/missed-cycle count, and early-move persistence DB checkout/query/commit latency. Do not change cadence or move work between threads as part of Batch 0.

### One-second sampler and database work

- `IVOneSecondSampler.sample_once()` serializes complete sample cycles using a dedicated `_sample_lock`, while its separate state `_lock` is not held across database persistence. This protects snapshot readers from waiting on the persistence lock, but a slow persistence/restore/prune operation can still delay the next serialized sample cycle.
- First-cycle history restore opens a SQLAlchemy session and performs bounded history queries before the sample proceeds.
- History persistence uses a session, inserts deduplicated observations and commits; failed rows are retained in pending history for retry.
- Retention pruning is attempted after a successful persistence cycle and performs option/spot deletes plus commit. Prune failures are caught so they do not abort the live sampling function, but they still consume cycle time.
- The sampler has separate error/counter state for persistence and prune, but the baseline must capture actual duration, DB checkout wait, rows read/written/pruned, pending backlog and cycle scheduling delay.

**Batch 0 measurement additions:** sample target time, actual start/end, cycle duration, inter-cycle delay, sample-lock wait, restore/persist/prune phase durations, DB checkout/transaction duration, pending-history count and missed/late cycle count.

### Broker-native IV REST worker

- `AngelOneBrokerIVCache` owns a separate worker thread and polls each configured active underlying/expiry on its configured cadence (default 30 seconds; accepted range 15–120 seconds).
- The worker iterates configured universes and calls `_fetch()` serially. `_fetch()` invokes the broker option-Greeks REST API and stages cache values. Slow network/API latency can delay the next universe fetch on this worker.
- The sampler's `quote_enricher` uses `enrich_available()`, and signal evaluation uses `enrich()`; these read the in-memory cache under the cache lock. They do not themselves make the broker REST request.
- Signal evaluation requires complete expected-universe cache coverage; display/sampler enrichment can retain missing contracts as explicitly empty. This distinction must remain unchanged unless owner-approved.
- Existing cache snapshots expose status/fresh counts, but source inspection alone does not establish request p50/p95/p99, lock wait, cache age distribution, API throttling or per-underlying starvation.

**Batch 0 measurement additions:** REST request start/end/duration, response row count, accepted/rejected contracts, error/rate-limit/timeout counts, per-underlying last-success age, cache hit/miss/fresh coverage and worker cycle overrun. Keep REST work isolated from callback and sampler locks.

### Telegram and Page Push

- Telegram delivery is performed by a separate outbox thread. It claims one due row transactionally, then sends externally with a bounded HTTP timeout; ambiguous delivery is recorded as uncertain rather than blindly replayed. This is a separate failure/latency domain.
- Page-update callback invocation remains inline in the runtime refresh thread. Although callback exceptions are swallowed, callback latency can still delay refresh completion. The downstream Page Push publisher and frontend recovery/snapshot path require their own end-to-end lag measurements.

**Batch 0 measurement additions:** Telegram claim DB latency, queue oldest-age, send duration, retry/uncertain counts; Page Push callback duration, publish queue depth/lag, client sequence gap and snapshot recovery duration.

### Updated evidence classification

| Path | Source trace | Runtime timing evidence |
|---|---|---|
| Runtime refresh/evaluation | Mapped | Pending target-VPS capture |
| Early Move transition persistence | Mapped; synchronous DB work on runtime thread | Pending |
| One-second sampler restore/persist/prune | Mapped; serialized sample cycle, DB work outside state lock | Pending |
| Broker-native IV REST worker | Mapped; separate serial worker, in-memory enrichment on consumer path | Pending |
| Telegram outbox | Separate worker and uncertain-delivery semantics mapped | Pending |
| Page Push callback and client recovery | Inline callback boundary identified; downstream path still requires full source/runtime trace | Pending |

These findings refine the measurement plan only. They do not authorize changes to scanner logic, cadence, feed ownership or production wiring.


## 12. Page Push publisher, snapshot and frontend recovery — third-pass source trace

This section closes the previously partial source trace for the current PR branch. It remains source-level evidence; no target-VPS latency, queue saturation rate or browser recovery duration is inferred.

### Producer and durable journal boundary

- IV runtime calls its configured page-update callback inline at the end of `refresh_once()`. The callback passes the full runtime snapshot plus `page_push_publisher_snapshot()` to `publish_page_update("iv-skew-flip", "PATCH", ...)`.
- `publish_page_update()` invokes `_PagePushPublisher.publish()`. The publisher owns a bounded `queue.Queue(maxsize=256)`, a dedicated daemon writer thread and a short publisher lock. The writer performs `_persist_page_update()`, whose SQL transaction atomically increments the per-page sequence, inserts the event and periodically prunes retained rows.
- Queue-full and persistence-failure paths fence the affected page generation, coalesce subsequent updates and enqueue a durable `SNAPSHOT` marker with `snapshot_status=UNAVAILABLE`. The writer drops stale queued deltas after the fence; it does not claim the partial PATCH stream is complete.
- The publisher exposes queue depth/capacity, dropped-or-coalesced count, persistence failures, pending resync pages and worker liveness. The IV callback currently includes this snapshot in the same payload it is publishing; it is therefore a point-in-time pre-enqueue view, not a measurement of the just-enqueued event's completion or browser delivery.
- Shutdown stops producers first, then drains the Page Push publisher with an eight-second budget before closing the observation journal. Drain timeout/failure is logged. The publisher's close contract reports unfinished tasks or pending recovery markers rather than silently declaring a clean drain.

### Remaining producer-side work on the IV refresh thread

- `_PagePushPublisher.publish()` calls recursive `_json_safe()` before acquiring the queue lock and before `put_nowait()`. This normalizes/copies nested dictionaries, sequences, datetimes and non-finite floats synchronously in the caller.
- Because the IV runtime callback supplies the full runtime snapshot, this serialization-preparation cost remains on the IV runtime refresh thread even though SQL/journal I/O is on the publisher worker. It is not broker SDK callback work, but it can extend the scanner refresh cycle and allocate a second nested payload copy.
- Do not assume that a bounded queue makes the producer path constant-time. Measure callback duration, payload byte estimate/shape, normalization duration, queue put duration, queue depth/high-watermark, enqueue acceptance/rejection and publisher persistence duration separately. Instrumentation must be off the broker callback path and must not synchronously serialize/log the full payload.
- Evaluate a future immutable/pre-normalized bounded handoff only in a later approved implementation batch, with explicit ownership/lifetime rules and tests proving that queued data cannot be mutated after publication. No change is authorized by this audit.

### Snapshot provider and server dispatch/recovery

- The IV snapshot provider reads the persisted scanner-enabled flag through `_get_iv_scanner_enabled()`, then takes the IV runtime lock and calls `runtime.snapshot()`. The WebSocket route calls `_consistent_snapshot_frame()` via `asyncio.to_thread`, and snapshot sequence reads also run off the ASGI event loop.
- A stable before/after page-sequence window is required for an authoritative snapshot. After bounded retries, an unstable capture is marked `UNAVAILABLE` and the cursor remains at the pre-capture sequence so later journal events are not silently skipped.
- The dispatcher tails committed per-page sequence rows in a worker thread, maintains per-page cursors and emits `SNAPSHOT_REQUIRED` on subscriber queue overflow. The per-subscriber queue is bounded at 32. Subscription activation and resync sequence reads use `asyncio.to_thread`; the legacy synchronous helper remains for tests/local callers.
- Snapshot generation can still contend for the shared SQLAlchemy pool and IV runtime lock even though it is not executed on the ASGI event loop. Measure provider DB checkout/query latency, runtime snapshot lock wait/hold, snapshot build/normalization/serialization duration, retry count and unavailable reason.

### Browser-side contract

- The frontend maintains a per-page sequence cursor and accepts PATCH/REMOVE deltas only after an authoritative snapshot establishes a baseline. Duplicate/stale frames are ignored; non-contiguous forward sequences, explicit `SNAPSHOT_REQUIRED` and pre-snapshot deltas trigger resync. While resync is pending, further deltas are ignored.
- A valid snapshot marks the channel LIVE. An `UNAVAILABLE` snapshot leaves it unsynchronized and closes the transport; an eight-second resync/snapshot watchdog closes a stalled transport. Reconnect backoff grows to a 15-second cap and resets only after a valid authoritative snapshot, not merely a successful socket open.
- Heartbeats establish transport liveness only; the client does not infer market-data freshness from heartbeat silence. The IV page separately retains REST recovery while Page Push is unavailable and invalidates older in-flight REST responses when authoritative Page Push data arrives.
- The IV page consumes pushed runtime snapshots and derives chart observations from the live metrics arrays. Browser-side merge/deduplication and retained-history trimming are additional UI CPU/memory costs, not feed callback work; measure browser apply duration and recovery completion separately from backend publication.

### Required Page Push runtime evidence

| Boundary | Required evidence |
|---|---|
| IV callback → normalization | callback duration; nested payload size/shape; `_json_safe` duration; queue put duration |
| Publisher queue/writer | depth/high-watermark; accepted/coalesced/rejected; oldest queued age; persistence duration/failures; marker retry age |
| Journal → dispatcher | per-page sequence lag; DB read duration; poll cycle duration; retained-row gap/retention recovery |
| Snapshot provider | DB checkout/query duration; runtime lock wait/hold; snapshot build and JSON-safe duration; stable-window retries; UNAVAILABLE count |
| Subscriber transport | per-client queue high-watermark/overflow; emitted marker count; send duration; heartbeat age |
| Browser recovery | time from gap/marker to valid snapshot; reconnect attempts/backoff; REST fallback duration; stale-response suppression count; UI apply duration |

### Evidence classification update

- **Page Push source trace:** COMPLETE for IV producer callback, bounded publisher/writer, durable journal transaction, server tailer/subscriber queue, snapshot provider and frontend sequence/recovery contract.
- **Page Push runtime timing:** PENDING target-VPS/browser capture.
- **Producer normalization cost:** CONFIRMED as synchronous source-path work; magnitude and materiality UNKNOWN until measured.
- **End-to-end browser recovery:** Source contract mapped; real reconnect/overflow/recovery certification PENDING.

No Page Push code, IV callback wiring, payload schema, scanner formula, cadence, feed ownership or production service was changed by this audit.
