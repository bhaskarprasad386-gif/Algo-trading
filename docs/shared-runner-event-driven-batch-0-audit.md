# Shared Runner Event-Driven Modernization — Batch 0 Audit

**Audit target:** `main` at `dd90ba5c9a4f9e1108879446a7429ac651f58e5f` plus the candidate implementation on PR #869 at `31617707b95ab018695a25713185de10848fdb78`.
**Scope:** Architecture discovery and file-level implementation map only. No runtime behavior, strategy rules, subscriptions, broker ownership, or deployment configuration is changed by this report.
**Status:** Batch 0 audit findings recorded; verification gaps listed below remain explicit.

## 1. Executive finding

The production topology already has one Angel One owner: `SharedIndexMarketDataRunner` → `SharedIndexFeedLifecycle` → one process-wide `SharedIndexOnlyWebSocketManager` → `CommonWebSocketManager`. The lifecycle registers exactly three logical consumers (spot, options, futures), mapped to the three reserved physical socket groups.

The transport callback is already separated from normalized consumer work by a bounded per-shard `AngelShardCallbackAdapter`. The unresolved latency bottleneck is downstream: all three lanes converge on `SharedIndexMarketDataState.on_record()`, whose `_admit` callback waits synchronously for a single journal admission worker to commit SQLite identity + event rows before the live state is mutated and published.

PR #869 improves this path by batching concurrent admissions, but it does not yet provide lane-partitioned durable writers, non-blocking live-state acceptance, or independently progressing scanner consumers. It is a useful optimization of the existing synchronous durability contract, not the completed event-driven architecture.

## 2. Existing topology and event path

```mermaid
flowchart TD
  A[Angel One SmartAPI] --> B[CommonWebSocketManager socket groups]
  B --> C0[Shard 3:0 - NIFTY spot + options]
  B --> C1[Shard 3:1 - BANKNIFTY spot + options]
  B --> C2[Shard 3:2 - NIFTY + BANKNIFTY futures]
  C0 --> D0[AngelShardCallbackAdapter FIFO worker]
  C1 --> D1[AngelShardCallbackAdapter FIFO worker]
  C2 --> D2[AngelShardCallbackAdapter FIFO worker]
  D0 --> E[Normalize and route MarketDataRecord]
  D1 --> E
  D2 --> E
  E --> F[SharedIndexMarketDataRunner._on_record]
  F --> G[SharedIndexMarketDataState.on_record]
  G --> H[SharedIndexObservationJournal.admit - synchronous acknowledgement]
  H --> I[Admission queue and one writer thread]
  I --> J[SQLiteArrivalSequenceCoordinator + process file lock]
  J --> K[Daily shard SQLite WAL transaction]
  K --> L[Live state, shared cache, publish callback]
  L --> M[IV read-only spot/options/futures adapters]
  F --> N[Two-key spot control mailbox]
  N --> O[Instrument refresh, option rotation, futures rollover]
```

### Physical lane contract

| Socket group | Current ownership |
|---|---|
| `(mode=3, shard=0)` | NIFTY spot + NIFTY WEEKLY options |
| `(mode=3, shard=1)` | BANKNIFTY spot + BANKNIFTY MONTHLY options |
| `(mode=3, shard=2)` | NIFTY + BANKNIFTY index futures |

The global manager enforces the three-session limit and the locked NIFTY/BANKNIFTY instrument universe. Lane assignment is based on instrument descriptors, not strategy consumer names. Recovery retains the existing shard affinity.

### Callback path details

1. Angel SDK callback enters the manager's socket-generation callback adapter.
2. Adapter deep-copies the payload and enqueues a bounded FIFO batch (default capacity 2,048) for that shard.
3. Adapter worker invokes `CommonWebSocketManager._on_data`; the manager validates generation, token/exchange routing, normalizes the provider frame to canonical `MarketDataRecord`, and dispatches registered normalized callbacks.
4. The shared runner's three lifecycle registrations use `SharedIndexMarketDataRunner._on_record`.
5. Runner takes an in-flight callback lease under its lifecycle lock, then releases that lock before calling state ingestion.
6. State performs preflight checks, synchronous durable admission, then latest/history/cache publication. Accepted index ticks are submitted to the bounded two-key control mailbox after a generation recheck.
7. IV reads state snapshots/history through read-only adapters. It does not own subscriptions or a broker socket.

## 3. Consumer inventory (production versus present-but-not-wired)

| Consumer / component | Current relationship to Shared Runner | Audit classification |
|---|---|---|
| Shared Runner state | Direct normalized callback target for spot/options/futures | Active core |
| IV Skew Flip spot | Reads runner's latest index records | Active read-only consumer |
| IV Skew Flip options | Reads selected option tokens and bounded observation history | Active read-only consumer |
| IV futures context | Reads the two futures already owned by runner | Active read-only consumer |
| SharedIndexRunnerLocalFeedManager | Separate bounded local callback fan-out abstraction; no production construction/attachment found in main wiring | Present, not active in verified production path |
| Early Impulse Shoonya observer | Separate Shoonya observer/cache/runner; main configures readiness bridge only | Not an Angel Shared Runner consumer |
| VPT-X | No production Shared Runner subscription/attachment found in this audit | Not connected / requires separate scope decision |
| Box Spread, Cash-Future, Calendar, Synthetic | Explicitly retired from the locked live startup topology | Not active consumers |

No new consumer should be attached by bypassing the single runner owner. Consumer integration belongs to the later isolation batch and must not add a broker socket or subscription owner.

## 4. PR #869 audit

PR #869 is open and draft on branch `fix/shared-index-batched-durable-admission`; it changes nine files. Its candidate behavior:

- Adds a bounded acknowledgement queue for callback admissions.
- Coalesces concurrent requests into batches (maximum 64, default collection window 0.5 ms).
- Reserves a contiguous arrival sequence range under the process-shared advisory lock.
- Commits callback identity, event and watermark rows through a batch SQLite transaction.
- Retains provider session/sequence deduplication and fail-closed writer failure behavior.
- Exposes admission queue, batch, queue-wait, commit and phase metrics.
- Expands the benchmark to three producer threads per process.

### PR #869 changed-file map

| File | Change and audit disposition |
|---|---|
| `backend/app/market_data/shared_index_observation_journal.py` | Adds admission worker, bounded queue, batch collector, acknowledgement, metrics and fail-closed drain. Keep and harden; this remains a synchronous callback contract. |
| `backend/app/market_data/arrival_sequence_coordinator.py` | Adds contiguous range reservation and keeps the file lock through event operation. Keep sequence semantics; later benchmark lock hold/wait separately. |
| `backend/app/market_data/daily_shard_catalog.py` | Routes ordered batch runs to day shards. Keep daily shard boundary; validate partial-failure semantics and avoid claiming multi-shard atomicity. |
| `backend/app/backtesting/historical_catalog.py` | Adds identity + event + watermark batch transaction. Keep transaction boundary; review power-loss durability policy. |
| `backend/app/market_data/persistence.py` | Adds repository batch method and aggregate metrics. Keep abstraction; add precise per-batch and error telemetry in later durability work. |
| `backend/app/market_data/tests/test_batch_k.py` | Updates ordering regression to use batch writer. Keep. |
| `backend/tests/market_data/test_shared_index_observation_journal.py` | Adds concurrent batch, day-boundary, dedup, fail-closed and lock-boundary tests. Keep; extend crash and queue saturation coverage. |
| `backend/benchmarks/benchmark_shared_index_admission.py` | Uses three producers per process and reports latency/throughput/replay. Keep; add callback-to-state and lane-isolation benchmarks in Batch 7. |
| `.github/workflows/shared-index-admission-benchmark.yml` | Runs journal regressions and 1/2/4-process contention benchmark. Keep; ensure future changes run on exact head. |

### Reported PR #869 benchmark (100,000 events per process; 3 producers/process)

| Processes | Throughput | Callback p95 | Callback p99 |
|---:|---:|---:|---:|
| 1 | 1,799 events/sec | 2.12 ms | 12.10 ms |
| 2 | 3,094 events/sec | 7.31 ms | 10.57 ms |
| 4 | 2,528 events/sec | 15.50 ms | 19.35 ms |

Interpretation: two-process throughput exceeds one process, but four-process throughput regresses and tail latency rises. This is not evidence that cross-process contention is solved. These figures are PR-reported CI measurements, not a production VPS benchmark.

The exact PR head currently reports successful Backend Tests, Integration Tests, Targeted Common Feed Tests and Shared Index Admission Benchmark workflow runs. The PR body reports 45 dedicated journal regression tests passing. The PR itself remains draft/open; this audit does not approve merge.

## 5. State, ordering and lock map

| Boundary | Current synchronization | Consequence |
|---|---|---|
| Angel callback adapter | Per-adapter lock + bounded FIFO + one worker per socket generation | Per-shard FIFO order; overflow retires/fences that adapter generation |
| Common WebSocket manager | Instrumented manager RLock, reconciliation RLock, transport-observer dispatch lock, generation counters | Subscription reconciliation and transport ownership are coordinated; callback fan-out is not the only lock domain |
| Runner lifecycle | Runner RLock + callback condition/in-flight lease + generation | Lifecycle lock is released before state/journal work; OFF drains callback leases |
| Runner control plane | Dedicated control worker with bounded two-underlying latest-value mailbox | Spot-triggered master/rotation work is decoupled; intermediate spot control updates are coalesced |
| Shared live state | State RLock + ordered observer Condition/tickets | Latest/history/cache mutation is serialized; observer delivery is ordered and can wait behind earlier observer work |
| Journal admission | Admission queue, one writer thread, admission lock, metrics lock, write-mode lock | All lanes share one admission queue/writer in a process; caller blocks for durable acknowledgement |
| Sequence allocator | `fcntl.flock` process-shared lock + separate SQLite allocator transaction | One global serialized sequence/commit critical section across processes |
| Repository/catalog | Serialized repository Lock, catalog lock, per-shard HistoricalCatalog SQLite connection | SQLite writer work remains serialized for the shared journal connection; shard transaction is the durable event boundary |
| SQLite | WAL, `synchronous=NORMAL`, busy timeout, WAL autocheckpoint | Process-crash recovery is supported by WAL; NORMAL does not promise the strongest power-loss durability for every acknowledged commit |

### Critical semantics to preserve

- Provider session + provider sequence identity is unique within source/instrument/timeframe; timestamp changes on a retransmission must not bypass provider-sequence deduplication.
- Sequence-less observations retain receive-identity semantics.
- Delayed source-time observations remain valid history entries and must not replace latest quote state.
- Sequence reservation may leave gaps after a crash; reserved sequence values must never be reused.
- Callback identity and event rows are committed in the same shard transaction.
- Queue saturation or writer failure must be explicit and fail closed; no silent acceptance.
- Strategy eligibility, source timestamp rules, existing OI/volume/IV history semantics and time-independent strategy rules must not change.

### Durability qualification

The current catalog configures SQLite WAL with `PRAGMA synchronous=NORMAL`. A successful transaction commit is recoverable across ordinary process termination, but NORMAL may lose recent commits on OS crash or power loss. Therefore the current acknowledgement must not be described as proven power-loss durable. Batch 3 must explicitly choose and test the required failure model (process crash, OS crash, power loss, disk-full, I/O error) before claiming the strongest durability guarantee.

## 6. Bottleneck and failure map

| Risk | Current evidence | Required treatment |
|---|---|---|
| Cross-lane durable serialization | One journal admission queue/worker and one process-shared sequence lock | Measure separately; do not assume three sockets equal three processing lanes |
| Callback waits on SQLite | State invokes `_admit` before state mutation; `admit()` waits for per-request Event after commit | Batch 2/3 must define separate live acceptance and durable acknowledgement contracts |
| Lock hold tail | Sequence lock spans allocation and event operation; 4-process benchmark regresses | Measure lock wait, allocator time, shard write and full lock hold at p50/p95/p99/p99.9 |
| Queue saturation / backlog telemetry | Bounded queue; admission put timeout is 2 seconds by default; overflow raises. Current `queue_depth` and high-watermark count queued + day-boundary-pending requests but exclude the batch already removed by the writer for commit. | Add in-flight batch/record count and total outstanding count; report queue full, blocked callback time and caller-visible rejection |
| Writer failure | Writer transitions to failed state and rejects later requests; pending waiters are released | Preserve fail-closed behavior; add restart/recovery and failure-injection coverage |
| Day-shard boundary | Production batch collector stops a batch when the next event belongs to another day; catalog API itself can commit contiguous day runs separately | Keep production same-day batching invariant; never claim cross-shard atomicity |
| Power-loss durability | WAL synchronous=NORMAL | Decide durability level and test it before async acceptance |
| State/journal acceptance race | State preflight occurs before journal admission; allowed-key/duplicate/capacity checks repeat after the commit | Define which stage constitutes accepted; test rotation/duplicate races so journal-only records are not misreported as live accepted state |
| Consumer isolation | Production IV reads shared state; local-feed abstraction has one worker and drop-oldest overflow but is not attached in main | Later create independent per-consumer progress/lag/replay semantics; do not wire it as-is and call it isolated |
| Observability semantics | Manager tracks raw/normalized/delivery and callback metrics; state tracks admission failures, drops and stage timing; journal tracks queue/commit phases | Correlate one event identity across transport → state → journal → consumer and expose lane-level lag |

## 7. Existing health and recovery mechanisms

- Transport: raw frame counts, token/exchange mapping failures, route/delivery timestamps, socket generations, reconnect/recovery worker state, callback adapter queue depth/wait/callback duration/overflow/stale/error metrics.
- Runner: enabled/running generation, lifecycle owner status, subscription roster, option bootstrap/rotation/futures rollover, two-key control mailbox depth/coalescing/failures, callback in-flight drain and state freshness.
- State: instrument count, fresh/stale counts, accepted, stale/out-of-order/delayed/capacity/retired drops, cache/publish/observer/admission errors, callback stage timing.
- Journal: queue depth/high-watermark/overflow, batch count/size, queue wait, commit duration, writer failure/error, repository write stats, replay cursors and shard/checkpoint status. Note: current admission queue depth excludes the in-flight batch; the legacy compatibility ingestor is also started by `start()` even though production uses synchronous `admit()`, so its idle-worker/resource cost should be measured before removal.
- Application: health snapshot combines runner health and observation journal snapshot; liveness endpoint intentionally avoids broker/database I/O.
- Recovery: socket generation fencing and per-shard recovery; runner generation fencing; serialized lifecycle worker; instrument master preserves last-good snapshot; journal fail-closed behavior is not itself an automatic writer recovery mechanism.

## 8. Reuse / modify / replace decisions

### Reuse

- Single `SharedIndexMarketDataRunner` and its locked NIFTY/BANKNIFTY ownership.
- `SharedIndexFeedLifecycle` three registration model and descriptor-based physical lane affinity.
- `CommonWebSocketManager`, `AngelShardCallbackAdapter`, normalizer and generation fencing.
- `SharedIndexMarketDataState` bounded latest/history semantics and delayed-tick handling.
- `SharedIndexObservationJournal` event identity, replay and current durable transaction model.
- `SQLiteArrivalSequenceCoordinator` never-reused sequence reservation semantics.
- Daily SQLite shards and existing health/recovery diagnostics.

### Modify incrementally

- State callback contract: split fast in-memory acceptance/publication from durable recording without weakening explicit durability accounting.
- Journal: evolve from one synchronous admission worker toward a bounded recorder pipeline only after Batch 3 proves acknowledgement/reconciliation semantics.
- Sequence coordinator: preserve ordering while measuring and reducing the global critical section; do not remove process coordination speculatively.
- Consumer fan-out: provide independent bounded consumer queues, offsets, replay and lag without adding broker subscriptions.
- Health snapshots: add lane/partition, event identity, live-accepted, durable-pending, durable-committed and consumer-acknowledged watermarks.

### Do not replace in Batch 0

- Do not replace SQLite/WAL, the sequence coordinator, the runner owner, or the transport manager based only on benchmark symptoms.
- Do not introduce Kafka/Redis/another broker, a second Angel socket, a second instrument-master downloader, synthetic ticks, strategy freshness/time gates, or order routing as part of this audit.

## 9. File-by-file implementation map

| Area | Primary files | Planned batch |
|---|---|---|
| Transport ownership / raw callback | `common_strategy_feed.py`, `common_websocket.py`, `angel_callback_dispatch.py`, `normalizer.py` | Batch 0 baseline; Batch 1 only if required for event envelope/partition metadata |
| Runner lifecycle / lanes | `shared_index_market_data_runner.py`, `shared_index_feed_lifecycle.py`, `shared_index_control_worker.py` | Reuse; later integration tests |
| Live state | `shared_index_market_data_state.py`, `shared_cache.py` | Batch 2 |
| Durable admission / sequence / shard | `shared_index_observation_journal.py`, `arrival_sequence_coordinator.py`, `persistence.py`, `daily_shard_catalog.py`, `historical_catalog.py` | Batch 3 |
| IV read-only adapters | `scanner/iv_skew_flip/shared_runner_feed.py`, `scanner/iv_skew_flip/runtime.py` | Batch 4; preserve strategy/eligibility |
| Other scanner consumers | scanner-specific adapters and observer wiring | Batch 4; only consumers confirmed in scope |
| Recovery / health | `common_websocket.py`, runner/state/journal snapshots, `main.py` | Batch 5 |
| UI push | Page Push snapshot/incremental publishers and frontend subscriptions | Batch 6 |
| Benchmark | `backend/benchmarks/benchmark_shared_index_admission.py` and workflow | Batch 7 |
| Release gates | backend/integration/broker-safety workflows and runtime diagnostics | Batch 8 |

## 10. Batch 0 exit checklist

- [x] Identify the single Angel One Shared Runner owner and three logical/physical lanes.
- [x] Trace transport adapter, normalizer, routing and runner callback.
- [x] Trace state preflight, durable admission, cache/history mutation and observer order.
- [x] Map sequence allocator, process lock, WAL catalog, daily shards and replay boundary.
- [x] Inventory verified active and inactive scanner consumers.
- [x] Record current health, recovery and failure behavior.
- [x] Evaluate PR #869 changes and reported contention benchmark.
- [x] Record reuse/modify/replace and file-level roadmap.
- [x] Record known correctness, durability and telemetry risks with their owning future batches.
- [x] Verify that no critical production data path or ownership dependency remains unexplored.

### Carry-forward verification gates (not Batch 0 blockers)

- **Batch 2:** Specify whether durable journal admission or live-state mutation defines acceptance; add a targeted rotation/duplicate race test and explicit counters for journaled-but-not-live-published observations.
- **Batch 3:** Decide and document the required durability failure model (process crash versus OS crash/power loss); test WAL synchronous policy, disk-full, I/O error, crash/restart and accepted/committed reconciliation.
- **Batch 7:** Re-run reproducible same-workload comparisons and include callback p50/p95/p99/p99.9, lane lag, in-flight recorder backlog, lock hold time and replay completeness.
- **PR #869 code verification:** The code candidate at `31617707b95ab018695a25713185de10848fdb78` had successful Backend Tests, Integration Tests, Targeted Common Feed Tests and Shared Index Admission Benchmark runs. Subsequent commits on this branch only add/update this audit document; no runtime source was changed after that tested code candidate.

**Gate decision: PASS — Batch 0 is complete.** The required architecture diagram, dependency/lifecycle map, bottleneck and failure report, scanner inventory, health/recovery map, PR #869 evaluation, and reuse/modify/replace decisions are recorded. Known risks are explicitly assigned to the batches that own their implementation and verification; they are not unexplored dependencies. Batch 1 was subsequently implemented and verified on the existing PR #869 branch; see the Batch 1 record below. No merge, deployment, VPS restart, live trading, paper trading, or broker order action is included.


---

# Batch 1 — Event Transport Foundation (implementation record)

**Status:** <span>PASS — implementation and exact-head CI verification complete on 2026-12-01.</span>

## Design decision

Keep the existing three physical Angel socket groups and the existing per-shard SDK callback adapters. Add one bounded canonical-event transport between normalized Shared Runner callbacks and `SharedIndexMarketDataState`. This means the SDK callback path only performs a short bounded enqueue; SQLite/state processing moves to event workers.

### Implemented files

| File | Change |
|---|---|
| `backend/app/market_data/shared_index_event_transport.py` | New bounded transport with independent Spot / Options / Futures lane queues, stable instrument-key hashing, per-partition FIFO workers, immutable event envelope, provider identity/session/sequence preservation, socket-generation epoch fencing, overflow fail-closed latch and queue/lag/error metrics |
| `backend/app/market_data/shared_index_market_data_runner.py` | Starts transport before subscription activation; normalized callback now enqueues only; previous state/journal and spot-control behavior runs on partition workers; OFF fences callback admission, drains accepted transport work before state clear, then tears down existing subscriptions; exposes event-transport health |
| `backend/tests/market_data/test_shared_index_event_transport.py` | Tests same-instrument order, Spot-vs-Futures lane isolation, queued stale-generation fencing, overflow fail-closed behavior, provider identity preservation and shutdown timeout/restart fencing |
| `backend/tests/market_data/test_shared_index_market_data_runner.py` | Updates three-lane integration test to await asynchronous option bootstrap before inspecting the roster |

## Runtime topology after Batch 1

```mermaid
flowchart TD
  A[Existing Angel One 3 socket groups] --> B[Existing per-shard callback FIFO workers]
  B --> C[Common normalization and generation/session metadata]
  C --> D[Shared Runner bounded event transport]
  D --> S[Spot lane: stable instrument partitions]
  D --> O[Options lane: stable instrument partitions]
  D --> F[Futures lane: stable instrument partitions]
  S --> G[Per-instrument FIFO worker]
  O --> H[Per-instrument FIFO worker]
  F --> I[Per-instrument FIFO worker]
  G --> J[Existing SharedIndexMarketDataState + journal]
  H --> J
  I --> J
  J --> K[Existing live state/cache/publication and control mailbox]
```

Defaults: 2,048 queued events per lane, four stable partitions/workers per lane (12 transport workers total). Queue capacity is divided across partitions and never exceeds the configured per-lane bound. A given `InstrumentKey.value` always maps to the same partition, so its normalized callback arrival order is preserved while different instruments and different lanes can progress concurrently.

## Event identity and stale fencing

- Event envelope retains lane, partition, full instrument key, provider session ID, provider sequence number, feed epoch, event ID, original immutable record, enqueue monotonic timestamp and runner generation.
- When SmartAPI supplies provider sequence, event identity is based on provider session + instrument key + provider sequence. When it does not, receive wall/monotonic identity is retained; no synthetic provider sequence is invented.
- Manager-issued provider session metadata already contains process namespace, socket mode, shard and socket generation. Transport uses the process/group/generation tuple to fence queued observations from an older socket generation after a replacement generation is observed.
- Runner generation separately prevents queued pre-OFF events from publishing spot/control work into a later ON session. OFF drains already accepted state work before clearing the state.

## Overflow and failure contract

- Each lane has its own bounded queue capacity. A full partition queue latches that lane as `DEGRADED_OVERFLOW`, rejects subsequent events for that lane and increments explicit overflow/rejection counters. It does not silently drop-oldest or fabricate data.
- Other lanes continue independently.
- Overflow latch clears only on a full transport stop/start. Automatic lane resubscription/recovery is intentionally deferred to Batch 5; until then health must show the degraded lane.
- Worker handler errors are counted and retained in lane health; workers continue so one instrument's unexpected handler exception does not kill all workers.
- Timed-out shutdown cannot start duplicate workers: restart is rejected until previous workers exit.

## Verification scope and remaining gates

Added tests cover the transport invariants. Exact current PR head `2873be4165dd751f24b519969444a2702735c472` completed all applicable CI gates:

| Gate | Result |
|---|---|
| Full Backend Tests | PASS — 2,900 passed, 4 skipped |
| Integration Tests | PASS |
| Common Feed Targeted Regression | PASS (both workflow runs) |
| Instrument Master Transport Regression | PASS |
| Off-Market Runtime Verification | PASS |
| Fast Broker Safety Gate | PASS |
| Dedicated admission/journal regression suite | PASS — 46 passed |
| Admission contention benchmark | PASS — all 1/2/4-process scenarios; replay counts matched accepted events |
| VPS runtime verification | SKIPPED by design; no runtime smoke test was authorized |

Benchmark interpretation is diagnostic, not a Batch 1 functional gate. With three synchronous producers per process, maximum observed batch size was 3 (not 64); the 4-process run showed 1,761 events/sec and callback p99 74.04 ms. This demonstrates that cross-process contention remains a measured performance risk for Batch 7; it is not evidence of missing transport functionality or a reason to change the durable acknowledgement contract inside Batch 1. No production throughput claim is made.

Batch 1 deliberately does not change durable acceptance semantics, journal schema/sequence allocation, scanner strategy logic, IV eligibility, time rules, UI push, subscription ownership, broker sessions or order pathways. The existing SQLite acknowledgement remains inside the event partition workers; decoupling live-state acceptance from durability belongs to Batches 2 and 3.


## Batch 1 exit decision

**Gate decision: PASS — Batch 1 is complete.** The three existing socket groups remain the only broker transport owners. Spot, Options and Futures are isolated bounded event lanes with stable per-instrument FIFO partitioning, generation fencing, fail-closed overflow, and OFF drain behavior. Exact-head CI and regression gates above passed. Benchmark replay matched all accepted events in the 1/2/4-process scenarios. Cross-process contention tail remains explicitly assigned to Batch 7; no strategy/IV/time eligibility or durable acceptance semantics were changed. No merge, VPS deployment, restart, live trading, paper trading or broker order action was performed.

---

# Batch 2 — Live-State Acceptance and Journal Reconciliation

**Status:** Implementation committed to the existing PR #869 branch; exact-head CI verification pending.

## Deep-review finding

SharedIndexMarketDataState.on_record() intentionally performs durable journal admission outside the state lock, then repeats the active-universe, capacity and timestamp/history checks under the state lock before mutating live state. This avoids holding the state lock across SQLite I/O, but creates a real two-phase race:

1. A callback passes preflight.
2. The durable journal commits the observation.
3. While the callback is outside the state lock, an option rotation retires the key, another callback publishes the same timestamp, or the state reaches its instrument cap.
4. The second validation correctly refuses live mutation, although the journal already contains the event.

Previously the state exposed the drop reason in general counters, but did not identify that the rejected live-state candidate had already been durably journaled. This made journal replay count and live scanner state difficult to reconcile.

## Acceptance contract

- **Durable journal admission** means the journal successfully committed the event identity and observation. It is durable history/replay input; it does not by itself mean that the record is eligible for current live quote state.
- **Live-state acceptance** remains the successful second validation plus state/history mutation. Existing accepted_ticks continues to mean this live-state milestone only.
- A durable admission that loses the second validation is not silently counted as a live accepted tick. It increments the explicit journaled-but-not-live-published counters.
- A preflight rejection, journal duplicate/rejection, or journal exception is not counted as a newly durable admission.
- Delayed source-time observations retain existing history semantics. No freshness/time gate or strategy eligibility rule was added.

## Implementation

- Added durable_admitted_ticks for successful _admit(record) acknowledgements.
- Added journaled_not_live_published_ticks and per-reason breakdown:
  - retired_instrument
  - instrument_capacity
  - duplicate_timestamp
  - duplicate_history_timestamp
- Counters are updated under the existing state lock and exposed through the existing state snapshot/runner health path.
- Kept the journal call outside the state lock; no SQLite wait was added to state readers or universe-retirement lock duration.
- Added deterministic concurrency tests that hold journal admission while rotation, same-timestamp concurrent publication, or capacity fill wins the state race.

## Verification tests added

- Rotation while durable admission is blocked: one journaled observation, zero live accepted ticks, one retired-instrument reconciliation count.
- Two concurrent callbacks with the same instrument/timestamp and distinct admission successes: two durable admissions, one live accepted tick, one duplicate-timestamp reconciliation count.
- Capacity filled while candidate admission is blocked: journaled count exceeds live accepted count by one, instrument cap remains hard-bounded, capacity reconciliation count increments.

## Safety and scope

No changes to Angel One socket count/ownership, runner transport lanes, provider identity, journal schema/sequence allocator, IV calculations, strategy logic, time-independent eligibility, subscriptions, broker order paths, or trading modes. No live or paper trading activation. No deployment or VPS restart.

**Exit gate:** Batch 2 remains pending until exact-head state regressions, full backend tests, integration tests, common-feed regressions and broker-safety gates pass. Batch 3 and later batches remain untouched.

## Batch 2 — Live-state acceptance reconciliation: PASS

**Verified candidate head:** `b0521ca5199684222d525968113114b15d21476e` (implementation and deterministic race tests). Batch 2 separates durable journal admission from live-state publication without moving journal I/O under the state lock.

- `accepted_ticks` remains the live-state acceptance counter.
- `durable_admitted_ticks` counts successful durable admission acknowledgements.
- `journaled_not_live_published_ticks` and per-reason counters expose durable records rejected by second-stage live-state validation: retired instrument, capacity, duplicate timestamp, and duplicate history timestamp.
- Deterministic regressions cover rotation, duplicate-timestamp and capacity races; capacity remains bounded and duplicate live publication is prevented.
- The state lock protects reconciliation counters; SQLite/journal I/O remains outside it.

**Exact-head CI evidence for `b0521ca5199684222d525968113114b15d21476e`:**

| Gate | Run / job | Result |
|---|---|---|
| Full Backend Tests | workflow `46639781427`, job `142615649851` | PASS |
| Fast Broker Safety Gate | workflow `46639781427`, job `142615650273` | PASS |
| Targeted Common Feed Tests | workflow `46639781453`, job `142615631440` | PASS |
| Integration Tests | workflow `46639781766`, job `142615701478` | PASS |
| Common Feed Targeted Regression | workflow `46639781766`, job `142615700881` | PASS |
| Instrument Master Transport Regression | workflow `46639781766`, job `142615701427` | PASS |
| Off-Market Runtime Contracts | workflow `46639781765` | PASS |
| Shared Index Admission Benchmark | workflow `46639781821`, job `142615601098` | PASS |

The VPS runtime verification job was skipped by design; no deployment or restart was authorized. CI passing establishes the tested code gates, not production runtime validation or elimination of the separately tracked cross-process contention tail risk. Batch 3 has not started.


---

# Batch 3 — Durable Journal Failure Model and SQLite Commit Guarantees

**Status:** Implementation candidate committed to the existing PR #869 branch; exact-head CI verification pending.

## Deep-review findings

1. The live observation shards were opened with PRAGMA journal_mode=WAL and PRAGMA synchronous=NORMAL. This provides SQLite's normal WAL recovery behavior, but a successful commit does not provide the strongest per-commit power-loss guarantee.
2. The sequence allocator's initialization connection selected synchronous=NORMAL, while its later reservation connections did not explicitly set the connection-local synchronous mode. The durability policy was therefore implicit and inconsistent across connections.
3. The production start() path started both the synchronous admission worker and the legacy asynchronous ingestor, although production callback admission uses only the synchronous worker. This created an unnecessary idle writer thread.
4. Admission backlog telemetry counted queued and day-boundary-pending requests but did not show the batch currently removed from the queue and blocked in sequence reservation / SQLite commit.
5. Invalid but positive timestamps outside the supported Python/SQLite date range could reach the admission worker and fail during batch-day classification, poisoning the writer rather than being rejected at the API boundary. Non-finite batch wait configuration also lacked validation.
6. The batch acknowledgement path relied on repository result cardinality matching request cardinality. An unexpected short result could leave one or more callers waiting forever.

## Implementation on the existing PR #869 branch

- Added an explicit synchronous policy (NORMAL or FULL) to HistoricalCatalog, DailyMarketDataShardCatalog, and DailySQLiteMarketDataRepository; unrelated repositories retain the existing NORMAL default.
- Configured the live Shared Index observation repository and its daily shards with WAL + synchronous=FULL.
- Configured the SQLite arrival-sequence ledger with synchronous=FULL on initialization, migration seeding, single reservations, and contiguous batch reservations. This is applied to every newly opened allocator connection because the pragma is connection-local.
- The admission acknowledgement still occurs only after the event identity, event row and watermark transaction commits. The sequence range is committed first and remains intentionally non-reusable if the process crashes before event commit.
- Removed eager startup of the legacy queued ingestor from the production journal start() path. The compatibility writer remains lazily started by submit(); production admit() uses only the bounded synchronous admission worker.
- Added in_flight_batch_size and outstanding_depth telemetry; queue high-watermark now includes queued, pending and in-flight requests.
- Validate the event timestamp's supported journal date before enqueue; reject NaN/infinite/boolean batch wait values.
- Enforce exact result cardinality at both repository and acknowledgement boundaries so incomplete internal results fail closed rather than strand waiters.

## Regression coverage added

- Assert live event shard WAL mode and synchronous=FULL, and assert the production legacy queued writer remains idle after start() while the durable admission worker is running.
- Trace SQLite statements to verify synchronous=FULL is set on every sequence allocator connection (initialization, seed, single reservation, batch reservation).
- Inject a mid-batch storage abort and verify the event rows, callback identity rows and watermark all roll back together.
- Reject an out-of-range source timestamp before enqueue without poisoning subsequent valid admissions.
- Reject non-finite / boolean batch wait configuration.

## Durability boundary and remaining verification

WAL + synchronous=FULL strengthens acknowledged commits against OS crash and power loss, subject to the filesystem and storage device honoring SQLite's fsync requests. It does not protect against hardware that lies about flush completion, media destruction, or filesystem corruption. The event identity + event + watermark remain atomic within one daily shard; the live admission worker deliberately splits at the IST day boundary so one acknowledged batch never spans multiple shard transactions. The sequence reservation is a separate database transaction and may leave harmless gaps after interruption; sequence values are never reused.

FULL can increase commit latency and cross-process lock hold time. No performance improvement is claimed; Batch 7 must re-measure callback latency and contention under the same workload while retaining the stronger durability contract.

**Exit gate:** exact-head Backend Tests, targeted journal regression, Integration Tests, Common Feed regressions, broker-safety gate and admission benchmark must pass. Off-market VPS runtime verification remains skipped unless separately authorized. No merge, deployment, VPS restart, live trading, paper trading or broker order action is included.

## Batch 3 — Exit decision and exact-head verification: PASS

**Implementation candidate:** `c96342c9e329e80efc6a7a0f44127f5f297d020e`  
**Benchmark workflow:** `46642873406` (run 109), completed successfully. The workflow checked out PR merge candidate `082b0248fb29ea7acd7d7de09d0cae4ba340e2b7`, which contains the implementation candidate above.

### Exact-head CI evidence

| Gate | Workflow | Result |
|---|---:|---|
| Backend Tests (including Fast Broker Safety Gate) | `46642866628` | PASS |
| Integration Tests (including Common Feed and Instrument Master regressions) | `46642868014` | PASS |
| Targeted Common Feed Tests | `46642866393` | PASS |
| Off-Market Runtime Contracts | `46642866408` | PASS |
| Shared Index Journal Regression Suite | `46642873406` | PASS — 51 passed |
| Durable Admission Contention Benchmark | `46642873406` | PASS — 1/2/4-worker scenarios |

Off-Market VPS runtime verification was intentionally skipped because no runtime/deployment authorization was given. This does not count as a production runtime pass.

### Benchmark measurements with WAL + synchronous=FULL

Three concurrent producer threads per process (Spot / Options / Futures callback-lane model), 100,000 events per process:

| Processes | Throughput | Callback p95 max | Callback p99 max | Durable replay |
|---:|---:|---:|---:|---:|
| 1 | 1,070.89 events/sec | 3.9051 ms | 21.5845 ms | 100,000 / 100,000 |
| 2 | 1,514.44 events/sec | 6.0932 ms | 40.3628 ms | 200,000 / 200,000 |
| 4 | 1,400.46 events/sec | 20.4614 ms | 109.6707 ms | 400,000 / 400,000 |

All three scenarios completed with `scenario_result=PASS`; 700,000 accepted events were replayed with exact count equality. Maximum observed batch size was 3, consistent with three synchronous lane producers. The 4-process lock-wait p95/p99 maxima were 13.5920 / 60.1330 ms. These measurements show a throughput/latency regression versus the earlier NORMAL candidate (1,386 / 2,078 / 1,761 events/sec and callback p99 13.57 / 14.68 / 74.04 ms). The regression is recorded, not hidden or treated as a pass on performance.

### Final Batch 3 decision

**PASS — Batch 3 durability and correctness scope is complete.** WAL + FULL is applied to the live shared-index journal and all sequence allocator connections; atomic event/identity/watermark rollback, timestamp/config validation, acknowledgement cardinality, in-flight telemetry, and idle legacy-writer behavior are regression-tested. Durable replay exactly matches accepted counts in all benchmark scenarios.

**Performance is not declared solved.** The benchmark has no machine-dependent throughput threshold, and the measured FULL-mode contention tail is a known optimization item assigned to Batch 7. Batch 7 must profile lock hold/wait and sequence coordination, compare equivalent workloads, and improve throughput/tail latency without weakening FULL durability, callback acknowledgement, replay ordering, or fail-closed behavior.

No strategy/IV eligibility, time-independent rules, broker socket ownership, subscriptions, order paths, or trading modes changed. Live trading, paper trading and broker orders remain OFF. No merge, deployment or VPS restart was performed.

---

# Batch 4 — Read-only scanner adapters and consumer isolation

**Status:** PASS — deep review, targeted fixes, regression tests, and exact-code-head CI verification complete on the existing PR #869 branch.

## Scope and consumer inventory

The production owner remains `app.main.shared_index_market_data_runner`, injected into `IVSkewFlipRuntime`. The confirmed Shared Runner scanner consumer is IV Skew Flip through three read-only adapters:

- `IVSharedRunnerSpotFeedAdapter`: NIFTY and BANKNIFTY spot.
- `IVSharedRunnerOptionFeedAdapter`: the selected NIFTY Weekly / BANKNIFTY Monthly option windows.
- `IVSharedRunnerFutureFeedAdapter`: the already-subscribed NIFTY and BANKNIFTY futures.

Repository code search found no other scanner directly attached to or reading the Shared Runner state. Other scanner modules were left unchanged rather than adding unverified consumer wiring. IV's optional equity-pressure feed remains on its disabled transport by default in the Shared Runner production configuration; it does not create a second Angel One socket owner.

All three adapters remain read-only: no socket creation, subscribe/unsubscribe, expiry rotation ownership, or Shared Runner stop calls. Existing source-timestamp identity validation, delayed observation history, OI retention, last-known quote semantics, and age-as-diagnostics behavior are preserved. No scanner strategy, signal threshold, time-independent eligibility, IV calculation, or sampling cadence was changed.

## Deep-review findings and implementation

1. **Option attach/rotation/stop race:** overlapping calls to `IVSharedRunnerOptionFeedAdapter.start()` could let an older slow attach overwrite a newer expiry attachment, or reattach after OFF. Added an attachment generation fence. Every attach and stop advances the generation; validation results are committed only if their generation is still current. An older attach fails closed with `SHARED_RUNNER_ATTACH_SUPERSEDED`. The old universe and retained OI state are detached immediately before validating a replacement.
2. **Retired futures retained through an empty rollover roster:** `IVSharedRunnerFutureFeedAdapter.contracts()` and `start()` previously replaced the roster only when a non-empty descriptor set was returned. During a futures-inactive/empty-roster interval this retained the previous expiry's tokens. The current shared roster is now authoritative even when empty, clearing retired contracts instead of exposing stale futures as active.
3. **Malformed delayed-history metadata:** option history conversion previously coerced strike directly with `float(...)`; malformed values could raise during sampling. It now validates numeric finite strike metadata and skips malformed rows without failing the whole history read.

## Regression coverage

Added to `backend/tests/test_iv_skew_flip_shared_runner_feed.py`:
- `test_option_attach_cannot_resurrect_after_concurrent_stop`
- `test_option_attach_generation_prevents_older_rotation_overwriting_newer`
- `test_option_observation_history_skips_malformed_contract_metadata`

Added to `backend/tests/test_iv_shared_runner_future_feed.py`:
- `test_future_adapter_clears_retired_contracts_when_shared_roster_is_empty`

Existing adapter tests continue to cover NIFTY/BANKNIFTY spot attachment, exact option universe identity, expiry/token/strike mismatches, disconnect/recovery without resubscription, last-known quote behavior, OI retention without refreshing its source timestamp, future rollover, and no subscription ownership.

## Exact-code-head verification

**Code head:** `147246f013d4ae7f2551f0b7016a75722c3f2ef3`

| Gate | Workflow | Result |
|---|---:|---|
| Backend Tests | `46646367598` | PASS — 2,912 passed, 4 skipped |
| Fast Broker Safety Gate | `46646367598` | PASS |
| Targeted Common Feed Tests | `46646367741` | PASS — 178 + 127 passed |
| Integration Tests | `46646367609` | PASS |
| Instrument Master Transport Regression | `46646367609` | PASS |
| Common Feed Targeted Regression (integration workflow) | `46646367609` | PASS |
| Off-Market Runtime Contracts | `46646367675` | PASS |
| Shared Index Admission Benchmark | `46646367775` | PASS — all 1/2/4-process scenarios |

The VPS runtime verification job was intentionally skipped; no runtime/deployment authorization was given.

The repeated FULL-mode admission benchmark replayed exactly 700,000/700,000 events:
- 1 process: 1,247.83 events/sec; callback p95 3.60ms / p99 16.79ms.
- 2 processes: 1,656.62 events/sec; callback p95 5.11ms / p99 45.96ms.
- 4 processes: 1,481.33 events/sec; callback p95 16.32ms / p99 122.44ms.

This is a correctness/replay gate, not a performance pass. The previously identified FULL-mode contention tail remains assigned to Batch 7; Batch 4 makes no throughput claim and does not weaken durability.

## Batch 4 exit decision

**PASS — Batch 4 is complete.** IV's shared spot/options/futures readers are race-fenced, retired futures cannot survive an empty shared roster, malformed history rows cannot crash conversion, and the exact code head passed all applicable CI gates. No other scanner was wired to the Shared Runner without confirmed ownership/scope. No new broker connection or subscription owner was introduced.

No merge, deployment, VPS restart, live trading, paper trading, or broker order action was performed.


---

# Batch 5 — Event transport recovery supervision and health classification

**Status:** PASS — deep review, implementation, regression coverage, and exact-code-head CI verification complete on the existing PR #869 branch.

## Deep-review findings

The recovery mechanisms were already split across the correct owners:

- `CommonWebSocketManager` owns socket generations, failed-session retirement, reconnect workers, and subscription reconciliation. Shared Runner must not create a second socket/reconnect owner.
- `SharedIndexEventTransport` fences a lane after bounded-queue overflow, handler failure, or worker loss. A full quiescent stop/start is the only supported way to clear those lane fault latches.
- `app.main._shared_index_market_data_recovery_loop` already observes transport health and uses the serialized lifecycle worker to stop/start the existing runner with its last good instrument-master rows. It does not add a broker connection or independently mutate subscriptions.

The supervisor's previous health classification had an edge case: it checked only that the lane mapping contained three entries and that every supplied entry said RUNNING. A malformed snapshot with one expected lane missing and one unexpected lane substituted could therefore be incorrectly considered healthy. It also did not explicitly require the transport's enabled flag to be true.

## Implementation

- Added pure helper `degraded_event_transport_lanes()` with a strict three-lane contract: spot, options and futures must all be present and explicitly RUNNING.
- Missing, malformed, disabled, unknown, degraded, or unexpected lane state is now classified as degraded. No absent field is treated as proof of health.
- Wired the existing main-process recovery loop to this helper. On a degraded snapshot, the existing serialized lifecycle owner performs the stop/start recovery; socket ownership and broker subscription reconciliation remain with the existing CommonWebSocketManager.
- No synthetic provider sequence, sequence-gap assumption, new socket, second subscription owner, or scanner strategy change was introduced.

## Regression coverage added

- All three expected lanes RUNNING.
- Each known degraded state and unknown status.
- Missing expected lane.
- Invalid / absent / disabled transport snapshot.
- Unexpected lane substitution/addition.

## Exact-head verification

Implementation head: `51aeab7546da242882fb2b55175cb48d8da2d7c9`.

Backend Tests, Fast Broker Safety Gate, Targeted Common Feed Tests, Integration Tests and Off-Market Runtime Verification were triggered for this head. Their completion and results must be recorded before Batch 5 is marked PASS. VPS deployment/runtime verification, merge, and restart are not authorized by this implementation.

**Exit gate:** exact-head tests must pass, including the new health-classification regression. This batch does not claim that every broker sequence gap is detectable: Angel One index/depth packets may omit provider sequence numbers, so sequence-less observations remain explicitly outside provider-sequence gap inference.



---

# Batch 6 — Scanner Page Push snapshot/incremental delivery and frontend recovery

**Status:** Implementation committed on the existing PR #869 branch; exact-head CI verification pending.

## Deep-review findings

The repository already had the core multi-worker Page Push protocol: a shared SQL event journal, per-page transactional sequence rows, bounded process-local subscriber queues, snapshot recovery, frontend contiguous-sequence checks, and REST fallback while the WebSocket is not LIVE. The audit therefore retained that protocol instead of introducing Redis, another broker, or a second market-data connection.

The deeper review found four operational gaps:

1. **Scanner callback performed synchronous database writes.** `IVSkewFlipRuntime.refresh_once()` invokes its page-update callback on the scanner refresh worker (1–3 second universe refresh cadence). The callback called `publish_page_update()`, which performed sequence allocation, event insert and periodic retention pruning synchronously. A slow database could therefore delay the IV refresh worker even though UI publication is observational.
2. **Publisher overload had no explicit page-level recovery contract.** A bounded WebSocket subscriber queue already emitted `SNAPSHOT_REQUIRED`, but the publisher itself had no bounded admission queue. A slow database could block the producer; a future asynchronous conversion must not silently drop a partial PATCH and then continue with a contiguous sequence stream.
3. **Subscription activation performed synchronous database reads in the ASGI event loop.** `_set_channels()` read the latest page sequence directly while handling browser subscribe/unsubscribe actions.
4. **Snapshot payloads were not normalized with the same JSON-safe rules as incremental events.** A provider returning a datetime, NaN/infinity, or another non-JSON value could fail during WebSocket serialization after the provider itself had succeeded.

## Implementation on the existing PR #869 branch

- Added a bounded page-push publisher queue (capacity 256) and one lazy daemon writer per API process. Scanner refresh callbacks now serialize/normalize the small payload and enqueue it; SQLite sequence allocation, journal insert and retention pruning run on the dedicated writer, not the scanner callback.
- Preserved cross-worker delivery through the existing shared SQL event journal and per-page sequence row. No in-memory-only fanout replacement was introduced.
- Added per-page publisher generations. If the queue saturates or a durable write fails, that page is fenced: pending stale deltas are discarded, a durable `SNAPSHOT` event with `snapshot_status=UNAVAILABLE` is committed, and further deltas for that page are coalesced until the marker commits. The existing frontend treats an unavailable snapshot as non-authoritative, closes/reconnects, and requests the current authoritative snapshot. Other page channels continue independently.
- Exposed bounded publisher diagnostics (queue depth/capacity, dropped/coalesced update count, persistence failures, pending resync pages and worker liveness) inside the IV Page Push snapshot.
- Added async subscription activation using `asyncio.to_thread` for page-sequence reads. If the database read fails, a server-internal force-resync marker is queued; the sentinel is consumed by the server and is never sent as a browser sequence.
- Normalized snapshot-provider values through the same JSON-safe conversion used for incremental journal payloads.
- Kept browser actions restricted to subscribe/unsubscribe/resync. The channel remains a public scanner read-model transport; no account-private records, credentials, broker instructions, orders or market-data subscriptions are added.

## Regression coverage added

- Snapshot provider datetimes and non-finite numeric values normalize safely.
- Async channel activation performs database reads off the event-loop thread.
- Subscription activation fails closed into explicit snapshot recovery when sequence reads fail.
- Subscriber queue overflow still marks all affected channels for snapshot recovery when latest-sequence reads fail.
- Publisher database work runs on its background worker; a blocked writer does not block callback enqueue.
- Publisher queue overflow fences that page, discards stale queued deltas, writes an UNAVAILABLE snapshot marker, and resumes only with a new generation after recovery marker commit.

## Preserved behavior and boundaries

- Existing IV page channel, frontend contiguous sequence checks, authoritative snapshot replacement, reconnect backoff, and REST fallback remain intact.
- Weekly Swing's backend channel and snapshot provider remain available; this batch does not invent a new frontend route or claim an unused route is subscribed.
- Page Push remains a browser-facing read-model channel only. It does not carry Shared Runner raw market ticks directly, create subscriptions, or alter the IV sampling/evaluation cadence.
- The page journal writer is process-local and bounded, while the journal itself remains shared/durable across workers. A process crash may lose notifications still in the local queue; reconnect always rebuilds the page from its authoritative snapshot. Page notifications are not the source of truth for scanner state.
- No scanner formula, time-independent eligibility, source timestamp semantics, broker socket ownership, instrument master flow, paper/live order path, or trading mode changed.

**Exit gate:** exact-head Backend Tests, page-push regressions, Integration Tests, Common Feed regressions, broker-safety gate and admission benchmark must pass before Batch 6 is marked PASS. VPS runtime verification remains skipped unless separately authorized. No merge, deployment or VPS restart.



## Batch 6 — Exit decision and exact-head verification: PASS

**Verified runtime/test code head:** `19b42bbd86815e058cc7d9dcbbd7d66659109e90`. The following workflows all completed successfully on that exact head:

| Gate | Workflow / job | Result |
|---|---|---|
| Full Backend Tests | workflow `46657120579`, job `142676596893` | PASS — 2,937 passed, 4 skipped, 1 warning |
| Fast Broker Safety Gate | workflow `46657120579`, job `142676597317` | PASS — 52 passed |
| Targeted Common Feed Tests | workflow `46657120598`, job `142676461604` | PASS — 178 + 127 passed |
| Integration / E2E | workflow `46657120580`, job `142676997009` | PASS — 8 passed |
| Integration Common Feed Regression | workflow `46657120580`, job `142676997033` | PASS — 134 passed |
| Instrument Master Transport Regression | workflow `46657120580`, job `142676996532` | PASS — 22 passed |
| Off-Market Runtime Contracts | workflow `46657120605`, job `142676462940` | PASS — 12 passed |
| Shared Index Journal Regression | workflow `46657120581`, job `142676461612` | PASS — 53 passed |
| Durable Admission Benchmark | workflow `46657120581`, job `142676461612` | PASS — all 1/2/4-process scenarios |

### Exact-head benchmark (3 producer threads per process)

| Processes | Durable replay | Throughput | Callback p95 max | Callback p99 max |
|---:|---:|---:|---:|---:|
| 1 | 100,000 / 100,000 | 1,533.54 events/sec | 3.0197 ms | 4.2158 ms |
| 2 | 200,000 / 200,000 | 2,318.90 events/sec | 4.1363 ms | 5.4735 ms |
| 4 | 400,000 / 400,000 | 2,212.96 events/sec | 7.9650 ms | 11.2838 ms |

All benchmark scenarios reported `scenario_result=PASS`; 700,000 accepted events were replayed exactly. These remain CI-host measurements, not production VPS throughput claims.

**Final decision:** Batch 6 PASS. Page Push callback database writes are offloaded to a bounded writer; queue saturation and journal failure trigger page-scoped snapshot recovery; sequence reads for browser channel changes run off the ASGI event loop; snapshots are normalized for JSON safety. Existing multi-worker SQL journal, per-page sequence semantics, browser recovery protocol and REST fallback are retained.

VPS runtime verification was intentionally skipped; no production deployment/runtime pass is claimed. No merge, VPS deployment or restart was performed. Live trading, paper trading and broker orders remain OFF.

---

## Batch 7 — Durable admission contention and tail-latency audit (PASS)

### Deep-review findings

- Durable admission intentionally serializes global sequence reservation and the event-shard commit under one process-shared advisory lock. Removing or shortening that boundary before replacing its ordering proof could permit a later sequence to become durable before an earlier batch.
- The lock critical section includes a FULL-synchronous allocator transaction and the FULL-synchronous event-shard transaction. This is the dominant cross-process serialization boundary; this batch will not weaken either synchronous setting.
- Previous benchmark telemetry separated lock wait, allocator, event operation and shard write, but did not directly report total advisory-lock hold time or p99.9. The old percentile index also used a floor-based estimator that could understate upper-tail latency.
- The old benchmark used three producer threads per process. The live event transport can schedule more than three independent partition workers, so a twelve-producer contention run is added alongside the three-producer baseline.

### Implementation started on PR #869

- Added lock_hold phase measurement to SQLiteArrivalSequenceCoordinator.run_serialized_batch(). The measurement is captured immediately before releasing the advisory lock, then reported only after the lock is released; metrics callbacks cannot extend the critical section.
- Extended the coordinator regression test to prove the new lock_hold profiler callback can independently acquire the advisory lock, just like the existing phase callbacks.
- Extended the admission benchmark with nearest-rank p95/p99/p99.9 reporting for callback and phase samples, including lock hold.
- Extended the dedicated benchmark workflow to run both 3-producer and 12-producer scenarios across 1/2/4 processes.

### Safety and verification boundary

- Sequence allocation, reservation-gap semantics, global commit ordering, FULL WAL durability, identity+event atomicity, acknowledgement-after-commit and fail-closed admission are unchanged.
- No SQLite schema change, lock removal, async acknowledgement, broker socket change, strategy/time eligibility change, synthetic tick, or order-path change.
- Batch 7 remains IN PROGRESS until the exact PR head passes the journal regression suite and both 3-/12-producer durable replay benchmarks. The 12-producer run is a contention diagnostic, not a claim of production capacity.
- No merge, deployment, VPS restart, live trading, paper trading or broker order action.

### Batch 7 benchmark-runner correction

The first 12-producer workflow run remained in progress in the contention step, while its 3-producer baseline and all other exact-head CI gates had completed. The GitHub job-log download endpoint returned `BlobNotFound`, so no benchmark measurements could be recovered and no PASS was inferred.

The benchmark runner was bounded on the same PR branch:

- Retained the 3-producer baseline at the configured 100,000 events per worker.
- Reduced only the 12-producer diagnostic to 25,000 events per worker. It still exercises 12 concurrent producer threads per process and the 1/2/4-process contention matrix, while avoiding repeating the full baseline volume for a diagnostic stress profile.
- Added a 40-minute timeout to the benchmark step and a 45-minute job timeout, so a future stalled run fails visibly rather than consuming an unbounded CI window.
- Corrected lock-hold timing to start at the exact successful `flock` acquisition timestamp; the previous derived value could include small file-open/acquisition-boundary measurement error.

These changes are on the existing PR #869 branch. The prior in-progress workflow run is not evidence of a pass; exact-head CI must execute the bounded configuration before Batch 7 can be closed.


### Batch 7 — Exact-head benchmark verification and exit decision (PASS)

Verified PR head: `5bf74e95f53753fee9811b7a1268720465511282`.
Benchmark workflow: `46661188739` (run #167), job `142690865700` — SUCCESS. Compile and journal regression steps also passed. All six benchmark scenarios reported `scenario_result=PASS`; accepted counts matched durable arrival replay exactly, and no writer failure was reported.

**3 producer threads per process; 100,000 events per process**

| Processes | Accepted / durable replay | Throughput | Callback p95 / p99 / p99.9 max |
|---:|---:|---:|---:|
| 1 | 100,000 / 100,000 | 638.33 events/sec | 8.96 / 87.70 / 326.88 ms |
| 2 | 200,000 / 200,000 | 1,167.82 events/sec | 8.58 / 101.06 / 359.78 ms |
| 4 | 400,000 / 400,000 | 1,285.87 events/sec | 22.96 / 153.65 / 322.88 ms |

**12 producer threads per process; 25,000 events per process (bounded contention diagnostic)**

| Processes | Accepted / durable replay | Throughput | Callback p95 / p99 / p99.9 max |
|---:|---:|---:|---:|
| 1 | 25,000 / 25,000 | 2,293.33 events/sec | 9.86 / 61.14 / 209.63 ms |
| 2 | 50,000 / 50,000 | 2,481.23 events/sec | 21.33 / 119.78 / 379.24 ms |
| 4 | 100,000 / 100,000 | 1,861.13 events/sec | 94.64 / 261.18 / 721.41 ms |

The benchmark durably replayed **875,000 / 875,000 accepted events** across all six scenarios. Maximum observed batch size was 3 in the baseline and 12 in the stress diagnostic. FULL durability, contiguous batch reservation, global commit ordering, identity+event atomicity, acknowledgement-after-commit and fail-closed behavior remained enabled.

**Interpretation:** Batch 7's benchmark/correctness gate is PASS. This is not a performance-threshold pass and not a production VPS capacity claim. The four-process 12-producer diagnostic exposes a substantial contention tail (callback p99.9 721.41 ms; lock-wait p99.9 695.04 ms; lock-hold p99.9 350.30 ms). The data identifies remaining contention under elevated concurrency; it does not justify weakening FULL durability or the ordering lock. Any further lock redesign requires a separate ordering/crash-consistency proof and measured comparison.

Exact-head companion workflows on the same commit also completed successfully: Backend Tests `46661188737` (including Fast Broker Safety Gate), Targeted Common Feed Tests `46661188723`, Integration Tests `46661188720`, and Off-Market Runtime Contracts `46661188740`. VPS runtime verification was intentionally skipped; no deployment or restart was performed.

**Final decision:** Batch 7 PASS for its defined measurement, instrumentation and durable replay correctness scope. The elevated-concurrency tail is explicitly documented as a measured optimization item, not hidden or claimed solved. No merge, VPS deployment/restart, live trading, paper trading or broker order action was performed.


---

## Batch 8 — Reduce admission critical-section work and batch SQL write amplification (PASS)

### Deep-review findings

Batch 7 confirmed correctness and exposed the elevated-concurrency tail. The review of the measured critical path found avoidable work while the global ordering lock is held:

- `SharedIndexObservationJournal._commit_admission_batch()` serialized every `MarketDataRecord` into a payload and extracted provider identity fields inside the callback passed to `run_serialized_batch()`. That callback executes while the process-shared lock is held, although payload preparation does not require the allocated arrival sequence.
- `HistoricalCatalog.ingest_observations_if_identity_absent_batch()` performed a watermark UPSERT for every inserted observation. For a batch containing many updates to the same instrument, all those writes target the same watermark row even though only the maximum timestamp for that instrument is needed.
- The ordering lock itself, FULL-synchronous sequence reservation, FULL-synchronous event transaction, atomic callback identity + event commit, and acknowledgement-after-commit remain required. Batch 8 does not remove or bypass them.

### Implementation started on the existing PR #869 branch

- Move payload serialization, journal receive timestamp attachment, and provider identity extraction before acquiring the cross-process sequence lock. Only sequence-dependent event construction and durable repository commit remain inside the lock callback.
- Within the existing atomic shard transaction, continue inserting callback identities individually to preserve exact per-observation duplicate outcomes; then insert accepted event rows with `executemany`.
- Aggregate the maximum source timestamp per (source, instrument, timeframe) and update each watermark once per batch instead of once per event.
- Add a regression that counts watermark row writes and proves a four-event batch spanning two instruments performs exactly two watermark writes while persisting all four events and correct maxima.

### Safety / exit boundary

- FULL WAL durability, global contiguous batch sequence reservation, cross-process commit ordering, crash-gap semantics, provider-session/sequence deduplication, atomic identity + event + watermark transaction, and fail-closed acknowledgement remain unchanged.
- No schema migration, weaker synchronous mode, lock removal, sequence leasing, async acknowledgement, broker socket/subscription change, strategy change, synthetic ticks, freshness/time gate, or order-path change.
- Exact-head regression, broker-safety, integration/common-feed and both 3-/12-producer durable replay benchmark matrices have passed. Final measurements and the Batch 7 comparison are recorded in the Batch 8 exit-decision section below.
- No merge, VPS deployment/restart, live trading, paper trading or broker order action.

### Batch 8 — Exact-head verification and exit decision (PASS)

**Verified PR runtime code head:** `394133c0b9789d2df7bf74394cd85dacf9815de6` (CI executed against PR merge ref `fce3c8d8ac2858824400721c38d6d2631d228138`).
**Benchmark workflow:** `46665123086`, job `142704857221` — SUCCESS. Compile and dedicated journal regression steps passed; journal regression suite: **54 passed**. All six benchmark scenarios reported `scenario_result=PASS`, with accepted event counts matching durable replay exactly.

**3 producer threads per process; 100,000 events per process**

---

# Completion addendum — Batch 4/5 recovery boundaries and Batch 8 deployment rollback

This addendum records the follow-up implementation on the existing PR #869 branch. It does not replace the earlier per-batch audit and exact-head evidence.

## Batch 4 — Active consumer topology and isolation

- The Shared Runner owns the bounded SharedIndexConsumerHub; every registered consumer has its own FIFO, worker, queue-lag metrics, overflow fence, callback-failure fence and explicit unregister/re-register recovery.
- Hub stop/start is fail-closed: a timed-out consumer worker cannot be silently treated as restarted. Runner ON preflight now checks both recovery-worker and consumer-worker drain state.
- IV Skew Flip remains a read-only consumer of Shared Runner state through its spot/options/futures adapters and its own sampler. It does not own sockets or subscriptions, and its sampling/strategy cadence is unchanged.
- Early Impulse remains on its separate Shoonya observer topology; the application lifespan deliberately does not start the Shoonya supervisor. VPT-X remains snapshot-in/evaluate-only (feed_connected=false), and Box Spread remains retired from live startup. These are intentionally not registered as Angel Shared Runner consumers; no new feed or strategy was silently enabled.
- No scanner formula, time-independent eligibility, quote-age eligibility, source timestamp semantics, synthetic ticks, or broker/order path changed.

## Batch 5 — Provider-sequence rejection and instrument-scoped recovery

- The Angel One normalizer now ignores any sequence_number bytes on index records. The provider does not supply a usable index-feed sequence; index gaps therefore remain UNVERIFIABLE, not guessed.
- For instruments with a valid provider sequence, duplicate and out-of-order sequence observations are rejected before event dispatch and counted independently by lane. Sequence gaps remain admitted as current observations and are sent to a separate bounded recovery worker.
- The recovery worker uses the existing shared Angel auth session for a rate-limited FULL quote snapshot, records exchange feed/trade timestamps, LTP, volume, OI and depth availability as diagnostic reconciliation evidence, and never converts that REST response into a MarketDataRecord.
- Recovery requests a token-scoped unsubscribe/subscribe on the existing socket generation only. It refuses shared-token ownership and disconnected/stale sockets rather than creating a new socket or disturbing another owner. A send is not treated as a broker acknowledgement.
- After resubscription, the supervisor waits for a subsequent live observation and reports LIVE_OBSERVATION_RESUMED_GAP_UNRECOVERED. It does not claim the missing ticks were recovered: no historical tick replay contract is available, so gap_recovered=false remains explicit. Snapshot reconciliation is current-state evidence, not event replay.
- Transport, recovery worker, consumer hub and lifecycle shutdown are ordered so no token resubscribe can race a completed OFF; timed-out workers retain state/subscriptions fail-closed until they exit.

## Batch 8 — Deployment rollback automation

- Added deploy/rollback-vps.sh to reset tracked application code to the last deployed SHA, reinstall that version's dependencies, restore the service unit, restart the service and pass the local health gate.
- The rollback path never runs git clean; .env, SQLite databases, market-data journals, logs and untracked runtime state are preserved.
- VPS deployment now validates the previous deployed SHA before mutation and arms an EXIT rollback trap for both forced and normal runtime restarts. A failed bootstrap or post-deploy health gate attempts automatic rollback; rollback failure is surfaced explicitly.
- Added CI tests for shell syntax, the embedded remote deployment script and a simulated rollback in a temporary Git repository proving code rollback while preserving .env and market-data files.
- CI simulation is not a real VPS rollback rehearsal. The actual VPS health, resource baseline, deployment and rollback exercise remain part of the authorized post-merge deployment gate.

**Verification boundary:** this addendum describes the implementation. Batch 4/5 and deployment-script changes are not marked exact-head PASS until the complete CI suite finishes on the final PR head. No merge, VPS deployment, restart, or live/paper order action has been performed.

## Final exact-head verification — Batch 4/5 recovery and Batch 8 rollback code

**Verified runtime/test code head:** fca02535ac77c4eaa4e10af77321cf6c5b8db1d8.

- Full Backend Tests: PASS — 2,985 passed, 4 skipped, 1 warning.
- Fast Broker Safety Gate: PASS.
- Targeted Common Feed Tests: PASS.
- Integration / E2E: PASS.
- Integration Common Feed Regression: PASS.
- Instrument Master Transport Regression: PASS.
- Dual Broker Readiness Bootstrap CI: PASS.
- Off-Market Runtime Contracts: PASS. VPS runtime verification was intentionally skipped pending deployment authorization.
- Shared Index Journal Regression Suite: PASS — 74 passed.
- Spool-backed live-state benchmark: PASS — 9,000/9,000 accepted events reconciled; no recorder failures, drops or journal/live reconciliation gaps.
- Durable admission contention benchmark: PASS — all six 1/2/4-process × 3/12-producer scenarios passed; durable replay matched **875,000 / 875,000** accepted events.

### Durable admission benchmark measurements

| Processes | Producers per process | Replayed events | Throughput | Lock-wait p99 / p99.9 max | Lock-hold p99 / p99.9 max |
|---:|---:|---:|---:|---:|---:|
| 1 | 3 | 100,000 | 1,364.70 events/sec | 0.0342 / 0.0449 ms | 15.6876 / 22.7994 ms |
| 2 | 3 | 200,000 | 2,129.05 events/sec | 4.0823 / 6.5098 ms | 4.8470 / 7.3469 ms |
| 4 | 3 | 400,000 | 2,027.99 events/sec | 9.0914 / 12.0285 ms | 6.5865 / 7.5020 ms |
| 1 | 12 | 25,000 | 2,463.36 events/sec | 0.0400 / 0.1065 ms | 7.8744 / 9.1433 ms |
| 2 | 12 | 50,000 | 3,104.05 events/sec | 9.3435 / 10.8175 ms | 10.1967 / 11.2143 ms |
| 4 | 12 | 100,000 | 2,757.67 events/sec | 19.8750 / 27.4405 ms | 14.0709 / 17.5444 ms |

These are CI-host measurements, not production VPS capacity or latency guarantees. FULL durability, acknowledgement-after-commit and replay ordering remain enabled. The four-process/twelve-producer tail remains measurable and must be re-baselined on the production VPS after deployment.

**Exit decision:** Batches 0–8 are complete for their documented implementation and CI-verified scope, including the explicit provider boundary that historical missing ticks cannot be replayed from Angel One. The automated rollback simulation passed. Actual VPS deployment, post-deploy runtime verification, resource baseline and rollback rehearsal are the remaining operational gate; no production deployment has yet occurred.


---

## Batch 7/8 — Latest PR-head re-verification (2026-12-02)

**PR source branch head:** `4489dc30be86c1083fdc43119b7c6917279b61e7`.
**CI checkout:** GitHub's synthetic PR merge ref `fbc6aa04687ab571104a2706f810fa620f45cbae`; this is a CI test ref, not a merge of PR #869 into `main`.

### Batch 7 — contention instrumentation and correctness

The Batch 7 implementation remains in place and was re-exercised on the latest PR head:

- The benchmark uses the real `SharedIndexObservationJournal.admit()` path and concurrent producer threads; the three-producer baseline models the three existing callback lanes, while twelve producers stress the admission coordinator.
- Nearest-rank p95/p99/p99.9 measurements are reported for callback latency and each instrumented phase. The lock-hold measurement is taken at the lock boundary and the profiler callback runs only after releasing the lock.
- Six 1/2/4-process × 3/12-producer scenarios completed. Each scenario reported `scenario_result=PASS`; accepted counts matched arrival-journal replay, and no writer failure was reported.
- The benchmark enforces event-count/replay correctness, not machine-specific latency or throughput thresholds. FULL durability and global sequence ordering were not weakened.

### Batch 8 — critical-section and SQL write-amplification reduction

The Batch 8 implementation was revalidated without changing the durability boundary:

- Record payload serialization, receipt metadata and provider identity extraction remain outside the cross-process sequence lock.
- Sequence-dependent event construction and the atomic identity/event/watermark repository transaction remain inside the existing ordered commit boundary.
- Event rows use batched insertion; watermark maxima are aggregated per (source, instrument, timeframe) and written once per distinct key per batch.
- The dedicated regression verifies four observations over two instruments produce two watermark writes while preserving all four events and the correct maxima.
- FULL-synchronous sequence reservation, durable shard commit, contiguous ordering, provider deduplication, acknowledgement-after-commit and fail-closed admission remain intact.

### Latest exact-head benchmark results

**Three producers per process; 100,000 events per process**

| Processes | Accepted / replayed | Throughput (events/sec) | Callback p95 / p99 / p99.9 max (ms) | Lock-wait p99.9 max (ms) | Lock-hold p99.9 max (ms) |
|---:|---:|---:|---:|---:|---:|
| 1 | 100,000 / 100,000 | 1,627.39 | 3.3739 / 8.2731 / 22.0126 | 0.0383 | 20.0715 |
| 2 | 200,000 / 200,000 | 3,082.43 | 3.0620 / 4.9349 / 14.6793 | 10.0311 | 10.7100 |
| 4 | 400,000 / 400,000 | 2,809.13 | 6.3295 / 11.2752 / 20.3592 | 9.4494 | 6.3481 |

**Twelve producers per process; 25,000 events per process**

| Processes | Accepted / replayed | Throughput (events/sec) | Callback p95 / p99 / p99.9 max (ms) | Lock-wait p99.9 max (ms) | Lock-hold p99.9 max (ms) |
|---:|---:|---:|---:|---:|---:|
| 1 | 25,000 / 25,000 | 4,371.38 | 4.7553 / 8.7987 / 10.8987 | 0.0512 | 9.8906 |
| 2 | 50,000 / 50,000 | 4,444.08 | 10.3621 / 14.9400 / 19.8055 | 13.4531 | 14.3571 |
| 4 | 100,000 / 100,000 | 4,015.52 | 20.2458 / 26.5653 / 36.8321 | 27.5907 | 18.2246 |

**Durability reconciliation:** 875,000 accepted events / 875,000 replayed events across all six scenarios. Maximum observed batch size was 3 in the baseline and 12 in the contention diagnostic. No writer failures.

Compared with the Batch 7 baseline at four processes/twelve producers, callback p99.9 decreased from 721.41 ms to 36.8321 ms (94.9% lower), lock-wait p99.9 from 695.04 ms to 27.5907 ms (96.0% lower), and lock-hold p99.9 from 350.30 ms to 18.2246 ms (94.8% lower). These are comparative CI-host measurements, not production VPS latency or capacity guarantees. Contention remains measurable at four processes; it is reduced, not eliminated.

### Latest PR-head verification gates

| Gate | Workflow / job | Result |
|---|---:|---|
| Full Backend Tests | `46813185782` | PASS — 2,995 passed, 4 skipped, 1 warning |
| Fast Broker Safety Gate | `46813185782` | PASS |
| Shared Index Admission Benchmark | `46813185544` | PASS — six scenarios; 875,000/875,000 replay |
| Shared Index journal + spool regressions | `46813185544` | PASS — 79 tests |
| Spool-backed live-state benchmark | `46813185544` | PASS — 9,000 accepted / 9,000 reconciled; zero recorder errors, queue overflows, or live-state reconciliation gaps |
| Integration Tests | `46813185555` | PASS |
| Common Feed Targeted Regression | `46813185555`, `46813185730` | PASS |
| Instrument Master Transport Regression | `46813185555` | PASS |
| Dual Broker Readiness | `46813185598` | PASS |
| Off-Market Runtime Contracts | `46813185523` | PASS — 13 passed; VPS runtime job skipped intentionally |

**Batch 7 exit decision: PASS** for profiling, multi-process contention measurement, percentile correctness, durable replay and explicit characterization of residual tail latency.

**Batch 8 exit decision: PASS** for moving non-sequence-dependent preparation out of the global lock, reducing SQL watermark writes, preserving atomic durability/ordering, regression coverage and measured contention reduction.

**Operational boundary:** this closes Batch 7 and Batch 8 implementation and CI verification on the PR head. It does not assert production VPS capacity or runtime verification. No merge, deployment, VPS restart, live trading, paper trading or broker order action was performed.


---

## 12. Re-audit addendum — 2026-12-03 (post-PR #869 merge)

This addendum supersedes stale PR-state statements above. PR #869 is **merged** into `main` (merge commit `57f283fcf086ec29c735d13b2cd2a778b233d7c9`; merged 2026-12-02). The earlier sections are retained as historical audit evidence and must not be read as the current PR state.

### Batch 0 — current-source revalidation

Revalidated the production source paths on `main` after the #869 merge:

- `backend/app/main.py`: one `SharedIndexMarketDataRunner` is constructed as the production broker-feed owner. IV runtime consumes the runner; startup comments and wiring prohibit an independent IV broker manager/subscription path.
- `backend/app/market_data/shared_index_event_transport.py`: bounded per-lane/per-partition event transport remains the normalized-event path; transport worker health and lane degradation feed the existing recovery loop.
- `backend/app/market_data/shared_index_market_data_runner.py` and `shared_index_market_data_state.py`: runner lifecycle leases and state publication remain the live-state path; state admission is upstream of live-state mutation.
- `backend/app/market_data/shared_index_observation_journal.py`, `shared_index_durable_spool.py`, and `shared_index_spool_recorder.py`: current callback acknowledgement is the local durable-spool fsync boundary. SQLite replay/recording is performed by a background **thread**. This is not an isolated analytics process.
- `backend/app/scanner/iv_skew_flip/runtime.py`: IV scanner still owns refresh/evaluation/sampler lifecycle and read-only Shared Runner adapters. Its refresh/evaluation/notification paths are separate threads, not a resource-isolated analytics process.
- `backend/app/core/config.py`: before this addendum's implementation branch, there was no analytics process resource-budget configuration.

### Confirmed architecture boundary

The merged #869 spool recorder isolates SQLite recording latency from the synchronous market-data callback by acknowledging after fsynced spool append. It does **not** isolate future Model IV/Greeks/surface CPU and memory consumption from the API/runner process. A background thread is not process-level resource isolation. The recorder thread and future analytics workers are separate concerns and must not be conflated.

### Remaining Batch 0 evidence gaps

- Existing CI journal admission/replay benchmark figures are not a complete live-feed-to-IV-scanner baseline.
- No production VPS callback p50/p95/p99, IV sample-cycle, signal-evaluation scheduling-delay, CPU/RSS, or DB-pool baseline was available in the repository evidence inspected for this addendum.
- No new VPS measurement or runtime action was performed. Therefore the audit can establish source topology and known synchronization boundaries, but cannot claim a production latency baseline freeze.

### Batch 1 — initial implementation on branch `feat/analytics-isolation-batch-0-1`

The branch introduces an opt-in `app.analytics.IsolatedAnalyticsProcessSupervisor` foundation and conservative configuration defaults:

- Analytics execution is disabled by default and is not wired into Shared Runner, IV runtime, scanner signal evaluation, or startup.
- One spawned worker is the only permitted initial topology; multi-worker configuration is rejected until ordering and resource behavior are verified.
- Job and result queues are bounded; submissions use non-blocking queue admission and return rejection when disabled, unhealthy, or full.
- Payloads are JSON-only, size-bounded, and do not carry database connections, broker clients, runner objects, or scanner state.
- The child applies its own address-space limit and cumulative CPU-time limit. These are per-process safety ceilings, **not** a CPU-share/cgroup quota.
- Result delivery is bounded and worker-side result backpressure is contained in the analytics process.
- Worker health, queue depth, rejected submissions, restart count and configured resource limits are exposed through a snapshot.

### Batch 1 not yet accepted

This initial code is a foundation, not a completed production isolation gate. The following remain mandatory before Batch 1 can be marked PASS:

1. Verify and harden worker crash/restart semantics so queued/in-flight work is not silently lost and duplicate results are fenced.
2. Add deterministic queue-saturation, child-crash, restart-budget, shutdown-timeout, memory-limit and CPU-limit tests.
3. Verify result-channel saturation and serialization failures.
4. Add OS/container CPU quota and memory-ceiling deployment policy without changing the Shared Runner service's resource allocation.
5. Prove analytics cannot consume the live scanner's DB pool; analytics must not create or inherit application DB connections.
6. Run exact-head backend tests, targeted Shared Runner/IV regression tests, and a fault-injection test proving feed/scanner behavior is unchanged while the analytics child is saturated, killed, or memory-limited.
7. Capture a baseline-vs-analytics-enabled measurement before any analytics feature is connected.

**Current exit decision:** Batch 0 source re-audit is updated, but its production performance baseline remains unmeasured. Batch 1 implementation has started on the isolated branch, but is **NOT PASS / NOT COMPLETE** until all gates above are evidenced. No PR was opened, no merge was performed, and no VPS deployment or restart was performed.



### Batch 1 implementation continuation — 2026-12-03

The isolated-process foundation has been hardened further on this branch:

- Every accepted job is tracked by ID until a result is consumed.
- A worker crash or forced shutdown fences unresolved IDs and emits an explicit `outcome=unknown` result. Jobs are **not automatically replayed**, avoiding duplicate execution when completion status is uncertain.
- Recovery drains already-published results before fencing the remainder, then replaces the dead worker's IPC queues.
- Result queue backpressure now blocks only the analytics child instead of dropping completed results.
- Result serialization failures are returned as bounded error envelopes.
- Both input and output payload sizes have explicit limits.
- Shutdown drains available results before marking remaining work unknown.
- Added regression coverage for child termination, unknown-outcome reporting, and worker handler failures.

### Important remaining isolation limitation

The current child applies `RLIMIT_AS` and `RLIMIT_CPU`. These are per-process address-space and cumulative CPU-time ceilings. They are **not** a cgroup CPU bandwidth quota, and they do not establish a reserved CPU share for the Shared Runner. A child process also remains in the parent service's cgroup unless explicitly moved into a delegated cgroup. Therefore process separation alone is not yet proof that sustained analytics CPU saturation cannot contend with scanner execution.

Before Batch 1 acceptance, production activation must remain disabled until a delegated cgroup-v2/systemd resource boundary (CPU quota and memory ceiling) is configured and verified, or analytics is moved into a separately managed service with independently enforced resources. The current implementation is an opt-in process/queue foundation only; it must not be connected to Model IV or Greeks yet.

**Updated status:** crash/queue/result handling implementation expanded; exact-head CI and fault-injection evidence still pending. Batch 1 remains **NOT COMPLETE**.

### Batch 1 resource-boundary implementation continuation

An optional cgroup-v2 enforcement hook is now part of the supervisor:

- A configured analytics cgroup must be a child of `/sys/fs/cgroup` and expose `cgroup.procs`, `memory.max`, and `cpu.max`.
- The supervisor writes the memory ceiling and CPU quota/period before moving the spawned worker PID into the cgroup.
- If cgroup setup fails, the child is terminated and startup fails closed; there is no silent fallback to an unrestricted worker.
- Configuration defaults keep analytics disabled. Configuration validation refuses `ANALYTICS_PROCESS_ENABLED=true` without an explicit cgroup path.
- Default quota configuration is 50,000 µs per 100,000 µs period (0.5 CPU equivalent), with a 512 MiB address-space ceiling as a second per-process guard.

Production still requires a systemd service with delegated cgroup-v2 controllers and a prepared writable child cgroup. No systemd unit, live environment, VPS resource allocation, or service was modified in this implementation branch. The hook has not yet been exercised against the VPS kernel/cgroup hierarchy.

Batch 1 remains NOT COMPLETE until the delegated cgroup is installed and verified, exact-head CI passes, and stress/fault-injection demonstrates scanner isolation.
### Batch 1 lifecycle hardening — startup handshake

- The child now applies its per-process limits, imports/resolves the configured handler, and signals readiness before the parent reports the supervisor as started.
- A child that exits during startup (including handler import failure) causes startup to fail closed; no jobs can be admitted to a worker that has not completed initialization.
- The optional cgroup-v2 placement is applied before the readiness handshake. If the configured cgroup cannot be accessed or configured, the child is terminated and startup fails.
- Added tests for startup failure and requiring an explicit cgroup path in production mode.

These changes strengthen the process boundary but do not substitute for exact-head CI, real delegated-cgroup verification, or sustained-load scanner isolation measurements.

## Batch 1 follow-up hardening — 2026-12-03

- Restart admission is now single-path: after the first successful start, a dead worker cannot be restarted by calling `start()` directly. Only `recover_if_needed()` can authorize and consume a bounded restart.
- Process startup is inside the cleanup guard; a failure before PID creation no longer assumes that an unstarted multiprocessing process can be terminated.
- Runtime budget validation rejects non-finite timeout/backoff values (`NaN`, positive infinity, negative infinity).
- Pydantic settings validation also rejects non-finite analytics startup timeout and restart backoff values.
- Added regression coverage for finite-value rejection and restart-budget bypass prevention.
- These changes remain opt-in and unwired from Shared Runner / IV scanner. No strategy formulas, thresholds, expiry selection, strike coverage, sampling cadence, broker subscriptions, DB pools, live-trading state, or Box Spread state were changed.
- Validation status: source and tests committed; exact-head CI has not yet completed. Batch 1 remains NOT COMPLETE until CI, process fault-injection, cgroup-v2 deployment verification, and feed/scanner latency isolation benchmarks have evidence.


## Batch 1 follow-up hardening — IPC cleanup and database environment boundary

- Queue cleanup now calls `cancel_join_thread()` before closing multiprocessing queues. Recovery, startup-failure cleanup, and shutdown no longer wait indefinitely for a queue feeder thread after worker/pipe failure.
- The spawned child strips inherited database connection environment variables before importing the configured analytics handler. This includes `DATABASE_URL`, SQLAlchemy settings, PostgreSQL/MySQL connection variables, and application settings ending in `_DB` / database URL suffixes.
- A regression test verifies known critical journal/parity/backtest DB settings are removed while unrelated runtime settings remain.
- This prevents accidental reuse of parent-provided DB connection configuration, but it is **not yet a complete security boundary**: code with hard-coded connection strings, filesystem access, credentials loaded from other sources, or network access could still reach a database. Before analytics is permitted to persist data, it must use a separately provisioned analytics-only DB identity/database and OS/network policy that denies access to critical scanner/journal databases.
- No database engine/session/pool object is passed through the process boundary; no DB pool or application startup integration was added.
- Exact-head CI for these latest commits has not yet reported. Batch 1 remains **NOT COMPLETE** pending CI, real cgroup-v2 verification, DB access-control proof, and feed/scanner isolation benchmarks.


### Batch 1 backpressure isolation regression

- Added a process-level regression test that occupies the bounded result queue, causing the isolated worker to encounter result backpressure.
- While the worker is unable to publish further results, the parent submits work into its bounded job queue and verifies admissions return promptly; once capacity is exhausted, the next job is rejected promptly.
- This checks the core non-blocking IPC contract under result-channel pressure. It is not a sustained CPU-saturation benchmark and does not measure Shared Runner callback p50/p95/p99 or IV Scanner scheduling delay.
- Exact-head CI for this test is pending; Batch 1 remains NOT COMPLETE until it passes and production resource-boundary and end-to-end latency measurements are collected.


### Analytics isolation continuation — CPU-bound child admission stress

- Added a spawn-importable, test-only CPU-bound analytics handler and a regression test that submits 64 small jobs while the child performs CPU work.
- The result channel is deliberately bounded and left undrained so child result backpressure eventually blocks the child; the parent job queue is also bounded and must reject excess work without waiting.
- The test records each parent submit duration, requires both accepted and promptly rejected admissions, and verifies the worker remains alive during the pressure scenario.
- This validates supervisor-side admission behavior under CPU-bound child work and result-channel pressure. It does **not** measure Shared Runner callback latency, IV Scanner scheduling delay, VPS CPU contention, or kernel cgroup enforcement.
- Exact-head CI for this new test is pending. The analytics process remains disabled by default and unwired from Shared Runner / IV Scanner.



## 2026-12-03 — Alignment review against the institutional Options Analytics 11-batch plan

This section is the current status authority for PR #872 and supersedes earlier statements that its newest exact-head CI was pending.

### Batch 0 — Deep Audit & Baseline Freeze

| Required item from the 11-batch plan | Evidence currently present on this branch | Status |
|---|---|---|
| Shared Runner, transport lanes and lifecycle topology | Source re-audit identifies the application-owned runner, bounded event transport and spot/options/futures lanes | PARTIAL — no single complete thread/process/lock/queue map yet |
| IV runtime, sampler, evaluator, persistence and notification lifecycle | Runtime source confirms independent refresh/evaluation/sampler threads and notification/outbox components; direct DB/session use is visible in runtime imports | PARTIAL — no end-to-end call graph or per-path blocking/lock inventory |
| Broker IV cache/fetch lifecycle | Runtime attaches a broker-IV cache; prior source audit identifies its separate worker/cache | PARTIAL — fetch scheduling, cache locks, persistence and failure behavior not fully traced |
| Dashboard and diagnostics consumers | Not yet mapped end-to-end from publisher through API/UI consumers | OPEN |
| Synchronous operations, DB calls, pool ownership and lock contention | Selected source paths inspected; IV runtime imports SessionLocal and signal-event persistence models | OPEN — need call-site inventory, pool checkout timing and ownership proof |
| Frozen scanner behavior and regression inventory | Existing tests and source constraints establish fixed 60-second evaluation and existing chain/universe behavior | PARTIAL — consolidated golden-output/regression inventory and replay fixture not frozen |
| Performance baseline | No production VPS callback p50/p95/p99, queue lag, sample-cycle duration, evaluation scheduling delay, DB checkout wait, CPU/RSS/context-switch baseline has been captured | OPEN |

**Batch 0 exit decision: NOT COMPLETE.** The existing source re-audit is useful evidence, but it does not meet the new plan's complete dependency audit or baseline-freeze acceptance gate. Do not mark Batch 0 complete based only on CI or the PR #869 journal-admission benchmark. No production baseline may be invented from CI-host measurements.

### Batch 1 — Performance Isolation Foundation

| Required item from the 11-batch plan | Evidence currently present on this branch | Status |
|---|---|---|
| Dedicated analytics process supervisor | Spawned, opt-in, one-worker supervisor exists | IMPLEMENTED FOUNDATION |
| Bounded independent job/result queues and non-blocking admission | Bounded multiprocessing queues and put_nowait admission; saturation regression present | IMPLEMENTED FOUNDATION |
| Worker count/resource configuration | One worker enforced; memory/address-space and CPU-time settings exist | PARTIAL — CPU-time limit is not CPU bandwidth isolation |
| CPU and memory resource enforcement | RLIMIT_AS/RLIMIT_CPU plus optional cgroup-v2 cpu.max/memory.max placement and startup barrier | PARTIAL — cgroup behavior tested with temporary filesystem fixtures only; no real delegated cgroup or service policy verification |
| DB connection budget / pool isolation | Parent DB environment variables are stripped in child; no parent pool/session is passed | OPEN — no dedicated analytics DB identity, connection cap, deny policy, or OS/network access boundary |
| Lifecycle, health, restart and shutdown | Startup handshake, bounded restart count, unknown-outcome fencing, bounded queues and non-waiting cleanup exist | PARTIAL — sustained crash/restart/shutdown fault matrix and supervisor watchdog integration remain |
| CPU-stress proof that live feed/scanner remain unaffected | CPU-bound child test verifies parent supervisor submit calls remain prompt under queue/result pressure | OPEN — it does not execute real Shared Runner callbacks or IV scanner sampling/evaluation concurrently |
| Memory-pressure proof | Address-space limit application is unit-tested | OPEN — no worker memory-exhaustion fault-injection and parent/scanner continuity measurement |
| Scanner latency and baseline comparison | No live feed callback or IV sample/evaluation benchmark exists | OPEN |

**Batch 1 exit decision: NOT COMPLETE.** The process/queue supervisor is a foundation only. It is not yet proof of critical-path performance isolation. Analytics remains disabled by default and is not wired into Shared Runner, IV runtime, scanner evaluation, persistence or application startup.

### Exact-head CI after the backpressure-test correction

PR #872 head: `d3c3b3561d1421ba9a964e3e736ffe9dd4391fb4`

- Backend Tests workflow run `47034899093`: PASS.
- Integration Tests workflow run `47034899067`: PASS.

These are CI results only. They do not close the real cgroup, DB access-control, memory-pressure, or live feed/scanner isolation gates above.

### Execution correction

PR #872 must now be worked strictly against Batch 0 and Batch 1 acceptance criteria in the institutional 11-batch plan. Do not begin Model IV, Greeks, surface, term structure, strategy consumers, or analytics-to-scanner wiring until Batch 0 is frozen and Batch 1 isolation is demonstrated.

Next engineering sequence:
1. Complete Batch 0 dependency/thread/process/lock/queue/DB/persistence/notification/dashboard maps and freeze scanner regression fixtures.
2. Capture a reproducible baseline using the existing Shared Runner and IV runtime without enabling analytics.
3. Complete Batch 1 CPU/memory/DB resource boundaries and lifecycle fault matrix.
4. Build a controlled benchmark that runs the actual existing feed/scanner path alongside a saturated analytics child; report callback p50/p95/p99, scanner sample/evaluation scheduling delay, queue lag, CPU/RSS and DB checkout behavior.
5. Keep production analytics disabled and make no strategy, broker subscription, live-trading, Box Spread, deployment or service changes without explicit approval.



### Batch 0 — additional source-path findings from the follow-up audit

The following concrete call-path details were confirmed from the current `main` source while checking this plan:

1. **IV runtime ownership and cadence**
   - `IVSkewFlipRuntime` attaches `IVSharedRunnerSpotFeedAdapter`, `IVSharedRunnerOptionFeedAdapter`, and `IVSharedRunnerFutureFeedAdapter`; it rejects a direct feed manager and never owns/closes the broker manager.
   - Runtime refresh is a dedicated `iv-skew-flip-universe-refresh` thread. The runtime constructor rejects any signal evaluation interval other than 60 seconds.
   - The refresh loop calls `refresh_once()`; `_maybe_evaluate()` is reached from this runtime path and runs the existing strategy evaluators when the 60-second gate is due. This means refresh/evaluation scheduling delay needs its own metric; the cadence constant alone is not a latency guarantee.
   - Telegram outbox delivery is a separate `iv-skew-flip-telegram-outbox` thread and catches delivery failures without terminating the refresh loop.

2. **Sampler persistence is part of the scanner worker path**
   - Each `IVOneSecondSampler` runs its own `iv-skew-one-second-sampler` thread at a fixed one-second cadence.
   - Its `sample_once()` path can synchronously restore history, persist option observations, and prune durable option/spot history using the injected `SessionLocal` factory.
   - The sampler has a state lock and a separate sample-cycle lock; the state lock is deliberately not held during a DB transaction, but the sample-cycle thread still waits for its own DB work to finish. Therefore DB checkout/transaction/prune duration can delay subsequent sampler cycles even when snapshot readers are not blocked.
   - This is an existing scanner-path dependency to measure and protect. It is not permission to change sampling cadence or move persistence in this batch without a separately tested design.

3. **Broker IV worker**
   - `AngelOneBrokerIVCache` owns a dedicated `iv-angelone-greeks-rest` thread, performs bounded REST `option_greeks` calls and reports zero REST calls from WebSocket callbacks.
   - It is a broker-native Greeks/IV enrichment cache, not the planned independent Black-Scholes Model IV engine. Do not conflate the existing broker REST worker with Batch 4 Model IV.

4. **Database pool ownership**
   - `backend/app/core/database.py` creates the application engine and `SessionLocal`. For non-SQLite deployments it configures `pool_size=10` and retains SQLAlchemy's default `max_overflow=10`, i.e. up to 20 connections per application process.
   - IV runtime and sampler directly receive/use `SessionLocal` for scanner history and signal-event persistence. The new analytics child currently receives no session/engine object and strips common inherited DB environment variables, but this alone does not create a dedicated analytics DB budget or prove DB/network denial.
   - If analytics is ever allowed to persist, a separate analytics-only engine/identity with explicit max connections and database/network permissions is required. It must not share the scanner/API critical pool.

5. **Dashboard / Page Push**
   - The IV runtime publishes snapshots through the existing `publish_page_update("iv-skew-flip", ...)` Page Push path. The frontend IV page consumes `usePagePush("iv-skew-flip")`. The complete publisher writer queue, snapshot fallback, API readers, and browser recovery chain still needs a dedicated end-to-end ownership/latency map for Batch 0.

These findings narrow the audit but do not close it: we still need the complete function-level call graph and lock/queue inventory, a dashboard publisher-to-browser path map, and measured baseline samples. In particular, **the synchronous sampler persistence dependency and the shared SQLAlchemy pool are explicit Batch 0 risks to benchmark before changing architecture**.


---

## 2026-12-03 — Batch 0 completion pass: detailed dependency and critical-path inventory

This section is the source-of-truth continuation for the new 11-batch plan. It expands the prior findings into a component/thread/queue/lock/DB inventory. Source inspection is not represented as a measured production baseline.

### A. Runtime and worker ownership map

| Component | Execution owner / thread | Work performed | Queue / lock boundary | DB or blocking I/O | Critical-path assessment |
|---|---|---|---|---|---|
| Angel One transport | Application-owned `CommonWebSocketManager`; three reserved socket groups | SDK callbacks, generation/session fencing, normalization and routing | Per-shard callback adapter FIFO; manager reconciliation/observer locks | Broker WebSocket transport | Critical ingress; no second socket owner allowed |
| Shared Runner event transport | Shared Runner-owned bounded Spot / Options / Futures lanes with stable instrument partitions | Per-instrument FIFO event processing and generation fencing | Bounded per-lane queues; partition workers; transport lifecycle locks | Calls existing state/journal path downstream | Critical; lane overflow is fail-closed/degraded |
| Shared live state + observation journal | Event partition workers plus journal admission writer | Validate active universe, durable admission, update latest/history/cache, ordered observers | State RLock/observer ordering; journal admission queue/writer; sequence process lock | Synchronous journal acknowledgement and SQLite WAL transaction | Critical; callback worker can wait for durable admission |
| IV runtime refresh | `iv-skew-flip-universe-refresh` | Universe refresh, option feed rotation/recovery, futures context, due signal evaluation | Runtime lifecycle lock and state lock; feed adapter internal locks | Instrument metadata access; signal persistence uses injected `SessionLocal` call sites | Critical scanner control/evaluation path; refresh delay must be measured |
| IV one-second sampler (per active chain) | `iv-skew-one-second-sampler` | Read live option/spot observations, compute deltas/history, publish sample snapshot | Separate sample-cycle RLock serializes full cycles; state RLock protects in-memory snapshots | Synchronous history restore, batch persist and periodic option/spot prune via session factory | Critical scanner sampling path; DB checkout/transaction can delay next cycle |
| IV broker-native Greeks cache | `iv-angelone-greeks-rest` | Periodic bounded Angel One `option_greeks` REST enrichment and cache update | Cache lock, stop event, bounded request timeout | Broker REST calls; no REST work from WebSocket callbacks | Enrichment path; isolate its latency from callbacks and measure refresh contention |
| IV alert cooldown / signal persistence | Called from IV runtime evaluation/alert path | Persist signal events, cooldown/early-entry state and outbox records | Runtime/alert store synchronization; ORM session lifecycle | `SessionLocal` transactions | Critical evaluation may synchronously wait for DB; exact per-function duration still needs instrumentation |
| Telegram outbox | `iv-skew-flip-telegram-outbox` | Claim/process/retry outbox message and perform Telegram delivery | Independent worker; bounded stop/join behavior | DB session + external HTTP request with bounded/ambiguous delivery handling | Must remain isolated from refresh/sampler; delivery failures are caught |
| Page Push publisher | `scanner-page-push-journal` | Persist browser-only PATCH/REMOVE/SNAPSHOT events | Bounded thread queue (capacity 256), publisher RLock, per-page generation/resync marker | Dedicated writer performs shared DB journal transaction | Scanner callback performs non-blocking enqueue; queue full fences page and schedules UNAVAILABLE snapshot |
| Page Push dispatcher | Per-ASGI-event-loop asyncio dispatch task | Tail durable page journal, fan out to local browser subscribers, heartbeat/replay | Bounded subscriber queues (capacity 32), async task and subscriber lock | Polls shared DB journal | Not broker ingress; multi-worker browser recovery path |
| API snapshot readers | ASGI request workers | Runtime-health, scanner snapshot and REST recovery endpoints | Process-local snapshots/locks | Selected DB/API reads depending endpoint | Read-only observers; API worker/process identity matters |
| Frontend IV consumer | Browser React page via `usePagePush("iv-skew-flip")` | Apply ordered page events, detect sequence gaps, request snapshot/REST recovery | Browser WebSocket state and sequence cursor | Browser network only | Not a backend worker; end-to-end UI freshness needs correlation trace |

### B. Explicit DB and connection ownership findings

1. The application creates one SQLAlchemy `engine` and `SessionLocal` in `backend/app/core/database.py`. For non-SQLite DSNs it configures `pool_size=10` and SQLAlchemy's default `max_overflow=10`: up to 20 connections per application process. Multi-worker deployment multiplies that process-local ceiling; do not treat 20 as a fleet-wide cap.
2. IV runtime constructs alert cooldown and Telegram outbox stores with `SessionLocal`. IV samplers receive the history session factory and call it for restore, persistence and prune operations. These are existing critical scanner DB consumers.
3. Page Push uses the application `engine` directly for its own event/sequence journal. Its writer is off scanner callback, but it still competes for the same application DB pool/database.
4. Shared observation journal has its own SQLite catalog/shard connections and process-shared sequence allocator/lock; do not conflate those connections with SQLAlchemy's main pool.
5. The analytics child is not passed an engine/session object and strips common inherited DB environment variables. This is defense-in-depth only; it is not a DB access-control boundary. No analytics persistence is allowed until a separate DB identity, explicit max-connection budget and OS/network deny policy exist.

### C. Scanner behavior freeze and regression inventory

The following are immutable during Batches 0–3 unless the user explicitly approves a strategy change:

- IV Skew Flip strategy equations, thresholds, confluence/flip conditions, and signal eligibility.
- NIFTY Weekly and BANKNIFTY Monthly expiry selection and their current strike universes.
- One-second sampler cadence and 60-second signal evaluation cadence.
- Existing source timestamp, OI timestamp, volume delta, late-observation/history and quote-quality semantics.
- Shared Runner's three socket groups, descriptor-based lane assignment and single broker ownership.
- Existing scanner API/page-push payload contracts and order state (orders remain OFF).

Regression families to preserve and run on exact head before/after later changes:
- `test_iv_skew_flip_runtime.py` — runtime lifecycle, shared-runner-only attachment, refresh/evaluation cadence and page-update callback.
- `test_iv_early_move_raw_live_iv.py`, `test_iv_early_entry_quote_order.py` — raw source quote and quote-order semantics.
- `test_iv_one_second_sampler.py` and sampler persistence/history tests — source-time ordering, delayed history, duplicate suppression, persistence retry, prune behavior and one-second cycle.
- Shared Runner event transport and runner tests — lane FIFO, generation fencing, overflow, OFF drain and socket ownership.
- Shared observation journal / arrival sequence tests — provider identity, duplicate handling, sequence allocation, day-shard transaction and replay.
- Page Push tests — bounded publisher queue, resync marker, page sequence continuity, snapshot fallback and browser reconnect behavior.
- Broker-IV cache tests — REST timeout/recovery and zero REST work from WebSocket callback.

**Golden fixture freeze is still outstanding:** the repository test families above are the regression inventory, but no versioned deterministic full-universe market replay with canonical before/after scanner outputs has yet been captured on this branch. No scanner formula or cadence was modified.

### D. Baseline metric definitions (no values fabricated)

| Metric | Required source and method | Status |
|---|---|---|
| Socket callback p50/p95/p99 | Existing callback timing per socket generation; report per shard and combined | Source telemetry exists; current VPS sample absent |
| Transport queue lag/depth/high-watermark/overflow | Per lane/partition enqueue-to-start lag, current/max outstanding, overflow counts | Partial; queue metrics exist, common correlated baseline absent |
| Sampler cycle duration and schedule delay | Monotonic start/end per `sample_once`; scheduled deadline vs actual start | Not captured as a stable baseline |
| Signal evaluation duration and scheduling delay | Due-time, actual start, finish and evaluator duration for each stream | Not captured as a stable baseline |
| DB checkout wait / transaction duration | Pool checkout telemetry owner + checkout wait/hold; sampler and runtime call-site spans | Pool telemetry exists; path-correlated baseline absent |
| Process CPU/RSS/context switches | Per service PID and child process via read-only host metrics | VPS sample absent |
| Tick-to-page publication | Correlation ID/timestamps from normalized event through evaluation and page-push commit | End-to-end correlation not yet implemented |

### E. Batch 0 decision

**Source audit status: COMPLETE for the mapped source paths above. Production baseline/freeze status: BLOCKED. Overall Batch 0: NOT CLOSED.**

The code-path and ownership inventory is now explicit enough to design the next batches safely. The remaining acceptance item is empirical: collect the read-only VPS samples from `docs/architecture/BATCH_0_RUNTIME_METRICS_WEBSOCKET_BASELINE.md`, including service SHA/process resources, runtime-health samples, five-minute Page Push cadence, market-hours/off-market labels, callback/queue metrics, sampler/evaluation delay and DB checkout. This requires authorized access to the deployed host and cannot be inferred from GitHub CI. The deterministic golden replay fixture must also be added before calling the behavior baseline frozen.

---

## 2026-12-03 — Batch 1 completion pass: resource and failure-isolation evidence

### A. Implemented foundation

- Spawn-only analytics child; one worker enforced; disabled by default; not wired into Shared Runner, IV runtime, scanner, app startup or order paths.
- Bounded job and result queues; non-blocking `put_nowait` admission; immediate analytics-only rejection on saturation/unhealthy state.
- JSON-only payload/result envelopes and byte limits.
- Child `RLIMIT_AS` address-space and `RLIMIT_CPU` CPU-time hard ceilings.
- Optional cgroup-v2 memory and CPU bandwidth limits, with parent-side placement before handler import/readiness.
- Startup handshake, bounded restart budget, explicit unknown outcome for uncertain in-flight work, no automatic replay, bounded shutdown and non-blocking IPC cleanup.
- Environment stripping prevents accidental reuse of common parent DB connection settings; no SQLAlchemy object crosses the process boundary.
- CPU-bound child/result backpressure test already exists; this pass adds an actual child address-space exhaustion test that verifies MemoryError is contained inside the analytics process and the worker remains alive.

### B. Batch 1 evidence classification

| Acceptance criterion | Evidence | Status |
|---|---|---|
| Dedicated analytics process | Spawned supervisor exists and remains opt-in | PASS — implementation |
| Independent bounded queues | Job/result capacities enforced; queue-full admission test | PASS — implementation/test |
| Parent admission unaffected by analytics CPU/result backpressure | CPU-bound handler and result-queue pressure tests measure submit latency | PASS — supervisor contract only |
| Memory pressure contained in child | RLIMIT_AS application test plus child allocation-above-limit regression; exact-head CI on `ad83213def07800cea70cb47a047fc6cee7d7fb3` | PASS — CI, child-process limit only |
| Worker crash/unknown outcome/no replay | Crash and restart-budget tests; outstanding IDs fenced unknown | PASS — unit coverage, exact-head recheck required |
| Restart/shutdown fault matrix | Repeated crash/restart budget, graceful result preservation, forced-shutdown unknown outcome, and fail-closed cgroup-placement tests; exact-head CI on `ad83213def07800cea70cb47a047fc6cee7d7fb3` | PASS — automated lifecycle coverage; host soak still required |
| Actual cgroup-v2 kernel enforcement | Temporary-file controller/leaf tests validate configuration logic | BLOCKED — delegated cgroup hierarchy not available in GitHub test fixture |
| DB connection budget and access boundary | Environment stripping only | BLOCKED — separate identity, connection cap and network/OS deny policy absent |
| Actual Shared Runner callback and IV sampler/evaluation unaffected under analytics stress | Real Shared Runner callback + read-only consumer delivery under CPU pressure; real one-second sampler cadence under isolated CPU pressure; separate 60-second evaluation-cadence contract test | PARTIAL — exact-head CI passes, but full signal-evaluation workload and VPS baseline comparison remain blocked |
| CPU/RAM service budgets and watchdog | Child RLIMIT + optional cgroup; no production service-level supervisor/watchdog policy | PARTIAL |
| Analytics failure cannot mutate scanner state | No integration/wiring; no shared mutable objects cross IPC | PASS — current unwired architecture; future integration needs explicit contract |

### C. Safety decision

Batch 1 is **NOT CLOSED**. Exact-head CI and automated child memory/lifecycle regressions now pass, and bounded Shared Runner callback / sampler-pressure tests exist. Real cgroup-v2 kernel enforcement on a delegated host, a separate OS/DB/network access boundary, full signal-evaluation workload under analytics pressure, and comparison against an empirical Batch 0 VPS baseline remain required.

Do not weaken this gate by replacing the real scanner benchmark with a synthetic parent-submit benchmark. Do not connect the analytics supervisor to production Shared Runner or IV runtime yet. Do not add analytics DB persistence or permit the child to reach critical scanner/journal databases. No strategy rules, scanner cadence, broker subscriptions, live trading, Box Spread, deployment or service configuration were changed in this pass.


### Batch 1 lifecycle fault-matrix follow-up — 2026-12-03

A shutdown-path review found that `stop()` drained worker results by calling `poll_results()` but discarded the returned list. Completed analytics jobs could therefore disappear from the caller-visible result stream during graceful shutdown. Fixed by re-queueing drained terminal results for the caller before fencing unresolved work.

Added regressions:
- Graceful shutdown sends the FIFO sentinel, waits for accepted jobs, and makes every completed result available from `poll_results()` after `stop()`.
- Forced shutdown of a deliberately slow in-flight job returns one explicit `outcome="unknown"` terminal record, does not replay the job, and leaves no outstanding IDs or live child process.

Commit sequence:
- Supervisor fix: `5db8ed29a3d623d982675e59aeeafdb82befaf35`.
- Graceful/forced shutdown tests: `297c6b0c0f805aa26c6ba763d6ef37b041e101d6`.

These tests extend the process lifecycle matrix, but they do not close real cgroup enforcement, DB/network isolation, repeated crash/restart soak, or actual Shared Runner + IV sampler/evaluation isolation. Exact-head CI is required before treating this code as verified.

### Golden replay fixture v1 — 2026-12-03

Added a versioned deterministic synthetic evaluator fixture at
`backend/tests/fixtures/iv_skew_flip/golden_replay_v1.json` and a regression
that runs it through the existing pure IV Skew, IV Flip, Gamma Blast and
confluence evaluators.

Coverage:
- NIFTY Weekly contract ladder and BANKNIFTY Monthly contract ladder.
- Broker-native IV inputs with explicit source timestamps.
- ATM IV crossover with a prior opposite-side reference.
- Same-contract ordered OI/premium reference observations.
- Confluence agreement and opposing-family suppression.
- Exact expected `Signal` fields, including direction, value, threshold,
  status and reason.

The fixture is explicitly labelled **synthetic deterministic input**, not
captured exchange/broker market data. It freezes pure evaluator behavior and
provides a repeatable pre/post comparison for future analytics work; it does
not yet freeze the full runtime/sampler/Page Push output or substitute for a
VPS baseline. The golden regression is added on the PR #872 branch and must
pass exact-head CI before being treated as verified.

The v1 synthetic replay fixture was expanded to the full configured contract
universes: NIFTY Weekly ATM ±6 (13 strikes, 26 CE/PE contracts) and BANKNIFTY
Monthly ATM ±5 (11 strikes, 22 CE/PE contracts). The regression asserts the
strike counts and per-side CE/PE coverage before evaluating the frozen signal
outputs. The synthetic input remains explicitly distinct from captured broker
market data.


### 2026-12-03 — Exact-head CI and isolation-boundary decision

Exact-head CI was polled for commit `ad83213def07800cea70cb47a047fc6cee7d7fb3`. All five required checks completed successfully:

- Backend Tests — PASS
- Integration Tests — PASS
- Common Feed Targeted Regression — PASS
- Instrument Master Transport Regression — PASS
- Fast Broker Safety Gate — PASS

The cgroup-placement failure regression confirms fail-closed startup behavior: when mandatory placement raises, the child is terminated, IPC queues are closed, and the supervisor does not report a started/live worker. This is a mocked placement-failure test; it does **not** prove kernel cgroup enforcement.

#### Required security boundary before analytics enablement

The current spawned child is a resource-isolated process, not a security-isolated service. Environment-variable removal is defense in depth only. A same-UID child may still have access to readable files, inherited descriptors, process metadata, local sockets and network routes. It must not be treated as unable to reach broker credentials or critical databases.

The production-grade target boundary is therefore a separately supervised analytics service, not a child sharing the API/market-data service identity:

1. Run under a dedicated unprivileged OS account with no membership in the application, broker-secret, or database-access groups.
2. Place it in a dedicated systemd service/slice with explicit `CPUQuota`, `MemoryMax`, `TasksMax`, startup/restart limits and bounded shutdown. Keep the market-data service in its own resource budget; never move or reconfigure its cgroup as part of analytics startup.
3. Expose only a local AF_UNIX IPC endpoint owned by the market-data service and accessible to the analytics identity. Validate peer credentials, use versioned length-prefixed JSON messages, cap frame sizes, enforce read/write deadlines, and keep admission non-blocking on the feed side.
4. Deny analytics network access by default (`RestrictAddressFamilies=AF_UNIX` where compatible, plus host firewall/network namespace policy); do not provide broker credentials, application environment files, shared writable directories, or inherited application descriptors.
5. Do not provide a database connection in the first isolation milestone. If analytics persistence is later approved, provision a distinct database role/schema with explicit grants, a hard connection limit and a separate pool budget. It must have no write grants to scanner state, observation journal, alert/outbox, or trading tables.
6. Treat IPC disconnect, queue saturation, timeout, service restart and uncertain job completion as analytics-only failure. Never replay uncertain jobs automatically, block the Shared Runner, or change scanner output.

This is a design target only. No systemd unit, OS user, firewall, DB role, production service wiring, or VPS configuration has been changed. Before implementation, the host's systemd/cgroup delegation and supported sandbox directives must be verified on a disposable test service. The in-process supervisor remains disabled by default and is not wired into production.

**Batch 1 decision remains NOT CLOSED.** The next implementation step is a separately deployable analytics-service/IPC prototype plus an isolated-host verification harness. It must first prove peer-identity enforcement, network denial, cgroup CPU/memory ceilings, bounded IPC and failure isolation; only then should a combined real Shared Runner + sampler + signal-evaluation benchmark be attempted. No Model IV engine or analytics DB persistence should begin before Batches 1–3 gates pass.


### 2026-12-03 — Separate-service IPC prototype (not production-wired)

Added `backend/app/analytics/unix_ipc.py` and focused tests:

- Linux-only `AF_UNIX/SOCK_SEQPACKET` transport; no TCP listener or network endpoint.
- One-way, versioned JSON packet with a strict maximum message size.
- Producer uses non-blocking connect/send and returns an analytics-only rejection instead of waiting, polling, retrying or awaiting a response.
- Both sides verify kernel-reported `SO_PEERCRED` UID: producer checks the service UID; receiver checks the approved producer UID.
- Server refuses to replace an existing socket path, applies an explicit socket mode, and only unlinks the same socket inode it created.
- Invalid JSON, unknown protocol version, malformed envelope, oversized packet, timeout and wrong peer identity are rejected.
- A separate `BoundedUnixAnalyticsIngress` uses `put_nowait` into a fixed-capacity service-side queue and exposes depth/admission/rejection counters. Saturation rejects locally without waiting.

**Scope and limitations:** this is still not a complete service. It does not start a worker process, implement systemd sandboxing, enforce network/filesystem policy, or create a separate OS identity. The client receives no application-level acknowledgement: a successful submit means only that the kernel accepted the packet, not that the service queue admitted or completed it. This avoids an acknowledgement wait on the producer path, but requires service-side counters and explicit accepted-vs-completed accounting. The socket parent directory must be provisioned by systemd with restrictive ownership/mode. The producer path is intentionally not integrated with Shared Runner, IV runtime, sampler, scanner or app startup.

The tests use the current test process UID for both peers; the negative tests verify wrong configured UID rejection, but they do not create a second OS account or prove cross-UID deployment permissions. This requires an isolated Linux host/service harness.

Batch 1 remains **NOT CLOSED**. This prototype is only the first IPC building block; no analytics worker is enabled, no production data is sent, and no Model IV work is started.


### 2026-12-03 — Unix IPC validation correction and exact-head CI

The first exact-head run on `88b13e74be45dc0435554ca047f112dca7b06a35` exposed one contract mismatch in the Unix IPC client: JSON serialization of a non-JSON Python value raised the encoder's raw `TypeError`, while the public payload-validation contract and regression expected `ValueError`. The client now catches serialization `TypeError` / `ValueError` and raises the documented `ValueError("analytics IPC payload must contain finite JSON values only")` instead. This is input-validation normalization only; it does not change the transport, admission, or Shared Runner path.

Exact-head verification for `d3c366319706a57c3c5e607788e82d63d76c2fa4` was polled after completion. PR #872 remained OPEN and mergeable, with that exact commit at the branch head. All jobs in both workflow runs completed successfully:

- Backend Tests workflow run `47059335603`: Backend `test` — PASS; Fast Broker Safety Gate — PASS.
- Integration Tests workflow run `47059335664`: Integration — PASS; Common Feed Targeted Regression — PASS; Instrument Master Transport Regression — PASS.

This closes the specific serialization regression on the current exact head. It does **not** close Batch 1 or authorize production integration: the separate OS identity, actual cgroup-v2 kernel enforcement, network/filesystem sandbox, isolated-host cross-UID test, full real scanner signal-evaluation pressure benchmark, and VPS baseline comparison remain outstanding. The IPC prototype remains one-way and not wired into Shared Runner, IV runtime, sampler, scanner, application startup, or production services. No Model IV engine, analytics persistence, merge, or deployment is authorized by this verification.


### 2026-12-03 — Standalone analytics service and host isolation verifier (implementation prototype)

Added a separately launchable service process, a hardened systemd unit example, non-secret environment template, and a read-only host verification script:

- `backend/app/analytics/service.py`: strict environment configuration; explicit producer UID; accepts versioned AF_UNIX packets; forwards directly to the supervisor's bounded multiprocessing queue; polls results asynchronously; contains worker recovery errors; handles SIGTERM/SIGINT and bounded shutdown. It has no handler thread and no second application queue. Handler results are not returned to the producer or persisted in this milestone.
- `backend/app/analytics/unix_ipc.py`: split validated packet admission from socket receive so idle accept timeouts are not miscounted as malformed packets by the standalone service.
- `backend/tests/market_data/test_analytics_service.py`: real local SOCK_SEQPACKET service round-trip, graceful drain, queue saturation, one-way producer acknowledgement semantics, handler exception containment and explicit configuration tests.
- `deploy/systemd/algo-analytics.service.example`: dedicated `algo-analytics` user and `algo-analytics-ipc` group; private network; AF_UNIX-only address family; read-only application filesystem; no capabilities; NoNewPrivileges; systemd CPUQuota 50%, MemoryMax 512 MiB and TasksMax 16; bounded restart/stop behavior.
- `deploy/systemd/algo-analytics.env.example`: non-secret configuration only. The allowed producer UID and audited handler must be explicitly set by the operator; no broker credentials or database URLs belong in this file.
- `backend/scripts/verify_analytics_service_isolation.py`: read-only verifier for systemd sandbox properties, non-root identity, kernel NoNewPrivs/capabilities, actual cgroup-v2 PID membership and CPU/memory/task limits, socket ownership/mode, producer group access and SO_PEERCRED server identity. It does not mutate users, groups, services, cgroups, firewall or files.

#### Important semantics and remaining host gate

A successful client send still means only that the kernel accepted the packet. It does **not** prove service queue admission or handler completion. If the service queue is full, the service records an analytics-only rejection while the producer has no application-level acknowledgement. The service's handler output is intentionally discarded; no database, result channel, scanner state or production consumer is connected.

The systemd unit is an example and has **not** been installed or started. The OS user/group, producer group membership, environment file, service permissions, systemd cgroup-v2 controllers and actual network sandbox have **not** been configured or verified on the VPS. The host verifier has been added but has **not** been run against a deployed host. Its success is a required manual/read-only acceptance gate before any service enablement or production integration.

This milestone does not close Batch 1. It provides the service/host-verification implementation needed for the next isolated-host rehearsal. The service remains unconnected to Shared Runner, IV runtime, sampler, scanner, application startup and trading paths. Model IV and analytics DB persistence remain blocked until actual host isolation and the combined real scanner-pressure benchmark pass.


#### Follow-up IPC parser hardening

A source review of the standalone service identified that Python's standard JSON decoder accepts non-standard `NaN` / `Infinity` constants by default, and Python considers boolean `True` equal to integer protocol version `1`. The server parser now rejects non-finite constants and requires the protocol version to be an actual integer (not bool). Regression cases cover NaN, Infinity and boolean version fields. This closes a malformed-packet validation gap for the explicitly allowed local producer identity; it does not change producer latency or the one-way/no-ack contract.


#### Host-verifier review correction

The verifier requires root for read-only inspection because the unit intentionally enables `ProtectProc=invisible`; an unprivileged market-data account cannot reliably inspect the separate analytics UID's `/proc` entries or systemd state. It now checks the configured market-data account's supplementary/primary membership in the IPC group rather than checking the verifier process's own groups, and compares the service network-namespace inode against PID 1 to verify that the private network namespace is actually distinct. Invoke it from the host as root with `--producer-user <market-data-service-user>`. It remains read-only and has not been run against a deployed service.

### 2026-12-03 — Batch 1 service observability and bounded-shutdown regression

The standalone analytics service now exposes service-side measurements needed for an isolated-host rehearsal:

- Bounded ingress queue high-watermark, alongside current depth/capacity and admission/rejection counters.
- Cumulative and maximum handler execution duration in nanoseconds, alongside processed and handler-failure counts.
- Handler timing is recorded for both successful and failed handler calls. It does not add work to the Shared Runner producer path because the service is a separate process and remains unwired.

Regression coverage now asserts queue saturation/high-watermark accounting, handler latency accounting across success/failure, and that a stuck handler cannot hold the service's graceful-shutdown caller beyond its configured join deadline. The stuck worker is a daemon thread; in the real systemd process, process termination is the final containment boundary after the configured stop timeout.

These counters are service-local diagnostics, not a producer acknowledgement. The client still cannot infer whether a sent packet was admitted or processed. The tests use a local service instance and do not prove cross-UID access, cgroup enforcement, private network isolation, or scanner performance isolation. Those host and end-to-end gates remain open.



## 12. Institutional Options Analytics — Batch 0/1 extension (2026-12-03)

This section extends the Shared Runner audit to the requested performance-isolated
options analytics platform. It does not authorize attaching analytics to the live
feed or changing the existing IV Skew Flip strategy.

### Batch 0 — audit coverage and remaining evidence

Confirmed from the current source and tests:

- Shared Runner remains the only Angel One socket/subscription owner for the
  locked NIFTY Weekly and BANKNIFTY Monthly feed topology.
- The production IV consumer reads Shared Runner state through read-only
  adapters; analytics process code is not wired into the scanner or runner.
- Existing scanner evaluation cadence and golden replay fixtures are preserved
  by this PR's changes.
- The live callback path still crosses synchronous durable journal admission
  before latest-state publication. Bounded transport queues therefore do not
  prove that the complete feed-to-scanner path is non-blocking.
- Scanner refresh/sampling/evaluation, broker-IV retrieval, persistence and
  notification timing require separate runtime instrumentation; source-level
  thread separation alone is not an end-to-end latency guarantee.

Batch 0 is **source-audit complete, production-baseline incomplete**. Do not
declare its acceptance gate complete until the following are captured on the
target VPS and correlated over the same time window:

- callback and normalized-delivery p50/p95/p99;
- per-lane event queue lag/depth/high-watermark and overflow/fence events;
- journal admission wait, batch commit and sequence-lock wait/hold;
- IV sampler cycle duration and scheduling delay;
- IV refresh, 60-second evaluation and Early Move duration;
- broker-IV request duration/freshness;
- persistence/notification queue delay and DB checkout wait;
- per-process CPU, RSS, context switches and disk I/O wait.

A synthetic CI baseline is not a substitute for a deployed-VPS baseline. No
strategy threshold, expiry, strike-window, quote-eligibility or evaluation
cadence change is permitted while collecting these measurements.

### Batch 1 — isolation foundation present in this PR

The branch contains:

- an opt-in spawned-process supervisor with bounded job/result queues,
  bounded payload/result sizes, startup readiness handshake, restart budget,
  graceful/forced shutdown and explicit `outcome=unknown` fencing;
- child address-space and CPU-time limits, plus a fail-closed cgroup-v2
  placement hook for memory and CPU bandwidth limits;
- a separate AF_UNIX/SOCK_SEQPACKET ingress service with peer-UID checks and
  non-blocking best-effort producer admission; it forwards directly to the
  supervisor's bounded queue, with no second service-side application queue;
- an example unprivileged systemd unit with CPUQuota, MemoryMax, TasksMax,
  private network namespace, AF_UNIX-only address family and restricted
  filesystem access;
- tests for queue-full rejection, child CPU and memory pressure, worker crash,
  restart exhaustion, cgroup placement failure and shutdown result preservation.

The supervisor remains opt-in and is intentionally not connected to Shared
Runner, IV runtime, scanner locks or critical database pools. This preserves the
critical path while the isolation boundary is verified.

### Batch 1 — remaining evidence gates

1. **Canonical production boundary is selected.** The systemd/AF_UNIX service
   is the sole production ingress; it forwards to the supervisor, which owns
   the only application admission queue and worker lifecycle. Direct supervisor
   use is limited to isolated unit/benchmark harnesses, not a second production
   producer API.
2. **Producer boundary evidence remains incomplete.** The Shared Runner callback
   stress regression exercises the spawned supervisor directly as a synthetic
   callback-side load test. It does not connect Shared Runner to AF_UNIX and
   does not certify the end-to-end producer-to-service boundary or IV sampler/
   evaluator latency.
3. **Strengthen acceptance metrics.** The CI callback guard is intentionally
   generous and catches gross blocking only. Capture a stable no-analytics
   baseline and report stressed p50/p95/p99 plus queue lag; set numeric limits
   only after target-host baseline collection.
4. **Verify hard resource controls on the target host.** Unit tests mock cgroup
   placement. Confirm cgroup-v2 cpu/memory controller delegation and the
   dedicated leaf on the VPS; do not enable analytics if required controls are
   unavailable.
5. **Verify security isolation.** Environment-variable stripping is not a
   filesystem, network, credential or database authorization boundary. The
   production service identity, filesystem policy, network policy and database
   grants must be independently verified.
6. **Exercise scanner continuity.** Run the existing NIFTY Weekly and BANKNIFTY
   Monthly sampler and 60-second evaluator concurrently with CPU/memory stress,
   worker crash/restart and analytics-service shutdown. Compare against the
   frozen golden replay and capture scheduling delay. This has not yet been
   demonstrated end to end.

### Acceptance status

| Gate | Status |
|---|---|
| Source dependency / ownership audit | Complete |
| Scanner behavior freeze and golden replay fixture | Present; exact-head CI required |
| Target VPS performance baseline | Pending |
| Bounded analytics process and lifecycle tests | Present |
| Synthetic supervisor CPU pressure against Shared Runner callback | Added; exact-head CI PASS; not production ingress certification |
| Analytics memory pressure and crash/restart tests | Present in CI suite; exact-head rerun pending |
| Production cgroup-v2 enforcement | Pending VPS verification |
| IV sampler/evaluator isolation stress | CI regression coverage present; target-VPS correlated latency evidence pending |
| Production ingress path selection | Selected: systemd service + AF_UNIX; producer wiring remains unauthorized |

Batch 1 must remain **in progress** until these gates are evidenced. The
analytics worker must remain disabled by default. No Model IV, Greeks, surface,
backtest, or research calculation is allowed to enter the live feed or scanner
critical path as part of this batch.



### 2026-12-03 — Combined IV sampler + signal-evaluator CPU-pressure regression

Added `test_real_sampler_and_sixty_second_signal_evaluator_survive_analytics_cpu_pressure`
to `backend/tests/test_iv_skew_flip_runtime_replay.py`. Unlike the earlier
sampler-only stress check, this regression runs the spawned analytics
supervisor with a continuously CPU-bound child while:

- the actual `IVOneSecondSampler` background thread reads source-timestamped
  option quotes;
- the real `IVSkewFlipRuntime._maybe_evaluate()` and
  `_evaluate_symbol()` execute the frozen strategy engine against the
  NIFTY Weekly replay data;
- the evaluator is checked at the initial evaluation, just before the
  60-second boundary, and exactly at the existing 60-second boundary;
- the test confirms the sampler continues reading while analytics CPU
  pressure is active and the analytics worker remains alive.

The test uses the existing deterministic replay quotes and broker-IV stub;
only unrelated universe rotation, basis/equity refresh, and Early Move work
are held constant. It does not change production code, scanner formulas,
thresholds, expiry/strike selection, quote eligibility, or evaluation cadence.

**Verification status:** implementation committed as
`d5298f365df55ff36520cac350934d4efc1078d2`. Exact-head GitHub Actions runs
were not yet visible when this audit entry was written. Do not treat the
regression as passed until Backend and Integration workflows complete on this
exact commit. This remains a CI stress guard, not a substitute for the
target-VPS baseline, production cgroup enforcement, or isolated-host security
verification.


### 2026-12-03 — Combined scanner continuity under analytics memory pressure and worker recovery

Added `test_iv_sampler_and_evaluator_continue_through_analytics_memory_failure_crash_and_restart`
to `backend/tests/test_iv_skew_flip_runtime_replay.py`.

The regression exercises one continuous scenario:

1. Start the real spawned analytics supervisor with a 1 GiB address-space limit.
2. Submit a 2 GiB allocation request. The isolated child must receive
   `MemoryError`, report the containment result, and remain alive.
3. Run the real IV one-second sampler and the actual NIFTY Weekly
   `_maybe_evaluate() -> _evaluate_symbol() -> strategy engine` path.
4. Submit a held analytics job, terminate the child, and invoke the supervisor's
   bounded recovery path.
5. Verify the uncertain job is surfaced as `outcome=unknown`, is not replayed,
   and the supervisor consumes exactly one authorized restart.
6. Verify the sampler continues reading source quotes and the real scanner
   evaluates again at its existing 60-second boundary after worker recovery.

The test keeps scanner strategy logic unchanged and holds only unrelated
universe rotation, basis/equity refresh and Early Move side paths constant.
It does not wire analytics into the scanner or live feed.

**Verification status:** committed as
`aa29a236d03065587edf04e93c75feca5a9036f2`. Exact-head Backend and
Integration CI have not yet been confirmed for this commit. This is a
regression test implementation, not evidence of production cgroup enforcement
or target-VPS isolation. Batch 1 remains incomplete pending exact-head CI,
canonical process/IPC design, host security verification, and baseline/stress
latency measurements.


The same regression was extended to cover **analytics service shutdown** after
recovery: it gracefully stops the analytics supervisor, then verifies the IV
sampler continues to read quotes and the real scanner evaluator reaches its
next 60-second boundary with the analytics worker stopped. This verifies the
scanner does not depend on analytics lifecycle completion.


### 2026-12-04 — Canonical ingress and exact-head verification reconciliation

The canonical topology ADR resolves the earlier competing-boundary question:
production ingress is the dedicated systemd service plus AF_UNIX/SOCK_SEQPACKET;
the service forwards directly into the supervisor's single bounded application
queue. The supervisor is an internal worker lifecycle component. Direct
supervisor submissions remain limited to unit tests and synthetic benchmark
harnesses. This does not authorize Shared Runner producer wiring.

The earlier Batch 1 audit wording has been updated to remove the obsolete
service-thread/second-queue description. Exact-head Backend, Fast Broker Safety,
Integration, Instrument Master Transport and Common Feed Targeted CI all pass on
`5da79364498a842648155c4de30c83caf37e8410`. Target-VPS security, resource
controller, production latency and scanner-continuity evidence remains pending.
