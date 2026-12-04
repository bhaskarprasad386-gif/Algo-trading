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
