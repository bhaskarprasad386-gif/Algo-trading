# Shared Runner Batch 3 — Durable Admission Progress

**Status:** IMPLEMENTATION + EXACT-HEAD CI/BENCHMARK VERIFIED; TARGET-HOST ACCEPTANCE PENDING  
**Branch:** `feat/analytics-isolation-batch-0-1`  
**PR:** #872

## Finding

The durable spool already had a bounded append request queue and fsynced group append. However, the first concurrent caller became the leader and executed `_flush_append_groups()` itself. That meant the caller performing live-state durable admission could execute spool serialization and fsync. The broker SDK callback was already separated by the bounded event transport, but the runner partition worker was not isolated from append I/O.

## Change implemented

- Introduced one dedicated `shared-index-spool-append` worker.
- All append callers now submit into the existing bounded pending queue and wait for the per-request durable fsync acknowledgement.
- Only the dedicated worker serializes receive identities and calls `spool.append_many()`.
- The existing group fsync, receive-order assignment, bounded queue, capacity rejection, and fail-closed writer error semantics remain.
- Shutdown marks the append worker as closing, drains pending append groups, joins the append worker within the existing shutdown deadline, and only then stops the SQLite recorder.
- If the append worker cannot start, the current request is removed from the pending queue and the error is returned; no stranded waiter is created.
- Added append queue-wait and spool fsync count/total/max latency metrics, including failed append attempts, so queueing and durable append cost can be separated during benchmarks.

## Regression coverage added

`test_spool_fsync_runs_on_dedicated_append_worker` asserts that `spool.append_many()` executes on the named append worker, not on the caller thread, while still receiving its durable acknowledgement.

Existing concurrent append ordering, bounded queue saturation, spool capacity rejection, recorder checkpoint, and recovery tests remain part of the regression suite and must pass on the exact PR head.

## Remaining Batch 3 work

- Prove process-crash recovery at each boundary: append fsync, SQLite transaction commit, checkpoint write/replace, and spool compaction.
- Reconcile spool-fsynced but not-yet-SQLite-committed observations with live-state and consumer replay.
- Bound and test the append-worker's unexpected-exception path so every active/pending caller is released and future admission is fenced.
- Harden concurrent process initialization of the consumer-checkpoint SQLite WAL database. The latest contention benchmark exposed `sqlite3.OperationalError: database is locked` at `PRAGMA journal_mode=WAL` when four worker processes opened the same checkpoint DB concurrently; WAL setup now retries only transient lock contention within a bounded deadline.
- Add regression coverage for transient/non-transient WAL initialization errors, unexpected append-worker exceptions, and close while an fsync append is in flight.
- Measure shared sequence allocator and SQLite shard serialization under 1/2/4 producer groups.
- Add per-lane durable-admission wait and spool fsync wait histograms; separate queue wait, append fsync, sequence-lock wait, SQL commit, and checkpoint latency.
- Define the supported failure model for disk-full, I/O error, OS crash and power loss.
- Run exact-head CI and a market-hours VPS baseline before any load/pressure benchmark.

## Safety

No IV Skew Flip formula, thresholds, expiry, strike coverage, freshness rule, cadence, broker socket ownership, or subscription behavior changed. No analytics producer was wired into the scanner. No merge, deployment, service restart, or live enablement was performed.


## Latest benchmark failure analysis (2026-12-04)

The exact-head Shared Index Admission Benchmark run reached and passed the spool-backed live-state benchmark (9,000/9,000 durable replay) and callback-to-state/lane-isolation benchmark (9,001 accepted and processed). The 1-worker and 2-worker durable admission scenarios also passed, including durable replay (100,000 and 200,000 events respectively). The 4-worker scenario failed during concurrent journal construction: a spawned process raised `sqlite3.OperationalError: database is locked` while executing `PRAGMA journal_mode=WAL` on the shared consumer-checkpoint database. This is an initialization contention defect, not a measured throughput-threshold failure. The bounded WAL retry and targeted regression tests above address the observed failure; rerun the full benchmark and exact-head CI before considering Batch 3 verified.


## Hard-crash recovery tests added (2026-12-04)

Commit `987027489690cdf4811118f1bc30f4c2f3864187` adds subprocess-based abrupt-process-termination tests for three boundaries:

- Process exit immediately after the spool append has fsynced, before SQLite admission: restart must replay the durable frame exactly once.
- Process exit after SQLite commit but before checkpoint persistence: restart must deduplicate the replay and retain exactly one journal event.
- Process exit immediately after the atomic spool compaction replacement: reopening must validate and replay the remaining tail.

These tests use child-process termination rather than only raising Python exceptions, so they exercise descriptor/lock release and on-disk recovery after abrupt process death. Exact-head Backend Tests, Integration Tests, journal regression, and admission benchmark are pending for this new test commit. Batch 3 remains PARTIAL until those checks pass and the remaining checkpoint/compaction crash boundaries are certified.


### Checkpoint atomic-write crash boundaries added (2026-12-04)

Commit `6f5539ca0e31bed67dc888dfd264dfb8e7e9f46e` extends the subprocess crash suite with two more boundaries:

- Abrupt process exit after the temporary checkpoint file has been fsynced but before `os.replace`: restart must use the prior checkpoint and replay the durable frame idempotently.
- Abrupt process exit immediately after checkpoint replacement: restart must honor the committed cursor and must not reprocess the already committed frame.

This is process-crash coverage, not a claim of power-loss certification. Directory-entry persistence still depends on the subsequent parent-directory fsync and must be tested on the target filesystem/host as part of production certification.

Exact-head GitHub Actions runs are not yet visible for this commit. No test result is claimed until CI executes the exact head. Batch 3 remains PARTIAL.


### Torn-frame abrupt-exit recovery added (2026-12-04)

Commit `bb604f66ad756d458bcf022f6cbc383340969e3c` adds a subprocess test that exits after writing only part of a spool frame. Reopening the spool must truncate the incomplete tail and expose no partially acknowledged event. This complements the complete-frame checksum validation and the post-fsync replay tests.

The new process-crash suite now covers: partial frame write, spool fsync before SQLite commit, SQLite commit before checkpoint, checkpoint temp-file fsync before replacement, checkpoint replacement, and spool compaction replacement. These are deterministic process-crash tests; power-loss durability and target-filesystem behavior remain separate VPS certification gates.

Exact-head CI is not yet visible. Batch 3 remains PARTIAL pending CI, multi-producer contention rerun, and host certification.


### Admission latency metric separation (2026-12-05)

The append-worker metrics previously started the field named `append_fsync` before durable receive-identity reservation. That made the metric include SQLite identity allocation and payload preparation, so it was not a pure spool-append/fsync measurement.

The recorder now exposes separate `identity_reservation_count`, `identity_reservation_total_ns`, and `identity_reservation_max_ns` counters. The existing `append_fsync_*` timer now starts immediately before `spool.append_many()`, excluding identity allocation and payload construction. A regression test deliberately slows identity reservation while keeping spool append short and asserts the two measurements remain separate.

Implementation commits:
- `a6e3d194f1046a9924007b7eb62458a4d79b3050` — separate identity-reservation and spool-append timing.
- `be2244c9749679cb149a1300a807650f696ff736` — latency metric regression test.

This is instrumentation correctness only. It does not remove the append caller's wait for durable acknowledgement, does not prove end-to-end feed isolation, and does not change the frozen IV scanner. Exact-head CI and the contention benchmark must pass before this increment is accepted. Batch 3 remains PARTIAL.


### Caller-side serialization and end-to-end acknowledgement timing (2026-12-05)

The dedicated append thread removes spool I/O from feed partition workers, but `record.as_dict()` still executes synchronously in the caller and the caller waits for the durable acknowledgement. To avoid describing this as non-blocking end-to-end admission, the recorder now measures three separate layers:

- `record_serialize_count/total_ns/max_ns`: synchronous canonical record serialization on the append caller.
- `identity_reservation_count/total_ns/max_ns`: durable receive-identity range reservation on the append worker.
- `append_fsync_count/total_ns/max_ns`: only the `spool.append_many()` durable append call.
- `append_ack_count/total_ns/max_ns`: caller-observed wait from enqueue through durable acknowledgement or rejection.

A deterministic regression test injects delay into serialization and spool append and verifies serialization is visible separately and the end-to-end acknowledgement includes durable wait. This exposes caller-side cost; it does not move serialization off the caller or make durable acknowledgement asynchronous. Batch 3 remains PARTIAL pending exact-head CI, broader contention and recovery acceptance.

## WAL initialization regression coverage — 2026-12-05

Added deterministic tests for the bounded SQLite WAL initialization contract:
- transient `database is locked` errors are retried and initialization succeeds once the peer releases the lock;
- non-lock `OperationalError` (for example, disk I/O failure) is propagated immediately and is never retried as if it were contention;
- a zero retry deadline makes exactly one attempt and fails closed on lock contention;
- a database that returns a non-WAL journal mode is rejected.

Implementation commit: `8e62b5354c7d1b3d369f03813bbfd8ab6407d145`.

These are deterministic helper-level regression tests; they do not simulate real multi-process WAL contention or prove a filesystem's locking behavior. The four-process admission benchmark remains the integration-level acceptance gate. No exact-head workflow run was returned for this commit at the time of this update, so the new tests are **not yet CI-verified**. Batch 3 remains PARTIAL.

## Verification reconciliation — 2026-12-05 (exact PR head)

The historical entries above describe the state at the time each finding or commit was recorded. They are not the current acceptance status.

- Exact PR head reviewed: `a638d5831b90a5699aa955af0a7d8a85d154c309`.
- Exact-head Backend Tests and Integration Tests completed successfully.
- Exact-head Shared Index Admission Benchmark completed successfully, including:
  - shared-index journal regression suite;
  - Model IV and Greeks regression suites;
  - spool-backed live-state benchmark;
  - callback-to-state and lane-isolation benchmark;
  - spawned Model IV process benchmark; and
  - durable admission contention benchmark.
- The benchmark's prior four-worker WAL initialization contention failure is therefore covered by a successful exact-head rerun. This establishes the tested CI workload, not a universal guarantee for every target filesystem or kernel.
- The exact-head crash/recovery regression suite and worker-safety tests are included in the successful Backend Tests run. This covers deterministic process-crash and injected-failure cases; it does not establish power-loss durability or target-VPS filesystem behavior.
- Batch 3 source implementation and exact-head CI/benchmark evidence are complete for this PR head. Remaining acceptance is external: capture target-VPS market-session baseline and owner-approved pressure/recovery evidence, verify filesystem locking/fsync semantics on the target host, and review scanner/feed continuity under the approved test window.
- No broker socket, scanner formula, IV threshold, expiry/strike selection, freshness rule, or cadence was changed by this verification update. No deployment or live enablement is implied.
