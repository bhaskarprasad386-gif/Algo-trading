# Shared Runner Batch 3 — Durable Admission Progress

**Status:** PARTIAL IMPLEMENTATION  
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
- Measure shared sequence allocator and SQLite shard serialization under 1/2/4 producer groups.
- Add per-lane durable-admission wait and spool fsync wait histograms; separate queue wait, append fsync, sequence-lock wait, SQL commit, and checkpoint latency.
- Define the supported failure model for disk-full, I/O error, OS crash and power loss.
- Run exact-head CI and a market-hours VPS baseline before any load/pressure benchmark.

## Safety

No IV Skew Flip formula, thresholds, expiry, strike coverage, freshness rule, cadence, broker socket ownership, or subscription behavior changed. No analytics producer was wired into the scanner. No merge, deployment, service restart, or live enablement was performed.
