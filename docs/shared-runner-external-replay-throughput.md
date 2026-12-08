# Shared Runner — external replay throughput and IPC scheduling

## Scope and release guardrails

One shared feed owner, exactly the existing three Angel WebSocket groups and
NIFTY/BANKNIFTY roster. No strategy/formula or live-order changes. Delayed,
equal, and out-of-order exchange timestamps remain admissible; owner heartbeat
is a process-liveness check, not a source-age filter. This is an offline
synthetic engineering batch, not a production activation, deployment, or
market-hour latency certification.

## Audit and measured bottlenecks

The prior 12,000-observation profile used a real spool/SQLite journal, 52-key
live mailbox refreshed every 500ms, 47 replay pages of up to 256 records, and
three unprofiled trials. The same host and fixture were used before and after
the optimization; wall times are descriptive and subject to host noise.

| Metric | Prior | Optimized |
|---|---:|---:|
| SQL statements (traced after connection setup) | 24,423 | 517 |
| Median wall seconds | 0.6724 | 0.5463 |
| Median process CPU seconds | 0.6735 | 0.5488 |
| cProfile function calls | 2,490,719 | 1,455,120 |

97.88% fewer traced SQL statements; 18.75% lower median wall time and 18.52%
lower median process CPU in this limited sample. This is a replay-only
microprofile, not a direct measurement of live ingestion improvement.

The previous path issued one size and one payload SQL statement per record,
constructed a canonical record and then replaced it to remove SDK payload,
and repeatedly decoded unchanged live-quote frames. Avoidable work competes
with ingress, SQLite commits, and external consumers for CPU.

## Implementation and invariants

- Two SQL statements per touched shard/page: selected rowid and size, then
  selected rowid and payload. Bounded VALUES inputs use rowid primary-key
  lookups with CROSS JOIN fixing loop order. At most 258 parameters on the
  first pass, 514 on the second, below SQLite's older 999-variable limit.
  The globally ordered prefix is selected before decoding. SQL CASE refuses
  to materialize text if its length differs from the size pass; both passes
  require an exact rowid/sequence bijection. Existing 256-row, 1 MiB/row,
  4 MiB/page, and two-second read bounds are unchanged; data checksum,
  receipt chain, durable roster, canonical identity and final shard identity
  verification remain mandatory. No SQL connection survives the handler.
- Single-entry immutable replay manifest cache. Reread a bounded non-symlink
  regular mailbox on every page. Only exact byte equality permits reuse of
  the prior full validation; recheck boot ID, PID start ticks and heartbeat
  each time. Changed bytes undergo full validation (including unrelated live
  quote fields). Failure clears the cache, never uses stale fallback. The
  durable roster, stream identity, shard identity and committed proof are
  read and checked independently of this cache on every replay page.
- Canonical conversion strips private payload directly when requested by
  external replay. Default historical replay continues to include payload.
- Recorder status/manifest snapshot copies happen outside the receipt-owner
  condition lock. Sample objects are replaced wholesale; metrics and
  references are captured atomically. Manifest retrieval rechecks generation,
  close and failure state after copying; an in-progress copy cannot return a
  fenced owner's manifest. No change to the ACK-after-fsync boundary.
- O(1) cumulative/max thread CPU nanosecond counters per IPC send, receive,
  receipt resolution, and child status sample. Existing wall counters remain.
  Receive wall time includes child work/wait, transport and decoding; the
  difference between wall and thread CPU is **not** exclusively scheduler
  delay. No per-tick tracing/logging or unbounded histogram.

## Regression gate

Focused replay/recorder/feed-process suite: 54 passed. New tests verify 300
observations across three days, exactly two payload SQL statements per
shard/page, original global FIFO and canonical fields, mid-read growth,
deletion and same-size digest tampering before handler/checkpoint, cache
invalidation on changed unrelated fields, recycled PID and expired heartbeat,
and durable shard removal despite cache hit. Blocking snapshot copies cannot
hold up actual receipt resolution or resurrect a fenced manifest.

Add a deterministic 12k query/FIFO microbenchmark to the existing admission
workflow. Keep all existing two-core 60k/120k capacity/endurance gates and
250ms P99 budgets; timing of the microbenchmark is reported, not enforced.
Previous commit `ad2aab9` completed five of six workflows successfully.
Admission workflow 47976638641 passed its 60k segmented and 120k coarse
segmented gates, but the older nonblocking receipt endurance step failed.
The full workflow is therefore red, not release-qualified.

The failed prior CI continuation-only gate completed 60,000/60,000 durable
and live records, and both external consumers delivered 60,000. Its failure
was the unchanged 250ms P99 limit: spot 283.037ms, options 243.661ms,
futures 407.825ms. Dispatch P99 was 263.083/215.494/397.933ms, whereas
handler P99 was 11.260/10.763/10.129ms (spot/options/futures). This identifies
tail dispatch delay, not a failed durability or replay count assertion.

## Local paced qualification

All paced tests used two CPU cores, 5ms injected SQLite checkpoint delay,
two independent replay/projection consumer processes each limited to 20%
CPU, an independent read-only API process limited to 15% CPU, the strict
250ms P99 budget, and the existing capacity/ACK/catch-up limits. Synthetic
source ticks were never rejected for age.

| Mode | Exact live + durable FIFO | External delivered (each) | P99 spot/options/futures (ms) | Result |
|---|---|---|---|---|
| 4k, 1k/s, segmented microbatch | Yes | 4,000 | 20.014 / 19.462 / 27.830 | PASS |
| 60k, 2k/s, segmented microbatch | Yes | 60,000 | 74.218 / 157.162 / 92.557 | PASS |
| 120k, 2k/s, coarse timestamp segmented microbatch | Yes | 120,000 | 190.035 / 614.249 / 241.785 | FAIL (options P99) |

Each run accepted and committed *every* event, with no rejects, uncertain
receipts, or ACK timeouts. Unlike the prior local 120k run, the optimized
reader reconciled both external consumers within the unchanged 30-second
catch-up window, and completed exact FIFO verification. The 120k gate
nevertheless failed: options queue high-water 1,495, dispatch P99 552.117ms,
handler P99 137.361ms. Spot and futures were within the P99 budget. Recorded
22 segment reclaims. No throughput or latency acceptance claim for the
120k gate.

IPC thread CPU vs elapsed wall time (cumulative seconds, append batches):

| Run | Send CPU / wall | Receive CPU / wall | Receipt resolution CPU / wall |
|---|---|---|---|
| 60k (5,324 batches) | 0.749 / 3.937 | 0.313 / 19.303 | 0.383 / 0.612 |
| 120k (9,040 batches) | 1.414 / 5.126 | 0.571 / 37.843 | 0.356 / 0.514 |

120k IPC queue wait maximum 280.606ms; receive max 278.078ms; total append
ACK max 92.768ms; actual segment fsync max 92.567ms.
The disproportionately large receive-wall and options-dispatch tails are
evidence to investigate child storage/CPU scheduling and keyed ready
dispatch next, not proof that scheduler delay alone caused the excess.
Do not increase queue sizes or discard delay-old events to conceal P99.

The final deterministic 12,000-event replay gate passed: 47 pages, 94
payload SQL statements and 517 overall traced statements, exact FIFO and
identity/quantity validation. A second run with the explicit overall
statement bound passed as well.

The older continuation-only (no microbatch, no segmented spool) 60k
configuration was also requalified locally without modifying its gate.
It accepted/committed all 60,000, rejected zero, and both external consumers
replayed all 60,000. P99 was spot 948.208ms, options 787.734ms, futures
7,209.013ms, with dispatch P99 928.872/768.283/7,196.273ms respectively;
the gate remains red. This mode has one active event per instrument,
rather than requiring the production-optimized per-key group, so a high
round-trip rate can amplify backlog under contention. The measurements do
not prove that this is the sole cause. Next engineering target: per-lane
ready/completion scheduling, bounded receipt ownership and IPC service
fairness under two-core stress. Preserve every current gate.

Local workflow regression rerun: compile PASS, journal regression 550 passed
(including 17 passing subtests). Broader transport/analytics and fault
qualification results are recorded on the PR as they complete.
