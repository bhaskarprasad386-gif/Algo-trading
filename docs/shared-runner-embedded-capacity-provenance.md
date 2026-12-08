# Shared Runner — embedded durable admission capacity and callback provenance

## Scope and evidence

PR 913's first exact-head admission run 47995448762/attempts/1 failed the
unchanged 2-core, 2000 events/s, 30-second embedded blocking-worker gate:
16,731/60,000 state/durable events, 41,221 rejected option ingress events,
2,048 queued discards, 2,048 pending high-water, zero recorder errors or ACK
timeouts. The isolated segmented endurance gate reconciled 120,000/120,000.
Its same-head retry (attempt 2) passed every gate, including embedded
60,000/60,000 and Options P99 11.58 ms. Retain both attempts. This is evidence
of intermittent capacity failure; neither workload proves the precise cause
of all production callback recoveries.

The production baseline on deployed d353c56f (run 47989478169) separately
showed 9 socket recoveries, 3 new normalized delivery errors and sampled
callback queue depth 1,992/1,981 of 2,048. Production has not been requalified.

## Implementation

- Coalesce already queued append requests toward a 16-record ready target
  (previously 4) within the existing 1ms window. Anchor collection on the
  oldest queued request, not when the append writer starts another iteration.
  A pending request which aged during the previous fsync does not pay a second
  collection window. The 64-record physical group bound, 4,096 append request
  cap, 2,048 lane/callback capacities and worker counts are unchanged.
- Collapse redundant callback-facing append-condition acquisition for
  serialization metrics. The per-request ACK deadline remains the configured
  existing timeout. The sole writer independently checks the deadline before
  write and after fsync, even if the waiting partition is descheduled.
  Timeout or recorder failure during fsync denies live ACK, with successful
  physical bytes still replayable. Abort an identity-reservation-delayed
  group before its physical write if already fenced. No fsync weakening,
  guessed receipt, forced drain or checkpoint advancement.
- Read the legacy spool's already published durable extent for compaction
  eligibility without joining the physical append/fsync lock. Actual
  compaction still revalidates inode/size and boundaries under its owner lock.
- Construct each admitted transport event once after provider sequence
  disposition; the duplicate path compares precisely the dataclass fields
  except the two local ingress clocks, without reconstructing the record.
  Subclass equality/validation behavior remains unchanged.
- Stamp actual SDK callback arrival monotonic and wall clocks before manager
  lock contention, detachment and queueing; preserve through fan-out and
  normalized observer metadata. Consolidate deterministic route and callback
  lookup into one pass; maintain raw callable de-duplication, owner order,
  generation checks and per-owner diagnostics.
- The production shared manager previously discarded lower exchange timestamps
  before the durable owner could see them. Forward distinct delayed frames
  only in the locked Shared Index manager. The transport still rejects
  duplicate/invalid provider sequences and retired epochs, while durable
  state preserves arrival history and prevents latest quote/cache regression.
  Generic immediate-cache managers retain their old behavior. The additive
  normalized_delayed_source_records counter measures forwarded candidates,
  not durable successes.

## Verification

Same host, real repository SQLite/spool, external replay consumers and
read-only ASGI API worker, unchanged two-core 60,000-event benchmark:
original and intermediate candidate each reconciled 60,000/60,000, both
external readers 60,000, zero rejects. Options P99 21.178 -> 11.767 ms,
options high-water 221 -> 139, append ACK maximum 107.564 -> 82.414 ms,
append fsync calls 16,482 -> 15,636. Individual host samples, not a controlled
proof of permanent speedup; original also passed this local trial. Final
candidate repeat also reconciled 60,000/60,000 with Options P99 8.791 ms,
options high-water 146, max ACK 88.443 ms, 16,284 fsyncs, and 3,430 API
successes. No queue, latency or count gate changed.

Selected source-level regression harness: 33/33 PASS using actual SQLite,
spool, transport, normalizer and manager; local pytest/SmartAPI unavailable,
test runner shim and simulated broker boundary only. CI must run full pytest
and unchanged benchmark workflow. New deterministic fault regressions cover
descheduled deadline waiter, timeout during identity reservation, SQLite
failure during fsync, already-aged queue collection, nonblocking extent
snapshot, SDK receive provenance under queued delivery, and real durable
arrival replay of delayed advancing sequence without regressing latest.

No changes to broker count, 52-instrument scope, NIFTY weekly ATM +/-6,
BANKNIFTY monthly ATM +/-5, existing strategy formulas, scanner timing,
source-age acceptance in durable state, live orders configuration or VPS.
No merge/deploy until green exact-head CI and authorized rollout. Sustained
production baseline, approved pressure test and recovery phases remain
pending; local synthetic qualification is not production certification.
