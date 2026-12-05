# Shared Runner Modernization — Batches 1 and 2

**Branch:** `feat/analytics-isolation-batch-0-1`  
**PR:** #872  
**Scope:** Performance-isolation foundation and canonical market-data event/provenance contract.  
**Safety:** No broker ownership, subscription, IV Skew Flip strategy, expiry, strike coverage, freshness, or cadence changes. No analytics producer wiring is enabled.

## Batch 1 — Performance Isolation Foundation

### Implemented and source-verified

- The Angel One callback path ends at a bounded enqueue into `SharedIndexEventTransport`; it does not wait for live-state mutation or SQLite acknowledgement.
- The transport has independent bounded `spot`, `options`, and `futures` lanes, with stable instrument hashing and FIFO processing per instrument.
- A blocked lane does not consume another lane's queue capacity or worker.
- Queue overflow and handler/journal integrity failures fence the affected lane instead of silently continuing after a dropped observation.
- Runner OFF increments the owner generation, fences new callback admission, drains accepted event partitions, and prevents stale events from publishing control-plane work into a later ON generation.
- Heavy analytics has a separate opt-in AF_UNIX service and spawned worker supervisor. It has bounded admission/results, bounded restart and shutdown, child resource limits, explicit unknown outcomes, and read-only host verification. It is not connected to Shared Runner or IV Scanner.
- Analytics failure/rejection remains outside the live runner and scanner call path.

### Important boundary

This completes the code-level isolation foundation, not production latency certification. The event-partition workers still invoke the existing journal admission contract. In synchronous-journal mode, a partition worker waits for durable acknowledgement; the journal admission writer and process-shared sequence allocator remain shared serialization points across lanes. The broker SDK callback is decoupled, but this is not yet proof of end-to-end independent durable progress. That remaining durability/admission work belongs to Batch 3 and must be measured before any production claim.

## Batch 2 — Canonical Market Data and Provenance

### Implemented and source-verified

- `MarketDataRecord` is the normalized, frozen canonical record and validates instrument identity, source/exchange timestamps, local receive clocks, provider session/sequence, timeframe, quote values, OI/volume, and option contract fields.
- `MarketDataEvent` now has an explicit `schema_version=1`, requires a canonical `MarketDataRecord`, and checks lane and instrument identity consistency.
- Event provenance retains instrument key, provider session and sequence, feed epoch, owner generation, event ID, queue ingress monotonic timestamp, and provider-sequence continuity status.
- Provider sequence tracking distinguishes baseline, contiguous, gap, duplicate, out-of-order, and unverifiable observations. It does not fabricate missing sequence numbers or claim that later continuity repairs an earlier gap.
- Duplicate and out-of-order provider sequence observations are rejected before dispatch; gap recovery is requested separately after accepted state/journal processing.
- Sequence-less event identity uses the record's local receive clock when present; if both receive clocks are absent, it now falls back to the transport ingress monotonic timestamp rather than source timestamp. This avoids reusing one receive identity for repeated sequence-less packets sharing a source timestamp.
- Durable journal arrival sequence remains distinct from provider sequence and source timestamp. The runner consumes the exact per-record journal cursor, and replay supports durable arrival ordering.
- Delayed source-time observations remain eligible for bounded history but do not replace latest live state. No new age gate is introduced.

### Acceptance coverage

The event-transport regression suite covers per-instrument order, lane isolation under blocked work, stale feed-generation fencing, bounded overflow/fail-closed behavior, invalid index sequence metadata, provider identity preservation, duplicate/out-of-order rejection, sequence-gap reporting, and sequence-less ingress identity uniqueness.

## Verification and release gates

- Exact-head Backend Tests and Integration Tests must pass after these changes.
- The targeted event transport and Shared Runner tests must be included in that exact-head CI.
- Target VPS still must verify cgroup-v2 enforcement, service UID/GID and socket permissions, systemd/network/filesystem restrictions, and real process resource boundaries.
- Market-hours baseline and pressure/recovery certification remain pending. Market-closed measurements are system-idle diagnostics only.
- No merge, rebase, VPS deployment, service restart, analytics activation, or scanner wiring is authorized by this document.

## Status

- **Batch 1:** Implementation/source-audit complete; target-host and market-load certification pending.
- **Batch 2:** Canonical schema/provenance implementation complete; exact-head CI and replay/consumer integration certification pending.
- **Production certification:** Not complete.
