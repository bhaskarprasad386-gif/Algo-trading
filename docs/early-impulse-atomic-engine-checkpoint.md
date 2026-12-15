# Atomic compact engine checkpoint (detached proof-only)

A separate private application-id SQLite database uses the existing
exclusive lease, WAL and FULL-sync checkpoint infrastructure. The
worker's bounded 5 MiB IPC bytes, provider-session fence, parent
counters/clocks, stream/roster/setup fingerprint and exact cursor/shard
metadata share one transaction and checksum. No modification of the
shared writer or generic 256 KiB projection cap. A failed write between
cursor and state rolls both back. No ack-only commits.

AtomicEngineConsumer sets up one fresh worker, validates and transfers
the last committed compact bytes, restores the separate parent fence,
and resumes at the durable cursor with the previous shard manifest.
No prefix replay. Only receipt-verified pages can advance. No historical
alerts or live authority. Initial origin still requires explicit trusted
boundary; no automatic roster/session rollover. The compact continuation
path does not apply the reconstruction recipe's absolute span cap;
per-page and state-size bounds remain. Actual full-session scalability
has not been demonstrated.

Test uses actual source SQLite/spool, reservation holes, injected
transaction failure, killed subprocess, reopen/restore, uninterrupted
comparison, and corrupted checksum. Exact-head CI required. This is an
opt-in callable shadow consumer, not yet wired to recovery supervisor or
production registration. Each page exports and writes a full snapshot,
so I/O, latency, WAL growth and peak RSS must be benchmarked before any
activation. No strategy, broker, order, service flags or deployment changes.
