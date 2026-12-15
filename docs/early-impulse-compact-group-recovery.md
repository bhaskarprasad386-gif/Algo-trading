# Compact recovery supervisor and bounded checkpoint groups

Explicit ATOMIC_COMPACT_ENGINE supervisor mode pins the plan fingerprint,
stream, origin and proof mode. Existing reconstruction mode remains default.
Only typed transport interruptions retry, with confirmed retirement, bounded
attempts/backoff and full compact restore before continuation. No mode fallback.

AtomicEngineConsumer defaults to one page/transaction. Optional groups of
up to four individually receipt-verified pages are processed speculatively
inside a single caller step. Capture the exact staged receipt before each
local gate ACK. Verify the complete source/selected receipt chain and
commit the last cursor, state and parent metadata atomically; expose only
the last durable snapshot to supervisor/status. Failure retires the entire
speculative group and discards its uncommitted progress. Replay from the
last durable cursor is safe only because this consumer is shadow-only.
A group can straddle the explicit replay boundary via separate verified
pages, never by bypassing the gate. Each page stays within the existing
256-row/4 MiB reader limits; group retention is at most 1024 rows and
16 MiB source-encoded bytes, not a Python RSS guarantee. Cooperative
group budget stops collecting further pages; existing per-call and export
timeouts still apply. Not a strict total execution deadline.

No IPC export or write on idle reads. If a group contains only unselected
rows, reuse the fully validated prior worker blob; no worker mutation.
The transaction still updates the durable state/cursor pair. Per-instance
metrics count committed groups, exports, reused blobs, logical blob bytes
written, group wall time, parent thread CPU time and commit duration.
These are not physical disk write or worker CPU measurements. No new
thread, broker, freshness filter, production configuration or live alerts.

Regression includes real journal, reservation gaps, actual child killed
after the first speculative page of a group, confirmed retirement, restored
cursor and uninterrupted output comparison. Expected transaction count
3 grouped vs 8 single-page for 60 input rows (test assertion, not measured
production throughput). Existing rollback/corruption tests retained.
Exact-head CI pending; full-session RSS/WAL/CPU/latency and live owner
attachment qualification still required. No merge/deploy.

Additional real-journal test covers a selected core page followed by a
verified unselected option page, asserting unchanged worker bytes, zero
new IPC requests, cursor advancement and no subsequent idle writes.
Checksum updates stream the header and worker bytes separately, preserving
existing digests without concatenating an additional full-size blob.
