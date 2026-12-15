# Atomic Impulse reconstruction checkpoint (shadow)

Uses the existing private ExternalProjectionCheckpoint (exclusive lease,
SQLite WAL FULL, cursor and state in one transaction). No owner writes.
After actual worker journal receipts and a deterministic worker snapshot,
commit the plan fingerprint, per-row canonical prefix digest and exposed
worker-state fingerprint with the cursor and shard manifest. If commit
fails, retire the worker; no new page may be processed. A crash after
commit but before in-memory ACK is recoverable from the durable recipe.

Reopening creates a fresh worker and replays from the explicit origin
through the saved cursor; compare the complete reconstructed recipe
before allowing continuation. Page size can change. No Python pickle,
opaque memory restore or cursor-only skipping. Digest covers exposed
worker state, not every hidden calculation field; exact input and
versioned contract are essential. Deployment must version the contract
if calculation behavior changes.

Current foundation supports only start-zero, unfiltered contiguous
prefixes of at most 32768 source observations. It requires retained
journal history and descriptor-bearing roster evidence; no arbitrary
session offset or reservation-hole proof, no compaction or automatic
live restart. Rebuild uses a cooperative budget. No live owner
attachment or alert authority. Tests use a manifest fixture with actual
subprocess and SQLite, not production journal or systemd. The same
existing reader contract is used for actual source pages. No activation
or deployment changes. Exact-head CI required.
