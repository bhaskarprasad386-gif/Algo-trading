# Live-feed / recorder isolation release gate (2027-01-01)

Status: implementation branch; **not deployed**. No existing live or historical safety gate may be relaxed.

## Verified production evidence
- Four historical SQLite `MAX(receive_identity_ns)` lookups measured 8.988s, 9.919s, 14.966s, 2.999s (36.872s total) despite a covering composite PK index.
- Recorder startup deadline: 30s. This is a demonstrated sufficient latency bottleneck, not proof that no other startup phase stalls.
- `recorder_startup_watermarks.read_shard_watermarks` still reads the exact receive maximum per shard; existing composite index is not ordered by receive identity alone.

## Non-negotiable invariants
1. One Angel One WebSocket owner; only NIFTY and BANKNIFTY. No new broker sockets.
2. Recorder startup failure, database lock, disk-full or recovery failure must not trigger WebSocket stop/reconnect or invalidate shared live cache.
3. Live scanner delivery/processing remains subject to the existing <=500ms gate. Historical materialization has no 500ms deadline.
4. Durable ACK means persisted to recoverable storage; never ACK in-memory-only observations as durable. Preserve FIFO, identity uniqueness, and zero loss of durably acknowledged frames.
5. If durable admission is unavailable, expose explicit degraded status and unacknowledged/loss risk; never claim lossless historical recording.
6. No automatic backup, archive, backtest, replay, historical recovery, or live orders.
7. No deletion/renaming of spool, checkpoint, compact, SQLite WAL/SHM or historical shards as part of startup remediation.

## Implementation sequence
- Instrument child startup stages and the parent readiness decision; verify current code's existing stage telemetry first.
- Replace repeated full historical receive-ID scans **only after** implementing a crash-consistent durable high-watermark with safe one-time reconciliation of legacy/restored shards and surviving spool frames. Fail closed on incomplete migration, corrupt metadata, or a shard topology change.
- Make the recorder process and its readiness an independent health domain; prove no FastAPI lifespan failure or broker socket restart on recorder startup timeout.
- Enforce bounded IPC/backpressure and separate live vs historical CPU/disk budgets without discarding durably accepted frames.
- Run tests for slow 60s SQLite reads, recorder crash, restart, spool replay, identity uniqueness, disk-full, queue saturation, and three-scanner 500ms latency. No merge or deployment until required CI passes.

## Acceptance evidence required
- Exact GitHub head SHA, passing targeted tests and all required CI.
- Fault injection: recorder startup timeout while live WebSocket owner remains connected and scanners continue.
- Fault injection: SQLite 60s stall does not block live callbacks or restart any socket group.
- Crash/restart: all durably ACKed observations recovered once in FIFO order, with unique receive identities.
- Production: independent feed and durability health; no misleading healthy state during recorder failure.
