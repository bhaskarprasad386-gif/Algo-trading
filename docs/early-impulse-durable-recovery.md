# Explicit durable Impulse shadow bootstrap

Reuse the existing ExternalFeedReplayReader: committed prefix, immutable
stream identity, shard/inode roster, receipts/checksums, read-only SQLite.
The caller supplies a trusted starting boundary, fixed end, exact selected
descriptor map and one descriptor-bearing preflight roster stamp. Strict
arrival continuity covers even unselected rows. Missing roster, gap,
contract mismatch, clock/session change or insufficient final-generation
roles fails closed and retires the partial worker. Provider-session
transitions use the existing fence and reset the real calculation runner.

Bounded 128-row reader pages, 16-observation IPC, 32768 source rows, 20-second
default cooperative budget (one blocking read/RPC can finish after the
budget; no new call after expiry except final status/retirement). No cursor
persistence ahead of reconstructed state; re-run the exact range after
failure. No external notifications, orders, owner writes, or live cutover.
The returned shadow state and report are research evidence only. The
caller owns the successful transport and must close it.

A roster stamp is not proof of historical owner attachment. This does not
infer a safe start, implement automatic live recovery or bridge a durable
cursor into the existing hub's receive-floor registration. Missing stamps
or legitimately skipped reserved sequence numbers cause conservative
failure. Production requires an atomic live/replay boundary, owner epoch
and session revalidation, bounded live catch-up, and alert admission
fencing. Tests include deterministic worker rebuild, faults, and actual
journal reader integration. No deployment or flag changes.

## Namespace correction

The original early_impulse_recovery module and its cancellation-safe
supervisor tests are preserved verbatim. The new explicit bootstrap
lives in early_impulse_durable_bootstrap.py. Head 73df89b accidentally
overlaid those existing files and caused application import failures.
Do not advance live cutover until exact-head CI verifies this repair.
