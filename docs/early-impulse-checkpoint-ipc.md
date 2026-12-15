# Bounded checkpoint IPC (detached shadow)

Shared dispatcher for exec subprocess and authenticated AF_UNIX service.
After explicit setup, exclusive export/restore transfers at most 5 MiB
in 48 KiB raw chunks (64 KiB base64 plus envelope), preserving the
existing 128 KiB frame cap. Exact offset/size and SHA-256 checks;
canonical JSON, complete validation before replacing a pristine worker.
No interleaved calculation, no partial resume, no second restore.
Any malformed transfer fences the connection; client closes on mismatch.
Digest is integrity, not authentication; service retains kernel peer
checks. No public raw state telemetry.

Default cooperative client transfer budget 20s; server active transfer
budget 30s and existing per-call timeouts. These are bounds on command
processing/checks, not a hard kill deadline for a silent service peer.
No extra threads or broker sockets. Existing local retirement and
service explicit retirement semantics retained. Tests use actual
subprocess multiframe continuation and authenticated socket service,
plus incorrect offset, interleaving, digest, partial and oversize faults.
No production resource measurements; systemd 128 MiB envelope must be
qualified separately for peak serialization/decoding allocation.

Not a persisted compact checkpoint: provider fence and parent receipt
state must still be atomically committed with worker bytes and source
cursor, then restore through a validated supervisor contract. Existing
replay recipe remains unchanged. No live runtime activation or alert
authority, no formula or order changes, no merge/deploy.
