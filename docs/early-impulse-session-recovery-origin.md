# Explicit session-scoped reconstruction origin

Separate proof-only session checkpoint contract permits a nonzero
caller-certified origin. The ordinary checkpoint first cursor remains
zero; only the specialized checkpoint pins an initial origin. No
synthetic checkpoint is written for an empty database. Actual verified
page receipts are required before first atomic commit. The recipe
fingerprints boundary, roster, setup, selected identities and contract.

Reconstruction and continuation limit is 32768 numeric sequence
positions after origin, not absolute journal sequence 32768. Supervisor
pins origin, stream and proof mode; source row counts are relative to
origin. Recovery replays the scoped prefix and verifies the same recipe.
Nonzero origin is not inferred from wall time or guessed from the latest
market snapshot. A trusted caller must prove the attachment boundary.
The test uses a real journal with a high reserved origin, private SQLite
and real subprocess crash/recovery. Test results require exact-head CI.

This is still detached shadow code. No production runtime registration,
automatic session plan discovery or rollover, live alert admission,
or resource activation. No unrestricted replay; the bounded session
span still needs a compact exact state contract or certified rotation
for a full market session. No changes to strategy formulas, broker
ownership, ordinary reader path, or deployment.
