# Proof-aware durable suffix and reservation holes

ExternalFeedReplayReader.proof_page explicitly requires the healthy
independent ledger roster and exact equality with the owner-published
shard names, and proof floors no higher than the requested cursor.
It uses only existing receipt successor traversal, global bounded
merge, row identity/hash verification and inode checks. No legacy
fallback. Extra registered intents temporarily make proof unavailable
until published. Existing page() remains unchanged in semantics.

ReceiptVerifiedReplayPage is an in-process result from the trusted
reader, not a cryptographic signature or an externally supplied proof.
SequenceHandoverGate.stage_verified_page accepts nonconsecutive actual
arrival IDs only on this explicit path, preserving stream, roster,
selected identity, replay boundary and exact worker receipt checks.
Ordinary stage remains contiguous. The covered interval begins at the
provided cursor, not necessarily the origin. Validating an arbitrary
historical attachment or a live cutover is not implied.

Tests use real SQLite/spool reservation holes and a deleted receipt,
legacy upgrade coverage, and reject ordinary pages as proof. The
continuous consumer, reconstruction checkpoint and supervisor still
use their original contiguous path; integration must address page
cutover boundaries and separate row count from cursor advancement.
No production writer, broker, thresholds, flags, deployment or live
alert changes. Exact-head CI required.
