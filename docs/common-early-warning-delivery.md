# Early warning delivery (opt-in)
Separate PRE-ARM/PRE-IMPULSE warning from confirmed entry. Default flags
EARLY_IMPULSE_EARLY_WARNINGS, VPTX_EARLY_WARNINGS and POSITIONING_EARLY_WARNINGS
are off. Enable only after exact-head replay and sender verification.
Positioning still requires actual OI proof for confirmed entries. VPT-X
warnings require valid pre-pivot geometry; existing structural grouping
remains authoritative. Warning event IDs are distinct, first install skips
history, stream handover suppresses warnings, and confirmed entries take
priority in pending queues. No age rejection, no broker I/O change.
Early Impulse uses existing owner/local fences and a bounded structural
corridor latch, independent bounded warning queue, and no entry-store
publication for warning. Queue is in-memory, not durable; overflow/restart
can lose warnings. Durable outboxes measure source-to-Telegram-API ACK,
outbox wait and attempt duration; negative clock differences omitted.
Impulse measures local monotonic queue wait and attempt duration.
API ACK is not device receipt. No live delivery or accuracy claim.

Pending warnings visible in the current transition ring are retired when a
later entry/terminal transition supersedes them (VPT-X uses same index and
direction conservatively). Pending warnings are cancelled on stream handover.
Impulse drops queued warnings when a later entry for that index was offered.
Already in-flight sends cannot be cancelled, and ring eviction can conceal
supersession; delivery timing remains diagnostic, not an age gate.
