# Google Drive archive: phase 1

Audit: shard_archive.py refuses current IST date and does not delete sources. shared_replay_archive.py requires the canonical owner lease and records verified roster handoff; removing enrolled shards without a compatible roster transition is unsafe. historical_sync.py is a placeholder, not a cloud sync engine.

Phase 1 adds an opt-in content-addressed rclone transfer boundary for externally sealed immutable artifacts, with full download SHA256 verification, bounded retries and atomic no-overwrite restore. No production wiring or deletion. Configure a dedicated Drive remote with private OAuth credentials outside Git, not a public link. Never use rclone sync or mount for live SQLite.

Next: audit roster pruning/replay dependencies, implement sealed date manifest and crash-safe reconciliation, disk reservation and download limits, isolated systemd timer and alert integration, real Drive roundtrip and quota tests. Existing owner lease must not be bypassed or live feed stopped automatically. One-day retention is a target only after verified handoff and safe pruning; preserve unuploaded data. No raw tick compression size guarantee. Market-window guard is conservative weekdays 08:30–16:00 IST; scheduler must additionally prevent overlap into next market session. rclone must be installed and authenticated before real testing.
