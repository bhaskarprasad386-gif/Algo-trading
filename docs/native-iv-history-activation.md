# Native IV history: deployment and acceptance

This PR is opt-in. The regular native IV worker already publishes validated
responses in memory; setting IV_NATIVE_HISTORY_DIR connects its existing receipt
hook. No new broker call, WebSocket, trading logic or automatic backtest is
installed. Capture writes run on the existing REST worker after cache publication
and outside its lock. Disk stalls may still delay that worker's next REST request;
measure capture latency/cadence on the VPS before accepting production deployment.

## Provisioning (operator, after CI passes and separately approved deployment)

- Confirm the actual backend service account and private state paths. Create
  /var/lib/algo-native-iv-captures owned by that account with mode 0700. Set
  IV_NATIVE_HISTORY_DIR=/var/lib/algo-native-iv-captures in the backend's existing
  environment. Do not add permissions to the live database or change scanner
  settings. Restart only in the approved off-market deployment window.
- Confirm the backend can write there under its actual systemd sandbox. The
  existing cache's historical_capture counters must show enabled, saved > 0,
  failed = 0 and a digest for a real trading session. Check both required streams.
- Provision a separate private 0600 rclone config for the gdrive remote under
  /var/lib/algo-native-iv-history (0700). Do not copy credentials into the repo.
- Validate the provided service and timer against actual VPS paths and units.
  The 03:10 and 03:30 IST timer windows are deliberately separate from the known 05:00 backup.
  Its service shares the existing snapshot lock and rejects active backup units.
  Do not enable it where the existing jobs have conflicting schedules.
- Install and enable the timer only after the above checks and user approval.
  The archive process runs outside market hours, with CPU/memory/time bounds.
  A readback-verified REST archive is NOT a verified complete scanner replay.

## Format and retention

Per-day IST directories contain canonical, SHA256-addressed JSON receipts
with source, timestamps, session/sequence, roster and CE/PE IV values (decimal).
Archive files are streamed, compressed and content-addressed under
gdrive:AlgoTrading-Historical/native-iv-rest-v1/YYYY-MM-DD/SHA256/.
The uploader downloads both objects again and verifies the compressed file
and each canonical receipt. It never deletes or rewrites source receipts.
NO_CAPTURE_DIRECTORY and NO_RECEIPTS are explicit non-success coverage states.
At each timer run, the newest closed date without a durable successful readback
marker is selected. The second run can retry failures or process earlier dates.
Markers are local evidence of past readback (not a fresh verification); a changed
directory timestamp requeues a partition. Failed prior dates can also be retried
explicitly with --date during the approved 03:00–04:00 IST window. No automatic
source cleanup is performed. Configure monitoring for timer failure before production.
Automatic retention is deliberately not enabled; assess capacity and receipt-backed
retirement separately. A 2 GiB free-space reserve stops new capture writes.

To inspect downloaded historical archives from a detached environment, run:

    python -m scripts.verify_native_iv_archive --archive /path/native-iv.jsonl.gz --date YYYY-MM-DD
    python -m scripts.report_native_iv_history_coverage --archive /path/native-iv.jsonl.gz --date YYYY-MM-DD

The .sha256 file must be alongside the archive. This does not claim a synchronized
WS tick, a complete session, option sampler digest linkage or scanner backtest.
Existing 16–18 December records without native IV cannot be retroactively filled
with model IV and labelled broker-native. The older shared-journal, individual
scanner inputs, decisions, alerts, and dedicated sampler archives still require
actual per-date coverage proof, independent of this REST receipt archive.

## Rollback

Disable only this new timer, remove the IV_NATIVE_HISTORY_DIR setting at an
approved maintenance restart, preserve all receipts and archives. Do not stop
the existing Drive backup, shared feed, alert system or change order settings.
