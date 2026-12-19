# Google Drive alert-count backtest

The one-call entry point is `app.backtesting.drive_alert_backtest.run_drive_alert_backtest`.
It discovers date folders from the configured rclone remote, downloads each
selected session into the isolated replay cache, verifies the manifest and
SHA256 hashes, checks the explicit archive source kind, and then runs a
continuous offline replay.

Example integration (the application must supply its real offline registry
and a real backup-idle guard):

```python
from app.backtesting.drive_alert_backtest import run_drive_alert_backtest
from app.backtesting.verified_replay_router import NORMALIZED_JSONL

result = run_drive_alert_backtest(
    registry=offline_scanner_registry,
    cache_root="/var/lib/algo-replay/cache",
    guard=backup_idle_guard,
    remote="gdrive",
    archive="AlgoTrading-Historical",
    instrument="NIFTY",                 # or BANKNIFTY
    start="2026-01-01",                  # inclusive; None means earliest found
    end="2026-03-31",                    # inclusive; None means latest found
    scanners=("vptx-reversal",),         # or "ALL_SCANNERS"
    source_kind=NORMALIZED_JSONL,
    max_events=2_000_000,
    max_signals=2_000_000,
)

if not result.complete:
    raise RuntimeError(result.error)
for scanner in result.replay.report.summaries:
    print(scanner.scanner, scanner.signals, scanner.buys,
          scanner.sells, scanner.watches)
```

## Customization

- Choose NIFTY or BANKNIFTY.
- Set inclusive start/end dates to select the discovered archive sessions.
- Select registered offline adapters by name, or request `ALL_SCANNERS`.
- Set explicit source kind and resource limits.
- Re-running a range reuses already verified cache entries when available.

## Safety and current limits

- Drive access uses read-only `rclone lsjson` and `rclone copyto`; it never
  deletes or edits remote archive data.
- A real backup-idle guard is mandatory. Downloads go to an isolated staging
  directory and are published only after manifest/size/SHA256 verification.
- No P&L, orders, fills, broker calls, Telegram notifications, or live scanner
  code changes are part of this workflow.
- The current continuous reader supports normalized JSONL and detached Early
  Impulse SQLite journals. VPT-X mailbox and Positioning SQLite native replay
  are not wired into this continuous multi-session entry point.
- A scanner must already have a registered deterministic offline adapter.
  Missing adapters fail closed; do not replace them with no-op adapters.
- The date range selects discovered archive folders. It does not prove that
  Drive contains every exchange trading session; an authoritative exchange
  calendar and complete archive inventory are still required for that claim.
- The output counts replay-produced BUY/SELL/WATCH signals by scanner. It is
  not proof that every original live alert was delivered.
