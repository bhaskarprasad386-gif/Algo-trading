# Google Drive historical-data fetch

The PR's supported entry point is
`app.backtesting.drive_alert_backtest.fetch_drive_historical_data`.

**This component fetches data only. It does not run a backtest.** There are
no predefined strategies, scanner selections, alert filters, indicators,
BUY/SELL rules, replay modes, or alert-count calculations in this entry point.
After the files are fetched and verified, the operator describes the required
backtest separately; that instruction determines the analysis performed
outside this fetch layer.

## Fetch example

The application must supply its real backup-idle guard.

```python
from app.backtesting.drive_alert_backtest import fetch_drive_historical_data

result = fetch_drive_historical_data(
    cache_root="/var/lib/algo-replay/cache",
    guard=backup_idle_guard,
    remote="gdrive",
    archive="AlgoTrading-Historical",
    instrument="FINNIFTY",      # any safe operator-supplied instrument identifier
    start="2026-01-01",        # inclusive; None means earliest discovered
    end="2026-03-31",          # inclusive; None means latest discovered
)

if not result.complete:
    raise RuntimeError({
        "error": result.error,
        "failed_sessions": result.failed_sessions,
    })

for session in result.fetched_sessions:
    print(session.session, session.path, session.part_count, session.total_bytes)
```

The instrument is an operator-supplied identifier, not a hard-coded scanner or\nstrategy choice. Safe identifiers may contain letters, digits, dot, underscore,\nor hyphen; path separators and other unsafe characters are rejected.\n\n## What this layer does

1. Discovers available date folders on the configured read-only Drive remote.
2. Selects the requested instrument and inclusive date range.
3. Downloads each selected session into an isolated staging/cache area.
4. Verifies manifest, file sizes and SHA-256 digests before publishing cache
   entries.
5. Returns each verified local path, part count, byte count, and any
   per-session failures so missing or corrupt dates remain visible.

The returned `fetched_sessions` entries are the data hand-off to the next
step. The caller can inspect or parse those files according to the operator's
instructions. No strategy interpretation occurs during fetch.

## Safety and boundaries

- Drive access is read-only; remote archive files are never edited or deleted.
- A real backup-idle guard is mandatory. Transfers defer/fail closed when the
  guard does not permit them.
- Unverified or incomplete sessions are not reported as successfully fetched.
- The date range selects discovered archive folders; it does not prove that
  Drive contains every exchange trading session.
- No scanner, live alert, order, broker, P&L, Telegram, or strategy code is
  invoked or modified by this data-fetch entry point.
- Existing low-level replay modules elsewhere in the repository are not
  called by this facade. A future backtest must be explicitly requested and
  configured after the data hand-off; this layer will not choose one.
