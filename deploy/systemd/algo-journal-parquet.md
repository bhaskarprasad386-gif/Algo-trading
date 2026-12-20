# Daily historical Parquet publication

These units are opt-in. They publish derived Parquet files under
`gdrive:AlgoTrading-Historical/journal-parquet-v1`. They never retire raw journals.
The timer runs at 05:30 and 06:45 IST. Both runs check the previous IST date and
pending work. A missed timer does not trigger a daytime catch-up. After the first run,
the next scheduled job adds missed dates from the durable calendar cursor.
The first run only schedules yesterday and existing pending dates. Use explicit
backfill for earlier history. Keep pending.json and queued-through.json together
under daily-v1. The cursor tracks scheduling, not verified publication.
Each invocation advances up to 366 calendar days. Unknown dates remain for review.
The timer attempts at most two sessions per invocation by default.

## Configuration

Use a dedicated Python 3.11+ environment with
`backend/requirements-parquet.txt`, rclone, gzip and zstd.
Use a private writable rclone configuration in
`/var/lib/algo-journal-parquet/rclone.conf` with a remote named gdrive.
Keep local receipts and the queue on persistent storage. Use a single state
directory for publishers on the host.

The systemd unit reads `/etc/algo-journal-parquet.env`. Example settings follow.
Replace the example service list with every actual backup service on the host.
Use service names, not timers. The guard refuses unknown or busy units.

```ini
PATH=/opt/algo-journal-venv/bin:/usr/local/bin:/usr/bin:/bin
BACKUP_UNIT_ARGS="--backup-unit algo-drive-snapshot.service --backup-unit algo-drive-retry.service"
```

Check unit configuration with `systemd-analyze verify` before scheduling.
The job requires enough space for one restored DB, WAL, derived file and
a 5 GiB reserve. It stops processing when the guard fails or at 08:00 IST.
The tracker retains pending dates after failure. Restarting retries a session
from the beginning. It does not checkpoint individual bytes.

## Reading results

Exit 0 means no remaining dates, 75 means deferred, and 2 indicates pending
review or invalid arguments. Review other failures in the service journal.
Ambiguous snapshot IDs, incomplete metadata and unsupported calendar years
require review. A reused publication rechecks the derived file against its
local receipt. It does not repeat the original database audit or prove session
coverage. Missing remote files can be recreated. Mismatching objects block
publication and are never overwritten by the resume check.

Uninstalling the timer or disabling the job leaves receipts and remote data
intact. Do not remove the private receipt directory while readers are active.

## Offline readiness report and optional Telegram summary

From the backend directory, inspect the last 365 calendar days ending on an
explicit IST date with the following command.

```sh
python3 -m app.backtesting.journal_readiness --state-dir /var/lib/algo-journal-parquet --end 2026-12-19 --days 365
```

The report reads local catalog metadata and receipt files only. A missing
physical snapshot means no matching manifest was indexed. The index may omit
other archive formats and dates before recording began. A matching receipt
links the selected manifest and declared row count to a previous Parquet
readback. It cannot establish current remote availability or market coverage.
Tied snapshots, multiple partition versions and unsupported calendar dates
remain visible for review.

A completed daily run logs a short summary. Telegram delivery is disabled
unless JOURNAL_TELEGRAM_ENABLED is exactly 1. Supply JOURNAL_TELEGRAM_TOKEN
and JOURNAL_TELEGRAM_CHAT_ID through the private environment file only.
Use a dedicated bot and protect the file with mode 0600. No existing backup
or trading notifier is reconfigured. A failed or unconfigured enabled sender
returns exit 3. Successful sends are recorded per date and recipient and an
unchanged summary is suppressed on the next run. Failure between remote
acceptance and local commit can still result in duplicate delivery.
Deferred runs and fatal job errors remain in the service journal.

## Instrument coverage

Run the audit from a research worker with its configured backup guard.
The local reader accepts the trusted export receipt. The Drive reader takes
the publication state directory and an ISO date. A SHA-256 pin selects a
specific Parquet version when a date has more than one receipt.

```python
from app.backtesting.journal_coverage import audit_drive_coverage

report = audit_drive_coverage(
    state_dir, session=session, start="09:15", end="15:30", guard=guard,
    expected=active_intervals_by_instrument,
)
```

Supply the actual session hours for the day. The start minute is included
and the end minute excluded. The reader checks all rows for the date so it
can identify tokens seen only outside those hours. A full audit can therefore
read the entire partition. Each expected instrument maps to a list of IST
intervals such as `[("09:15", "10:30"), ("11:00", "12:15")]`. Use a historical
subscription roster for rotating options. If the roster is unavailable,
omit expected and interpret the output as observed minutes only. A minute
with a tick gives no assurance of uninterrupted delivery within that minute.
No audit automatically qualifies a session for replay.

## Queue older sessions

From the backend directory, use the same private state directory as the timer.
This command only queues dates for the next guarded publication job.

```sh
python3 -m app.backtesting.journal_daily --state-dir /var/lib/algo-journal-parquet --queue-backfill 2026-12-16 2026-12-18
```

The range is inclusive and limited to 366 completed dates per request.
Calendar exceptions and unsupported dates are returned in the skipped map.
The daily summary reports common observed minutes for both index spots and
their current-month futures during 09:15–15:30 IST on regular days. A missing
or ambiguous token prompts roster review. This is a post-session diagnostic.
Operator-reported outages in `source_incidents.json` label only observed gaps
for the specified date and token. They never change or synthesize data.

## Select a partial session

Use a trusted coverage report from the matching partition. For a verified
local export, pass its receipt. For a Drive partition, pass the state
directory instead. The report SHA-256 pins the selected file.

```python
from app.backtesting.journal_windows import common_windows, read_common_batches

windows = common_windows(report, instruments)
for window, batch in read_common_batches(
    report, instruments=instruments, guard=guard, receipt=receipt
):
    consume(window, batch)
```

Each window consists of consecutive minutes containing observations from
every requested token. The initial lower bound also respects the latest
first observation. Ends are exclusive. Reset any downstream state between
separate windows. Minute overlap does not guarantee simultaneous ticks.
