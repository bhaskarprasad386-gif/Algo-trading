# Historical data worker

Run on a detached research host from backend with Python 3.11+, rclone,
gzip, zstd and requirements-parquet.txt. No application startup hook is installed.
Use a private 0700 state directory on persistent storage and an isolated rclone
configuration. The [isolated installer](../../../deploy/journal-install.md) includes this
package. The timer only runs guarded daily publication. Certification,
benchmarks and recovery are explicit operator actions.

## Inventory and publication

Use the actual backup service names for the host. The example assumes two writers.
The operations CLI defers at or after 08:00 IST or if any configured writer is
busy or unknown. For interactive Python use the same guarded environment and a
real backup guard. The guard cannot reserve resources against another host.

```sh
state=/var/lib/algo-journal-parquet
units=(--backup-unit algo-drive-snapshot.service --backup-unit algo-drive-retry.service)
python3 -m app.historical_data.operations inventory --state "$state" "${units[@]}" --start 2026-01-01 --end 2026-12-19
python3 -m app.backtesting.journal_daily --state-dir "$state" --queue-backfill 2026-12-16 2026-12-18
python3 -m app.historical_data.operations publish --state "$state" "${units[@]}"
```

Inventory inspects object names and Drive capacity. Inspect unassigned paths and
unpaired objects separately. It never promotes a listing to verified data.
Publication processes the existing queue and yesterday, may write immutable
research objects and never removes raw snapshots. The physical catalog resolves
source manifests separately. Checkpointing is per completed day. An interrupted
raw restore restarts that day. Allow space for DB, WAL, output and 5 GiB extra.

| Input | Discovery | Conversion |
| --- | --- | --- |
| SQLite physical v1 and v2 | DB and optional WAL, manifest | Guarded gzip or zstd restore and row reconciliation |
| Online and closed v1 | Filename inventory | Review only |
| VPTX dated tick chunks | Filename inventory | Review only |
| VPTX options with ambiguous date | Unassigned | Review only |
| Journal Parquet v1 | Blob and marker pairing | Read with pinned trusted receipt |

Blobs are staged at content addresses. Only the marker commits a new remote
publication. An interrupted upload can leave an uncommitted object. Existing
pre-marker local receipts remain compatible. Restore with
`recovery.restore(state, session=day, manifest_sha256=source_hash, sha256=partition_hash, guard=guard)`
using independent trusted hashes. Never take both pins from an untrusted listing.
Recovery verifies the full file and all blocks. Regenerate coverage afterwards.

## Fetch, quality and acceptance

```python
from app.backtesting.systemd_backup_guard import SystemdBackupIdleGuard
from app.historical_data.data_gateway import fetch
from app.historical_data.benchmark import benchmark

guard = SystemdBackupIdleGuard(("algo-drive-snapshot.service", "algo-drive-retry.service"))
state = "/var/lib/algo-journal-parquet"
query = dict(start="2026-12-18", end="2026-12-18", opening="14:30", closing="14:35",
             underlying="NIFTY", kind="future", columns=["timestamp_ns","instrument"],
             fields=["ltp","oi"])
for session, rows in fetch(state, guard=guard, **query):
    print(session, len(rows))
print(benchmark(state, guard=guard, **query))
```

Use exact symbol or instrument tokens for a contract. Hours are half-open IST.
Missing JSON fields return null. Day and time pruning precede payload filtering.
The 512 MiB default disk cache contains verified 4 MiB blocks and resumes at
block boundaries. Budget applies to cached bytes, excluding receipts and reports.
Preflight checks all requested receipts. Discard partial output on any error.
Provide explicit sessions for calendar exceptions and pins for ambiguous partitions.

Sample spec for an audit of two futures only

```json
{"scopes":{"2026-12-18":{"expected":{"NFO:NFO:58872":[["09:15","15:30"]],"NFO:NFO:58875":[["09:15","15:30"]]},"fields":["ltp","oi"]}}}
```

```sh
python3 -m app.historical_data.operations certify --state "$state" "${units[@]}" --start 2026-12-18 --end 2026-12-18 --spec scope.json --limit 10
```

Use actual active intervals for rotating option contracts. READY covers only
specified token windows and non-null fields. Set max_gap_seconds to enforce a
gap threshold. No roster means no READY. The event key uses timestamp, token
and sequence. Repeated broker payloads with new sequence numbers are distinct
journal events. Check quality-v1.sqlite3 evidence.report by returned key for
instrument inventory, missing minutes, fields, and gaps. Reused reports describe
previous checks. They do not prove current Drive availability.

Operational messages are disabled unless HISTORY_OPS_ENABLED=1. Supply separate
HISTORY_OPS_TOKEN and HISTORY_OPS_CHAT via a private environment. No live bot is
reconfigured. Exit 75 means deferred, 2 needs review, 1 failed, 3 delivery issue.
Monitor the exit code independently for host or notification failures.

## Evidence and open gates

Local rclone alias, real 18 Dec 2026 partition, 892314 rows, 130536363 bytes.
The example query returned 673 rows twice with equal result SHA-256. First run
read 17290155 bytes in 1.30 s. Second read zero remote bytes in 0.52 s.
These single-run timings include local startup and do not measure WAN latency.
Full-day two-index spot and futures coverage was PARTIAL at 90/375 minutes.
The 365-day fixture uses 241 one-row regular sessions, calendar exceptions,
interrupt and restart. It tests control flow only. The month fixture tests missing
sessions. Run the benchmark on real complete ranges with independent coverage
checks before claiming monthly or yearly throughput. Validate Drive quota, remote
readback, alert delivery, disk headroom and live process isolation before rollout.

## Optional range transfer limit

Pass `cache=BlockCache(state, max_download_bytes=64 << 20)` to fetch or
certification.run for a 64 MiB allowance across calls sharing that instance.
Import BlockCache and DownloadLimitExceeded from data_gateway. Zero permits
verified cached blocks only. Failed attempts consume their requested block size.
On DownloadLimitExceeded discard incomplete query results. The default remains
unlimited. This counts requested Parquet ranges only, excluding transport overhead,
internal retries, raw snapshot conversion and any ChatGPT usage.

For the certify command, append `--max-download-bytes 67108864` for a
64 MiB request allowance across all selected days, or `--max-download-bytes 0`
for cached ranges only. A missing block above the allowance returns exit 75
with DOWNLOAD_LIMIT_EXCEEDED. Completed day checkpoints remain available.
Each invocation starts a new allowance. Inventory and publish reject this flag.

## Local disk estimate

After catalog refresh, run the following from backend without a payload download.

```sh
python3 -m app.historical_data.capacity --state /var/lib/algo-journal-parquet --session 2026-12-17
```

Use --snapshot with a specific ID for unresolved ties. The estimate covers one
fresh restore including WAL, 5 GiB reserve, 64 MiB writer headroom and 10% of
uncompressed input for estimated output. Actual compression varies. Exit 75
indicates insufficient free space. Live checks remain active during processing.
A failed initial space check leaves the day queued and allows smaller days to run.

## Publication batches

The journal_daily timer defaults to two session attempts per invocation.
Manual operations publish defaults to ten. Both accept --limit from 1 to 366.
A session may require multiple component transfers or tie resolution. The limit
counts attempted dates, including failures. It does not cap bytes or elapsed time.
When a backlog exceeds the limit, one slot goes to yesterday if eligible and
the limit exceeds one. Other dates rotate in durable queue order. The pending
JSON list remains compatible with older queues. A deferred or crashed attempt
stays queued. Completed sessions leave the queue. Both scheduled runs can
recheck yesterday using the existing remote receipt verification.
Exit 75 indicates remaining batch work or a guard deferral. Review issues
take precedence with exit 2 unless delivery fails.

## Trade-date evidence

Quality policy journal-quality-v3 applies to scoped NFO tokens and recorded
futures and options. Each observed required minute needs at least one quote
whose broker last_traded_timestamp (Unix seconds) falls on the session date
in IST. A later-date trade blocks READY even alongside valid rows. Prior-only
or unknown-only minutes yield PARTIAL. Check trade_day_counts,
unconfirmed_trade_minutes and later_trade_tokens in the stored evidence.
This tests the date of the last reported trade, not whether a trade occurred
in that minute. A valid illiquid quote can lack this evidence. Spot indices
are exempt. No quotes are dropped or rewritten. The policy version in the
checkpoint key prevents reuse of earlier quality decisions.

## Investigate partial sessions

The certify report includes per-day reasons on both new and reused decisions.
Ranges use half-open IST minutes. Operator-reported gaps remain separate from
unexplained gaps. A trade-date warning describes observed quotes, not an outage.
Field and duplicate counts refer to the requested scope. The optional operational
summary counts affected days per reason, so one date can contribute to multiple
categories. Read the complete saved evidence without contacting Drive by passing
the key from report.days to the following command.

```sh
python3 -m app.historical_data.quality_report --state /var/lib/algo-journal-parquet --key "$REPORT_KEY"
```

When a certification request hits the download cap, the report retains completed
days and marks the first blocked date in download_blocked_day. Subsequent dates
can still use existing certification checkpoints. No further range requests
are issued. Days waiting for a new allowance are PENDING. The command returns
75 even if earlier days require review. Rerun the same scope with enough budget
for the missing blocks. Incomplete days are never certified. Direct fetch still
raises DownloadLimitExceeded and its incomplete results should be discarded.

## Interrupted certification reads

On the first range transfer fault, certification stops issuing new range
requests. The day and reason appear in download_blocked_day and
download_blocked_reason. Existing checkpoints remain visible. Unchecked dates
wait for a later invocation. A Drive deadline or temporary rclone failure
returns exit 75 with PENDING. Other transfer failures or an incorrect range
size or SHA-256 return exit 1 with UNAVAILABLE. Inspect remote objects and
trusted receipts before retrying integrity failures. The next invocation
reuses completed evidence and verifies cached blocks. It restarts the failed
day without certifying any partial rows. Direct fetch still raises on errors.

## Crash cleanup

Use a private 0700 state directory on local Linux storage with flock support.
A guarded publication or detached restore checks for abandoned journal-audit-v2
workspaces before disk admission. Each worker locks its directory before creating
a private marker. Recovery skips busy directories, missing markers, links,
unexpected entries and other owners. The reported scratch_bytes_removed counts
logical file sizes. Actual free space is measured independently. Earlier scratch
formats and manual validation directories remain untouched. No Drive deletion
or live database cleanup is performed.

## Production acceptance gate (offline, operator initiated)

Run only after independent deployment, Drive, backup, coverage and benchmark
checks. The gate does **not** perform those checks, fetch data or infer that a
GitHub Actions deployment means the archive is READY. It reads a local JSON
record of results and requires an evidence reference and SHA256 digest for every PASS. Never
mark a gate PASS without independently inspecting the referenced log/report.

Create `acceptance-evidence.json` in a private working directory:

```json
{
  "gates": {
    "deployment_sha": {"status": "PASS", "evidence": "actions/run-<id>/deployment.log", "sha256": "<64 lowercase hex characters>"},
    "backup_isolation": {"status": "PENDING"},
    "live_feed_isolation": {"status": "PENDING"},
    "drive_readback_sha256": {"status": "PENDING"},
    "source_row_reconciliation": {"status": "PENDING"},
    "coverage_16_17_18": {"status": "PENDING"},
    "disk_reserve": {"status": "PENDING"},
    "cache_eviction": {"status": "PENDING"},
    "one_day_benchmark": {"status": "PENDING"},
    "one_month_benchmark": {"status": "PENDING"},
    "year_365_benchmark": {"status": "PENDING"},
    "interrupted_transfer_recovery": {"status": "PENDING"},
    "restore_sha256": {"status": "PENDING"}
  }
}
```

```sh
python3 -m app.historical_data.acceptance_gate --evidence acceptance-evidence.json
```

Exit 0: all gates have explicit PASS plus evidence references. Exit 2:
incomplete, partial or failed. Exit 1: invalid/unreadable evidence.
The gate validates digest syntax but does not read or authenticate evidence files: retain immutable job logs,
SHA256 manifests and benchmark output separately for human review.
A partial 18 Dec session must remain PARTIAL until independently requalified.
No scheduled invocation or production service restart is added.


### Bounded range planning and field mapping

The fetch path uses Parquet row-group time statistics and selected column chunk
offsets to coalesce adjacent required 4 MiB blocks into a single request of
at most 16 MiB. It stops at cached blocks or the explicit transfer budget,
verifies every block before publishing any of the response to the private
cache, and retains the existing backup guard and 5 GiB disk reserve. The
cache counters distinguish downloaded blocks (`downloads`) from transport
requests (`range_requests`). A coalesced request that fails must be retried
from its missing block span; already committed blocks remain usable.

`fetch(..., fields=("ltp", "oi", "raw_total_buy_quantity",
"payload.last_traded_timestamp", "iv"), field_provenance=True)` returns
the exact archived values, with a `_field_provenance` dictionary indicating
PRESENT, NULL or MISSING and the source path. Explicit dotted paths traverse
nested dictionaries. The documented `raw_*` aliases preserve broker units
and never convert price or time units. Supported aliases: raw_total_buy_quantity,
raw_total_sell_quantity, raw_best_5_buy_data, raw_best_5_sell_data,
raw_last_traded_quantity, raw_last_traded_timestamp, raw_average_traded_price,
raw_open_interest_change_percentage. Existing top-level projections keep their
original units. No IV is synthesized or substituted from model IV or premium;
an absent native IV remains missing. Certification uses the same resolver
and a new policy identity so older evidence cannot silently qualify new mappings.
No archive rewrite, strategy, or automatic backtest is involved.
