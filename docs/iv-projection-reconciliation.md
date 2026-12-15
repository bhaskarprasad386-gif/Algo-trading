# Offline IV projection reconciliation

Complements the PR #889 Shared Runner/IV durability fix and PR #872 Batch 8
research gates. It measures **source-time identity and quote-field coverage**
for one explicitly declared stable IV roster interval. It is not historical
strategy validation, an independent IV/Greeks oracle, or production
certification. It never reconstructs or writes missing history, advances a
checkpoint, starts a runner, calls a broker, or connects to a production DB.

## Evidence collection boundary

Collect evidence from a settled interval using approved **offline backups or
exports**, not the live SQLite WAL files or the production write pool. A
successful SQLite backup must include its committed WAL content and be a
detached file without WAL/SHM/journal sidecars. Copy it to an offline analysis
machine. Run this tool there only. Do not use filesystem copies of an active
SQLite database; do not modify the live retention configuration for the audit.

Use one manifest per fixed roster/expiry and only the source-time interval
where that roster was attached, the IV sampler had usable spot data, and the
projection retention window still covered the interval. Do not infer this
interval from the surviving projection rows. Capture the roster and consumer
checkpoint from authoritative lifecycle/consumer evidence. Journal and
projection snapshots must represent the same settled cut, with no intervening
roster changes, writes, or retention pruning. If these conditions cannot be
established, do not attest to them. Older retained journal data alone cannot
prove that expired/rotated/pruned IV rows should exist today.

For the projection CSV, export the following columns from the
`iv_option_observations` table on an **offline database snapshot**, filtered
to exactly the declared underlying, expiry, roster tokens, and half-open
source time range [start_ns, end_ns). Use a header and blank fields for SQL
NULL; do not round timestamps or normalize values.

```sql
SELECT token, underlying, expiry, strike, option_type,
       source_timestamp_ns, sampled_at_ns, spot_timestamp_ns,
       iv, iv_source, iv_timestamp_ns, oi, oi_timestamp_ns,
       ltp, bid, ask, volume
FROM iv_option_observations
WHERE underlying = :underlying AND expiry = :expiry
  AND source_timestamp_ns >= :start_ns AND source_timestamp_ns < :end_ns
  AND token IN (...owner roster tokens...);
```

The SQL above is a parameterized query template, not a command to run against
the live database. Export the actual values from the backup. Use raw Shared
Runner journal shard backups containing the `data_catalog` table. Include
every affected shard, and use one frozen manifest in the same evidence folder:

| Manifest field | Requirement |
|---|---|
| schema_version | Integer 1 |
| underlying, expiry | NIFTY or BANKNIFTY; canonical YYYY-MM-DD |
| contracts | Full roster array of exact token strings, strike numbers, option_type CE/PE; 26 NIFTY or 22 BANKNIFTY |
| start_ns, end_ns | Positive source-time nanoseconds, half-open interval |
| projection_retained_from_ns | Independently evidenced retention floor at capture; no earlier interval permitted |
| captured_at_ns | Actual settled snapshot capture time in nanoseconds |
| checkpoint_sequence | Actual consumer cursor at capture, positive integer |
| stable_roster_and_settled_capture | True only after external evidence satisfies the collection boundary |
| journal_shards | Array of 1–32 objects containing relative path and sha256 for detached journal files |
| projection_csv | Object containing relative path and sha256 |
| max_rows | Optional positive cap, at most 250000 raw rows and 250000 projection rows per invocation |

SHA-256 values must be computed from the actual frozen copies. Do not use
synthetic fixture values as market evidence. Split larger intervals into
separately attested bounded scopes instead of increasing the cap.

## Run

From repository root on the offline analysis machine:

```bash
python backend/scripts/reconcile_iv_projection.py /offline/evidence/manifest.json
```

Exit codes: 0 = scoped identities and checked raw values match; 1 = incomplete
or ambiguous scoped reconciliation; 2 = invalid inputs. The report contains
aggregate exact counts and up to 100 example findings. It checks original
artifact hashes before and after reading, verifies per-row journal payload
hashes, validates roster identity and exchange timestamps, and uses SQLite
read-only/query-only mode. The CLI writes no evidence files.

It separates missing projection rows, duplicate projection keys, conflicting
same-source raw observations, quote mismatches, journal records ahead of the
declared checkpoint, missing raw contract coverage, and malformed identity or
native-IV provenance. Identical repeated raw source-time observations collapse
only for the derived identity comparison; the repeat count remains visible.
Last-known OI is not compared to a missing current OI; carried OI without raw
proof is counted separately. Native IV values cannot be independently recovered
from price ticks. The tool does not prove the externally declared scope,
provider completeness, capture authenticity, native IV accuracy, signal
accuracy, or absence of loss outside that scope. A scoped match must never be
used to reset the legacy checkpoint or silently backfill unknown data.

The existing Batch 8 corpus and owner-policy/independent-label validators
remain separate mandatory gates. Batch 10 still requires actual production
market-hours baseline, load, and recovery artifacts.
