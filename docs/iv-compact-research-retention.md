# Compact saved IV evidence — first-stage retention

Run promptly before saved observations expire. No copy of the multi-GB
Shared Runner journal. Extract only persisted accepted entry states and
whitelisted IV/futures/intraday features actually present in metadata, plus
later distinct saved spot observations summarized at 1/3/5/15/30 updates.
Missing features stay missing; no historical daily/weekly values invented.
This cohort is NOT the full candidate population or a trainable replay.

From the deployed backend directory on a closed SQLite backup:

    nice -n 15 ionice -c 3 python3 scripts/export_iv_compact_evidence.py --sqlite /path/to/closed-backup.sqlite --session 2026-12-11 --output-directory /var/tmp/iv-compact-research

For a prior date only, outside ordinary weekday market hours, the explicit
--allow-live-read option permits a short read-only transaction against
algo_trading.db; WAL-aware, no checkpoint or source writes. A read snapshot
can still hold back WAL checkpointing and consume CPU/IO. Use off-market only.
The SQLite progress handler imposes a 60s query deadline (not a hard
wall-clock process kill). Stop on missing evidence or limits, never fabricate
rows. The script reports actual compressed bytes and outcome coverage.

Per file cap 2 MiB gzip, 8 MiB uncompressed; directory cap 512 MiB, 366
entries and 3 GiB free reserve. Single operator exporter, private directory,
exclusive publication. No automatic deletion or scheduled production run.
At the hard 2 MiB/session cap, 120 successful sessions consume at most
240 MiB of compressed evidence (excluding filesystem overhead); actual
daily size must be measured. A larger session fails rather than truncating.
Not a filesystem quota. Source metadata may be absent, sparse or mutable;
saved state and delivery are evaluation metadata, never predictors.
Historical roster and missed setups are unavailable. Keep prospective
research and model validation separate. No live authority changes.

Do not wait for this PR to merge if yesterday's evidence is near expiry:
an operator can execute a reviewed copy of this standalone script and the
existing pure research_features.py from a temporary checkout without
deploying or restarting services.


## Crash and resource isolation

The Linux CLI sets hard per-process address space (192 MiB), CPU time
(30 seconds) and individual file size (16 MiB) ceilings, respecting
stricter inherited limits. Run with an external wall-clock deadline
such as timeout -k 5s 90s plus nice/ionice. This is not a production
cgroup resource test. No backend imports, restart, or automatic job
installation. A nonblocking directory flock spans extraction/publication,
so cooperative simultaneous invocations in the same private directory
cannot race the storage budget. Lock release is automatic on process exit.
Incremental serialized-row accounting bounds accumulation before final
compression. Unknown categorical values become null; free-form metadata
status strings are excluded. A killed exporter may leave a private partial
file; inspect manually before cleanup, never delete completed files
automatically. A lock cannot protect against unrelated processes filling
the disk or operators using different directories. The read-only snapshot
can temporarily retain WAL pages, so do not run during exchange special
sessions either; the ordinary-hours guard alone is not an exchange calendar.


Failure regression now covers a genuinely killed child holding the
directory lock, unchanged completed-file digest after kill, and independent
child-only resource limits without importing app.*. Delivery states
UNCERTAIN, RETRY and WAITING_CONFIG are preserved rather than collapsed
to UNKNOWN. These tests use synthetic evidence, not market-hours or
production certification.


## Explicit shared-journal recovery (no second raw copy)

Production operator evidence for 2026-12-11 showed 17 saved NIFTY
entries, zero persisted IV spot rows and 30 distinct later index updates
recoverable per entry from the shared daily journal. Use --journal with
the actual daily shard path to select journal-only outcomes for the
entire report. This is not silent fallback or merging two spot sources.
The two SQLite read snapshots are not atomically synchronized. Check
operator session identity and run outside market hours; no invented
exchange timestamps, no timestamp duplicates, no futures/option prices
as index labels. The explicit journal mode writes DATE-journal.json.gz
rather than replacing DATE.json.gz. Overlapping complete outcome intervals
are grouped per index; incomplete rows remain ungrouped. No training
permission or evaluator parity follows from recovered outcomes.

Example (after code review; off-market only):
    nice -n 15 ionice -c 3 timeout -k 5s 90s python3 scripts/export_iv_compact_evidence.py --sqlite /opt/Algo-Trading/backend/algo_trading.db --session 2026-12-11 --journal /opt/Algo-Trading/backend/shared_index_observations_2026_12_11.sqlite3 --output-directory /var/tmp/iv-compact-research --allow-live-read

The existing file cap and directory budget apply to both export variants.
Do not schedule both variants daily. The reported group counts are
descriptive, not proof of independent samples.
