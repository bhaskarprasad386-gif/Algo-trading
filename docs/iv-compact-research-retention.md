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
