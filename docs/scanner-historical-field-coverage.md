# Scanner historical field coverage

This is a data-only audit for NIFTY and BANKNIFTY. No scanner evaluations,
signals, backtests, broker requests, production DB changes or backup changes.

On a detached research host, for a verified historical Parquet partition:

    from app.backtesting.journal_coverage import audit_drive_coverage
    result = audit_drive_coverage(state_dir, session="2026-12-18",
                                  start="09:15", end="15:30", guard=guard,
                                  pin=verified_partition_sha256, include_fields=True)

Use the existing backup/market guard and known verified partition digest.
The optional field report uses the same batches as the existing coverage
audit; it does not download the partition a second time. Local verified
Parquet uses audit_journal_coverage(..., include_fields=True). The existing
data gateway can continue without this opt-in.

For an already restored, independently copied and closed SQLite snapshot:

    cd backend
    python -m scripts.audit_scanner_history_fields --closed-sqlite /detached/copy.sqlite3 --session 2026-12-18

The SQLite path verifies SQLite consistency and every row's saved payload
SHA256. It does not itself prove the original Drive manifest or archive;
obtain that evidence via the existing verified fetch/restore process.
WAL/SHM files must be restored and checkpointed in a detached copy first.
Do not run against production databases.

## How to interpret

- Per token, within the requested IST time window: rows, observed minutes,
  counts of missing versus explicit null versus invalid versus valid fields,
  and whole-quote required-field coverage. Zero OI or quantity is a valid
  value, a zero or crossed bid/ask is not an executable quote.
- Index spot does not require derivative OI or an order book. Futures and
  options include price, volume, OI and depth; options include expiry/strike/
  CE-PE/lot size. Source clocks and optional context are counted separately.
- Per index: common valid-field minutes for one unambiguous spot and
  current-month future, and observed CE/PE strike pairs by expiry. Options
  can rotate during the session; absence outside the active interval does
  not prove a missing broker observation. No expected roster is inferred.
- The six page-level scanner entries are a raw-input matrix, not proof of
  exact consumed frames or alerts. Bi-Directional uses the same VPT-X page
  backend. VPT-X arrival lineage, Positioning/Impulse decision records,
  daily context, native IV receipts and dedicated IV tables, and Custom Alert
  rule/evaluation/delivery history require their own evidence.
- Native IV from REST is NOT equivalent to a WS quote field. This report
  never declares broker-native IV present merely from price or a non-null
  arbitrary IV field; verify the native receipt archive separately.
- Minute coverage is not tick completeness or source-time synchronization.
  All results remain explicitly not certified for historical replay.
