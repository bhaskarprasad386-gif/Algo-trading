# Batch 8 — historical corpus intake contract

This is an offline, read-only gate for a future empirical NIFTY Weekly and BANKNIFTY Monthly replay. It does not fetch data, start a scanner, access broker sockets, or make strategy-performance claims.

## Required inputs

Create a directory containing:
- one normalized market CSV for NIFTY / WEEKLY;
- one normalized market CSV for BANKNIFTY / MONTHLY;
- one independent event-label CSV;
- a JSON manifest containing provenance and SHA-256 hashes.

The validator is:

`python backend/scripts/validate_batch8_historical_corpus.py /path/to/corpus/manifest.json`

Each market CSV must include:
`timestamp,underlying,expiry,expiry_class,option_type,strike,spot,bid,ask,ltp,volume,open_interest,instrument_id,source_event_id`.

Timestamps must be ISO-8601 with explicit UTC offsets. Bid/ask must be non-negative and non-crossed. Contract identity must be unique per timestamp. Dataset coverage is restricted to NIFTY WEEKLY and BANKNIFTY MONTHLY.

The manifest must identify the provider, source reference, acquisition timestamp, timezone, and license/usage basis. Every artifact is SHA-256 checked before parsing. Relative paths may not escape the manifest directory.

The independent label CSV must include:
`event_id,label,label_timestamp,label_source`.
The manifest must explicitly set `independent_of_strategy: true` and identify the labeler, methodology, and version. At least one label must link to a market `source_event_id`. Labels derived from scanner output are rejected to avoid circular evaluation.

## Example manifest shape

Values below are placeholders, not real dataset evidence:

```json
{
  "schema_version": 1,
  "provenance": {
    "provider": "approved provider",
    "source_reference": "research-ticket-id",
    "acquired_at": "2026-12-01T12:00:00+05:30",
    "timezone": "Asia/Kolkata",
    "license_or_usage_basis": "approved research license"
  },
  "datasets": [
    {
      "path": "nifty_weekly.csv",
      "sha256": "<64-character SHA-256>",
      "row_count": 100,
      "underlying": "NIFTY",
      "expiry_class": "WEEKLY"
    },
    {
      "path": "banknifty_monthly.csv",
      "sha256": "<64-character SHA-256>",
      "row_count": 100,
      "underlying": "BANKNIFTY",
      "expiry_class": "MONTHLY"
    }
  ],
  "labels": {
    "path": "independent_labels.csv",
    "sha256": "<64-character SHA-256>",
    "row_count": 20,
    "independent_of_strategy": true,
    "labeler": "independent reviewer",
    "methodology": "pre-registered fixed-horizon outcome",
    "version": "v1"
  }
}
```

A successful result means only **CORPUS_ACCEPTED_FOR_OFFLINE_RESEARCH**. It is not evidence of precision, recall, false-positive rate, missed signals, profitability, or production readiness. Those require replay against the accepted corpus and independent labels. Raw files remain read-only; derived artifacts must stay outside the live market-data runtime.
