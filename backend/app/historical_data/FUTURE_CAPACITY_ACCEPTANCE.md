# Future-capacity acceptance without invented historical archives

The archive currently does not contain a full month or 365 days of real sessions. Do not report real-data benchmarks for those ranges.

## Production acceptance policy

- `coverage_16_17_18`: verify only actual available dates, with independent archive evidence. Report any missing or incomplete dates as partial, never synthesize real coverage.
- `one_day_benchmark`: benchmark an actual verified day when available.
- `month_30_fixture`: run a **synthetic** 30-session capacity/recovery test. Evidence must explicitly label the source as fixture, capture bounded memory, disk reserve, cache eviction and deterministic output checks.
- `year_365_fixture`: run a **synthetic** 365-session capacity/recovery test, with the same protections. A one-row-per-session fixture proves routing/control flow, **not** full-volume performance.
- The acceptance gate validates operator-supplied status, reference and digest syntax; it does not itself execute or authenticate those checks. An operator must audit the referenced evidence before claiming production readiness.
- As real sessions accumulate, benchmark 30/365 real days separately and record their results; do not retroactively reinterpret synthetic PASS as real-data PASS.

No automatic strategy, indicators, trading orders, broker connections, or automatic backtesting. All historical work must remain isolated from live feed and backup services. No forced restarts or unbounded downloads.
