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


## Native scanner archive replay

For archives that use the scanner's native recorded format, use
`run_drive_native_alert_backtest`. This path supports VPT-X accepted-mailbox
JSONL, Positioning detached SQLite journals, and Early Impulse detached
SQLite journals. It runs the existing native offline engines and reports
their native scanner-specific session aggregates.

```python
from app.backtesting.drive_alert_backtest import run_drive_native_alert_backtest
from app.backtesting.verified_replay_router import VPTX_MAILBOX

result = run_drive_native_alert_backtest(
    cache_root="/var/lib/algo-replay/cache",
    guard=backup_idle_guard,
    source_kind=VPTX_MAILBOX,
    instrument="NIFTY",
    start="2026-01-01",
    end="2026-03-31",
    advanced_entry=False,
)
if not result.complete:
    raise RuntimeError(result.error)
print(result.report["scanner_totals"])
```

Use `POSITIONING_JOURNAL` for Positioning and
`EARLY_IMPULSE_JOURNAL` for Early Impulse. Early Impulse additionally
requires an explicit `early_impulse_segments` mapping keyed by every selected
session; each value pins the contract roles and any required structure
context. Positioning's futures-intelligence comparison is opt-in and
scanner-specific. VPT-X's advanced-entry mode is likewise opt-in.

Native reports deliberately label original alert-delivery coverage as
unproven and timestamp-level detail unavailable where the engine only emits
session aggregates. Do not compare unlike scanner counters as a single
grand-total alert count. The continuous normalized-JSONL path remains
separate and requires registered deterministic adapters.


## Operator-defined conditions (not hard-coded presets)

For normalized replay, pass any supported signal predicates on each run. The
same verified Drive fetch/replay is reused; predicates are evaluated against
the alerts emitted by the unchanged offline scanner adapters.

```python
from app.backtesting.alert_selection import SignalCondition

result = run_drive_alert_backtest(
    registry=offline_scanner_registry,
    cache_root="/var/lib/algo-replay/cache",
    guard=backup_idle_guard,
    instrument="BANKNIFTY",
    start="2026-01-01",
    end="2026-03-31",
    scanners=("vptx-reversal", "custom-alert"),
    conditions=(
        SignalCondition("direction", "in", ["BUY", "SELL"]),
        SignalCondition("pattern", "eq", "breakout"),
        SignalCondition("metadata.strength", "gte", 0.75),
    ),
    match_mode="all",  # all predicates; use "any" for OR
)
if not result.complete:
    raise RuntimeError(result.error)
print(result.selection_report.matched)
print(result.selection_report.by_scanner)
print(result.selection_report.by_session)
print(result.selection_report.by_direction)
```

Available signal fields are `scanner`, `session`, `timestamp_ns`,
`instrument`, `direction`, and `pattern`. Scanner-provided metadata can
be selected using `metadata.<key>` or nested paths such as
`metadata.setup.name`. Operators: `eq`, `ne`, `in`, `not_in`,
`gt`, `gte`, `lt`, `lte`, `contains`, and `exists`.

**Important boundary:** these predicates select/count alerts after the
unchanged scanner replay. They do not rewrite scanner entry/exit rules or
invent market-data fields absent from signal metadata. If a requested
condition needs a raw historical field that the archive/adapter does not
expose, it must be added as a separately verified read-only data feature
before it can be used. Native VPT-X/Positioning/Early Impulse archives expose
session aggregates, not full per-alert signal objects, so this arbitrary
predicate engine currently applies to normalized continuous replay only.
