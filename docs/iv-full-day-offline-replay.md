# Manual IV full-day historical replay (research only)

This adds a detached source adapter and manual CLI around the existing
`IVEarlyEntryAlertEngine` and `AlertCooldownStore` via `alerts.replay.replay_frames`.
It does not change any live scanner, recorder, signal threshold, broker socket,
subscription, API, Telegram, service or deployment workflow.

## Input modes

* **Recorded IV SQLite + Shared Runner futures journal**: closed copies of
  `iv_option_observations`, `iv_spot_observations` and `data_catalog`. Each
  observed sampler cycle is reconstructed using its recorded sample timestamp;
  latest recorded quote per token within that cycle, actual spot received at
  or before the cycle, and actual futures with recorded receive clocks and
  payload hashes. REST-display and unknown-provenance rows never become native
  IV. No current contract lookup, no model IV substitution, no forward-filled
  option rows, no synthetic cycles. Source conflicts and ambiguous expiries/
  futures identities fail closed. Recorded IV units are percentage points.
  Independent native receipt verification remains necessary for provenance.
  Native pair coverage, causal spot/futures, and regular minute buckets are
  explicit. Even if all 375 buckets are observed, this is **PARTIAL_REPLAY**:
  original evaluated roster, pre-evaluator blocked cycles, exact scheduling,
  restored warm-up and complete native receipt lineage are not reconstructable
  merely from saved rows. Per-minute presence is not tick completeness.
* **Original evaluator tape + seal**: reuse existing strict verifier, pinned
  tape and seal and current evaluation policy. This proves integrity of the
  offered prefix only, not original full runtime parity. Results are labelled
  `VERIFIED_EVALUATOR_INPUT_REPLAY` (or partial for incomplete coverage).

Both modes execute real A/B rules together and preserve shared evaluator state,
cooldown and directional arbitration for the observed sequence. No manual signal
injection. Independent outcome audit uses actual later spot samples at 1/3/5/10/15
minutes and censors missing endpoints/path gaps (>5s). This offline observation
coverage rule is not a live freshness rule. Existing optional move audit accepts
an explicitly supplied research barrier with `--move-bps`; it is a sampled
60-second crossing inventory, not full-market recall or proven move onset.
Results are not option P&L or proof of Telegram delivery.

## Isolation and operator workflow

Prefer a separate physical research host. On a shared VPS, never run in the
market window or an exchange special session; check recorder/backup/idleness
before launching. No automatic backup, replay, recovery, deployment or timer is
added. The operator must provision an independent non-root `algo-iv-replay`
user/group, clean **separate checkout** at `/srv/iv-replay/code`, separate venv
at `/srv/iv-replay/venv`, detached copies at `/srv/iv-replay/input` and private
output at `/var/lib/algo-iv-offline-replay`. Files must be closed, single-link,
without SQLite sidecars, and independently SHA256 pinned. Use an authorized
consistent snapshot rather than copying an active WAL database. Do not supply
live credentials or active databases. Code/input/output must be on the verified
throttled block device and code/venv/input must be non-writable to the worker.
The root operator runs only the manual launcher, which clears inherited env,
uses an in-memory application DB, network namespace, restricted socket families,
read-only code/input, private scratch, fixed unit identity, CPUQuota=25% of one
core, MemoryMax=768M, no swap, TasksMax=16, idle I/O priority, 4 MiB/s read and
1 MiB/s write caps (systemd acceptance and actual block-device enforcement
required), time limit and market-open cutoff. The worker gets no access to
production /run or /opt; it does not import/start the backend application.
Cgroup/IO controls reduce contention; they cannot guarantee zero shared-host
interference. Verify isolation on the real host before use. Fail rather than
relax bounds; SQLite temporary sorts may hit scratch/memory limits on large
archives. Research host is preferred for large datasets.

Preflight only (replace placeholders after explicit date request):

```sh
sudo IV_REPLAY_BLOCK_DEVICE=/dev/VERIFIED_DEVICE bash /srv/iv-replay/code/backend/scripts/run_iv_full_day_isolated.sh \
  --session YYYY-MM-DD --iv-db IV_COPY.sqlite --iv-sha256 IV_SHA256 \
  --futures-db FUTURES_COPY.sqlite3 --futures-sha256 FUTURES_SHA256 --index BOTH
```

Add `--execute` only after reviewing preflight; `--allow-partial` is a separate
explicit decision for incomplete data and never certifies parity. For original
tapes replace SQLite arguments with `--tape DATE-GENERATION.jsonl --tape-sha256
TAPE_SHA256 --seal-sha256 SEAL_SHA256`. The matching .seal.json is mandatory.
No date defaults, and startup never automatically executes replay. The CLI
writes a unique staged JSON report and CSV signal timeline with signal source
and actual replay decision clocks, strategy, direction, IV change and volume
ratio, futures alignment, coverage, outcomes, code SHA and run ID. Existing
research replay reports include qualified candidate decisions and first-failure
counts. Incomplete inputs remain explicit. A killed run publishes no new
completed result; rerun manually from immutable input. Mid-run scanner-state
checkpoint/resume is not supported, as replay state serialization parity is
not established.

## Acceptance remaining

Synthetic reader tests and production-evaluator integration test are included.
Real archive session completeness, native receipts, production-equivalent
runtime roster/restore lineage, exact-head CI, target systemd/cgroup isolation,
resource benchmarks and live-feed continuity are separate gates. No historical
trading-date replay is included in implementation acceptance. Existing live
500ms scanner gate and durable recorder FIFO/ACK/zero loss are unchanged; no
500ms historical materialization gate. No merge/deployment until review and
required checks pass.

## Batch 2 — enforced offline worker and independent session research

All CLI modes, **including preflight**, now require the actual dedicated
cgroup-v2 service and unprivileged user, rather than trusting environment
markers alone. The worker verifies kernel CPU/memory/swap/task/I/O caps,
no-new-privileges, active seccomp filter, loopback-only network visibility,
fixed independent roots and worker read-only access to inputs/code. It refuses
application dotenv files and checks output retention (2 GiB, with 512 MiB
per-run headroom), entry bounds, and free disk reserve (3 GiB plus report
headroom). No old reports are automatically deleted. These measured controls
are recorded in report metadata, but do not certify real VPS continuity or
rule out all co-host interference. Do not bypass a failed check.

For accepted signals, the report now includes per-index, per-strategy,
per-direction observed outcome summaries at 1/3/5/10/15 minutes, with observed
and censored denominators, directional spot points, MFE and MAE. Positive
fractions exclude censored outcomes; they are not option P&L or win rates.

With explicit research `--move-bps`, a separate post-evaluation audit forms
fixed 5-minute and 10-minute regular-session windows from independent recorded
spot observations (or the offered tape's spot observations). It inventories
first observed positive/negative displacement crossings independently of
notification generation, matches the latest same-direction accepted decision
up to 600 seconds before a crossing (also records the earliest matching
decision), or a decision at/after within the window. Missing anchor, endpoint,
internal gaps over five seconds, and partial session windows are censored.
Crossings in the two grids may overlap. This is observed crossing lead time,
not true market move onset or certified recall; no future information is fed
to the evaluator. No default threshold is inferred for research. These offline
coverage policies never change live freshness/eligibility.

Synthetic tests include complete regular-session minute coverage for both
index roster sizes (18,000 option rows, 750 futures rows) with bounded Python
reader allocations; that is not a measurement of production archive size,
actual evaluator peak memory or live latency. Production holdout data and
target cgroup/continuity tests remain separate gates.
