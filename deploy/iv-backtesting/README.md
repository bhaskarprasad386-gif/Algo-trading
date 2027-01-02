# Backtesting dashboard — manual, offline IV research

This is an opt-in implementation for the existing frontend. It does not add a
route, task, scheduler, broker subscription, or database dependency to the
production FastAPI application. Visiting the page does not start any service,
job, or live WebSocket. The owner token stays in React memory (not localStorage,
URL, cookies, or browser history).

## Operator prerequisites (not automatic deployment)

* Review the exact qualified worker commit and its live-host qualification.
  The catalog example refers to the observed VPS qualification of the listed
  commit. It is not a certificate for this new dashboard or a new boot.
* Use the existing detached readonly inputs produced by the reviewed archive
  preparation workflow. **Never** use the live database, live WAL, live
  journal, production working copy, or a path supplied by the browser. Stage
  the qualification record under `/srv/iv-replay/input/qualification.json`,
  verifying its exact digest, ownership and mode using the existing worker
  procedure. Do not copy a live database. No historical dates are seeded.
* Install the two Python scripts only into root-owned, non-writable-to-other
  `/srv/iv-backtesting-control`. Review the opt-in service files; create a
  dedicated non-root `algo-iv-dashboard` user/group, with no other required
  group memberships, and set `IV_GATEWAY_UID` to that account's numeric UID
  in root-owned `/etc/algo-iv-backtesting/dispatcher.env`. The dispatcher is
  a narrow administrative interface (local peer UID and fixed command, not
  an HTTP server). The gateway is unprivileged and loopback only.
* Catalog must be root-owned, not writable by group/others, and use fixed
  basenames and exact SHA-256 for all inputs. Populate `sessions` only when
  detached files are actually verified. A session entry is
  `{"iv":{"name":"IV_FILE","sha256":"64-hex"},"futures":{"name":"FUTURES_FILE","sha256":"64-hex"},"move_bps":null}`.
  A non-null movement threshold must be an explicitly selected research
  parameter, not a default trade rule. Empty catalog is valid and shows no dates.
* Generate a new dedicated 256-bit random hex owner token, stored only at
  `/etc/algo-iv-backtesting/owner-token` (root-owned, mode 0600). Never reuse
  a broker credential or expose the token in logs. Route only the specific
  gateway prefix through the existing HTTPS virtual host, after config review
  and validation. Do not expose the loopback port directly.
* These example units/configs are not installed by main deploy, enabled, or
  triggered on boot. Before enabling actual operator use, test the **entire**
  gateway→dispatcher→qualified worker chain on a disposable Ubuntu 24.04
  host with synthetic pinned inputs, confirm mount/device/cgroup effective
  limits and credential/peer-UID fences; then perform an explicit off-market
  qualification on the VPS. Check production PIDs/restarts/health and the
  shared feed continuity independently. Do not assume a root launcher tested
  directly is evidence for the new unit sandbox. The dispatcher intentionally
  needs local systemd admin access to launch the fixed transient worker.
  Verify actual I/O backing disk; the example /dev/vda1 is host-specific.
  Do not deploy on production until this new integration gate passes.

## Workflow

1. Connect with the dedicated token. Select an operator-pinned date.
2. Click **Check historical data**. Strict preflight checks both NIFTY and
   BANKNIFTY, no partial-execution override. Blocked or failed preflight
   cannot start replay. Normal weekday market hours are blocked by controller
   and worker; operator must also check unusual exchange sessions.
3. Review coverage. Confirm the exact preflight and click **Run IV replay**.
   Only the same pinned worker/session/qualification and preflight digest
   are accepted. Maximum one concurrent job, fixed transient worker name.
   The worker independently enforces runtime limits and proof validity.
4. View accepted replay alerts, all qualified setups (including repeated and
   rejected candidates), 5/10-minute historical spot outcomes and optional
   independent observed crossings. Time is IST. Missing/censored outcomes
   are explicit, never turned into zero. These are reconstructed historical
   research results, not observed live alert parity, actual option P&L,
   market onset, or certified market recall.
5. A restart marks in-progress dashboard records interrupted; it never starts
   replay. An already-running transient worker must be handled explicitly by
   the operator. The controller caps persistent jobs at 31; retention/cleanup
   is manual, never deletes original worker reports. Report or projection
   exceeding the dashboard cap fails closed (original artifacts retained).

Local tests: `python3 -B -m unittest discover -s deploy/iv-backtesting -p 'test_*.py'`.
These are contract, state-machine, routing and report projection tests; they
do not substitute for actual worker integration qualification.

## Real systemd acceptance gate

The dashboard CI now includes `real-systemd-synthetic`: an explicit disposable
GitHub-hosted Ubuntu 24.04 VM with a separately checked-out exact worker
commit, its real same-boot synthetic qualification, verified underlying disk
throttle, actual gateway/dispatcher service files, synthetic date
`2000-01-03` only, strict full-session preflight and explicit digest-bound
execution. It verifies HTTP auth, peer UID, actual cgroup bounds, immutable
proof handoff, sealed report/CSV, both 375-minute populations, observed
crossings, paginated IST rows, and no auto-replay on service restart.
It refuses existing installations and normal market hours; a market-hours
block is NOT a passing gate and must be tested off-market without weakening
the launcher. The workflow summary is synthetic evidence, not production
market data, actual VPS validation or feed-continuity certification. A
separate explicit VPS integration/continuity approval remains required.

Before qualification the disposable gate captures the actual service mount
metadata using the pinned worker's unchanged privilege and runtime validators.
A disagreement fails the gate with mount evidence; it never permits replay
under an unverified namespace or substitutes diagnostic output for qualification.

Runner evidence showed the internal incoming mount lacked noexec. The gate
now pins the strengthened worker candidate with explicit
NoExecPaths=/run/systemd/incoming. Whole-root NoExecPaths=/run was
rejected by the unchanged validator because it removed the mode-000 tmpfs.
The existing production catalog example stays pinned to the earlier
VPS-qualified worker until a new actual VPS qualification is obtained.

Dispatcher startup now requires an actual metadata-only setpriv transition
with exact real/effective/saved worker UID and GID, no supplementary groups,
no effective/permitted/inheritable/ambient capabilities and NoNewPrivs.
The fast disposable CI identity job runs the actual service's ExecStartPre
with only the main command replaced by /usr/bin/true. Any failure blocks the
full synthetic acceptance gate and the real dispatcher cannot open its socket.
Actual CI recorded CAP_SETUID absent from effective and permitted sets (but
present in bounding set). The dispatcher service explicitly requests only
CAP_SETUID/CAP_SETGID as ambient capabilities for the administrative
transition; every launcher invocation and the startup probe clears all
ambient and inheritable capabilities before the fixed shell runs.
The isolated transient replay service remains unchanged with an empty
capability bounding set; no worker privilege relaxation is permitted.

The disposable end-to-end runner may use a device-mapper COW root.
Before provisioning dependencies or creating service users, the CI storage
selector checks native /srv and /var/lib, then existing runner scratch
locations. It requires the exact pinned worker's direct-disk resolver,
matching kernel device and mount identities, a writable executable ext4/xfs
filesystem, and 8 GiB free. If native roots are unsuitable, fresh CI-only
directories on a verified scratch filesystem are bind-mounted at the fixed
research and output roots; the launcher and worker still revalidate the
mounts and actual cgroup caps. There is no block-device formatting, loop
device, topology exception, or production change. If no suitable existing
mount is available, CI fails explicitly before qualification; a dedicated
direct-disk CI runner is then required. Cleanup only stops the test units
and unmounts bind mounts created by this attempt.

## VPS catalog readiness (manual, read-only)

Use `prepare_vps_catalog.py` from the reviewed dashboard revision as an
explicit off-market root-operator command. It requires the exact worker
`19a696e4d2e7562d2f31eef4f5a67402a81fc7f8` rather than the older example
qualification. First, on the independent research checkout, confirm the
reviewed worker SHA, pristine tree, and host-only check. Obtain a **new**
actual `--qualify-isolation --synthetic-load` record on this VPS. Do not
reuse the CI qualification, the earlier VPS record for another commit,
or a record from a different boot or dependency set.

Stage the verified qualification and an explicit JSON input plan in the
existing root-controlled `/srv/iv-replay/input` directory using fresh
basenames, with root ownership and mode 0444. The input plan format is:

```json
{
  "contract": "iv-dashboard-detached-input-plan-v1",
  "sessions": {
    "YYYY-MM-DD": {
      "iv": {"name": "DETACHED_IV_FILE", "sha256": "ACTUAL_SHA256"},
      "futures": {"name": "DETACHED_FUTURES_FILE", "sha256": "ACTUAL_SHA256"},
      "move_bps": null
    }
  }
}
```

Replace every placeholder with the actual past session, detached input
basename and exact independently verified digest. Never copy a live DB
or treat an inventory listing as an archived input. Leave the explicit
movement threshold null unless you chose a research threshold in bps.
No filenames, dates, archive hashes or movement thresholds are inferred.
This command reports a blocked result if no valid plan is provided.

From a separate reviewed dashboard checkout (not the immutable worker
checkout), invoke manually with the actual pinned SHA-256 values:

```bash
sudo /usr/bin/python3 -I -B deploy/iv-backtesting/prepare_vps_catalog.py \
  --block-device /dev/vda1 \
  --qualification qualification.json \
  --qualification-sha256 ACTUAL_QUALIFICATION_SHA256 \
  --input-plan input-plan.json \
  --input-plan-sha256 ACTUAL_INPUT_PLAN_SHA256
```

The compiler checks the worker identity, unchanged launcher blob, host-only
prerequisites, current boot/kernel/runtime signature, qualification contract,
actual dedicated UID/GID/capability transition, and detached file metadata.
It does not open market databases, calculate their hashes, install services,
write configuration, run the evaluator or start replay. It compares active
production unit identities before/after; a change fails closed. This is
**not** evidence of live-feed continuity or actual historical coverage.

A successful result contains a `proposed_catalog` and marks every historical
date `PENDING_ISOLATED_PREFLIGHT`. Review that catalog before separate manual
installation in the root-owned controller config. Worker strict preflight
must still independently hash and validate each detached archive including
both indices. A blocked preflight cannot run replay. The disposable real
systemd CI additionally exercises the catalog preparation primitives using
its own real synthetic qualification; it does not claim production identity
or VPS acceptance from a runner with no live services.

## Compact historical date handoff

For the shared-disk VPS, prefer detached per-session compact inputs rather
than transferring multi-gigabyte source databases for every requested day.
The existing compact projection tool is included in this dashboard revision
as `prepare_compact_input.py`; the exact replay worker checkout is unchanged.
This is a separate researched-copy export, **never a live VPS workload**.
The CLI refuses the known live/replay installation paths. An operator must
also ensure the export host is not a production host and the source databases
are consistent closed copies. A raw tick journal alone cannot recover missing
Angel One native IV samples or replace the sampled IV/spot tables.

On a separate research host, use the exact reviewed worker checkout
`19a696e4d2e7562d2f31eef4f5a67402a81fc7f8` for the reader (verify HEAD and
pristine tree before running), and this reviewed dashboard checkout for the
exporter:

```bash
PYTHONPATH="$WORKER_CODE/backend" python3 -B deploy/iv-backtesting/prepare_compact_input.py \
  --detached-research-host-only \
  --source-root /research/closed-copies \
  --output-root /research/compact-output \
  --session "$DATE" --index BOTH \
  --iv-db "$IV_COPY_NAME" --iv-sha256 "$IV_COPY_SHA256" \
  --futures-db "$FUTURES_COPY_NAME" --futures-sha256 "$FUTURES_COPY_SHA256"
```

The output directory must already be private (0700) and non-overlapping
with the source. Exact recorded rows are copied, compared with ordered
projection digests, checked by the actual causal reader, and published with
a pinned manifest and preparation report. No fake IV, interpolation,
deduplication, receipt reconstruction or evaluator execution. Limits remain
1 GiB per compact DB, 6 GiB initial free reserve and 4 GiB during projection,
with the existing row/time/memory bounds. The tool refuses sidecars (including
dangling symlinks), changed source identity, digest failure and existing
target directories. No source DB copy, checkpoint, archive or transfer is
scheduled automatically.

After independent review of the report, manually transfer the **four compact
artifacts only** to the fixed VPS input root with fresh root-owned mode-0444
basenames, preserving their exact bytes. For a date such as `YYYY-MM-DD`:

| Source artifact | Staged basename |
| --- | --- |
| `iv.sqlite3` | `YYYY-MM-DD-iv.sqlite3` |
| `futures.sqlite3` | `YYYY-MM-DD-futures.sqlite3` |
| `manifest.json` | `YYYY-MM-DD-manifest.json` |
| `preparation.json` | `YYYY-MM-DD-preparation.json` |

Use the exporter's reported exact `preparation_sha256`; do not derive it
from an untrusted staged file. Explicitly choose each past date to include
(no discovery or automatic replay):

```bash
sudo /usr/bin/python3 -I -B deploy/iv-backtesting/prepare_compact_input_plan.py \
  --session "$DATE" "$PREPARATION_SHA256"
```

Repeat `--session DATE PREPARATION_SHA256` for additional dates. Optional
`--move-bps` is explicit and defaults to null. The command writes only the
canonical input-plan bytes to stdout, and status plus their SHA-256 to
stderr. On failure stdout is empty; never install a failed plan. Root-owned
staged report and manifest must match each other, both index populations,
all 375 required minutes and exact file sizes; any reported partial coverage
blocks the entire selected plan. The bridge **does not open or hash market
SQLite bytes on the VPS**. The reported coverage is provisional, not live
native receipt proof, production continuity evidence or certified parity.

Save the successful exact stdout separately, stage it with its reported
checksum, then use the previous manual `prepare_vps_catalog.py` step with
the actual same-boot qualification. A subsequent explicit, isolated strict
worker preflight independently hashes the archives and recalculates coverage.
Only successful preflight can enable manual replay. No production services
are restarted by these tools.

The disposable real systemd CI now runs the exact compact export and handoff
against its own synthetic-only source copies and qualification, feeds those
date-named compact files to the unmodified isolated worker for strict
preflight and evaluation, and verifies the HTTP result. This is still
synthetic-only; it is not permission to attach to production or certify
actual historical market coverage.
