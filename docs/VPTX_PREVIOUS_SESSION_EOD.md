# Optional VPT-X previous-session NSE context

This is an independent, opt-in foundation. It does not change any live entry,
notification, subscription or Shared Runner calculation. The optional result
field is advisory only; the UI does not yet render it.

## Data contract and activation prerequisites

Use an NSE/NSE Indices authorized delivery endpoint that permits automated
non-display use. Public website scraping is not supported. The adapter accepts
a UTF-8 CSV with Index Name, Date, Open, High, Low, Close headers, containing
NIFTY 50 and NIFTY BANK for the exact completed previous trading session.
No actual endpoint, entitlement or credentials are supplied by this PR.
Verify the actual licensed schema and date format before activation.

A root-owned 0600 file at /etc/algo-vptx-eod/config.json has the following
shape (example dates only, not an exchange calendar or credentials):

```json
{
  "authorized": false,
  "authorized_host": "authorized-provider.example",
  "url_template": "https://authorized-provider.example/eod/{date}.csv",
  "sessions": {"2026-12-09":"2026-12-08"}
}
```

An optional bearer_token is supported if the authorized delivery agreement
requires it. Do not put secrets in the repository, logs or scanner environment.
The operator supplies a verified mapping of confirmed normal trading sessions
to their immediately preceding completed sessions, including holidays and
special sessions. No weekday fallback, no invented calendar. Missing mappings
skip all requests. Special trading sessions are intentionally not supported
by the fixed 08:30–09:00 IST window. Refresh the verified mapping in advance.

## Operational isolation

Install the supplied sysusers definition and units only after review. The
timer is NOT enabled by ordinary deployment. It runs a separate static
least-privilege account at 08:30 IST, no catch-up, no retry loop. Systemd
serializes starts of the service; a dedicated nonblocking EOD lock also
prevents concurrent manual invocations using the same cache directory. CPU 5%, memory 64 MiB, four tasks, 30-second unit timeout. These are
limits, not measured performance. The fetcher checks pre-open again before
publishing. A valid matching cache skips a subsequent invocation.

The public read-only-to-other-users OHLC cache is
/var/lib/algo-vptx-eod/previous_session.json (not the main DB). Ensure the
license permits local sharing to the scanner service; no credentials are
written to this file. Atomic replacement preserves the previous valid file
on failure. A file for another trading date is never used as current context.

After authorized fetch is proven, enable the opt-in scanner environment
VPTX_DAILY_CONTEXT=1 through an algo-vptx.service drop-in and restart ONLY
the isolated worker in a controlled off-market window. PrivateNetwork and
all existing worker resource limits remain unchanged. The worker loads the
small file at most once per local date after 09:00 IST (once again after a
process restart), never inside the tick or pattern evaluator. Missing/invalid
cache is not retried every cycle. No current-session spot means unavailable
context. The context compares NSE index levels against Angel spot only, not
futures prices.

## Acceptance

- Exact-head CI, including tests of wrong session, malformed OHLC, cache
  reuse, network-call count, and one-read-per-session behavior.
- Validate licensed CSV delivery and verified calendar, one successful
  scheduled fetch, no market-hours requests, and restart reuse.
- Compare Shared Runner tick latency/backlog, socket and reconnect counts,
  IV updates and VPT-X cycle CPU/latency before and after activation; repeat
  with missing/corrupt cache and unavailable delivery.
- Confirm existing scanner candidates and Telegram transitions unchanged.
  Research any future use of previous-session rejection/sweep as an entry
  feature separately, before enabling it. No orders, no deployment in this PR.

Rollback: disable the optional timer and remove the VPTX_DAILY_CONTEXT
drop-in, then restart only the isolated VPT-X worker if needed.

## Sampled previous-day rejection context (batch 2)

The optional runtime projection now adds four constant-memory level trackers:
PDL downside breach, PDH upside breach, and previous-close crossings in both
directions. An observed breach can extend, show early price recovery by a
research default of 1% of the prior day range (minimum 0.05 point), or reclaim
the level. This is advisory context, not a liquidity/order-flow claim, signal,
entry condition, or historical calibration. An attach outside a level does
not create a witnessed breach. Duplicate/revised samples do not advance this
forward-only diagnostic. Feed/gap loss, generation, spot session or level
changes reset the relevant state. Existing live scanner still processes its
normal observations, including delayed evidence.

The tracker consumes the last visible spot after each worker cycle, not every
intracycle tick. Thus transient crossings between samples may be missed; the
latest label is a sampled observation, not a new alert on each publication.
Previous-close rejection is not an official opening-gap calculation: the
existing mailbox has no official current-session open, so opening_gap stays
UNKNOWN_NO_OFFICIAL_OPEN. No extra NSE fetch or opening price inference.

Candidate/notification generation remains unchanged. Enabling the optional
context only changes the output payload. Exact new-head CI and activated
worker isolation/latency benchmarks remain acceptance requirements.

## Detached comparative validation (batch 3)

Use `backend/scripts/replay_vptx_accepted_tape.py replay <corpus> --sha256 <hash> --source-kind captured_accepted_mailbox --shadow --daily-context <detached-prior-session.json>` from the backend working directory (adjust the script path to `scripts/replay_vptx_accepted_tape.py` when already in backend). The optional file is bounded to 4096 bytes and schema validated. It applies only to its declared target session; operator must independently verify it was available before that session. No runtime cache read or network during replay.

The existing baseline EARLY ENTRY outcomes are stratified by frozen prior-frame spot context: SUPPORTIVE_REJECTION, ADVERSE_EXTENSION, NEAR_DIRECTIONAL_LEVEL, NEUTRAL, UNKNOWN. Prior completed frame only prevents borrowing later spot samples in a multi-tick frame. Session/epoch/gap/partial spot evidence is fenced. All first-touch, no-touch and censored outcomes remain included; their context counts must reconcile with baseline entry totals. No policy optimization, new alert, trade, win-rate or accuracy claim. This measures association among existing alerts, not missed reversal recall or actual incremental early-entry benefit. Actual capture and independently verified prior-session snapshot still required.

## Activation preflight (batch 6)

From the backend directory on an authorized installation, with the correct
Python interpreter and permission to read the root-owned configuration:

```bash
python -m app.scanner.vptx_eod_fetch --config /etc/algo-vptx-eod/config.json --check-session YYYY-MM-DD
```

Replace the date with a verified normal target trading session. This command
never opens the network, writes the cache, creates a lock, or starts a service.
It reports only target/prior dates, configuration status, and matching cache
readiness, never host or token. CONFIG_VALID means syntactically valid,
not verified entitlement, exchange calendar, endpoint reachability or data.
PLACEHOLDER_ENDPOINT and AUTHORIZATION_UNCONFIGURED must not be activated.
The actual fetch also rejects the documented .example placeholder endpoint.
Concurrent invocations return FETCH_ALREADY_RUNNING immediately; after a
successful fetch a second invocation reuses the exact matching cache. The
lock belongs exclusively to the EOD directory and is released on exceptions.
The pre-open window is checked again inside the lock and after download.
No changes to the live scanner or any other strategy in this batch.

## Daily snapshot compatibility (batch 7)

The adapter accepts the existing historical CSV column names and the widely
used daily index snapshot columns `Index Name`, `Index Date`, `Open Index Value`,
`High Index Value`, `Low Index Value`, `Closing Index Value`. Both normalize
to the same two-symbol cache. Unrelated index rows and fields are discarded;
ambiguous or mixed headers, duplicate target rows, wrong dates and invalid
OHLC fail closed. A licensed delivery URL may use exactly one `{date}`
(YYYY-MM-DD) or `{date_ddmmyyyy}` (DDMMYYYY) token. No public URL is configured.
See the official reports listing https://www.niftyindices.com/reports/daily-reports
and subscription https://www.niftyindices.com/offerings/data-subscription.
The format tests are synthetic, not a verified licensed report or connection.
Actual provider schema and authorized automated non-display access remain
required. No live worker changes or additional requests.

## Final delivery acceptance (batch 8)

Before activating the timer, validate a detached report obtained under the
applicable data license. This is a read-only dry run, not an import:

```bash
python -m app.scanner.vptx_eod_fetch --config /etc/algo-vptx-eod/config.json --check-session YYYY-MM-DD --check-report /path/to/licensed-report.csv
```

REPORT_VALID means the report matches the supplied previous-session mapping,
contains both index records with valid OHLC, and passes the bounded parser.
It reports a SHA-256 digest and size for traceability, without exposing
prices, credentials, endpoint or writing any cache. It does not establish
provider authenticity, licensing or the correctness of the operator's
calendar. No data fetch, live service restart, timer activation or market-hour
work is triggered by the check. Actual authorized delivery and live VPS
before/after metrics remain mandatory acceptance evidence. Stop adding
features until those external prerequisites are available.


## Explicit NSE archive preset (batch 9)

The existing Institutional-Market-Intelligence cash delivery collector uses
NSE Archives. This module uses a separate index report, not individual
stock bhavcopy, following the same dated-file acquisition pattern.

Source preset `nse_index_daily_archive` resolves one file:
`https://nsearchives.nseindia.com/content/indices/ind_close_all_DDMMYYYY.csv`.
The filename date is the verified previous session, not the target trading
session or VPS date. Existing CSV validation checks the date inside the file
and extracts only NIFTY 50 and NIFTY BANK. No alternative dates, redirects,
cookie warm-up, browser impersonation, fallback provider or credentials are
used by this preset. The custom authorized source remains supported.

See deploy/algo-vptx-eod.config.example.json. It is deliberately disabled
(authorized=false, empty sessions). Install and configure only after
confirming permission for automated use of that specific archive and
verified exchange dates. A public download listing or the earlier collector
does not establish entitlement. If permission is not available, use the
custom licensed delivery option; do not bypass access restrictions.
The regression fixture simulates a single HTTPS response and verifies
matching-cache reuse. Actual provider response and VPS runtime are not
certified. No timer installation, activation or strategy changes.


## First-time one-month bootstrap (batch 10)

Interpret one month as the 30 calendar days immediately preceding the
first verified target trading session, not 30 trading sessions. Populate
`bootstrap_sessions` with the **complete, independently verified** list
of completed exchange sessions in that interval, sorted ascending; the
last date must equal the previous session in the existing mapping. No
weekday inference, holiday probing or backfill beyond 30 calendar days.
The code validates bounds and consistency but cannot certify that the
operator supplied every exchange session.

After permission and report schema are verified, install the optional
`algo-vptx-eod-bootstrap.service` alongside the EOD unit and manually
start it once during 00:00–08:15 IST on a verified normal session date.
Do not enable a recurring timer for bootstrap. Uses the same dedicated
EOD directory, nonblocking lock, static least-privilege account, CPU 5%,
64 MiB memory and four tasks; a 600-second one-shot timeout replaces the
daily service's 30-second timeout for this bootstrap alone. The normal
08:30 daily service is unchanged. No live worker reads the historical
file.

One sequential report per explicitly listed missing date; both indices
must validate before a date is checkpointed atomically in
/var/lib/algo-vptx-eod/bootstrap-history.json (bounded to 32 KiB on read).
A completed archive is not fetched again. Interrupted runs can be
explicitly resumed before market on another verified date while keeping
the original plan and delivery fingerprint unchanged. Failed downloads
stop the run rather than trying subsequent dates or retrying automatically.
The archive's complete flag means all *supplied* dates are present.
The daily downloader may seed the exact matching prior-session cache
from a complete archive with matching source fingerprint; subsequent
dates use the existing one-report daily path. The initial archive remains
a fixed historical research snapshot; daily cache rotation is separate,
not a rolling month-history update. Historical indicators or entry
changes are intentionally not added.

The service is not installed, started or enabled by this PR. Real
authorized downloads, complete session mapping, exact-head CI and
production measurements are still required.


## Shared daily index context (batch 11)

This supersedes the fixed-only history policy for current context: the initial
bootstrap checkpoint remains immutable, while a separate bounded
common-index-history.json rolls forward from the completed bootstrap by
appending the already downloaded daily report and dropping observations
outside the last 30 calendar days. No extra NSE request. Only observed
sessions are summarized; missing dates are not invented or labeled complete.
The EOD writer computes per-index high, low and mean daily range once, and
includes a validated compact month_context in the existing daily cache.
A history fault does not block the previous-session cache; malformed optional
summary is discarded. The cache is a single shared source, not per-scanner
storage or a shared database. Readers reject nonregular files and symlinks.

Set INDEX_DAILY_CONTEXT=1 separately for the backend and for each supported
isolated scanner worker, only after confirming the data license permits
all intended consumers and local/API distribution. This is opt-in; existing
VPTX_DAILY_CONTEXT=1 remains compatible. Each process loads the small
daily cache once per local date after 09:00. No historical scan or network
in the live process. The main API shares one process-local reader across
status requests; concurrent access returns neutral rather than waiting.

- VPT-X and positioning workers publish spot-based advisory daily context.
- Early Impulse status, IV status, VPT-X live and positioning live API
  expose the same static index levels when enabled.
- GET /api/v1/scanner/common-daily-context is available to any scanner,
  including Bi-Directional and Custom Alert. These two consumers are not
  directly wired into their strategy paths yet.
- No UI rendering, scoring/entry change, new alert, or order routing is
  enabled. All uses are advisory until comparative validation. Futures
  prices must never be treated as index spot prices.

Real authorized bootstrap, complete calendar, CI and production resource
measurements remain prerequisites. No merge/deployment/activation.


## Strategy-specific advisory geometry (batch 12)

The common projection expresses signed distance toward and away from prior
levels in units of the previous daily range, previous close displacement,
prior candle body, and position in the observed month range. Prior range
versus mean daily range is descriptive, not a calibrated volatility signal.
VPT-X adds witnessed daily rejection labels; positioning maps its canonical
four OI quadrants to directional geometry without substituting price for OI.
IV status derives directional geometry from the already-captured spot
snapshot with same-session identity, not a tick-age cutoff. IV confirmation
remains independent. No changes to candidates, eligibility, scores,
invalidation, order routing or notification decisions.

Bi-Directional's manual status and successful evaluation now expose static
common levels only; manual input prices lack authenticated spot provenance.
Custom Alert status exposes common levels but no new trigger/rule metric.
Early Impulse retains static status integration because its existing
role-configured runner hardcodes NIFTY and lacks a verified common index
spot/session identity at its result boundary. Do not fuse arbitrary role
prices or modify that legacy broker callback. Actual strategy adoption
requires correct input provenance, causal frozen alert evidence and
comparative replay per strategy, followed by controlled production
validation. These advisory projections are not calibrated accuracy gains.


## Batch 13 — detached geometry cohorts and admission latency gate

VPT-X detached replay now freezes directional previous-day range zones and
observed-month range zones alongside the existing rejection label at the
baseline TRIGGERED entry. Labels use prior completed frame evidence; missing
or uncertain input remains UNKNOWN. Each horizon accounts for target first,
invalidation first, no touch and censoring separately. Per-zone fractions
expose both evaluable and resolved denominators; every geometry partition
must reconcile with the original outcome counts. These descriptive bins do
not represent independent samples, calibrated probabilities, missed-entry
recall, or proof of improved live accuracy. No adaptive scoring or entry
threshold is activated.

Batch 12 exact HEAD 13c6877: Backend, Integration, VPT-X and Positioning
benchmarks passed; Shared Index Admission Benchmark run 48421144474 failed
under external replay plus independent read-only external projection API
traffic. All 4000 events were accepted and durably committed; p99 spot
349.753, futures 361.539 and options 366.757 ms exceeded the unchanged
250 ms budget. Logs include append fsync max 393.191 and SQLite commit max
395.617 ms. The pressure benchmark exercises external_projection_api, not
the EOD scanner status routes; causal attribution to EOD is not established.
Failed job rerun requested on the original workflow. Do not waive the gate
or activate production until exact-head performance acceptance. No Shared
Runner, broker, order, or live strategy changes in this batch.
