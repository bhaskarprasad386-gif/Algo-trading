# Score-independent Early Impulse candidate
EARLY_IMPULSE_CONFIRMATION_ONLY=1 is opt-in, default OFF. Do not activate
before exact-head CI, recorded replay and full runtime qualification.
The candidate activates the existing futures evidence lane. The legacy score
is diagnostic/API compatibility only, not an admission criterion. Confirmed
Telegram entry has no score/grade; pre-entry warnings are disabled.
Requires persistent directional quote-derived pressure, actual cumulative
volume increment and expansion, observed OI positioning interval, causal
basis, spread quality, meaningful spot structure and risk, no option/cross
conflict. Missing OI interval is WAIT. OI context resets with lane boundaries
or missing OI; it is not required to change on each tick.
Proposed floors 10 NIFTY / 20 BANKNIFTY, median step multiplier, risk cap
and 1.5R projected target require calibration. No age cutoff or new socket.
Candidate lifecycle strengthens confirmation, rearm and opposite structure.
Read-only replay supports --compare-confirmation-only with an explicit pinned
--structure-context JSON. Frontend displays evidence gates. Daily/weekly levels
come from the existing local EOD prior-session cache and rolling archive once
per session in the auto supervisor, never on a tick. Previous-week levels
cover observed completed prior-calendar-week sessions, not a certified full
calendar. Missing/wrong-session levels or insufficient projected target room
block entry; no fabricated level or live fetch. Detached history/shadow setup
pins the same policy and EOD context. Version-separated lifecycle, store and
engine checkpoint contracts preserve the candidate pressure sequence and OI
anchor without falling back to legacy score mode. Legacy checkpoints keep
their original contract. Exact continuation tests are synthetic; real corpus
and exact-head CI remain mandatory before enabling production.
No real market accuracy or deployment claim from synthetic tests.

## Independent quality audit
Confirmation comparison requires an explicitly predeclared --audit-move-points
and optional --audit-horizon-seconds (default 180), on the same copied journal
for both paths. Reports first observed target/invalidation touch, unresolved and
censored outcomes, independent fixed-anchor directional excursions, covered and
missed moves, lead before threshold crossing, and individual/sole failed gates.
A same-direction alert must occur before crossing and within the first half of
the excursion; this is a proxy, not total market recall. No zero-signal success
or live P&L claim. Raw observations stay in history; forward-only feature views
exclude source regressions from directional confirmation, never by tick age.

## Score-free runtime
Confirmation-only runner no longer invokes legacy weighted evaluation or its
feature subprocess. It reuses the same option identity/quote corroboration
function, skips unused legacy impact and duplicate raw basis calculations, and
keeps a null score field only for historical API schema compatibility. Legacy
mode and legacy checkpoint contract are unchanged. End-to-end regression
forbids invoking either scoring entry point while confirming a valid signal.

## Policy boundary hardening
Runner, signal store, recovery store, in-memory Telegram sender and durable
sender use the same explicit opt-in policy. Missing metadata cannot silently
fall back to legacy admission. Confirmed entries require a supported index,
positive futures sequence, all gates and the instrument noise floor.
Changing durable policy cancels pending rows from the prior policy, retains
terminal dedup history and never retries ambiguous in-flight attempts.

## Multi-session paired qualification
The immutable manifest runner accepts compare_confirmation_only=true, explicit
positive audit_move_points for both indices, audit_horizon_seconds, and per
segment partition (development or holdout) plus pinned structure_context.
Both policies read identical journal ranges, with equal independent opportunity
accounting. Development and holdout trading dates cannot overlap, even across
indices, and holdout must follow development. Reports separate each partition
and underlying, missed moves, first-touch outcomes and sole gate blockers.
Zero-signal/zero-outcome or missing partitions cannot qualify for review.
Even recorded comparable evidence is not automatic approval or activation.

Detached checkpoint restore now also verifies the last evaluated confirmation
policy, null legacy score, complete boolean gate set, eligibility, pressure
watermark and publication-ready lifecycle consistency. Warmup-only states
remain valid; malformed evaluated decisions fail before fresh-engine creation.

## Offline performance qualification
The dedicated Early Impulse Confirmation Qualification workflow runs targeted
regressions with importlib collection and a paired 512-frame benchmark, three
fresh-process runs per policy. It records per-index callbacks and decisions,
CPU/wall time, p50/p95/p99/max callback latency and peak RSS. Decision digests
must be deterministic within each policy; callback counts must match across
policies. No arbitrary timing threshold is called a production certificate.
This is synthetic runner-only evidence, not actual VPS or broker latency.
