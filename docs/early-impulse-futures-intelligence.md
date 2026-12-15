# Early Impulse Pro futures intelligence — opt-in candidate

Set EARLY_IMPULSE_FUTURES_INTELLIGENCE=1 only in a controlled verification
environment after CI/replay. Default off preserves the existing live path.
The flag enables causal as-of basis pairing and one pressure lane per local
index consumer. The lane receives already owner-fenced futures observations;
uses receipt identity for local order and source chronology for forward
features; no wall-clock age cutoff. On lifecycle reset or missing identity,
retire local state. Canonical journal remains responsible for historical replay.

Persistent aligned quote-derived pressure blends a proposed 20% confidence
contribution into the baseline evidence score; persistent opposed pressure
vetoes entry. Baseline direction, structural gates, risk geometry, lifecycle
confirmation and owner admission remain required. No early-warning delivery
is added here: separate pre-entry warning and alert persistence need a
subsequent batch. Weights and latency benefit are unvalidated. No new
broker socket or REST call; bounded basis pass over the existing histories.
No claim of process isolation, real aggressor identity or live accuracy.
