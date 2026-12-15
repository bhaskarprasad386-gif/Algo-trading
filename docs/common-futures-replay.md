# Batch 8 — isolated futures-intelligence replay comparison

Use detached copied inputs only. No live broker, Telegram, order routing,
service changes or automatic flag activation. Keep corpus/session provenance
and fixed outcome definitions; compare the same observations in both modes.

## Early Impulse
Existing module CLI: add --compare-futures-intelligence to the copied
journal, sequence, role, underlying and dataset-kind arguments. Both modes
use the same SQLite read transaction. Entry horizon hit/censor counts and
warning-to-later-entry receive-time lead are separate. Warning lead is a
same-direction association inside the warning corridor, not independent
move recall or delivery latency.

## VPT-X
python scripts/replay_vptx_accepted_tape.py outcomes COPY.jsonl --sha256 HASH
--source-kind captured_accepted_mailbox --compare-futures-intelligence
The existing paired accepted-event, 1R first-touch and structural episode
studies compare only the common futures mode (advanced direct off in both).
Report policy_labels explains the legacy internal cohort keys.
Same-observation versus baseline-only/variant-only entries are counted on
verified frames. Direct-entry lead metric is intentionally not reused for
this policy; matched earlier-warning/entry lead is still open.

## Positioning
python scripts/replay_positioning_journal.py --offline-copy COPY.sqlite3
--compare-futures-intelligence --holdout-from YYYY-MM-DD
One ordered input pass feeds two separate actual scanner instances; reports
include existing reference move recall, watch lead, outcomes and trace.
Each triggered event must pass the actual OI proof contract; common OI
classification is not substituted. Optional trace labels identify policy.
Original mailbox batching, option context and live delivery are not reproduced.

No recorded dataset was supplied or replayed in this batch. Synthetic,
self-declared captured or detached journal results are not production
certification. Do not choose thresholds on the holdout or infer actual
profitability. Next: recorded corpus verification and joint stress acceptance.
