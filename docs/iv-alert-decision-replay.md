# IV alert decision replay (offline)

This is an **alert-evaluator replay**, not raw broker tape or full runtime parity.
It uses the production IVEarlyEntryAlertEngine and AlertCooldownStore with a
private in-memory SQLite database. No Telegram delivery worker, production DB
session, broker request or new service is used. Run from a checked-out
repository, preferably on a copied data set outside market hours.

```bash
PYTHONPATH=backend python -m app.scanner.iv_skew_flip.alerts.replay \
  /path/to/recorded-evaluation-frames.jsonl > iv-replay-report.json
```

Each JSONL object must contain:
- underlying: NIFTY or BANKNIFTY; expiry: canonical YYYY-MM-DD.
- now_ns: original evaluation time (integer Unix nanoseconds).
- status: original sampler status; spot: {price, timestamp_ns} or null.
- live_samples: exact raw live OptionObservation field dictionaries supplied
  to the alert orchestrator (see alerts/models.py). IV is broker-native in
  percentage points; preserve its original independent capture timestamp and
  OI timestamp. Never use UI display samples or backfill a Greek.

Supply original evaluation order (including blocked/no-signal cycles), starting
with the session's available warm-up frames. No synthetic baseline is inserted.
One session per file, globally nondecreasing evaluation time, strictly
increasing evaluation time within each index, max 50,000 frames and 256 KiB per
frame. The tool does not reconstruct historical roster attachment, partial-chain
runtime gates or independently prove completeness of the supplied frames.
The existing journal/digest replay is not a substitute for this input.

Report: per-index decision and first-failure counts, accepted strategy/direction
counts, store rejections, private outbox count, recorded alert events, outcome
coverage and signed spot move/MFE/MAE after 5/15/30 distinct later observed spot
updates. These are observation horizons, not time horizons; elapsed seconds are
recorded, repeated/out-of-order spot events do not advance horizons, and missing
future observations remain incomplete. Outcome geometry is not option P&L or
an executable return. Wall-clock p50/p95/max evaluator latency includes the
private persistence; process CPU includes replay overhead, not live VPS load.

No claim of actual Dec 11 accuracy can be made until the real ordered
evaluation frames are obtained. The synthetic regression tests establish
behavior only. The input format is explicit; an authoritative frame export and
full runtime parity remain separate work.
