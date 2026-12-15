# Impulse IPC comparison and admission regression gate

The prior exact head 33a1642 passed backend, integration, VPT-X, positioning,
and three-scanner synthetic acceptance but failed shared admission sustained
workloads. The first failed mixed workload recorded 21057 local options lane
loss events. The previous head 2c94903 passed shared admission; no shared
admission source changes occurred between these commits. Attribution remains
unproven. Do not raise capacity, reduce workload or relax loss checks.

The three-scanner benchmark now compares identical synthetic input streams
with local scoring and actual subprocess scoring enabled. Require identical
evaluation counts and per-index digest of decisions, pressure evidence and
entry/warning admission. Include request bytes, child scoring CPU, bounded
completed RPC latency histogram and timeout/failure counts. Child scoring
CPU excludes startup, JSON handling and IPC. Explicitly retire children
after the test. Shared admission CI is triggered by relevant Impulse changes.
Existing admission workloads and thresholds are unchanged.

No change to live mode defaults. Full history processing isolation,
asynchronous admission, resource cgroups, recorded market replay, and
actual VPS peer protection remain unresolved. Synthetic decision parity
does not establish alert accuracy. Shared admission failure blocks
production readiness; investigate on comparable runner/storage conditions.
