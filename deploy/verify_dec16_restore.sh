#!/bin/bash
# Run from an isolated git archive. No checkout, service restart or retention changes.
set -euo pipefail
export TZ=Asia/Kolkata
umask 077
cd "$(dirname "$0")/offline_retention"
slot=$(date +%H%M)
if [[ "$slot" < 0400 || "$slot" > 2204 ]]; then
    :
else
    echo DEFER_RESTORE_TO_2205_0359_IST
    exit 1
fi
sha256sum -c - <<'SUM'
be8b77dc1a910790b0da10015a8733dd559bdf3282266975332460d4cb7b0c3b  morning_restore_drill.py
4e731a52f8cbfe72fbda1ea8ba07066511fd344a0dc7d721cb755dff6345f9d1  morning_remote_readback.py
0c2fc92ec1852c31121c071b45e66b0a30ab614c7c4dc9f9d2ffcae42990c63c  morning_physical_evidence.py
dfe354f6a8ad533fcad42378d6872a86f6f6ed8774c9b6af98962710923ad120  morning_production_adapter.py
0bc971c7a6c3ff9370e7242b3b60cf18684c7c25557f669898fdb8d5ca0a7966  morning_full_restore.py
SUM
# Hold the same nonblocking worker lock as snapshots. Keep staging private.
exec 9>>/var/lib/algo-drive-snapshot/worker.lock
flock -n 9 || { echo ARCHIVE_WORKER_BUSY; exit 1; }
key=gdrive:AlgoTrading-Historical/physical-snapshots-v1/shared_index_observations_2026_12_16.sqlite3/75f6eff8fdf2be7c704f726c25e7c782/manifest.json
digest=6d14e627516d4b217a019d6bd9139bf3b78ccfc8b473a96aff031bad3f776c84
exec ionice -c3 nice -n 19 /usr/bin/python3 -I -B morning_restore_drill.py "$key" "$digest"
