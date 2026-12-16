#!/bin/bash
# Read-only production checks. All simulated retirements run in temporary fixtures.
set -euo pipefail
umask 077
root=/opt/Algo-Trading
candidate=a7a39c9bd76fd3eebed3332fc200c6ad8aa8dcf2
cd "$root"
case $(TZ=Asia/Kolkata date +%H) in
  08|09|1[0-5]) echo DEFERRED_MARKET_WINDOW; exit 1 ;;
esac
systemctl is-active --quiet algo-drive-snapshot.timer
systemctl is-active --quiet algo-trading.service
pid=$(systemctl show algo-trading.service -p MainPID --value)
grep -zqx 'ALGO_JOURNAL_RETENTION=audit' "/proc/$pid/environ" || { echo CHECK_AUDIT_MODE; exit 1; }
echo AUDIT_CONFIGURED
git diff --quiet "$candidate" -- backend/app/market_data/journal_retention.py backend/app/market_data/shared_index_observation_journal.py deploy/offline_retention/retire.py || { echo CODE_MISMATCH; exit 1; }
echo "1cd374d864ffc8c85e956a2609c6660270f65fa41f4e1f906846326927be2ea2  /usr/local/sbin/algo-drive-snapshot.py" | sha256sum -c -
python3 -I - <<'PY'
import sqlite3,json,subprocess
from contextlib import closing
from pathlib import Path
base=Path('/var/lib/algo-drive-snapshot')
name='shared_index_observations_2026_12_16.sqlite3'
root='gdrive:AlgoTrading-Historical/physical-snapshots-v1/'+name+'/75f6eff8fdf2be7c704f726c25e7c782'
def check(ok,why):
    if not ok: raise SystemExit(why)
with closing(sqlite3.connect((base/'handoff.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
    check(not db.execute("select 1 from handoff where status='PREPARED'").fetchone(),'INTERRUPTED_HANDOFF')
    check(db.execute("select 1 from handoff where status='AUDIT' and name=?",('shared_index_observations_2026_12_15.sqlite3',)).fetchone(),'MISSING_PRIOR_AUDIT')
with closing(sqlite3.connect((base/'evidence.sqlite3').as_uri()+'?mode=ro',uri=True)) as db:
    row=db.execute('select stamp,records from physical_copies where name=? and manifest=?',(name,root+'/manifest.json')).fetchone()
    check(row and row[1]==1852312,'MISSING_DEC16_RECEIPT')
stamp=json.loads(row[0])
cmd=['/usr/bin/setpriv','--reuid=algo-archive','--regid=algo-archive','--clear-groups','/usr/bin/rclone','--config','/var/lib/algo-drive-archive/rclone.conf','--retries','1']
def read(*args):
    return json.loads(subprocess.check_output(cmd+list(args),timeout=90))
manifest=read('cat',root+'/manifest.json','--count','65537')
check(manifest['format']=='sqlite-physical-v1' and manifest['database']==name and manifest['records']==row[1],'MANIFEST_MISMATCH')
expected={name+s:v[2] for s,v in stamp.items() if s=='' or (s=='-wal' and v[2])}
check(set(manifest['files'])==set(expected),'COMPONENT_MISMATCH')
for file,size in expected.items():
    item=manifest['files'][file]
    check(item['bytes']==size and item['remote']==root+'/'+file+'.gz','COMPONENT_MISMATCH')
items=read('lsjson',root,'--files-only','--max-depth','1')
check(sorted(i['Name'] for i in items)==sorted(['manifest.json']+[f+'.gz' for f in expected]) and all(i['Size']>0 for i in items),'CLOUD_INVENTORY_MISMATCH')
print('DEC16_RECEIPT_AND_MANIFEST_MATCH',row[1], 'CLOUD_BYTES',sum(i['Size'] for i in items))
PY
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
git archive "$candidate" backend/app deploy/offline_retention deploy/benchmark_journal_compression.py | tar -x -C "$tmp"
(
  cd "$tmp/backend"
  "$root/.venv/bin/python" -m unittest app.market_data.tests.test_journal_retention > "$tmp/test.log" 2>&1 || { tail -15 "$tmp/test.log"; exit 1; }
  tail -3 "$tmp/test.log"
)
if cmp -s deploy/offline_retention/prepare.py "$tmp/deploy/offline_retention/prepare.py"; then
  echo STREAMING_HELPER_PRESENT
else
  echo STREAMING_HELPER_PENDING
fi
df -h /
if command -v zstd >/dev/null; then
  nice -n 19 ionice -c 3 python3 -I "$tmp/deploy/benchmark_journal_compression.py" --date 2026-12-16 | sed '/^{/d'
else
  echo ZSTD_UNAVAILABLE
fi
