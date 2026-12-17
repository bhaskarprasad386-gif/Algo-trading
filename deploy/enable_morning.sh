#!/bin/bash
set -euo pipefail
cd /opt/Algo-Trading
export TZ=Asia/Kolkata
unit=algo-trading.service
conf=/etc/systemd/system/algo-trading.service.d/95-retention-morning.conf
rev=88aee26719cb9a28cccfdc6985a0e7d23b4f30bb
early() { [[ $(date +%H%M) < 0630 ]] || { echo DEFER_TO_BEFORE_0630_IST; exit 1; }; }
early
test ! -e "$conf" && test ! -L "$conf" || { echo CHECK_EXISTING_OVERRIDE; exit 1; }
systemctl is-active --quiet "$unit"
systemctl is-active --quiet algo-drive-snapshot.timer
if systemctl is-active --quiet algo-drive-retire.timer || systemctl is-enabled --quiet algo-drive-retire.timer; then echo OFFLINE_TIMER_CONFLICT; exit 1; fi
pid=$(systemctl show "$unit" -p MainPID --value)
grep -zqx ALGO_JOURNAL_RETENTION=audit "/proc/$pid/environ"
git diff --quiet HEAD -- backend/app deploy || { echo LOCAL_CHANGES; exit 1; }
case $(git rev-parse HEAD) in
411d36e6d1172120a321b081cedcf0ab3574a441|"$rev") ;;
*) echo UNEXPECTED_VERSION; exit 1 ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
git archive "$rev" backend/app deploy/offline_retention deploy/test_morning_retention.py | tar -x -C "$tmp"
(
cd "$tmp" || exit 1
# The subshell is in an OR list, so every gate needs an explicit exit.
sha256sum -c - <<'CHECKSUMS' || exit 1
c3830ef9ec23bb8bb8fcce609c5c6608e3d1c79b34d6a25bbbde4eae74ea9f98  backend/app/market_data/journal_retention.py
2edf12c991d23969609598d446357abe66f44702a2c9ebaa1d16c1c53f0d0494  backend/app/market_data/shared_index_consumer_hub.py
de46ef42484392738cc5b83db255f6ade4c3d45e4246b3cbe3e3f7f7c8763dc9  deploy/offline_retention/prepare.py
6c76ae7816886b70184328f889aa4c2dc529d507d626916482f314ddab02e382  deploy/offline_retention/retire.py
0c2fc92ec1852c31121c071b45e66b0a30ab614c7c4dc9f9d2ffcae42990c63c  deploy/offline_retention/morning_physical_evidence.py
dfe354f6a8ad533fcad42378d6872a86f6f6ed8774c9b6af98962710923ad120  deploy/offline_retention/morning_production_adapter.py
0bc971c7a6c3ff9370e7242b3b60cf18684c7c25557f669898fdb8d5ca0a7966  deploy/offline_retention/morning_full_restore.py
fae9a4395d5bca9546b066f888bf139faf2121e2d1fb8364eaa5f9638ab0c119  deploy/offline_retention/morning_remote_readback.py
CHECKSUMS
python3 -I deploy/test_morning_retention.py || exit 1
python3 -I -m unittest discover -s deploy/offline_retention -p 'test_morning_*.py' || exit 1
cd backend || exit 1
/opt/Algo-Trading/.venv/bin/python -m unittest app.market_data.tests.test_journal_retention || exit 1
) > "$tmp/tests" 2>&1 || { tail -20 "$tmp/tests"; exit 1; }
grep '^Ran ' "$tmp/tests"
early
git merge --ff-only "$rev"
[[ $(git rev-parse HEAD) == "$rev" ]] || { echo REVISION_MISMATCH; exit 1; }
rollback() {
  trap - ERR
  rm -f "$conf"
  systemctl daemon-reload
  systemctl restart "$unit"
  echo MORNING_OVERRIDE_REMOVED_CHECK_BACKEND
  exit 1
}
trap rollback ERR
printf '%s\n' '[Service]' 'Environment="ALGO_JOURNAL_RETENTION=audit"' 'Environment="ALGO_RETENTION_0815=1"' > "$conf"
systemctl daemon-reload
systemctl restart "$unit"
inv=$(systemctl show "$unit" -p InvocationID --value)
for n in {1..45}; do
  sleep 2
  if curl -fsS --max-time 2 http://127.0.0.1:8000/health/live 2>/dev/null | grep -Eq '"status"[[:space:]]*:[[:space:]]*"ok"' &&
     journalctl "_SYSTEMD_INVOCATION_ID=$inv" --no-pager -g 'RETENTION_SCHEDULE_IST' -n 1 | grep 'RETENTION_SCHEDULE_IST' &&
     systemctl is-active --quiet "$unit"; then
    trap - ERR
    echo MORNING_RETENTION_ENABLED
    exit 0
  fi
done
rollback
