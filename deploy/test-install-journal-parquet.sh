#!/usr/bin/env bash
# Offline fixture. Run from repository root with PyArrow and systemd-analyze.
set -eu
root=$(mktemp -d)
trap 'rm -rf "$root"' EXIT
mkdir -p "$root"/{opt,run,bin,etc/systemd/system,var/lib/algo-drive-archive}
printf '[gdrive]\n' > "$root/var/lib/algo-drive-archive/rclone.conf"
chmod 600 "$root/var/lib/algo-drive-archive/rclone.conf"
sed -e "s|=/opt/|=$root/opt/|g;s|=/etc/|=$root/etc/|g;s|=/var/|=$root/var/|g;s|9>/run/|9>$root/run/|g;s|in /opt /var/lib|in $root/opt $root/var/lib|g;s/EUID == 0/EUID == $(id -u)/;s/0:600/$(id -u):600/;s/0:700/$(id -u):700/" deploy/install-journal-parquet.sh > "$root/test"
export src=$PWD root
cat > "$root/bin/git" <<'SH'
#!/bin/bash
if [[ $3 == archive ]]; then shift 4; tar -C "$src" -cf - "$@"; fi
SH
cat > "$root/bin/systemctl" <<'SH'
#!/bin/bash
echo "$*" >> "$root/log"
case "$1" in
 show) case "$*" in
   *--value*algo-journal*) echo not-found;;
   *--value*) echo loaded;;
   *) printf 'LoadState=loaded\nActiveState=%s\nSubState=dead\nJob=\n' "$status";;
 esac;;
 enable) exit "$reject";;
 is-active) exit "$reject";;
esac
SH
cat > "$root/bin/python3" <<'SH'
#!/bin/bash
if [[ $2 == venv ]]; then mkdir -p ../venv/bin; ln -s "$root/bin/python3" ../venv/bin/python
elif [[ $2 != pip ]]; then exec "$realpython" "$@"; fi
SH
echo 'echo shared_index_observations_2026_12_17.sqlite3/' > "$root/bin/rclone"
echo "echo 14000000000" > "$root/bin/df"
chmod +x "$root/bin/"*
export realpython=$(which python3) PATH="$root/bin:$PATH" status=active reject=1
run_install() { bash "$root/test" "$@" algo-drive-snapshot.service algo-drive-retry.service; }
run_install
if run_install --apply; then exit 1; fi
grep -q 'show algo-drive-snapshot' "$root/log"
export status=inactive
if run_install --apply; then exit 1; fi
grep -q 'disable --now algo-journal-parquet.timer' "$root/log"
test ! -e "$root/etc/algo-journal-parquet.env"
export reject=0
run_install --apply
test -e "$root/etc/systemd/system/algo-journal-parquet.timer"
release=$(sed -n 's|^WorkingDirectory=||p' "$root/etc/systemd/system/algo-journal-parquet.service")
test -f "$release/app/historical_data/operations.py"
test -f "$release/app/historical_data/data_gateway.py"
grep -Fxq "enable --now algo-journal-parquet.timer" "$root/log"
if grep -Eq '^(restart|stop|start) |^enable .*drive-' "$root/log"; then exit 1; fi
if run_install --apply; then exit 1; fi
echo PASS
