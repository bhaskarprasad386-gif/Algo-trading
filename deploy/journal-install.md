# First installation of the isolated R1 timer

Run from a reviewed checkout as root on the VPS. The installer reads the pinned
R1 merge from /opt/Algo-Trading. Fetch origin main in that repository first.
No live checkout reset, bootstrap, recorder changes or service restarts are needed.
Check the actual backup service list and include every writer. The commands
below assume only the two listed backup units.

```sh
bash deploy/install-journal-parquet.sh algo-drive-snapshot.service algo-drive-retry.service
bash deploy/install-journal-parquet.sh --apply algo-drive-snapshot.service algo-drive-retry.service
```

The first command checks local prerequisites only. Apply needs Python 3.11+
with venv, PyPI wheel access, systemd, gzip, zstd and rclone. A private root
0600 rclone.conf in /var/lib/algo-journal-parquet takes priority. Otherwise
apply seeds it once from /var/lib/algo-drive-archive/rclone.conf. This copy
remains private across retries. Use a dedicated config to limit available remotes.
A Drive directory listing checks access. It does not prove archive integrity.
Only the timer is enabled. The installation rejects existing units and settings.

After installation, queue the requested dates without starting a daytime job.

```sh
cd /opt/algo-journal-df85ab564889a65ca0b812fc08895668aa1d3a40/backend
../venv/bin/python -m app.backtesting.journal_daily --state-dir /var/lib/algo-journal-parquet --queue-backfill 2026-12-16 2026-12-18
systemctl list-timers algo-journal-parquet.timer
journalctl -u algo-journal-parquet.service -n 40 --no-pager
```

Queueing does not publish or establish coverage. Check the next scheduled
run for pending dates and readback results. Allow space for the largest
restored session, WAL, output and a 5 GiB reserve. See
[operations](systemd/algo-journal-parquet.md) for readiness and retry details.
To suspend future runs use `systemctl disable --now algo-journal-parquet.timer`.
An active publication will finish under its existing guards.
