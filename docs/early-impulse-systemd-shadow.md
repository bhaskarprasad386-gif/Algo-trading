# Opt-in independent Early Impulse history shadow service

Repository-only unit definitions: deploy/algo-impulse-history.socket,
algo-impulse-history@.service and algo-impulsehistory.slice. Do not install,
enable or start automatically. Existing production deployment scripts are
unchanged. Requires Linux systemd and the existing root backend identity.

Socket activation Accept=yes passes one connected stream to a DynamicUser
service per connection. Root-owned mode 0600 socket; kernel SO_PEERCRED
checks both sides. MaxConnections=2. Each service MemoryMax=128M,
TasksMax=4, Nice=10; aggregate slice CPUQuota=25% (one quarter of one CPU),
MemoryMax=256M, TasksMax=8. PrivateNetwork and AF_UNIX-only, no privileges,
read-only system, backend .env inaccessible. No broker or sender access.
Limits are proposed configuration, not measured or verified VPS enforcement.

EARLY_IMPULSE_HISTORY_SHADOW=1 and EARLY_IMPULSE_HISTORY_SERVICE=1 together
select the independent service. Both default off; missing socket fails
shadow closed with no subprocess fallback. Existing authoritative local
runner remains unchanged. One connection owns one engine; strict request
and event sequence, 128 KiB messages, up to 16 observations. Explicit
retire releases engine before ACK; no ACK means unconfirmed retirement
and subsequent plan will skip shadow. This is conservative, not automatic
durable recovery. MaxConnections may briefly reject a new connection while
a retired service exits. No retry to avoid missing input prefix.

Before deployment validate actual systemd version and unit relationships,
socket credentials, cgroup v2 properties and sandbox on staging VPS;
prove both indices plus peer protection, all flags OFF on initial code
deployment. No service start or cgroup verification in repository CI.
Tests use actual Unix sockets but not systemd. Full live replacement,
durable recovery, recorded accuracy and market-hour verification pending.
