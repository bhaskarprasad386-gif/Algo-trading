# Selected option pair in detached Impulse history

The optional asynchronous history shadow now includes the exact selected CE
and PE from the current hub plan, without adding subscriptions. Child validates
option identity (underlying, strike, expiry, expiry type, side and key), uses
the production option_row converter, applies the runner's receive order and
pair invalidation logic and evaluates option refreshes without inventing a
core sample. Generation transition uses the same runner reset. A plan
rotation retires the entire old shadow; no late old-plan alert authority.
Tests compare direct local and child decisions, pair state and quotes and
exercise real hub routing. Default off, shadow outputs remain diagnostics.

Resource isolation boundary: subprocess address-space cap and nice priority
already exist; subprocesses inherit the backend systemd cgroup. They are NOT
independently CPU-quota isolated. Separate service with authenticated local
transport, lifecycle and failure testing is still pending. No systemd changes,
deployment, broker I/O or live alert authority. No accuracy or performance
claim until exact-head CI and recorded/live evidence.
