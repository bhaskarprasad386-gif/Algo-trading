# Combined production qualification: exact-release deployment guard

The combined candidate contains the original heads of #912 (market-session,
runtime identity and sustained evidence), #913 (transport/admission recovery)
and #914 (shared-runner publication/capacity). Their production qualification
is not implied by offline CI. The earlier failed live observations remain
evidence; they are not replaced by synthetic benchmarks.

## Release identity preflight

The manual VPS deployment workflow previously merged fetch-time `origin/main`
rather than the release approved at dispatch. It could also advance the runtime
SHA marker without actually restarting the service, and its market-hours
deferral occurred after updating the checkout. These paths could create an
ambiguous release identity for the market-hours collector.

The revised workflow requires all of the following:

- Explicit `YES_DEPLOY_TO_VPS` and a full, lowercase 40-character
  `expected_sha`. Dispatch must target `main` and its workflow SHA must match.
- The VPS fetch must succeed and the fetched `origin/main` must match the
  approved SHA. The tracked checkout must be clean and an ancestor of the
  target. Untracked market data and runtime state are preserved.
- The current runtime marker must be a regular nonsymlink file naming an
  existing ancestor commit. There is no hardcoded rollback fallback.
- An existing read-only IV scanner status request must report boolean orders
  OFF at both top-level and runtime level. The service must report an active,
  positive PID and monotonic start identity before mutation.
- Without explicit force restart, a weekday 09:15–15:45 IST deferral exits
  before checkout changes, with a pending-release message. This conservative
  protection does not certify an exchange session.
- Checkout fast-forwards to the approved commit, not a moving branch.
  Existing restart, rollback and health checks remain in force. Before marker
  publication, orders OFF is checked again, the exact clean checkout is
  confirmed, and a strictly newer active systemd service start is required.
  The runtime marker is replaced atomically only on this successful restart.
  A no-restart checkout reports pending deployment rather than certifying a
  new runtime SHA.

An unavailable/unhealthy pre-deploy API, missing marker, invalid process
identity or moved main is a blocked controlled rollout, not permission to
bypass the preflight. Emergency recovery would require a separately reviewed,
authorized procedure. This marker guard is not itself proof of a successful
market-data pipeline.

## Operational sequence (not executed by PR CI)

1. Review exact candidate checks, including the combined capacity benchmark.
2. Obtain explicit approval before merge or VPS mutation. Confirm the final
   merged main SHA (the GitHub merge SHA may differ from the PR head) and its
   required checks.
3. Dispatch **VPS Deploy** from main with `confirm_deploy=YES_DEPLOY_TO_VPS`,
   `expected_sha=<approved full main SHA>` and `force_restart=true` only
   when a controlled restart is specifically authorized. An ordinary
   non-forced run may defer; pending is not deployed.
4. Verify the checkout and runtime SHA, service identity, orders OFF and
   health results. On an actual verified exchange session, collect a 15-minute
   read-only baseline at the existing 15-second interval.
5. Only after separate authorization for a bounded pressure workload, obtain
   the pressure and recovery phases under the same runtime identity. A failed,
   missing or mixed-identity phase cannot certify production. Keep authentic
   historical detector replay and independent research validation separate.

No trading formula, broker socket/subscription policy, instrument universe,
sampler cadence, or live-order enablement is changed by this guard.
