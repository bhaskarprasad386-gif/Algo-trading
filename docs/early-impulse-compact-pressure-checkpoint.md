# Compact calculation state: futures pressure component

A versioned, explicit JSON-compatible codec preserves the entire
constant-size FuturesEvidenceLane and FuturesPressureLane state: canonical
identity, forward sequence/source watermarks, last point/book/basis, OI
anchor, cumulative-volume rate anchor/EMA, flow EMA, signed and total
volume EMA, spread/impact EMA, candidate/persistence/control. Restore
constructs a new lane after strict field, identity, number and invariant
checks. No pickle, no mutation of an active lane, no broker or alert I/O.
Input is a trusted private checkpoint, not cryptographically authenticated
by this codec. All subsequent output parity is tested at every split of a
14-observation trace including historical non-forward, same timestamp,
OI change, missing BBO, volume reset and missing counters; 4 KiB test cap.
These are test assertions, not measured production limits.

This is a component checkpoint, NOT a complete EarlyImpulse engine
checkpoint. Remaining state includes runner histories, aligned frames,
volume/receive counters, option quotes and invalidation, causal basis
cache, latest pressure projection, lifecycle/candidate/active/terminal
and signal-store state, provider-session fences, clocks and cursor.
All need explicit validated representation and continuation parity before
replacing the replay recipe or extending full market session recovery.
No production caller or formula changed, no deployment or activation.
Exact-head CI required; shared feed qualification remains a release gate.
