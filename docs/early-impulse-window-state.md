# Detached compact quote window component

Explicit JSON representation for the latest-available runner's bounded
core and aligned histories, receive/volume watermarks, volume segments,
evaluation counters, current causal basis cache and exact canonical
option quotes/reasons. Decode produces a separate data component, not
an enabled restored engine. Validate identity, chronology, retained
aligned source quotes, counters and option contract through the existing
option validator. Current basis is recomputed from retained history
without changing computation count; a stale endpoint cache is discarded
because append/evict-only histories cannot revisit old endpoints.

Tests replace only this component in a second engine whose other state
was reconstructed by replay and compare subsequent decisions at ten
splits. Additional malformed-state and selected CE/PE tests. No claim
of full state restore or production memory measurement; 512 KiB is a
test serialization cap. Still need lifecycle, signal store, latest
pressure projection, provider fence, result and complete atomic engine
state before changing the existing bounded replay recipe. No production
runner path, strategy formula, service, flags or broker changes.
