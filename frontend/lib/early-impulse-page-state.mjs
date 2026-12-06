/** Same full read model is delivered by REST and the shared page socket. */
export function validEarlyImpulsePage(value) {
  return value !== null && typeof value === "object" &&
    value.schema === "early-impulse-page-v1" &&
    Number.isSafeInteger(value.generated_at_ms) && value.generated_at_ms > 0 &&
    value.status?.strategy === "EARLY_IMPULSE_PRO" &&
    typeof value.status.feed_connected === "boolean" &&
    typeof value.status.scanner_active === "boolean" &&
    value.status.order_routing_enabled === false &&
    Array.isArray(value.history?.signals) &&
    value.history.order_routing_enabled === false;
}

export function isFreshEarlyImpulsePage(value, now) {
  if (!validEarlyImpulsePage(value) || !Number.isFinite(now)) return false;
  const age = now - value.generated_at_ms;
  // A journal replay/heartbeat cannot make an old market read model current.
  // Tolerate modest clock skew; larger skew fails closed to REST retry.
  return age >= -3000 && age <= (value.status.scanner_active ? 4000 : 12000);
}

export function acceptEarlyImpulsePage(current, incoming, source, now) {
  if (!isFreshEarlyImpulsePage(incoming, now)) return false;
  if (!current) return true;
  if (incoming.generated_at_ms > current.value.generated_at_ms) return true;
  if (incoming.generated_at_ms < current.value.generated_at_ms) {
    // Recover after wall-clock correction only when the previous snapshot is
    // itself invalid/stale. The replacement still needs fresh server time.
    return !isFreshEarlyImpulsePage(current.value, now);
  }
  return source === "push" && current.source !== "push";
}

export function canShowEarlyImpulseLive(model, transportStatus, now) {
  return !!model && isFreshEarlyImpulsePage(model.value, now) &&
    (model.source === "rest" || transportStatus === "LIVE");
}
