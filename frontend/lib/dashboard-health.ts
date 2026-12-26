// Presentation-only diagnostics. Never use these states as scanner/trading gates.
export type Session = "OPEN" | "CLOSED" | "UNKNOWN";
export function validNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
}
export function sampleAge(now: number, sampledAt: number | null): number | null {
  return sampledAt == null ? null : validNumber((now - sampledAt) / 1000);
}
export function expired(age: number | null, limit: number): boolean {
  return age == null || !Number.isFinite(age) || age < 0 || age > limit;
}
export function quoteHealth(session: Session, age: number | null, available: boolean, threshold = 5): string {
  if (session === "UNKNOWN") return "SESSION UNKNOWN";
  if (!available) return session === "CLOSED" ? "CLOSED • NO DATA" : "WAITING FOR TICK";
  if (session === "CLOSED") return "LAST KNOWN • MARKET CLOSED";
  if (age == null || validNumber(age) == null) return "AGE UNKNOWN";
  return age <= threshold ? "LIVE" : "STALE";
}
export function groupHealth(session: Session, count: number, fresh: number | null, expected: number, age: number | null, threshold: number): string {
  const status = quoteHealth(session, age, count > 0, threshold);
  if (status !== "LIVE") return status;
  if (fresh == null || expected <= 0) return "COVERAGE UNKNOWN";
  if (fresh < expected || count !== expected) return "PARTIAL COVERAGE";
  return "LIVE";
}
export function socketHealth(health: any): string {
  if (!health) return "MISSING";
  if (health.health_read_error || typeof health.connected !== "boolean" && !health.connecting && !health.stopping) return "UNKNOWN";
  if (health.stopping) return "STOPPING";
  if (health.connecting) return "CONNECTING";
  if (health.connected !== true) return "DISCONNECTED";
  const heartbeat = String(health.heartbeat_state ?? "UNKNOWN");
  if (/STALE|TIMEOUT|FAILED|ERROR|DEGRADED|UNHEALTHY|NO_PONG/i.test(heartbeat) ||
      health.transport_close_timed_out === true || health.transport_thread_alive === false ||
      Number(health.subscription_rejection_count ?? 0) > 0 || health.initial_subscribe_success === false ||
      health.subscription_response_state === "REJECTED") return "DEGRADED";
  return "CONNECTED";
}

// A transport heartbeat is not a usable operations sample. Validate the shared
// REST/WebSocket contract and source time before allowing it to update the UI.
export function dashboardSampleTime(operations: any, now: number): number | null {
  if (operations?.schema_version !== 1 || operations.status === "UNAVAILABLE" ||
      typeof operations.checked_at !== "string" ||
      !Array.isArray(operations.overview?.indices) ||
      !["OPEN", "CLOSED"].includes(operations.overview?.market_session) ||
      !operations.runtime_feed || typeof operations.runtime_feed !== "object" ||
      !operations.shared_runner || typeof operations.shared_runner.enabled !== "boolean" ||
      !operations.iv_runner?.health) return null;
  const time = Date.parse(operations.checked_at);
  if (!Number.isFinite(time)) return null;
  if ((time - now) / 1000 > 5) return null;
  const age = Math.max(0, (now - time) / 1000);
  return age > 6 ? null : time;
}
export function acceptDashboardSample(time: number | null, previous: number | null): boolean {
  return time != null && (previous == null || time > previous);
}
export function canApplyRecovery(startedEpoch: number, currentEpoch: number, pushLive: boolean): boolean {
  return startedEpoch === currentEpoch && !pushLive;
}

export function commonSocketStatus(feed: any): string {
  const active = validNumber(feed?.active_instruments);
  const count = validNumber(feed?.required_socket_group_count);
  const sockets = validNumber(feed?.socket_groups);
  if (active == null || count == null || sockets == null ||
      !Array.isArray(feed?.required_socket_groups) || !Array.isArray(feed?.connected_groups)) return "UNKNOWN";
  if (active === 0) return sockets === 0 ? "NO SUBSCRIPTIONS" : "DEGRADED";
  if (feed.routing_assignments_current === false || (validNumber(feed.unassigned_instruments) ?? 0) > 0 ||
      (validNumber(feed.stale_assignment_count) ?? 0) > 0) return "DEGRADED";
  if (count === 0) return "DISCONNECTED";
  const required = new Set(feed.required_socket_groups);
  const connected = new Set(feed.connected_groups);
  const ledger = feed.broker_session_accounting;
  if ((validNumber(ledger?.occupied_upper_bound) ?? 0) > (validNumber(feed.max_socket_sessions) ?? 3)) return "DEGRADED";
  if (required.size === count && sockets === count && connected.size === count &&
      [...required].every(g => connected.has(g) && socketHealth(feed.socket_health_by_group?.[g as string]) === "CONNECTED") &&
      ["missing_socket_groups","disconnected_groups","failure_recovery_groups","transport_close_timed_out_groups"].every(k => Array.isArray(feed[k]) && feed[k].length === 0)) return "CONNECTED";
  return connected.size > 0 ? "DEGRADED" : "DISCONNECTED";
}


// Diagnostic only: callback delivery means a consumer accepted the frame,
// not that SQLite committed it or that the exchange source timestamp is fresh.
export function socketDeliveryHealth(session: Session, progress: any, sampleAgeSeconds: number | null, threshold = 30): string {
  if (session === "UNKNOWN" || sampleAgeSeconds == null || validNumber(sampleAgeSeconds) == null) return "DELIVERY UNKNOWN";
  if (session === "CLOSED") return "MARKET CLOSED • IDLE";
  if (!progress || validNumber(progress.generation) == null) return "DELIVERY UNKNOWN";
  const adjust = (value: unknown) => {
    const age = validNumber(value);
    return age == null ? null : age + sampleAgeSeconds;
  };
  const raw = adjust(progress.raw_frame_age_seconds);
  const routed = adjust(progress.routed_frame_age_seconds);
  const delivered = adjust(progress.callback_delivery_age_seconds);
  if (raw == null) return "WAITING FOR FIRST FRAME";
  if (raw > threshold) return "RAW FRAME SILENCE";
  if (routed == null || routed > threshold) return "RAW ONLY • NO ROUTING";
  if (delivered == null || delivered > threshold) return "ROUTED • NO DELIVERY";
  return "CALLBACK DELIVERY ACTIVE";
}
