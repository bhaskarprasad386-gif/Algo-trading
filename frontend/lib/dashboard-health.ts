// Presentation-only diagnostics. Never use these states as scanner/trading gates.
export type Session = "OPEN" | "CLOSED" | "UNKNOWN";
export function validNumber(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
}
export function sampleAge(now: number, sampledAt: number | null): number | null {
  return sampledAt == null ? null : validNumber((now - sampledAt) / 1000);
}
export function expired(age: number | null, limit: number): boolean {
  return age == null || age > limit;
}
export function quoteHealth(session: Session, age: number | null, available: boolean, threshold = 5): string {
  if (session === "UNKNOWN") return "SESSION UNKNOWN";
  if (!available) return session === "CLOSED" ? "CLOSED • NO DATA" : "WAITING FOR TICK";
  if (session === "CLOSED") return "LAST KNOWN • MARKET CLOSED";
  if (age == null) return "AGE UNKNOWN";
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
