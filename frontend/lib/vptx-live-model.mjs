// VPT-X cannot promote replay/history into a current entry.
export function usableLiveFrame(frame) {
  if (!frame || frame.source !== "SHARED_INDEX_RUNNER" || frame.order_routing_enabled !== false ||
      frame.owns_broker_websocket !== false || typeof frame.scanner_active !== "boolean" ||
      !Number.isFinite(frame.served_at_ms) || !Array.isArray(frame.symbols) || frame.symbols.length !== 2) return false;
  const indices = new Set();
  for (const index of frame.symbols) {
    if (!index || !["NIFTY", "BANKNIFTY"].includes(index.underlying) || indices.has(index.underlying) ||
        !Array.isArray(index.candidates) || index.candidates.length > 6 ||
        index.candidates.some(c => !c || typeof c.signal_id !== "string") ||
        (index.recent_alerts !== undefined && (!Array.isArray(index.recent_alerts) || index.recent_alerts.length > 24 ||
          index.recent_alerts.some(a => !a || typeof a.signal_id !== "string")))) return false;
    indices.add(index.underlying);
  }
  return true;
}

export function freshIndex(index, elapsed) {
  return index?.status === "LIVE" && Number.isFinite(elapsed) && elapsed >= 0 &&
    Number.isFinite(index.quote_age_ms) && index.quote_age_ms >= 0 && index.quote_age_ms + elapsed <= 5000 &&
    Number.isFinite(index.spot_age_ms) && index.spot_age_ms >= 0 && index.spot_age_ms + elapsed <= 5000;
}

export function displaySignal(candidate, serverNow) {
  if (candidate.status === "TRIGGERED" && (!Number.isFinite(candidate.entry_at_ms) ||
      !Number.isFinite(serverNow) || serverNow - candidate.entry_at_ms >= 4000 || serverNow < candidate.entry_at_ms))
    return {...candidate, status: "EXPANSION", stage: "EXPANSION", trigger_ready: false};
  if (candidate.status === "ARMED" && (!Number.isFinite(candidate.armed_at_ms) ||
      !Number.isFinite(serverNow) || serverNow - candidate.armed_at_ms > 12000 || serverNow < candidate.armed_at_ms))
    return {...candidate, status: "MISSED", stage: "EXPANSION", trigger_ready: false};
  return candidate;
}

export function groupActiveAlerts(alerts) {
  const groups = new Map();
  const ordered = [...alerts].filter(a => a.status === "ARMED" || a.status === "TRIGGERED")
    .sort((a,b) => Number(b.status === "TRIGGERED") - Number(a.status === "TRIGGERED") || b.score - a.score);
  for (const alert of ordered) {
    const key = alert.underlying + ":" + alert.direction;
    const group = groups.get(key);
    if (!group) groups.set(key, {key, primary: alert, members: [alert]});
    else if (!group.members.some(a => a.signal_id === alert.signal_id)) group.members.push(alert);
  }
  return [...groups.values()];
}
