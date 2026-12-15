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

// A calculated snapshot stays visible irrespective of tick age. Transport
// health and market status are shown separately; no browser-side expiry.
export function hasCalculatedIndex(index) {
  return index?.status === "LIVE" && Array.isArray(index.candidates);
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
