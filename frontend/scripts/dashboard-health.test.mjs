import test from "node:test";
import assert from "node:assert/strict";
import { quoteHealth, groupHealth, sampleAge, expired, socketHealth, validNumber } from "../lib/dashboard-health.ts";
test("closed/weekend: old quotes are explicitly historical, never live", () => {
  assert.equal(quoteHealth("CLOSED", 188000, true), "LAST KNOWN • MARKET CLOSED");
  assert.equal(quoteHealth("CLOSED", null, false), "CLOSED • NO DATA");
});
test("market open: freshness, exact boundary, no ticks, invalid timestamps", () => {
  assert.equal(quoteHealth("OPEN", 5, true), "LIVE");
  assert.equal(quoteHealth("OPEN", 5.01, true), "STALE");
  assert.equal(quoteHealth("OPEN", null, true), "AGE UNKNOWN");
  assert.equal(quoteHealth("OPEN", null, false), "WAITING FOR TICK");
  assert.equal(quoteHealth("UNKNOWN", 1, true), "SESSION UNKNOWN");
  for (const invalid of [null, undefined, -1, Infinity, NaN, "0"]) assert.equal(validNumber(invalid), null);
});
test("coverage is measured against configured universe, not observed subset", () => {
  assert.equal(groupHealth("OPEN", 10, 10, 26, 1, 5), "PARTIAL COVERAGE");
  assert.equal(groupHealth("OPEN", 26, 26, 26, 1, 5), "LIVE");
  assert.equal(groupHealth("OPEN", 26, 0, 26, 20, 5), "STALE");
  assert.equal(groupHealth("OPEN", 26, null, 26, 1, 5), "COVERAGE UNKNOWN");
});
test("sample expiry and future clock are fail closed", () => {
  assert.equal(sampleAge(1000, 2000), null);
  assert.equal(expired(null, 25), true);
  assert.equal(expired(sampleAge(27000, 1000), 25), true);
});
test("transport faults cannot report connected", () => {
  assert.equal(socketHealth({connected:true, heartbeat_state:"PONG_FRAME_OBSERVED"}), "CONNECTED");
  for (const fault of [{heartbeat_state:"PING_TIMEOUT"}, {transport_thread_alive:false}, {subscription_response_state:"REJECTED"}, {subscription_rejection_count:1}, {transport_close_timed_out:true}]) assert.equal(socketHealth({connected:true,...fault}), "DEGRADED");
  assert.equal(socketHealth({connected:true, stopping:true}), "STOPPING");
  assert.equal(socketHealth({connecting:true}), "CONNECTING");
  assert.equal(socketHealth({connected:false}), "DISCONNECTED");
  assert.equal(socketHealth(null), "MISSING");
});
