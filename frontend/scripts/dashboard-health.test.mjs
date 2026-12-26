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

import { dashboardSampleTime, acceptDashboardSample, canApplyRecovery, commonSocketStatus } from "../lib/dashboard-health.ts";
const now = Date.parse("2026-12-07T09:15:00+05:30");
const operations = {schema_version:1, checked_at: new Date(now - 100).toISOString(), overview:{market_session:"OPEN",indices:[]}, runtime_feed:{}, shared_runner:{enabled:true}, iv_runner:{health:{status:"RUNNING"}}};
test("heartbeat-only, malformed, future and expired data cannot refresh operations", () => {
  assert.equal(dashboardSampleTime(operations, now), now-100);
  assert.equal(dashboardSampleTime({...operations, checked_at:new Date(now+5000).toISOString()}, now), now+5000);
  for (const invalid of [undefined, {}, {...operations,schema_version:2}, {...operations,status:"UNAVAILABLE"}, {...operations, checked_at:new Date(now+5001).toISOString()}, {...operations, checked_at:new Date(now-6001).toISOString()}]) assert.equal(dashboardSampleTime(invalid, now), null);
});
test("cached duplicates and out-of-order recovery cannot rewind dashboard", () => {
  assert.equal(acceptDashboardSample(now,now),false);
  assert.equal(acceptDashboardSample(now-1,now),false);
  assert.equal(acceptDashboardSample(now+1,now),true);
  assert.equal(canApplyRecovery(1,2,false),false);
  assert.equal(canApplyRecovery(2,2,true),false);
  assert.equal(canApplyRecovery(2,2,false),true);
});
test("aggregate socket health accounts for assignments, missing groups and session occupancy", () => {
  const healthy = {active_instruments:52, required_socket_group_count:3, socket_groups:3, required_socket_groups:["3:0","3:1","3:2"], connected_groups:["3:0","3:1","3:2"], routing_assignments_current:true, max_socket_sessions:3, broker_session_accounting:{occupied_upper_bound:3}, socket_health_by_group:Object.fromEntries(["3:0","3:1","3:2"].map(g=>[g,{connected:true}])), missing_socket_groups:[],disconnected_groups:[],failure_recovery_groups:[],transport_close_timed_out_groups:[]};
  assert.equal(commonSocketStatus(healthy),"CONNECTED");
  for (const fault of [{routing_assignments_current:false},{broker_session_accounting:{occupied_upper_bound:4}},{missing_socket_groups:["3:2"]},{failure_recovery_groups:["3:1"]},{socket_health_by_group:{}},{connected_groups:["3:0","3:1"]}]) assert.equal(commonSocketStatus({...healthy,...fault}),"DEGRADED");
  assert.equal(commonSocketStatus({...healthy,connected_groups:[]}),"DISCONNECTED");
  assert.equal(commonSocketStatus({...healthy,required_socket_group_count:null}),"UNKNOWN");
});


import { socketDeliveryHealth } from "../lib/dashboard-health.ts";
test("socket connection does not imply current generation callback delivery", () => {
  const active = {generation:2,raw_frame_age_seconds:1,routed_frame_age_seconds:2,callback_delivery_age_seconds:3};
  assert.equal(socketDeliveryHealth("OPEN",active,0),"CALLBACK DELIVERY ACTIVE");
  assert.equal(socketDeliveryHealth("OPEN",{...active,callback_delivery_age_seconds:20000},0),"ROUTED • NO DELIVERY");
  assert.equal(socketDeliveryHealth("OPEN",{...active,routed_frame_age_seconds:null,callback_delivery_age_seconds:null},0),"RAW ONLY • NO ROUTING");
  assert.equal(socketDeliveryHealth("OPEN",{generation:3,raw_frame_age_seconds:null},0),"WAITING FOR FIRST FRAME");
  assert.equal(socketDeliveryHealth("OPEN",active,30),"RAW FRAME SILENCE");
  assert.equal(socketDeliveryHealth("CLOSED",active,1),"MARKET CLOSED • IDLE");
  assert.equal(socketDeliveryHealth("UNKNOWN",active,0),"DELIVERY UNKNOWN");
  assert.equal(socketDeliveryHealth("OPEN",null,0),"DELIVERY UNKNOWN");
});
