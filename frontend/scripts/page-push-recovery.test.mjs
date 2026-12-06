import test from "node:test";
import assert from "node:assert/strict";
import { isCurrentRecoveryResponse, isCurrentPagePushRequest, mergeUniqueAlerts, freshEarlyEntryAlerts, shouldAllowBoxSpreadEdgeTimingRestRefresh, runtimeSpotPrice } from "../lib/page-push-recovery.mjs";

test("REST recovery response applies only while its request remains current", () => {
  assert.equal(isCurrentRecoveryResponse({active:true,requestSequence:8,latestSequence:8,responseValid:true}),true);
  assert.equal(isCurrentRecoveryResponse({active:true,requestSequence:7,latestSequence:8,responseValid:true}),false);
  assert.equal(isCurrentRecoveryResponse({active:false,requestSequence:8,latestSequence:8,responseValid:true}),false);
  assert.equal(isCurrentRecoveryResponse({active:true,requestSequence:8,latestSequence:8,responseValid:false}),false);
  assert.equal(isCurrentRecoveryResponse({active:true,requestSequence:-1,latestSequence:-1,responseValid:true}),false);
  assert.equal(isCurrentRecoveryResponse({active:true,requestSequence:8,latestSequence:-1,responseValid:true}),false);
  assert.equal(isCurrentRecoveryResponse({active:true,requestSequence:8,latestSequence:8.5,responseValid:true}),false);
  assert.equal(isCurrentRecoveryResponse({active:true,requestSequence:Number.MAX_SAFE_INTEGER + 1,latestSequence:Number.MAX_SAFE_INTEGER + 1,responseValid:true}),false);
});

test("alert merge replaces duplicate IDs, sorts and bounds rows", () => {
  const current=[{id:1,observed_at_ns:10,state:"EARLY_ENTRY"},{id:2,observed_at_ns:20,state:"WATCH"}];
  const incoming=[{id:1,observed_at_ns:30,state:"INVALIDATED"},{id:3,observed_at_ns:15,state:"EARLY_ENTRY"}];
  const rows=mergeUniqueAlerts(current,incoming,(a,b)=>b.observed_at_ns-a.observed_at_ns,2);
  assert.deepEqual(rows.map(row=>row.id),[1,2]);
  assert.equal(rows[0].state,"INVALIDATED");
  assert.equal(rows[0].observed_at_ns,30);
});

test("fresh early-entry detection respects seen IDs and state", () => {
  const seen=new Set([5]);
  const rows=[{id:5,state:"EARLY_ENTRY"},{id:6,state:"WATCH"},{id:7,state:"EARLY_ENTRY"}];
  assert.deepEqual(freshEarlyEntryAlerts(rows,seen),[rows[2]]);
  assert.deepEqual([...seen],[5]);
});


test("PagePush invalidates in-flight REST recovery across superseding request sequences", () => {
  assert.equal(isCurrentPagePushRequest({active:true,requestSequence:3,latestSequence:3}),true);
  assert.equal(isCurrentPagePushRequest({active:true,requestSequence:2,latestSequence:3}),false);
  assert.equal(isCurrentPagePushRequest({active:false,requestSequence:3,latestSequence:3}),false);
  assert.equal(isCurrentPagePushRequest({active:true,requestSequence:-1,latestSequence:-1}),false);
  assert.equal(isCurrentPagePushRequest({active:true,requestSequence:1.2,latestSequence:1.2}),false);
  assert.equal(isCurrentPagePushRequest({active:true,requestSequence:Number.MAX_SAFE_INTEGER+1,latestSequence:Number.MAX_SAFE_INTEGER+1}),false);
});


test("manual Box Spread edge timing refresh is blocked while PagePush is live", () => {
  assert.equal(shouldAllowBoxSpreadEdgeTimingRestRefresh("LIVE"), false);
  assert.equal(shouldAllowBoxSpreadEdgeTimingRestRefresh("LIVE", true), true);
  assert.equal(shouldAllowBoxSpreadEdgeTimingRestRefresh("CONNECTING"), true);
  assert.equal(shouldAllowBoxSpreadEdgeTimingRestRefresh("RECONNECTING"), true);
  assert.equal(shouldAllowBoxSpreadEdgeTimingRestRefresh("DISCONNECTED"), true);
});


test("IV PagePush spot extraction reads each index from its nested spot map", () => {
  const runtime = { spot_feed: { spot: {
    NIFTY: { price: 26125.4 },
    BANKNIFTY: { price: 59875.2 },
  } } };
  assert.equal(runtimeSpotPrice(runtime, "NIFTY"), 26125.4);
  assert.equal(runtimeSpotPrice(runtime, "BANKNIFTY"), 59875.2);
  assert.equal(runtimeSpotPrice({ spot_feed: { spot: {} } }, "NIFTY"), null);
  assert.equal(runtimeSpotPrice(runtime, "FINNIFTY"), null);
  assert.equal(runtimeSpotPrice({ spot_feed: { spot: { NIFTY: { price: "26125" } } } }, "NIFTY"), null);
});


import { validEarlyImpulsePage, isFreshEarlyImpulsePage, acceptEarlyImpulsePage, canShowEarlyImpulseLive } from "../lib/early-impulse-page-state.mjs";
const early = (at, active = true) => ({
  schema: "early-impulse-page-v1", generated_at_ms: at,
  status: { strategy: "EARLY_IMPULSE_PRO", scanner_active: active, feed_connected: active, order_routing_enabled: false },
  history: { signals: [], order_routing_enabled: false },
});

test("early impulse rejects malformed, wrong-channel and stale journal snapshots", () => {
  assert.equal(validEarlyImpulsePage(early(10000)), true);
  assert.equal(validEarlyImpulsePage({ ...early(10000), schema: "iv" }), false);
  assert.equal(validEarlyImpulsePage({ ...early(10000), history: {} }), false);
  assert.equal(isFreshEarlyImpulsePage(early(10000), 14000), true);
  assert.equal(isFreshEarlyImpulsePage(early(10000), 14001), false);
  assert.equal(isFreshEarlyImpulsePage(early(10000), 6999), false);
  assert.equal(isFreshEarlyImpulsePage(early(10000, false), 22000), true);
  assert.equal(isFreshEarlyImpulsePage(early(10000, false), 22001), false);
});

test("early impulse does not rewind authoritative push with stale REST or vice versa", () => {
  const model = { value: early(10000), source: "push" };
  assert.equal(acceptEarlyImpulsePage(model, early(9999), "rest", 10001), false);
  assert.equal(acceptEarlyImpulsePage(model, early(10000), "rest", 10001), false);
  assert.equal(acceptEarlyImpulsePage(model, early(10001), "rest", 10001), true);
  const rest = { value: early(10001), source: "rest" };
  assert.equal(acceptEarlyImpulsePage(rest, early(9999), "push", 10001), false);
  assert.equal(acceptEarlyImpulsePage(rest, early(10001), "push", 10001), true);
  assert.equal(acceptEarlyImpulsePage(rest, early(10001), "rest", 20001), false);
});

test("early impulse disconnect immediately retires pushed live state; REST may recover it", () => {
  const push = { value: early(10000), source: "push" };
  assert.equal(canShowEarlyImpulseLive(push, "LIVE", 10001), true);
  assert.equal(canShowEarlyImpulseLive(push, "RECONNECTING", 10001), false);
  assert.equal(canShowEarlyImpulseLive(push, "LIVE", 14001), false);
  const rest = { value: early(10000), source: "rest" };
  assert.equal(canShowEarlyImpulseLive(rest, "RECONNECTING", 10001), true);
  assert.equal(canShowEarlyImpulseLive(rest, "LIVE", 14001), false);
});
