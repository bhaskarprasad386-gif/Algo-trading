import test from "node:test";
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import ts from "typescript";
const url=new URL("../app/strategies/short-covering-long-unwinding/model.ts",import.meta.url);
const source=await readFile(url,"utf8");
const {outputText}=ts.transpileModule(source,{compilerOptions:{module:ts.ModuleKind.ES2022,target:ts.ScriptTarget.ES2022}});
const {validFrame,presentation,recentEvents,phaseView,meter,stamp,age,human,regimes}=await import("data:text/javascript;base64,"+Buffer.from(outputText).toString("base64"));
const empty=(underlying)=>({underlying,status:"NO_DATA",signal_state:"IDLE",regimes:Object.fromEntries(regimes.map(([k])=>[k,{score:null,status:"UNAVAILABLE"}])),recent_alerts:[]});
const frame=()=>({source:"SHARED_INDEX_RUNNER",scanner_only:true,order_routing_enabled:false,owns_broker_websocket:false,time_freshness_gate:false,scanner_active:true,market_open:true,served_at_ms:1,runner_status:"AUTO ON",symbols:[empty("NIFTY"),empty("BANKNIFTY")]});
const event=(ordinal,source_ns)=>({ordinal,state:"PRE_IMPULSE",direction:"BULLISH",source_ns,price:26000,score:60});
test("worker wire invariants and unavailable state",()=>{
  const f=frame();assert.equal(validFrame(f),true);
  for(const [k,v] of Object.entries({source:"OTHER",scanner_only:false,order_routing_enabled:true,owns_broker_websocket:true,time_freshness_gate:true,served_at_ms:NaN,runner_status:7}))assert.equal(validFrame({...f,[k]:v}),false,k);
  assert.equal(validFrame({...f,symbols:[f.symbols[0],f.symbols[0]]}),false);
  assert.equal(validFrame({...f,symbols:[f.symbols[0]]}),false);
});
test("age remains diagnostic even for deliberately delayed observations",()=>{
  const f=frame();f.worker_age_ms=9999999999;f.source_age_ms=9999999999;const row=f.symbols[0];row.status="CALCULATED";row.features={price:26000};row.last_tick_age_ms=9999999999;
  assert.equal(validFrame(f),true);assert.equal(presentation(f,"connected",row).current,true);
});
test("closed, disconnected, partial, unknown and unavailable states never claim current live signal",()=>{
  const f=frame(),row={...f.symbols[0],status:"CALCULATED",features:{price:26000}};
  assert.equal(presentation({...f,market_open:false},"connected",row).label,"NO LIVE TICKS");
  assert.equal(presentation({...f,calendar_status:"UNVERIFIED_YEAR"},"connected",row).current,false);
  assert.equal(presentation(f,"disconnected",row).snapshot,"LAST RECEIVED SNAPSHOT");
  assert.equal(presentation(f,"connecting",row).current,false);
  assert.equal(presentation(f,"paused",row).current,false);
  assert.equal(presentation({...f,scanner_active:false},"connected",row).current,false);
  assert.equal(presentation({...f,runner_status:"UNAVAILABLE"},"connected",row).current,false);
  assert.equal(presentation(f,"connected",{...row,features:null}).current,false);
  assert.equal(presentation(f,"connected",f.symbols[0]).snapshot,"NO CALCULATED DATA");
  assert.equal(presentation({...f,runner_status:"PARTIAL_FRAME"},"connected",row).current,true);
  assert.equal(presentation(null,"waiting").snapshot,"AWAITING SNAPSHOT");
});
test("malformed nested render data and oversized arrays fail safely",()=>{
  for(const bad of [{regimes:{}},{entry_quality:{bullish:{arm_ready:true,trigger_ready:false,arm_reasons:"oops",trigger_reasons:[]}}},{session_context:{hvn:{length:1}}},{options_context:{expiry:{}}},{futures_expiry:{}},{session_date:{}},{bullish_evidence:{groups:[]}}, {lanes:{future:null}}, {recent_alerts:[{ordinal:1}]},{recent_alerts:Array(25).fill(event(1,100))}]){
    const f=frame();Object.assign(f.symbols[0],bad);assert.equal(validFrame(f),false,JSON.stringify(bad));
  }
});
test("optional evidence absent or partial is accepted",()=>{
  const f=frame();Object.assign(f.symbols[0],{session_context:{status:"SESSION_CALCULATION_ERROR",faults:1},options_context:null,entry_quality:{bullish:null},bullish_evidence:{groups:{flow:null,liquidity:0.5}}});
  assert.equal(validFrame(f),true);
});
test("event list preserves both symbols and source order, with explicit filter",()=>{
  const f=frame();f.symbols[0].recent_alerts=[event(1,100),event(2,150)];f.symbols[1].recent_alerts=[event(1,200)];
  assert.deepEqual(recentEvents(f).map(x=>[x.underlying,x.event.ordinal]),[["BANKNIFTY",1],["NIFTY",2],["NIFTY",1]]);
  assert.equal(recentEvents(f,"NIFTY").length,2);assert.equal(recentEvents(null).length,0);
});
test("lifecycle keeps terminal states separate and pre-impulse is not triggered",()=>{
  assert.equal(phaseView("PRE_IMPULSE").steps[1].active,true);assert.equal(phaseView("PRE_IMPULSE").steps[2].active,false);
  assert.equal(phaseView("TRIGGERED").steps[2].active,true);assert.equal(phaseView("ACTIVE").steps[3].active,true);
  for(const state of ["MISSED","INVALIDATED","CONFLICT","EXHAUSTION"])assert.equal(phaseView(state).terminal,true);
  assert.equal(phaseView("IDLE").steps.some(x=>x.active),false);
});
test("display formatting handles missing, malformed, zero and extreme values",()=>{
  assert.equal(meter(null),0);assert.equal(meter(105),100);assert.equal(meter(-4),0);assert.equal(stamp(1e99),"—");assert.equal(age(0),"0 s");assert.equal(human({}),"—");
});
test("single read-only socket, latest display frame and visibility lifecycle; inactive tabs are unmounted",async()=>{
  const hook=await readFile(new URL("../app/strategies/short-covering-long-unwinding/use-positioning.ts",import.meta.url),"utf8");
  const page=await readFile(new URL("../app/strategies/short-covering-long-unwinding/page.tsx",import.meta.url),"utf8");
  assert.equal((hook.match(/new WebSocket\(/g)||[]).length,1);assert.match(hook,/\/api\/v1\/scanner\/positioning\/live\/ws/);assert.doesNotMatch(hook,/\bfetch\(/);
  assert.match(hook,/requestAnimationFrame/);assert.match(hook,/cancelAnimationFrame/);assert.match(hook,/visibilitychange/);
  assert.match(page,/view==="overview"\?<Overview/);assert.match(page,/open&&<div/);assert.match(page,/aria-pressed=\{active\}/);
  assert.match(page,/ORDERS OFF/);assert.match(page,/NO AGE FILTER/);
});

test("React renders each bounded view with missing and calculated data",async()=>{
  const {createRequire}=await import("node:module");
  const {createElement}=await import("react");
  const {renderToStaticMarkup}=await import("react-dom/server");
  const require=createRequire(import.meta.url),mod={exports:{}},model={exports:{}};
  const compile=(text,jsx=false)=>ts.transpileModule(text,{compilerOptions:{module:ts.ModuleKind.CommonJS,target:ts.ScriptTarget.ES2022,jsx:jsx?ts.JsxEmit.ReactJSX:undefined}}).outputText;
  new Function("require","exports","module",compile(source))(require,model.exports,model);
  const pagePath=new URL("../app/strategies/short-covering-long-unwinding/page.tsx",import.meta.url);
  const pageSource=await readFile(pagePath,"utf8");
  const fixture=process.env.POSITIONING_WORKER_FIXTURE?JSON.parse(await readFile(process.env.POSITIONING_WORKER_FIXTURE,"utf8")):null;
  if(fixture)assert.equal(validFrame(fixture),true,"real worker-format fixture");
  const f=fixture??frame();
  const row=f.symbols[0];
  if(!fixture){row.status="CALCULATED";row.signal_state="PRE_IMPULSE";row.signal_direction=1;row.features={price:26000,spot_price:25980};row.recent_alerts=[event(1,100)];}
  const fakeHook=()=>({data:f,error:null,connection:"connected",refresh(){}});
  new Function("require","exports","module",compile(pageSource+"\nexport {Overview, FlowView, LiquidityView, EventsView, DiagnosticsView};",true))(
    name=>name==="./model"?model.exports:name==="./use-positioning"?{usePositioning:fakeHook}:require(name),mod.exports,mod);
  const C=mod.exports,overview=renderToStaticMarkup(createElement(C.default));
  assert.match(overview,/Short Covering &amp; Long Unwinding/);assert.match(overview,/NO AGE FILTER/);assert.match(overview,/Short covering/);
  assert.doesNotMatch(overview,/Session liquidity map|Options confirmation|Telegram delivery|Runtime &amp; resource diagnostics/);
  for(const [name,headline] of [["Overview","Four-regime positioning"],["FlowView","Options confirmation"],["LiquidityView","Session liquidity map"],["EventsView","Recent event transitions"],["DiagnosticsView","Arrival integrity"]]){
    for(const props of [{row:undefined,data:null,selected:"NIFTY",current:false},{row,data:f,selected:"NIFTY",current:true}]){
      const markup=renderToStaticMarkup(createElement(C[name],props));assert.ok(markup.includes(headline),name);
      assert.doesNotMatch(markup,/NaN|\[object Object\]|undefined/);
    }
  }
});
