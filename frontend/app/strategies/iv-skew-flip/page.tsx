"use client";

import { memo, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { Activity, RefreshCw, Wifi, WifiOff } from "lucide-react";
import { appConfig } from "@/lib/config";
import { usePagePush } from "@/components/page-push-provider";
import { isCurrentRecoveryResponse, isCurrentPagePushRequest, mergeUniqueAlerts, freshEarlyEntryAlerts, isActiveIvEntryAlert } from "@/lib/page-push-recovery.mjs";

type Row = Record<string, unknown>;
type EarlyAlert = { id: number; underlying?: string; observed_at_ns_text?: string; strategy: string; expiry: string; strike: number; direction: string; option_type: string; state: string; observed_at_ns: number; spot: number; premium?: number | null; iv_change_points?: number | null; volume_ratio?: number | null; reason?: string; delivery_status?: string; metadata?: Row };
type Chain = { symbol?: string; expiry_type?: string; option_feed?: Row; sampler?: Row; universe_tokens?: number; expiry_selection?: Row; error?: string | null; signals?: Row };
type Runtime = {
  status?: string;
  health?: { status?: string; reason?: string; worker_alive?: boolean; shared_runner_ready?: boolean; last_refresh_age_ms?: number | null; degraded?: boolean };
  market_data_connection?: { runner?: Row };
  refresh_seconds?: number;
  signal_evaluation_seconds?: number;
  spot_feed?: Row;
  option_chains?: Record<string, Chain>;
  signals?: Record<string, Row>;
  early_move?: Record<string, Row>;
  equity_pressure?: Row;
  equity_pressure_by_underlying?: Record<string, Row>;
  index_future_feed?: Row;
  spot_future_basis?: Record<string, Row>;
  telegram_configured?: boolean;
  telegram_configuration?: { enabled?: boolean; configured?: boolean; bot_token_present?: boolean; chat_id_present?: boolean; chat_id_source?: string | null; missing?: string[] };
  telegram_delivery?: Row;
  scanner_name?: string;
  session_live_notice?: Row;
  broker_iv?: Row;
  iv_source_policy?: Row;
  model_iv?: Row;
  early_entry_alerts?: { alerts?: EarlyAlert[]; [key: string]: unknown };
  early_entry_alerts_by_underlying?: Record<string, Row>;
};
const n = (v: unknown) => typeof v === "number" && Number.isFinite(v) ? v : null;
const fmt = (v: unknown, digits = 2) => n(v) === null ? "—" : (v as number).toLocaleString("en-IN", { maximumFractionDigits: digits });
const delta = (v: unknown, suffix = "", digits = 2) => n(v) === null ? "—" : `${Number(v) > 0 ? "+" : ""}${fmt(v, digits)}${suffix}`;
const age = (v: unknown) => {
  const ms=n(v); if(ms===null||ms<0)return "—";
  if(ms<1000)return `${Math.round(ms)} ms`;
  if(ms<60000)return `${(ms/1000).toFixed(1)} s`;
  if(ms<3600000)return `${Math.floor(ms/60000)}m ${Math.floor(ms/1000)%60}s`;
  return `${Math.floor(ms/3600000)}h ${Math.floor(ms/60000)%60}m`;
};
const timedFetch: typeof fetch = (input, init) => fetch(input,{...init,signal:init?.signal??AbortSignal.timeout(12000)});
// Source clocks remain independent of the browser publication clock.
const sourceAge=(stamp:unknown,now:number)=>{const ns=n(stamp);return ns!==null&&ns>0&&ns/1e6<=now?now-ns/1e6:null;};
const sourceFresh=(stamp:unknown,now:number,max:number)=>{const ms=sourceAge(stamp,now);return ms!==null&&ms<=max;};
const validSample=(at:number,now:number,watermark:number)=>at>watermark&&at>0&&at<=now+5000&&now-at<12000;
const runtimeFresh=(runtime:Runtime|null,at:number,now:number,marketOpen:boolean|null)=>marketOpen===true&&runtime?.status==="RUNNING"&&runtime.health?.worker_alive===true&&runtime.health.shared_runner_ready===true&&n(runtime.health.last_refresh_age_ms)!==null&&Number(runtime.health.last_refresh_age_ms)+Math.max(0,now-at)<=Math.max(15000,(n(runtime.refresh_seconds)??3)*4000)&&now-at<=5000;
const staleRow=(row:Row):Row=>Object.fromEntries(Object.entries({...row,fresh:false,iv_live:false,oi_live:false,iv_status:row.iv!=null?"LAST":"BROKER_IV_WAITING",oi_status:row.oi!=null?"LAST":"MISSING"}).map(([key,value])=>[key,key.includes("change")?null:value]));
function clockedRow(row:Row,allowed:boolean,now:number,quote=false):Row {
  const stamp=quote?row.timestamp_ns:row.source_timestamp_ns;
  const quoteFresh=allowed&&(!quote||row.fresh===true)&&sourceFresh(stamp,now,5000);
  const ivLive=allowed&&row.iv_source==="ANGEL_ONE"&&n(row.iv)!==null&&row.iv_live===true&&sourceFresh(row.iv_timestamp_ns,now,90000);
  const oiLive=allowed&&row.oi_live===true&&n(row.oi)!==null&&sourceFresh(row.oi_timestamp_ns,now,300000);
  const next:Row={...row,fresh:quoteFresh,quote_status:quoteFresh?"LIVE":"LAST_KNOWN",source_age_ms:sourceAge(stamp,now),age_ms:sourceAge(stamp,now),iv_live:ivLive,oi_live:oiLive,iv_status:ivLive?"LIVE":row.iv!=null?"LAST":"BROKER_IV_WAITING",oi_status:oiLive?"LIVE":row.oi!=null?"LAST":"MISSING",iv_age_ms:sourceAge(row.iv_timestamp_ns,now),oi_age_ms:sourceAge(row.oi_timestamp_ns,now)};
  for(const key of Object.keys(next))if(key.includes("change")&&!(key.startsWith("iv_")?ivLive:key.startsWith("oi_")?oiLive:quoteFresh))next[key]=null;
  return next;
}
function mergeChain(chain:Chain,history:Row|null,liveAllowed:boolean,now:number,symbol:string):Chain {
  const originalFeed=chain.option_feed??{}, originalSampler=chain.sampler??{};
  const expiry=String(chain.expiry_selection?.selected_expiry??originalFeed.expiry??"");
  const matches=Boolean(expiry&&originalFeed.expiry===expiry);
  const feed:Row=matches?originalFeed:{},sampler:Row=matches?originalSampler:{};
  const live=Array.isArray(sampler.live_metrics)?sampler.live_metrics as Row[]:[];
  const quotes=Array.isArray(feed.quotes)?feed.quotes as Row[]:[];
  const identity=(row:Row)=>row.token&&row.expiry===expiry&&row.underlying===symbol;
  const tokens=new Set((Array.isArray(feed.tokens)?feed.tokens:[...live,...quotes].filter(identity).map(row=>row.token)).map(String).filter(Boolean));
  const saved=expiry&&history?.expiry===expiry&&Array.isArray(history.metrics)?history.metrics as Row[]:[];
  const strikes=Array.isArray(feed.strikes)?feed.strikes:[];
  const expected=symbol==="NIFTY"?26:22;
  const currentUniverse=matches&&Array.isArray(feed.tokens)&&tokens.size===expected;
  const byToken=new Map<string,Row>();
  for(const row of saved)if(identity(row)&&(!strikes.length||strikes.includes(row.strike))&&(!tokens.size||tokens.has(String(row.token))))byToken.set(String(row.token),clockedRow(staleRow(row),false,now));
  for(const row of live)if(identity(row)&&(!tokens.size||tokens.has(String(row.token)))){
    const prior=byToken.get(String(row.token));
    let next=clockedRow(row,liveAllowed&&currentUniverse,now);
    if(prior?.iv_source==="ANGEL_ONE"&&n(prior.iv)!==null&&!(next.iv_source==="ANGEL_ONE"&&n(next.iv)!==null)){
      next={...next,iv:prior.iv,iv_source:"ANGEL_ONE",iv_timestamp_ns:prior.iv_timestamp_ns,iv_live:false,iv_status:"LAST",iv_change_since_prev:null,iv_interval_seconds:null};
    }
    byToken.set(String(row.token),next);
  }
  const metrics=[...byToken.values()].map(row=>row.iv_source==="ANGEL_ONE"?row:{...row,iv:null,iv_live:false,iv_status:"BROKER_IV_WAITING"});
  const acceptedQuotes=quotes.filter(row=>identity(row)&&tokens.has(String(row.token))).map(row=>clockedRow(row,liveAllowed&&currentUniverse,now,true));
  const fresh=new Set(acceptedQuotes.filter(row=>row.fresh===true).map(row=>String(row.token))).size;
  const status=fresh===expected&&tokens.size===expected?"LIVE":fresh?"PARTIAL":metrics.length||acceptedQuotes.length?"LAST_KNOWN":matches?String(feed.status??"WAITING") === "LIVE"?"WAITING":String(feed.status??"WAITING"):"WAITING";
  const sampledFresh=metrics.filter(row=>row.fresh===true).length;
  const samplerStatus=sampledFresh===expected&&status==="LIVE"?"LIVE":sampledFresh?"PARTIAL":metrics.length?"LAST_KNOWN":"WAITING";
  return {...chain,universe_tokens:expected,signals:matches?chain.signals:undefined,option_feed:{...feed,expiry:expiry||undefined,expected_contracts:expected,strikes:strikes.length?strikes:[...new Set(metrics.map(row=>row.strike))],quotes:acceptedQuotes,fresh_contracts:fresh,status},sampler:{...sampler,live_metrics:metrics,status:samplerStatus,iv_live_count:metrics.filter(row=>row.iv_live===true).length,oi_live_count:metrics.filter(row=>row.oi_live===true).length,oi_stale_count:metrics.filter(row=>row.oi_status==="LAST").length,history_persisted_count:sampler.history_persisted_count??saved.length}};
}
function clockedSpot(row:Row,allowed:boolean,now:number):Row{
  const fresh=allowed&&row.fresh===true&&sourceFresh(row.timestamp_ns,now,5000)&&sourceFresh(row.received_at_ns??row.timestamp_ns,now,5000);
  return {...row,fresh,source_age_ms:sourceAge(row.timestamp_ns,now),age_ms:sourceAge(row.received_at_ns??row.timestamp_ns,now),quote_status:fresh?"LIVE":n(row.price)!==null?"LAST_KNOWN_STALE":"WAITING"};
}
const playEarlyAlertTone = () => {
  try {
    const AudioCtor=window.AudioContext||(window as Window & {webkitAudioContext?:typeof AudioContext}).webkitAudioContext;
    if(!AudioCtor)return;
    const ctx=new AudioCtor();
    const oscillator=ctx.createOscillator();
    const gain=ctx.createGain();
    oscillator.type="sine";oscillator.frequency.value=880;
    gain.gain.setValueAtTime(0.0001,ctx.currentTime);
    gain.gain.exponentialRampToValueAtTime(0.12,ctx.currentTime+0.02);
    gain.gain.exponentialRampToValueAtTime(0.0001,ctx.currentTime+0.24);
    oscillator.connect(gain);gain.connect(ctx.destination);
    oscillator.onended=()=>{void ctx.close();};
    oscillator.start();oscillator.stop(ctx.currentTime+0.25);
  }catch{/* audio is optional and browser-controlled */}
};
const compareAlertTime = (a: EarlyAlert,b:EarlyAlert) => {
  const left=String(a.observed_at_ns_text??a.observed_at_ns);
  const right=String(b.observed_at_ns_text??b.observed_at_ns);
  if(left.length!==right.length)return right.length-left.length;
  if(left!==right)return left>right?-1:1;
  return b.id-a.id;
};
function mergeIvAlerts(current:EarlyAlert[],incoming:EarlyAlert[],max:number){
  const existing=new Map(current.map(row=>[row.id,row]));
  const terminal=new Set(["SENT","FAILED","SKIPPED","UNCERTAIN"]);
  const finished=new Set(["EXPIRED","INVALIDATED","CONFLICT"]);
  return mergeUniqueAlerts(current,incoming.map(row=>{const prior=existing.get(row.id);return prior?{...row,state:finished.has(prior.state)?prior.state:row.state,delivery_status:terminal.has(prior.delivery_status??"")&&!(prior.delivery_status==="UNCERTAIN"&&row.delivery_status==="SENT")?prior.delivery_status:row.delivery_status}:row;}),compareAlertTime,max);
}
const sampleTime = (value: unknown) => {
  const ns = n(value);
  if (ns === null || ns <= 0) return "Time unavailable";
  const date = new Date(ns / 1_000_000);
  return Number.isNaN(date.getTime()) ? "Time unavailable" : date.toLocaleString("en-IN", { timeZone: "Asia/Kolkata", hour12: true });
};
const apiError = (body: Row, fallback: string) => {
  const detail = body.detail;
  if (typeof detail === "string") return detail;
  if (detail && typeof detail === "object") {
    const info = detail as Row;
    return [typeof info.message === "string" ? info.message : "", typeof info.reason === "string" ? info.reason : ""].filter(Boolean).join(": ") || fallback;
  }
  return fallback;
};
function DeltaCell({ value, pct, suffix = "" }: { value: unknown; pct?: unknown; suffix?: string }) {
  const amount = n(value);
  if (amount === null) return <span className="theme-muted">—</span>;
  const color = amount > 0 ? "text-emerald-600" : amount < 0 ? "text-rose-600" : "theme-muted";
  return <span className={color}><span>{delta(amount, suffix, suffix === " pt" ? 4 : 2)}</span>{n(pct) !== null && <span className="block text-[10px]">{delta(pct, "%", 2)}</span>}</span>;
}
function compactIndian(value: unknown) {
  const amount = n(value);
  if (amount === null) return "—";
  const abs = Math.abs(amount);
  const sign = amount < 0 ? "-" : "";
  const raw = Math.round(abs).toLocaleString("en-IN");
  const unit = abs >= 10_000_000 ? `${sign}${(abs / 10_000_000).toFixed(2)} Cr` : abs >= 100_000 ? `${sign}${(abs / 100_000).toFixed(2)} Lakh` : null;
  return unit ? `${raw} (${unit})` : `${sign}${raw}`;
}
function StackedMetric({ value, change, pct, suffix = "", digits = 0, compact = false }: { value: unknown; change: unknown; pct?: unknown; suffix?: string; digits?: number; compact?: boolean }) {
  const amount = n(change);
  const changeColor = amount === null || amount === 0 ? "theme-muted" : amount > 0 ? "text-emerald-600" : "text-rose-600";
  return <div className="font-semibold">{compact ? compactIndian(value) : n(value) === null ? "—" : fmt(value, digits)}<div className={`mt-0.5 text-[10px] font-normal ${compact ? changeColor : ""}`}>{compact ? <>{amount === null ? "—" : `${amount > 0 ? "+" : ""}${compactIndian(amount)}`}{n(pct) !== null && <span className="block">{delta(pct, "%", 2)}</span>}</> : <DeltaCell value={change} pct={pct} suffix={suffix}/>}</div></div>;
}
function Metric({ label, value, sub }: { label: string; value: string; sub?: string }) {
  return <div className="rounded-xl border-2 border-slate-300 dark:border-slate-600 theme-surface p-3 min-w-0 shadow-sm"><div className="text-[11px] uppercase tracking-wide theme-muted">{label}</div><div className="mt-1 text-lg font-bold theme-text break-words tabular-nums leading-tight text-base sm:text-lg">{value}</div>{sub && <div className="mt-1 text-[11px] theme-muted">{sub}</div>}</div>;
}
function SignalSummary({ title, chain, spot, liveAllowed }: { title: string; chain: Chain; spot: Row; liveAllowed: boolean }) {
  const feed = chain.option_feed ?? {};
  const sampler = chain.sampler ?? {};
  const metrics = (Array.isArray(sampler.live_metrics) ? sampler.live_metrics as Row[] : [])
    .filter(item => item.iv_source === "ANGEL_ONE" && n(item.iv) !== null && n(item.iv_timestamp_ns)!==null && Number(item.iv_timestamp_ns)>0);
  const spotPrice = n(spot.price);
  const strikes = Array.isArray(feed.strikes) ? feed.strikes.map(n).filter((x): x is number => x !== null) : [];
  const atm = spotPrice !== null && strikes.length ? strikes.reduce((best,x)=>Math.abs(x-spotPrice)<Math.abs(best-spotPrice)||(Math.abs(x-spotPrice)===Math.abs(best-spotPrice)&&x>best)?x:best) : null;
  const atmCe=metrics.filter(row=>row.strike===atm&&row.option_type==="CE");
  const atmPe=metrics.filter(row=>row.strike===atm&&row.option_type==="PE");
  const atmPair=atmCe.length===1&&atmPe.length===1?[atmCe[0],atmPe[0]]:[];
  const atmIv=atmPair.length?(Number(atmPair[0].iv)+Number(atmPair[1].iv))/2:null;
  const brokerIvStatus=atmPair.length?atmPair.every(row=>row.iv_live===true)?"BROKER IV • LIVE":"BROKER IV • LAST":"WAITING FOR ATM CE / PE IV";
  // Backend is authoritative for the strategy (including partial valid pairs).
  // The browser must not impose a second, unrelated quote-age eligibility gate.
  const signals = liveAllowed&&!chain.error&&chain.signals&&typeof chain.signals==="object"?chain.signals:{};
  const strategies=Array.isArray(signals.strategies)?signals.strategies as Row[]:[];
  const strategy=(name:string)=>strategies.find(row=>row.strategy===name);
  const status=(name:string)=>String(strategy(name)?.status??"WAITING");
  const skew=status("IV_SKEW")==="WAITING"?null:n(strategy("IV_SKEW")?.value);
  return <div className="grid grid-cols-2 gap-2 sm:grid-cols-3 xl:grid-cols-6">
    <Metric label={`${title} Spot`} value={fmt(spotPrice)} sub={`${spot.last_trade_time ? new Date(String(spot.last_trade_time)).toLocaleString("en-IN",{timeZone:"Asia/Kolkata",hour12:true}) : "Time unavailable"} • ${spot.fresh === true ? "LIVE" : spot.quote_status === "LAST_KNOWN_STALE" ? `LAST KNOWN • ${age(spot.age_ms)} old` : "WAITING"}`} />
    <Metric label="ATM Strike" value={fmt(atm, 0)} />
    <Metric label="ATM IV" value={atmIv === null ? "—" : `${fmt(atmIv, 2)}%`} sub={brokerIvStatus} />
    <Metric label="IV Skew (CE−PE)" value={skew === null ? "—" : `${skew > 0 ? "+" : ""}${fmt(skew, 2)} pt`} sub={status("IV_SKEW")} />
    <Metric label="IV Flip" value={status("IV_FLIP")} />
    <Metric label="Gamma Blast" value={status("GAMMA_BLAST")} sub={String(feed.status ?? "WAITING")} />
  </div>;
}
const ModelIVPanel=memo(function ModelIVPanel({lane,liveAllowed,now}:{lane:Row;liveAllowed:boolean;now:number}) {
  const chains=lane.chains&&typeof lane.chains==="object"?lane.chains as Record<string,Row>:{};
  const configured=lane.configured===true;
  const ready=liveAllowed&&lane.status==="RUNNING";
  const status=String(lane.status??"NOT_AVAILABLE");
  return <section aria-label="Independent live Model IV" className="rounded-2xl border theme-border theme-surface p-4 space-y-3">
    <div className="flex flex-wrap justify-between items-center gap-2">
      <div><h2 className="text-lg font-extrabold theme-text">Model IV — independent live analytics</h2>
        <p className="text-xs theme-muted">Black–Scholes European • shared Angel One bid/ask midpoint • ACT/365F to 15:30 IST • no broker IV substitution, alerts or orders</p></div>
      <span className="rounded-lg border theme-border px-3 py-1.5 text-xs font-bold">{!liveAllowed&&configured?"NOT LIVE / LAST KNOWN":status}</span>
    </div>
    {!configured&&<p className="text-xs theme-muted">{status==="CONFIG_REQUIRED"?"Dedicated isolated analytics service must be configured and certified before Model IV can calculate live. Native IV remains independent.":"Model IV lane is disabled or not available."}</p>}
    {(["NIFTY_WEEKLY","BANKNIFTY_MONTHLY"] as const).map(stream=>{
      const row=chains[stream]??{};
      const active=ready&&row.model_signal_ready===true&&["LIVE","PARTIAL"].includes(String(row.status));
      const metrics=Array.isArray(row.metrics)?row.metrics as Row[]:[];
      const contractCount=stream==="NIFTY_WEEKLY"?26:22;
      const skew=n(row.model_skew_points);
      const modelStatus=ready?String(row.status??"WAITING"):"LAST / WAITING";
      return <div key={stream} className="rounded-xl border theme-border p-3 space-y-2">
        <div className="flex flex-wrap justify-between gap-2 text-sm font-bold"><span>{stream==="NIFTY_WEEKLY"?"NIFTY Weekly":"BANKNIFTY Monthly"} • {String(row.expiry??"—")}</span><span>{modelStatus} • {fmt(row.valid_contracts??0,0)}/{contractCount}</span></div>
        <div className="grid grid-cols-2 md:grid-cols-4 gap-2">
          <Metric label="Model skew" value={skew===null?"—":delta(skew," pt",2)} sub={active?String(row.model_skew_direction??"NEUTRAL"):"NO CURRENT MODEL SIGNAL"}/>
          <Metric label="ATM IV difference" value={delta(row.atm_iv_difference_points," pt",2)} sub={active?String(row.model_flip_direction??"NO FLIP"):"WAITING"}/>
          <Metric label="Broker skew comparison" value={delta(row.broker_skew_points," pt",2)} sub={active?`Paired model ${delta(row.comparison_model_skew_points," pt",2)} • ${String(row.source_agreement??"UNAVAILABLE")}`:"NOT CURRENT"}/>
          <Metric label="Matched pairs" value={fmt(row.matched_pairs,0)} sub={`Common broker pairs ${fmt(row.broker_matched_pairs,0)} • spot age ${age(sourceAge(row.spot_timestamp_ns,now))}`}/>
        </div>
        {metrics.length>0&&<details className="rounded-lg border theme-border p-2">
          <summary className="cursor-pointer text-xs font-bold">Model vs broker contract IV • exact identities and source clocks</summary>
          <div className="mt-2 overflow-x-auto"><table className="w-full text-xs text-left"><thead><tr className="border-b theme-border"><th className="py-2">Strike / side</th><th>Model IV %</th><th>Broker IV %</th><th>Δ IV pt</th><th>Midpoint</th><th>Quote / Greeks clocks (IST)</th><th>Model status</th></tr></thead><tbody>{metrics.map(item=><tr key={String(item.token)} className="border-b theme-border"><td className="py-1.5 font-medium">{fmt(item.strike,0)} {String(item.option_type??"")}</td><td>{fmt(item.model_iv,3)}</td><td>{fmt(item.broker_iv,3)}</td><td>{delta(item.model_minus_broker_iv_points,"",3)}</td><td>{fmt(item.premium,2)}</td><td><div>{sampleTime(item.source_timestamp_ns)}</div><div className="theme-muted">{sampleTime(item.broker_iv_timestamp_ns)}</div></td><td>{String(item.model_status??"WAITING")}</td></tr>)}</tbody></table></div>
          <p className="mt-2 text-xs theme-muted">Rate assumption {fmt(n(row.risk_free_rate)===null?null:Number(row.risk_free_rate)*100,2)}% • dividend yield {fmt(n(row.dividend_yield)===null?null:Number(row.dividend_yield)*100,2)}% • broker comparisons only when the exact quote source matches.</p>
        </details>}
        {row.reason!=null&&<p className="text-xs theme-muted">{String(row.reason)}</p>}
      </div>;
    })}
  </section>;
});
const OptionChain=memo(function OptionChain({ title, chain, spot, strikeRadius = 6 }: { title: string; chain: Chain; spot: Row; strikeRadius?: number }) {
  const feed = chain.option_feed ?? {};
  const sampler = chain.sampler ?? {};
  const quotes = Array.isArray(feed.quotes) ? feed.quotes as Row[] : [];
  const metrics = Array.isArray(sampler.live_metrics) ? sampler.live_metrics as Row[] : [];
  const byToken = new Map(metrics.map(x => [String(x.token ?? ""), x]));
  const quoteTokens = new Set(quotes.map(q => String(q.token ?? "")).filter(Boolean));
  // Keep sampler-only rows too: a quote can disappear from the fresh feed while
  // its last valid IV is intentionally retained and must still render as LAST.
  const merged: Row[] = [
    ...quotes.map(q => {
      const metric = byToken.get(String(q.token ?? "")) ?? {};
      return { ...metric, ...q, oi:metric.oi??q.oi, oi_status:metric.oi_status??(q.oi!=null?"LAST":"MISSING"), oi_live:metric.oi_live===true, iv: metric.iv_source === "ANGEL_ONE" ? metric.iv : null, iv_source: metric.iv_source === "ANGEL_ONE" ? "ANGEL_ONE" : null, iv_live: metric.iv_live === true };
    }),
    ...metrics.filter(x => !quoteTokens.has(String(x.token ?? ""))),
  ];
  const resolvedStrikes = Array.isArray(feed.strikes) ? feed.strikes.map(n).filter((x): x is number => x !== null) : [];
  const allStrikes = (resolvedStrikes.length ? resolvedStrikes : [...new Set(merged.map(x => n(x.strike)).filter((x): x is number => x !== null))]).sort((a,b)=>a-b);
  const spotPrice = n(spot.price);
  const feedAtm = n(feed.atm_strike);
  const atmTarget = feedAtm ?? spotPrice;
  const atmIndex = allStrikes.length ? atmTarget === null ? Math.floor(allStrikes.length / 2) : allStrikes.reduce((best,x,i)=>Math.abs(x-atmTarget)<Math.abs(allStrikes[best]-atmTarget)||(Math.abs(x-atmTarget)===Math.abs(allStrikes[best]-atmTarget)&&x>allStrikes[best])?i:best,0) : -1;
  const strikes = allStrikes;
  const optionSide = (value: unknown) => {
    const side = String(value ?? "").trim().toUpperCase();
    return side === "CE" || side === "CALL" ? "CE" : side === "PE" || side === "PUT" ? "PE" : "";
  };
  const contractKey = (item: Row) => {
    const strike = n(item.strike);
    const side = optionSide(item.option_type);
    return strike === null || !side ? null : `${strike}:${side}`;
  };
  const byKey = new Map(merged.map(item => [contractKey(item), item]).filter((entry): entry is [string, Row] => entry[0] !== null));
  const spotFeed = feed.status ?? "WAITING";
  const cell=(v:unknown,d=2)=>n(v)===null?"—":fmt(v,d);
  const quoteTitle=(x:Row,field:string)=>n(x[field])===null?"No broker quote received":`Broker ${field.toUpperCase()} • ${x.fresh===true?"LIVE":`last received ${age(x.age_ms)} ago; may be stale`}`;
  return <section className="overflow-hidden rounded-2xl border-2 border-slate-300 dark:border-slate-600 theme-surface">
    <div className="flex flex-wrap items-center justify-between gap-3 border-b theme-border p-3 sm:p-4">
      <div><h2 className="text-lg font-bold theme-text">{title} Option Chain</h2><p className="text-xs theme-muted mt-1">{String(feed.expiry_type ?? chain.expiry_type ?? "—")} • Expiry {String(chain.expiry_selection?.selected_expiry ?? feed.expiry ?? "—")} • ATM {fmt(atmIndex>=0?allStrikes[atmIndex]:null,0)} • −{strikeRadius} to +{strikeRadius} strikes ({strikes.length}/{strikeRadius*2+1})</p><p className="mt-1 text-[11px] theme-muted">Data sample: {String(sampler.status ?? "WAITING")} • Last sample: {sampleTime(sampler.sampled_at_ns)} • Persisted history: {String(sampler.history_persistence ?? "UNKNOWN")} ({fmt(sampler.history_persisted_count,0)} rows)</p>{Boolean(sampler.history_persistence_error) && <p className="mt-1 text-[11px] text-amber-600">History save error: {String(sampler.history_persistence_error)}</p>}{Boolean(sampler.reason) && <p className="mt-1 text-[11px] text-amber-600">Sampler reason: {String(sampler.reason)}</p>}</div>
      <div className="flex flex-wrap gap-2 text-xs"><span className="rounded-lg border-2 border-slate-300 dark:border-slate-600 px-2 py-1">Feed: {String(spotFeed)}</span><span className="rounded-lg border-2 border-slate-300 dark:border-slate-600 px-2 py-1">Contracts: {fmt(feed.available_contracts??feed.received_contracts??metrics.length,0)}/{fmt(feed.expected_contracts,0)}</span><span className="rounded-lg border-2 border-slate-300 dark:border-slate-600 px-2 py-1">Angel One IV: {fmt(metrics.filter(x=>x.iv_source==="ANGEL_ONE"&&n(x.iv)!==null).length,0)} • OI LIVE: {fmt(sampler.oi_live_count,0)} • OI LAST: {fmt(sampler.oi_stale_count,0)}</span></div>
    </div>
    {chain.error && <div className="m-3 rounded-lg border border-amber-500/40 bg-amber-500/10 p-2 text-xs text-amber-600">{chain.error}</div>}
    <div className="overflow-x-auto md:hidden p-2">
      <p className="text-xs theme-muted mb-2">Compact chain • tap a strike for OI, volume and depth</p>
      <div className="grid grid-cols-3 text-center text-xs font-bold theme-muted"><span>CE · LTP / IV</span><span>Strike</span><span>PE · LTP / IV</span></div>
      {strikes.map(strike=>{const ce=byKey.get(`${strike}:CE`)??{},pe=byKey.get(`${strike}:PE`)??{};return <details key={strike} className="border-b theme-border py-2"><summary className="grid grid-cols-3 text-center text-sm cursor-pointer"><span className="text-emerald-700">{fmt(ce.ltp)}<small className="block theme-muted">{fmt(ce.iv)} • {ce.iv_live===true?"LIVE":ce.iv!=null?"LAST":"—"}</small></span><b>{fmt(strike,0)}{strike===allStrikes[atmIndex]?" ATM":""}</b><span className="text-rose-700">{fmt(pe.ltp)}<small className="block theme-muted">{fmt(pe.iv)} • {pe.iv_live===true?"LIVE":pe.iv!=null?"LAST":"—"}</small></span></summary><div className="grid grid-cols-2 gap-2 mt-2 text-xs">{[["CE",ce],["PE",pe]].map(([label,row])=>{const item=row as Row;return <div key={String(label)} className="theme-surface-2 rounded p-2"><b>{String(label)}</b><p>OI {compactIndian(item.oi)} · {String(item.oi_status??"—")}</p><p>Volume {compactIndian(item.volume)}</p><p>Bid {fmt(item.bid)} × {fmt(item.bid_qty,0)}</p><p>Ask {fmt(item.ask)} × {fmt(item.ask_qty,0)}</p><p>{item.fresh===true?"Fresh quote":"Last / unavailable"}</p></div>;})}</div></details>;})}
      {!strikes.length&&<p className="text-center text-xs theme-muted py-4">Waiting for strike universe.</p>}
    </div>
    <div className="hidden md:block overflow-x-auto">
      <table className="w-full min-w-[1450px] border-collapse border-2 border-slate-300 dark:border-slate-600 text-center text-[10px] sm:text-xs">
        <thead><tr><th colSpan={8} className="border-2 border-slate-300 dark:border-slate-600 bg-emerald-500/10 py-2 text-emerald-700 text-sm">Calls (CE)</th><th rowSpan={2} className="border-2 border-slate-300 dark:border-slate-600 theme-surface-2 px-2 sm:px-3 font-bold theme-text">Strike</th><th colSpan={8} className="border-2 border-slate-300 dark:border-slate-600 bg-rose-500/10 py-2 text-rose-700 text-sm">Puts (PE)</th></tr>
          <tr className="theme-surface-2 theme-muted">{["Volume","OI","IV %","Bid Qty","Bid","Ask","Ask Qty","LTP","LTP","Bid Qty","Bid","Ask","Ask Qty","IV %","OI","Volume"].map((x,i)=><th key={i} className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2 font-bold whitespace-nowrap">{x}<span className="block text-[9px] font-normal opacity-70">{["Δ / %","Δ / %","Δ pt","—","₹","₹","—","Δ / %","Δ / %","—","₹","₹","—","Δ pt","Δ / %","Δ / %"][i]}</span></th>)}</tr></thead>
        <tbody>{strikes.length === 0 ? <tr><td colSpan={17} className="border-2 border-slate-300 dark:border-slate-600 p-10 theme-muted">Waiting for strike universe and broker quotes. No placeholder market values are displayed.</td></tr> : strikes.map(strike=>{
          const ce=byKey.get(`${strike}:CE`) ?? {}, pe=byKey.get(`${strike}:PE`) ?? {};
          const ivStatus=(x:Row)=>n(x.iv)===null?"Angel One IV not received":`Angel One broker IV • ${x.iv_status==="LIVE"?"LIVE":"LAST"} • captured ${sampleTime(x.iv_timestamp_ns)} • age ${age(x.iv_age_ms)}`;
          const ivLabel=(x:Row)=>n(x.iv)===null?"—":x.iv_live===true||x.iv_status==="LIVE"?"LIVE":"LAST";
          const depth=(x:Row,field:string)=>n(x[field])===null?"—":fmt(x[field],0);
          const depthTitle=(x:Row)=>x.fresh===true?"Angel One live best bid/ask depth":`Depth last received ${age(x.age_ms)} ago`;
          return <tr key={strike} className="border-b theme-border hover:theme-surface-2">
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2"><StackedMetric value={ce.volume} change={ce.volume_change_1s} pct={ce.volume_change_pct_1s} compact/></td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={ce.oi===null||ce.oi===undefined?"OI not received":`OI ${String(ce.oi_status??(ce.oi_live===true?"LIVE":"LAST"))} • source ${sampleTime(ce.oi_timestamp_ns)} • age ${age(ce.oi_age_ms)}`}><StackedMetric value={ce.oi} change={ce.oi_change_1s} pct={ce.oi_change_pct_1s} compact/><span className="block text-[9px] theme-muted">{ce.oi===null||ce.oi===undefined?"—":String(ce.oi_status??(ce.oi_live===true?"LIVE":"LAST"))}</span></td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2 font-bold" title={ivStatus(ce)}><StackedMetric value={ce.iv} change={ce.iv_live===true?ce.iv_change_since_prev:null} suffix=" pt" digits={2}/><span className="block text-[9px] theme-muted">{ivLabel(ce)}{ce.iv_live===true&&n(ce.iv_interval_seconds)!==null?` • Δ ${fmt(ce.iv_interval_seconds,0)}s`:""}</span></td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={depthTitle(ce)}>{depth(ce,"bid_qty")}</td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={depthTitle(ce)}>{depth(ce,"bid")}</td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={depthTitle(ce)}>{depth(ce,"ask")}</td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={depthTitle(ce)}>{depth(ce,"ask_qty")}</td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={quoteTitle(ce,"ltp")}><StackedMetric value={ce.ltp} change={ce.ltp_change_1s} pct={ce.ltp_change_pct_1s} digits={2}/></td>
            <td className={`border-2 border-slate-300 dark:border-slate-600 px-2 py-2 font-bold ${strike===allStrikes[atmIndex]?"bg-blue-500/15 text-blue-700":"theme-surface-2"}`}>{fmt(strike,0)}{strike===allStrikes[atmIndex]&&<span className="block text-[9px]">ATM</span>}</td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={quoteTitle(pe,"ltp")}><StackedMetric value={pe.ltp} change={pe.ltp_change_1s} pct={pe.ltp_change_pct_1s} digits={2}/></td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={depthTitle(pe)}>{depth(pe,"bid_qty")}</td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={depthTitle(pe)}>{depth(pe,"bid")}</td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={depthTitle(pe)}>{depth(pe,"ask")}</td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={depthTitle(pe)}>{depth(pe,"ask_qty")}</td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2 font-bold" title={ivStatus(pe)}><StackedMetric value={pe.iv} change={pe.iv_live===true?pe.iv_change_since_prev:null} suffix=" pt" digits={2}/><span className="block text-[9px] theme-muted">{ivLabel(pe)}{pe.iv_live===true&&n(pe.iv_interval_seconds)!==null?` • Δ ${fmt(pe.iv_interval_seconds,0)}s`:""}</span></td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2" title={pe.oi===null||pe.oi===undefined?"OI not received":`OI ${String(pe.oi_status??(pe.oi_live===true?"LIVE":"LAST"))} • source ${sampleTime(pe.oi_timestamp_ns)} • age ${age(pe.oi_age_ms)}`}><StackedMetric value={pe.oi} change={pe.oi_change_1s} pct={pe.oi_change_pct_1s} compact/><span className="block text-[9px] theme-muted">{pe.oi===null||pe.oi===undefined?"—":String(pe.oi_status??(pe.oi_live===true?"LIVE":"LAST"))}</span></td>
            <td className="border-2 border-slate-300 dark:border-slate-600 px-1 sm:px-2 py-2"><StackedMetric value={pe.volume} change={pe.volume_change_1s} pct={pe.volume_change_pct_1s} compact/></td>
          </tr>;
        })}</tbody>
      </table>
    </div>
    <div className="border-t theme-border px-3 py-2 text-[11px] theme-muted">LTP is the actual broker last-traded price. Bid/Ask best prices and quantities are shown from the live broker depth feed; missing or stale depth is never substituted. IV retains the last received value when a fresh tick is unavailable and labels it LAST rather than hiding it; Angel One broker IV delta is measured only between actual broker Greeks snapshots (interval shown); local-model 1s IV deltas are suppressed and never paired with broker IV. Volume/OI show the full Indian-formatted number alongside the Cr/Lakh equivalent; OI is explicitly marked LIVE only when its source timestamp is within five minutes, otherwise LAST. Green/red changes indicate positive/negative movement; stale or repeated ticks do not create artificial deltas.</div>
  </section>;
});

type OiVolumeRow = { strike: number; pe?: Row; ce?: Row };
const IndexOiVolumeChart=memo(function IndexOiVolumeChart({ symbol, title, chain, spot, strikeRadius = 6 }: { symbol: string; title: string; chain: Chain; spot: Row; strikeRadius?: number }) {
  const feed = chain.option_feed ?? {};
  const sampler = chain.sampler ?? {};
  const metrics = Array.isArray(sampler.live_metrics) ? sampler.live_metrics as Row[] : [];
  const expiry = String(feed.expiry ?? "");
  const eligible = metrics.filter(item =>
    String(item.underlying ?? "").toUpperCase() === symbol
    && String(item.option_type ?? "").toUpperCase() in { CE: 1, PE: 1 }
    && (!expiry || String(item.expiry ?? "") === expiry)
    && n(item.strike) !== null
  );
  const listed = Array.isArray(feed.strikes) ? feed.strikes.map(n).filter((x): x is number => x !== null) : [];
  const allStrikes = (listed.length ? listed : [...new Set(eligible.map(x => n(x.strike)).filter((x): x is number => x !== null))]).sort((a,b)=>a-b);
  const spotPrice = n(spot.price);
  const atmTarget = n(feed.atm_strike) ?? spotPrice;
  const atmIndex = allStrikes.length ? atmTarget === null ? -1 : allStrikes.reduce((best,x,i)=>Math.abs(x-atmTarget)<Math.abs(allStrikes[best]-atmTarget) || (Math.abs(x-atmTarget)===Math.abs(allStrikes[best]-atmTarget)&&x>allStrikes[best])?i:best,0) : -1;
  const strikes = allStrikes;
  const byKey = new Map(eligible.map(item=>[`${item.strike}:${String(item.option_type).toUpperCase()}`,item]));
  const rows: OiVolumeRow[] = strikes.map(strike=>({strike,pe:byKey.get(`${strike}:PE`),ce:byKey.get(`${strike}:CE`)}));
  const oiValues = eligible.map(item=>n(item.oi)).filter((v):v is number=>v!==null);
  const volumeValues = eligible.map(item=>n(item.volume)).filter((v):v is number=>v!==null);
  const maxOi = Math.max(1,...oiValues);
  const maxVolume = Math.max(1,...volumeValues);
  const value = (item:Row|undefined,key:string) => item ? n(item[key]) : null;
  const barCell = (item: Row | undefined, kind: "PE" | "CE") => {
    const oi = value(item,"oi");
    const volume = value(item,"volume");
    const oiStatus = oi===null ? "MISSING" : String(item?.oi_status ?? (item?.oi_live===true?"LIVE":"LAST"));
    const volumeFresh = item?.fresh===true;
    const volumeStatus = volume===null ? "MISSING" : volumeFresh ? "LIVE" : "LAST";
    const oiTone = kind==="PE" ? "bg-pink-500" : "bg-emerald-500";
    const volumeTone = kind==="PE" ? "bg-pink-300" : "bg-emerald-300";
    return <div className="grid grid-cols-[minmax(0,1fr)_42px] items-center gap-2">
      <div className="space-y-1">
        <div className="h-3 overflow-hidden rounded-sm theme-surface-2" title={`OI ${oiStatus} • ${item?.oi_timestamp_ns?sampleTime(item.oi_timestamp_ns):"timestamp unavailable"}`}><div className={`h-full rounded-sm ${oiTone}`} style={{width:oi===null?"0%":`${oi/maxOi*100}%`}}/></div>
        <div className="h-2.5 overflow-hidden rounded-sm theme-surface-2" title={`Volume ${volumeStatus} • option tick ${item?.source_timestamp_ns?sampleTime(item.source_timestamp_ns):"timestamp unavailable"}`}><div className={`h-full rounded-sm ${volumeTone}`} style={{width:volume===null?"0%":`${volume/maxVolume*100}%`}}/></div>
      </div>
      <div className="text-right text-[9px] font-bold tabular-nums leading-4">
        <span className={oiStatus==="LIVE"?"theme-text":oiStatus==="LAST"?"text-amber-600":"theme-muted"}>{oi===null?"—":compactIndian(oi)}</span>
        <br/>
        <span className={volumeStatus==="LIVE"?"theme-text":volumeStatus==="LAST"?"text-amber-600":"theme-muted"}>{volume===null?"—":compactIndian(volume)}</span>
      </div>
    </div>;
  };
  const oiLive = eligible.filter(item=>item.oi!==null&&item.oi!==undefined&&item.oi_live===true).length;
  const oiLast = eligible.filter(item=>item.oi!==null&&item.oi!==undefined&&item.oi_status==="LAST").length;
  const volumeLive = eligible.filter(item=>item.fresh===true&&n(item.volume)!==null).length;
  const total = (kind:"PE"|"CE", field:string) => {const values=eligible.filter(item=>String(item.option_type).toUpperCase()===kind).map(item=>n(item[field])).filter((v):v is number=>v!==null);return values.length?values.reduce((a,b)=>a+b,0):null;};
  const oiTotal = (kind:"PE"|"CE") => total(kind,"oi");
  const volumeTotal = (kind:"PE"|"CE") => total(kind,"volume");
  return <section className="space-y-4 rounded-2xl border-2 border-slate-300 dark:border-slate-600 theme-surface p-4 shadow-sm">
    <div className="flex flex-wrap items-center justify-between gap-2">
      <div><h2 className="text-lg font-bold theme-text">{title} OI &amp; Volume Profile</h2><p className="mt-1 text-xs theme-muted">ATM-centred strikes • paired OI and Volume bars • actual sampler data</p></div>
      <span className="rounded-full border-2 border-slate-300 dark:border-slate-600 px-3 py-1 text-[10px] theme-muted">{volumeLive>0||oiLive>0?"FRESH AT SAMPLE":eligible.length?"LAST KNOWN":"WAITING"} • OI / volume</span>
    </div>
    <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
      <Metric label="PE Total OI" value={compactIndian(oiTotal("PE"))}/>
      <Metric label="CE Total OI" value={compactIndian(oiTotal("CE"))}/>
      <Metric label="PE Total Volume" value={compactIndian(volumeTotal("PE"))}/>
      <Metric label="CE Total Volume" value={compactIndian(volumeTotal("CE"))}/>
    </div>
    <div className="flex flex-wrap gap-2 text-[10px] theme-muted"><span className="rounded border-2 border-slate-300 dark:border-slate-600 px-2 py-1">OI LIVE {oiLive}</span><span className="rounded border-2 border-slate-300 dark:border-slate-600 px-2 py-1">OI LAST {oiLast}</span><span className="rounded border-2 border-slate-300 dark:border-slate-600 px-2 py-1">Volume fresh {volumeLive}/{eligible.length}</span><span className="rounded border-2 border-slate-300 dark:border-slate-600 px-2 py-1">Expiry {expiry||"WAITING"}</span></div>
    <div className="overflow-x-auto rounded-xl border-2 border-slate-300 dark:border-slate-600">
      <div className="min-w-[560px]">
        <div className="grid grid-cols-[minmax(0,1fr)_76px_minmax(0,1fr)] gap-2 border-b theme-border theme-surface-2 px-2 py-2">
          <b className="text-xs text-rose-600">PE • PUT <span className="font-normal theme-muted">OI / Volume</span></b>
          <b className="text-center text-xs theme-text">Strike</b>
          <b className="text-right text-xs text-emerald-600">CE • CALL <span className="font-normal theme-muted">OI / Volume</span></b>
        </div>
        {rows.map(row=><div key={row.strike} className="grid min-h-[48px] grid-cols-[minmax(0,1fr)_76px_minmax(0,1fr)] items-center gap-2 border-b theme-border px-2 py-1.5">
          <div className="min-w-0">{barCell(row.pe,"PE")}</div>
          <div className={`flex min-h-[38px] items-center justify-center rounded text-[10px] font-bold tabular-nums ${row.strike===allStrikes[atmIndex]?"bg-amber-400/20 text-amber-700":"theme-text"}`}>{fmt(row.strike,0)}{row.strike===allStrikes[atmIndex]&&<span className="ml-1 text-[8px]">ATM</span>}</div>
          <div className="min-w-0">{barCell(row.ce,"CE")}</div>
        </div>)}
      </div>
    </div>
    <div className="flex flex-wrap gap-4 text-[10px] theme-muted"><span><span className="mr-1 inline-block h-2 w-4 rounded bg-pink-500"/> PE OI</span><span><span className="mr-1 inline-block h-2 w-4 rounded bg-pink-300"/> PE Volume</span><span><span className="mr-1 inline-block h-2 w-4 rounded bg-emerald-500"/> CE OI</span><span><span className="mr-1 inline-block h-2 w-4 rounded bg-emerald-300"/> CE Volume</span></div>
    <p className="text-[11px] theme-muted">{atmIndex<0?`Waiting for a fresh ${symbol} spot and strike universe. No sample values are substituted.`:`ATM ${fmt(allStrikes[atmIndex],0)} • ${strikes.length} strikes • OI freshness uses broker OI timestamp (5 min limit); Volume freshness uses option tick age (5 sec limit). Hover bars for source timestamps.`}</p>
  </section>;
});

type IvChartObservation = { token?: string; strike?: number; option_type?: string; timestamp_ns?: number; iv_timestamp_ns?: number; spot_timestamp_ns?: number; spot_price?: number | null; iv?: number | null; iv_source?: string | null };
function mergeChartHistory(current:Row|null,incoming:Row):Row {
  const prior=current?.expiry===incoming.expiry&&Array.isArray(current?.observations)?current.observations as IvChartObservation[]:[];
  const next=Array.isArray(incoming.observations)?incoming.observations as IvChartObservation[]:[];
  const key=(row:IvChartObservation)=>`${row.token}:${row.timestamp_ns}:${row.iv_timestamp_ns??0}`;
  const oldRows=new Map(prior.map(row=>[key(row),row]));
  if(current&&current.expiry===incoming.expiry&&current.data_status===incoming.data_status&&next.every(row=>{const old=oldRows.get(key(row));return old&&old.iv===row.iv&&old.spot_timestamp_ns===row.spot_timestamp_ns&&old.spot_price===row.spot_price;}))return current;
  const rows=new Map<string,IvChartObservation>();
  for(const row of [...prior,...next])if(row.token&&Number(row.timestamp_ns)>0)rows.set(`${row.token}:${row.timestamp_ns}:${row.iv_timestamp_ns??0}`,row);
  const observations=[...rows.values()].sort((a,b)=>Number(a.timestamp_ns)-Number(b.timestamp_ns)).slice(-20000);
  return {...incoming,observations,count:observations.length};
}
const IndexSpotIvChart=memo(function IndexSpotIvChart({ symbol, title, history, spot, chain, strikeRadius = 6 }: { symbol: string; title: string; history: Row | null; spot: Row; chain: Chain; strikeRadius?: number }) {
  const [chartZoom,setChartZoom]=useState(1);
  const [seriesVisibility,setSeriesVisibility]=useState<Record<string,boolean>>({});
  const observations=Array.isArray(history?.observations)?history!.observations as IvChartObservation[]:[];
  const width=1100, height=340, left=62, right=64, top=18, bottom=34;
  const plotW=width-left-right, plotH=height-top-bottom;
  const allValid=observations.filter(x=>n(x.timestamp_ns)!==null&&n(x.timestamp_ns)!>0);
  const feed=chain.option_feed??{};
  const feedStrikes=Array.isArray(feed.strikes)?feed.strikes.map(n).filter((v):v is number=>v!==null):[];
  const persistedStrikes=[...new Set(allValid.map(item=>n(item.strike)).filter((v):v is number=>v!==null))];
  // The live option feed can be stopped or temporarily incomplete after market
  // close. Keep the chart useful from durable broker observations in that case,
  // and union both sources so missing live strikes do not hide saved history.
  const listed=[...new Set(feedStrikes.length?feedStrikes:persistedStrikes)].sort((a,b)=>a-b);
  const spotPrice=n(feed.atm_strike)??n(spot.price);
  const atmIndex=listed.length?(spotPrice!==null?listed.reduce((best,value,index)=>Math.abs(value-spotPrice)<Math.abs(listed[best]-spotPrice)||(Math.abs(value-spotPrice)===Math.abs(listed[best]-spotPrice)&&value>listed[best])?index:best,0):Math.floor(listed.length/2)):-1;
  const selectedStrikes=listed;
  const selectedSet=new Set(selectedStrikes);
  const feedExpiry=String(feed.expiry??"").trim();
  const historyExpiry=String(history?.expiry??"").trim();
  const expiry=feedExpiry||historyExpiry;
  const expiryMismatch=Boolean(feedExpiry&&historyExpiry&&feedExpiry!==historyExpiry);
  const valid=allValid.filter(item=>!expiryMismatch&&selectedSet.has(Number(item.strike)));
  const spotByTime=new Map<number,number>();
  for(const item of valid)if(n(item.spot_timestamp_ns)!==null&&Number(item.spot_timestamp_ns)>0&&n(item.spot_price)!==null)spotByTime.set(Number(item.spot_timestamp_ns),Number(item.spot_price));
  const spotPoints=[...spotByTime.entries()].sort((a,b)=>a[0]-b[0]).map(([t,v])=>({t,v}));
  const groups=new Map<string,{strike:number;kind:string;points:{t:number;v:number}[]}>();
  for(const item of valid){
    if(n(item.strike)===null||n(item.iv)===null||item.iv_source!=="ANGEL_ONE")continue;
    const kind=String(item.option_type??"").toUpperCase();
    if(kind!=="CE"&&kind!=="PE")continue;
    const key=`${Number(item.strike)}:${kind}`;
    const ivTime=n(item.iv_timestamp_ns);
    if(ivTime===null||ivTime<=0)continue;
    if(!groups.has(key))groups.set(key,{strike:Number(item.strike),kind,points:[]});
    groups.get(key)!.points.push({t:ivTime,v:Number(item.iv)});
  }
  for(const series of groups.values())series.points=[...new Map(series.points.map(point=>[point.t,point])).values()].sort((a,b)=>a.t-b.t);
  const allTimes=[...groups.values()].flatMap(series=>series.points.map(point=>point.t)).concat(spotPoints.map(x=>x.t));
  const minT=allTimes.length?Math.min(...allTimes):0, maxT=allTimes.length?Math.max(...allTimes):1;
  const spotValues=spotPoints.map(x=>x.v);
  const ivValues=[...groups.values()].flatMap(x=>x.points.map(p=>p.v));
  const bounds=(values:number[])=>{if(!values.length)return [0,1] as [number,number];const lo=Math.min(...values),hi=Math.max(...values);const pad=Math.max((hi-lo)*0.12,0.5);return [lo-pad,hi+pad] as [number,number]};
  const zoomBounds=(values:number[])=>{const [lo,hi]=bounds(values);const center=(lo+hi)/2;const half=(hi-lo)/(2*chartZoom);return [center-half,center+half] as [number,number]};
  const [spotMin,spotMax]=zoomBounds(spotValues),[ivMin,ivMax]=zoomBounds(ivValues);
  const timeCenter=(minT+maxT)/2;
  const timeHalf=Math.max(1,(maxT-minT)/(2*chartZoom));
  const zoomMinT=timeCenter-timeHalf,zoomMaxT=timeCenter+timeHalf;
  const x=(t:number)=>left+(t-zoomMinT)/Math.max(1,zoomMaxT-zoomMinT)*plotW;
  const ySpot=(v:number)=>top+(spotMax-v)/Math.max(0.0001,spotMax-spotMin)*plotH;
  const yIv=(v:number)=>top+(ivMax-v)/Math.max(0.0001,ivMax-ivMin)*plotH;
  const decimate=(points:{t:number;v:number}[])=>{const step=Math.max(1,Math.ceil(points.length/220));return points.filter((_,i)=>i%step===0||i===points.length-1)};
  const path=(points:{t:number;v:number}[],scale:(v:number)=>number)=>decimate(points).map(p=>`${x(p.t).toFixed(1)},${scale(p.v).toFixed(1)}`).join(" ");
  const strikes=selectedStrikes;
  const atm=atmIndex>=0?listed[atmIndex]:null;
  const ordered=[...groups.entries()].sort((a,b)=>a[1].strike-b[1].strike||a[1].kind.localeCompare(b[1].kind));
  const visibleOrdered=ordered.filter(([key])=>seriesVisibility[key]!==false);
  const toggleSeries=(key:string)=>setSeriesVisibility(current=>({...current,[key]:current[key]===false?true:false}));
  const selectedSeriesCount=visibleOrdered.length;
  const hasPlottableData=spotPoints.length>0||ordered.length>0;
  const latest=valid.reduce((max,x)=>x.iv_source==="ANGEL_ONE"&&n(x.iv)!==null?Math.max(max,n(x.iv_timestamp_ns)??0):max,0);
  const live=spot.fresh===true&&latest>0&&Date.now()*1_000_000-latest>=0&&Date.now()*1_000_000-latest<=90_000_000_000&&chain.option_feed?.status==="LIVE"&&chain.sampler?.iv_live_count===(symbol==="NIFTY"?26:22)&&!expiryMismatch;
  const latestAgeSeconds=latest>0?Math.max(0,Date.now()*1_000_000-latest)/1_000_000_000:null;
  const palette=["#0f766e","#2563eb","#9333ea","#c2410c","#0891b2","#be123c","#4d7c0f","#7c3aed"];
  const colorFor=(strike:number,kind:string)=>{const idx=strikes.indexOf(strike);return palette[(idx*2+(kind==="PE"?1:0))%palette.length]};
  return <section className="space-y-4 rounded-2xl border-2 border-slate-300 dark:border-slate-600 theme-surface p-4 shadow-sm">
    <div className="flex flex-wrap items-center justify-between gap-3"><div><h2 className="text-lg font-extrabold tracking-tight theme-text">{title} • Spot + IV Time Series</h2><p className="mt-1 text-xs font-semibold theme-muted">ATM ±{strikeRadius} strikes • live + saved broker history • dual Y-axis</p></div><div className="flex flex-wrap items-center gap-2"><div className="flex items-center gap-1 rounded-lg border-2 border-slate-300 dark:border-slate-600 p-1"><button type="button" onClick={()=>setChartZoom(value=>Math.max(1,value/1.25))} disabled={chartZoom<=1} className="rounded-md px-3 py-1.5 text-sm font-extrabold theme-text disabled:opacity-40" aria-label="Zoom out">−</button><span className="min-w-[48px] text-center text-xs font-bold theme-text">{chartZoom.toFixed(2)}×</span><button type="button" onClick={()=>setChartZoom(value=>Math.min(4,value*1.25))} disabled={chartZoom>=4} className="rounded-md px-3 py-1.5 text-sm font-extrabold theme-text disabled:opacity-40" aria-label="Zoom in">+</button><button type="button" onClick={()=>setChartZoom(1)} className="rounded-md px-2 py-1.5 text-[11px] font-bold theme-text">Reset</button></div><span className={`rounded-full border-2 px-3 py-1.5 text-[10px] font-bold ${live?"border-emerald-500/50 text-emerald-700":history?.data_status==="PARTIAL"?"border-amber-500/50 text-amber-700":"border-slate-300 dark:border-slate-600 theme-muted"}`}>{live?"LIVE • BROKER IV":spot.fresh===true&&Number(chain.sampler?.iv_live_count)>0?"PARTIAL • BROKER IV":ordered.length?"SAVED IV":spotPoints.length?"SPOT ONLY • IV MISSING":"NO DATA"} • {valid.length}</span></div></div>
    <p className="text-[11px] theme-muted">Expiry {expiry||"—"} • Observed rows {allValid.length} • Displayed strikes {selectedStrikes.length}/{strikeRadius*2+1} • Latest observation {latest?sampleTime(latest):"—"} • Age {latestAgeSeconds===null?"—":latestAgeSeconds<60?`${latestAgeSeconds.toFixed(1)}s`:latestAgeSeconds<3600?`${(latestAgeSeconds/60).toFixed(1)}m`:`${(latestAgeSeconds/3600).toFixed(1)}h`} • {live?"LIVE":expiryMismatch?"EXPIRY MISMATCH":ordered.length?"SAVED IV":spotPoints.length?"SPOT ONLY":"EMPTY"}{expiryMismatch?" • EXPIRY MISMATCH — chart suppressed":""}</p>
    <div className="space-y-2">
      <div className="flex flex-wrap items-center justify-between gap-2"><span className="text-xs font-extrabold theme-text">Chart lines • select Call / Put series</span><span className="text-[10px] theme-muted">{selectedSeriesCount}/{ordered.length} visible</span></div>
      <div className="flex flex-wrap gap-2">{selectedStrikes.flatMap(strike=>["CE","PE"].map(kind=>{const key=`${strike}:${kind}`;const checked=seriesVisibility[key]!==false;const exists=groups.has(key);return <label key={key} className={`inline-flex items-center gap-1.5 rounded-lg border-2 border-slate-300 dark:border-slate-600 px-2 py-1.5 text-[10px] ${exists?"theme-text":"theme-muted opacity-60"}`}><input type="checkbox" checked={checked} onChange={()=>toggleSeries(key)} disabled={!exists} className="accent-blue-600"/><span>{fmt(strike,0)} {kind==="CE"?"CALL":"PUT"}</span></label>}))}</div>
      <div className="flex flex-wrap gap-2"><button type="button" onClick={()=>setSeriesVisibility(Object.fromEntries(ordered.map(([key])=>[key,true])))} className="rounded border-2 border-slate-300 dark:border-slate-600 px-2 py-1 text-[10px]">Select all</button><button type="button" onClick={()=>setSeriesVisibility(Object.fromEntries(ordered.map(([key])=>[key,false])))} className="rounded border-2 border-slate-300 dark:border-slate-600 px-2 py-1 text-[10px]">Clear all</button></div>
    </div>
    {valid.length===0||!hasPlottableData?<div className="rounded-xl border-2 border-slate-300 dark:border-slate-600 p-8 text-center text-sm theme-muted">{expiryMismatch? `Feed expiry ${feedExpiry} does not match saved-history expiry ${historyExpiry}; cross-expiry plotting is blocked.` : allValid.length? "Saved observations exist, but none match the selected strike window." : `No persisted observations are available for expiry ${expiry||`${title} expiry`}. The chart will populate from real broker IV/spot ticks when this expiry is first sampled; no synthetic values are shown.`}</div>:<>
      <div className="overflow-x-auto rounded-xl border-2 border-slate-300 dark:border-slate-600 bg-white/70 dark:bg-slate-950/30"><svg viewBox={`0 0 ${width} ${height}`} role="img" aria-label={`${symbol} spot price and selected Call Put implied volatility time series`} className="w-full min-w-[760px]"><defs><clipPath id={`${symbol.toLowerCase()}-iv-chart-plot`}><rect x={left} y={top} width={plotW} height={plotH}/></clipPath></defs>
        {[0,0.25,0.5,0.75,1].map((fraction,i)=>{const yy=top+plotH*fraction;const sv=spotMax-(spotMax-spotMin)*fraction;const iv=ivMax-(ivMax-ivMin)*fraction;return <g key={i}><line x1={left} x2={width-right} y1={yy} y2={yy} stroke="currentColor" opacity=".13" strokeDasharray="3 4"/><text x={left-8} y={yy+4} textAnchor="end" fontSize="10" fill="currentColor">{sv.toFixed(1)}</text><text x={width-right+8} y={yy+4} textAnchor="start" fontSize="10" fill="currentColor">{iv.toFixed(1)}%</text></g>})}
        <line x1={left} x2={left} y1={top} y2={top+plotH} stroke="currentColor" opacity=".45"/><line x1={width-right} x2={width-right} y1={top} y2={top+plotH} stroke="currentColor" opacity=".45"/><line x1={left} x2={width-right} y1={top+plotH} y2={top+plotH} stroke="currentColor" opacity=".45"/>
        <g clipPath={`url(#${symbol.toLowerCase()}-iv-chart-plot)`}><polyline points={path(spotPoints,ySpot)} fill="none" stroke="#111827" strokeWidth="3.2" strokeLinejoin="round" strokeLinecap="round"/>
        {spotPoints.length===1&&<circle cx={x(spotPoints[0].t)} cy={ySpot(spotPoints[0].v)} r="4" fill="#111827"/>}
        {visibleOrdered.map(([key,series])=><g key={key}><polyline points={path(series.points,yIv)} fill="none" stroke={colorFor(series.strike,series.kind)} strokeWidth={series.kind==="CE"&&series.strike===atm?3.2:1.8} opacity={series.kind==="CE"&&series.strike===atm?1:0.86} strokeLinejoin="round" strokeLinecap="round"/>{series.points.length===1&&<circle cx={x(series.points[0].t)} cy={yIv(series.points[0].v)} r="4" fill={colorFor(series.strike,series.kind)}/>}</g>)}</g>
        <text x={left} y={height-8} fontSize="10" fill="currentColor">{new Date(minT/1e6).toLocaleTimeString("en-IN",{timeZone:"Asia/Kolkata"})}</text><text x={width-right} y={height-8} textAnchor="end" fontSize="10" fill="currentColor">{new Date(maxT/1e6).toLocaleTimeString("en-IN",{timeZone:"Asia/Kolkata"})}</text>
      </svg></div>
      <div className="flex flex-wrap gap-x-4 gap-y-2 text-[10px] theme-muted"><span><i className="mr-1 inline-block h-[3px] w-5 align-middle bg-gray-900"/>Spot (left axis)</span><span><i className="mr-1 inline-block h-[3px] w-5 align-middle bg-blue-600"/>IV % (right axis)</span><span>ATM CE {atm===null?"—":fmt(atm,0)} • selected {selectedStrikes.length} strikes</span><span>Expiry {String(history?.expiry??"—")}</span></div>
      <div className="flex flex-wrap gap-2">{visibleOrdered.map(([key,series])=><span key={key} className="rounded border-2 border-slate-300 dark:border-slate-600 px-2 py-1 text-[10px]" style={{borderLeftWidth:3,borderLeftColor:colorFor(series.strike,series.kind)}}>{series.strike} {series.kind} • {series.points.length}</span>)}</div>
      <p className="text-[11px] theme-muted">Spot scale is on the left; IV percentage scale is on the right. Each strike/type has its own colour. Missing IV observations create gaps, not zero values. ATM CE is emphasized using the current spot-derived ATM strike. The chart uses broker capture timestamps, live page updates and bounded saved history recovery. When ATM moves, the strike window recentres automatically to the current ATM ±{strikeRadius}; newly selected strikes use their own historical observations from the rolling window.</p>
    </>}
  </section>;
},(a,b)=>a.symbol===b.symbol&&a.title===b.title&&a.history===b.history&&a.strikeRadius===b.strikeRadius&&a.spot.price===b.spot.price&&a.spot.fresh===b.spot.fresh&&a.chain.option_feed?.expiry===b.chain.option_feed?.expiry&&a.chain.option_feed?.atm_strike===b.chain.option_feed?.atm_strike&&a.chain.option_feed?.status===b.chain.option_feed?.status&&JSON.stringify(a.chain.option_feed?.strikes)===JSON.stringify(b.chain.option_feed?.strikes)&&a.chain.sampler?.iv_live_count===b.chain.sampler?.iv_live_count);

export default function IVSkewFlipPage() {
  const [runtime,setRuntime]=useState<Runtime|null>(null);
  const [sessionClock,setSessionClock]=useState(()=>Date.now());
  useEffect(()=>{const timer=window.setInterval(()=>setSessionClock(Date.now()),1_000);return()=>window.clearInterval(timer);},[]);
  const [sample,setSample]=useState<{at:number;marketOpen:boolean|null;source:string;publisher:Row}>({at:0,marketOpen:null,source:"WAITING",publisher:{}});
  const sampleRef=useRef(0);
  const receivedRef=useRef(0);
  const refreshPending=useRef(false);
  const paginationSequenceRef=useRef(0);
  const audioRef=useRef(false);
  const [historyFilter,setHistoryFilter]=useState("ALL");
  const [durableHistory,setDurableHistory]=useState<Row|null>(null);
  const [chartHistory,setChartHistory]=useState<Row|null>(null);
  const [bankDurableHistory,setBankDurableHistory]=useState<Row|null>(null);
  const [bankChartHistory,setBankChartHistory]=useState<Row|null>(null);
  const [earlyAlerts,setEarlyAlerts]=useState<EarlyAlert[]>([]);
  const [hasMoreAlerts,setHasMoreAlerts]=useState(false);
  const [loadingMoreAlerts,setLoadingMoreAlerts]=useState(false);
  const [alertCursor,setAlertCursor]=useState<{before_observed_at_ns:string;before_id:number}|null>(null);
  const loadedOlderAlerts=useRef(false);
  const [earlyAlertLive,setEarlyAlertLive]=useState<Row|null>(null);
  const [bankEarlyAlertLive,setBankEarlyAlertLive]=useState<Row|null>(null);
  const [alertAudioEnabled,setAlertAudioEnabled]=useState(false);
  const [alertFetchError,setAlertFetchError]=useState("");
  const seenAlertIds=useRef<Set<number>>(new Set());
  const alertFetchSequenceRef=useRef(0);
  const durableHistoryFetchSequenceRef=useRef(0);
  const chartHistoryFetchSequenceRef=useRef(0);
  const bankHistoryFetchSequenceRef=useRef(0);
  const bankChartHistoryFetchSequenceRef=useRef(0);
  const brokerSnapshotSequenceRef=useRef(0);
  useEffect(()=>()=>{brokerSnapshotSequenceRef.current+=1;},[]);
  const selectedNifty="NIFTY_WEEKLY" as const;
  const [busy,setBusy]=useState(false);
  const [snapshotBusy,setSnapshotBusy]=useState(false);
  const [snapshotNotice,setSnapshotNotice]=useState("");
  const [error,setError]=useState("");
  const base=appConfig.apiBaseUrl.replace(/\/$/,"");
  const { data: pagePushData, status: pagePushStatus } = usePagePush("iv-skew-flip");
  const requestedExpiry=String(runtime?.option_chains?.NIFTY_WEEKLY?.expiry_selection?.selected_expiry??runtime?.option_chains?.NIFTY_WEEKLY?.option_feed?.expiry??"");
  const requestedBankExpiry=String(runtime?.option_chains?.BANKNIFTY_MONTHLY?.expiry_selection?.selected_expiry??runtime?.option_chains?.BANKNIFTY_MONTHLY?.option_feed?.expiry??"");
  const expiryRef=useRef({NIFTY:requestedExpiry,BANKNIFTY:requestedBankExpiry});
  expiryRef.current={NIFTY:requestedExpiry,BANKNIFTY:requestedBankExpiry};
  useEffect(()=>{
    let active=true;
    const poll=async()=>{
      const requestSequence=++alertFetchSequenceRef.current;
      try{
        const response=await timedFetch(`${base}/api/latest-alert?limit=30`,{cache:"no-store"});
        const body=await response.json();
        if(!response.ok)throw new Error(apiError(body,"Early alert API unavailable"));
        if(!isCurrentRecoveryResponse({active,requestSequence,latestSequence:alertFetchSequenceRef.current,responseValid:body.status==="ok"}))return;
        const rows=Array.isArray(body.alerts)?body.alerts as EarlyAlert[]:[];
        const newest=rows.filter(row=>Number.isFinite(row.id));
        const previous=seenAlertIds.current;
                newest.forEach(row=>previous.add(row.id));
        if(previous.size>500){const keep=new Set(newest.map(row=>row.id));seenAlertIds.current=keep;}
        setEarlyAlerts(current=>mergeIvAlerts(current,newest,loadedOlderAlerts.current?500:100));
        if(!loadedOlderAlerts.current){
          setHasMoreAlerts(body.has_more===true);
          setAlertCursor(body.next_cursor&&typeof body.next_cursor==="object"?{
            before_observed_at_ns:String((body.next_cursor as Row).before_observed_at_ns),
            before_id:Number((body.next_cursor as Row).before_id),
          }:null);
        }
        setAlertFetchError("");
        // REST history recovery is not a new real-time signal; no replay sound.
      }catch(e){if(active&&requestSequence===alertFetchSequenceRef.current)setAlertFetchError(e instanceof Error?e.message:"Alert history unavailable");}
    };
    // Perform one initial REST read in either state, but only one: the
    // recovery loop below owns the first poll when PagePush is unavailable.
    let timer:number|undefined;
    const refresh=async()=>{if(!active)return;await poll();if(active)timer=window.setTimeout(()=>{void refresh();},15000);};
    void refresh();
    return()=>{active=false;if(timer!==undefined)window.clearTimeout(timer);};
  },[base,pagePushStatus]);
  useEffect(()=>{
    if(!requestedExpiry)return;
    let active=true;
    const poll=async()=>{
      const requestSequence=++durableHistoryFetchSequenceRef.current;
      try{
        const response=await timedFetch(`${base}/api/v1/scanner/iv-skew-flip/history?underlying=NIFTY${requestedExpiry?`&expiry=${encodeURIComponent(requestedExpiry)}`:""}`,{cache:"no-store"});
        const body=await response.json();
        if(isCurrentPagePushRequest({active,requestSequence,latestSequence:durableHistoryFetchSequenceRef.current})&&response.ok&&body.status==="ok")setDurableHistory(body as Row);
      }catch{/* keep the last successful durable history response */}
    };
    // Load durable history once when synchronized; otherwise the recovery loop
    // owns the initial request and subsequent serialized refreshes.
    if(pagePushStatus==="LIVE"){void poll();return()=>{active=false;};}
    let timer:number|undefined;
    const refresh=async()=>{if(!active)return;await poll();if(active)timer=window.setTimeout(()=>{void refresh();},30000);};
    void refresh();
    return()=>{active=false;if(timer!==undefined)window.clearTimeout(timer);};
  },[base,requestedExpiry,pagePushStatus]);
  const activeWeeklyExpiry=String(runtime?.option_chains?.NIFTY_WEEKLY?.expiry_selection?.selected_expiry??runtime?.option_chains?.NIFTY_WEEKLY?.option_feed?.expiry??"");
  const activeBankExpiry=String(runtime?.option_chains?.BANKNIFTY_MONTHLY?.expiry_selection?.selected_expiry??runtime?.option_chains?.BANKNIFTY_MONTHLY?.option_feed?.expiry??"");
  useEffect(()=>{
    if(!activeWeeklyExpiry)return;
    let active=true;
    const poll=async()=>{
      const requestSequence=++chartHistoryFetchSequenceRef.current;
      try{
        const expiry=activeWeeklyExpiry;
        const query=expiry?`&expiry=${encodeURIComponent(expiry)}`:"";
        const response=await timedFetch(`${base}/api/v1/scanner/iv-skew-flip/timeseries?underlying=NIFTY&window_seconds=1800&limit=20000${query}`,{cache:"no-store"});
        const body=await response.json();
        if(isCurrentPagePushRequest({active,requestSequence,latestSequence:chartHistoryFetchSequenceRef.current})&&response.ok&&body.status==="ok")setChartHistory(current=>mergeChartHistory(current,body as Row));
      }catch{/* keep last successful chart window */}
    };
    // Load chart history once when synchronized; otherwise the recovery loop
    // owns the initial request and subsequent serialized refreshes.
    if(pagePushStatus==="LIVE"){void poll();return()=>{active=false;};}
    let timer:number|undefined;
    const refresh=async()=>{if(!active)return;await poll();if(active)timer=window.setTimeout(()=>{void refresh();},30000);};
    void refresh();
    return()=>{active=false;if(timer!==undefined)window.clearTimeout(timer);};
  },[base,activeWeeklyExpiry,pagePushStatus]);
  useEffect(()=>{
    if(!requestedBankExpiry)return;
    let active=true;
    const poll=async()=>{
      const requestSequence=++bankHistoryFetchSequenceRef.current;
      try{
        const response=await timedFetch(`${base}/api/v1/scanner/iv-skew-flip/history?underlying=BANKNIFTY${requestedBankExpiry?`&expiry=${encodeURIComponent(requestedBankExpiry)}`:""}`,{cache:"no-store"});
        const body=await response.json();
        if(isCurrentPagePushRequest({active,requestSequence,latestSequence:bankHistoryFetchSequenceRef.current})&&response.ok&&body.status==="ok")setBankDurableHistory(body as Row);
      }catch{/* retain last valid BANKNIFTY broker snapshot */}
    };
    if(pagePushStatus==="LIVE"){void poll();return()=>{active=false;};}
    let timer:number|undefined;
    const refresh=async()=>{if(!active)return;await poll();if(active)timer=window.setTimeout(()=>{void refresh();},30000);};
    void refresh();
    return()=>{active=false;if(timer!==undefined)window.clearTimeout(timer);};
  },[base,requestedBankExpiry,pagePushStatus]);
  useEffect(()=>{
    if(!activeBankExpiry)return;
    let active=true;
    const poll=async()=>{
      const requestSequence=++bankChartHistoryFetchSequenceRef.current;
      try{
        const query=activeBankExpiry?`&expiry=${encodeURIComponent(activeBankExpiry)}`:"";
        const response=await timedFetch(`${base}/api/v1/scanner/iv-skew-flip/timeseries?underlying=BANKNIFTY&window_seconds=1800&limit=20000${query}`,{cache:"no-store"});
        const body=await response.json();
        if(isCurrentPagePushRequest({active,requestSequence,latestSequence:bankChartHistoryFetchSequenceRef.current})&&response.ok&&body.status==="ok")setBankChartHistory(current=>mergeChartHistory(current,body as Row));
      }catch{/* retain last valid BANKNIFTY chart window */}
    };
    if(pagePushStatus==="LIVE"){void poll();return()=>{active=false;};}
    let timer:number|undefined;
    const refresh=async()=>{if(!active)return;await poll();if(active)timer=window.setTimeout(()=>{void refresh();},30000);};
    void refresh();
    return()=>{active=false;if(timer!==undefined)window.clearTimeout(timer);};
  },[base,activeBankExpiry,pagePushStatus]);
  const loadMoreAlerts=async()=>{
    if(loadingMoreAlerts||!hasMoreAlerts||!alertCursor)return;
    const requestSequence=++paginationSequenceRef.current;
    const query=new URLSearchParams({
      limit:"30",
      before_observed_at_ns:alertCursor.before_observed_at_ns,
      before_id:String(alertCursor.before_id),
    });
    setLoadingMoreAlerts(true);
    try{
      const response=await timedFetch(`${base}/api/latest-alert?${query.toString()}`,{cache:"no-store"});
      const body=await response.json();
      if(requestSequence!==paginationSequenceRef.current)return;
      if(!response.ok)throw new Error(apiError(body,"Could not load older alert history"));
      const rows=Array.isArray(body.alerts)?body.alerts as EarlyAlert[]:[];
      loadedOlderAlerts.current=true;
      setEarlyAlerts(current=>mergeIvAlerts(current,rows,500));
      setHasMoreAlerts(body.has_more===true);
      setAlertCursor(body.next_cursor&&typeof body.next_cursor==="object"?{
        before_observed_at_ns:String((body.next_cursor as Row).before_observed_at_ns),
        before_id:Number((body.next_cursor as Row).before_id),
      }:null);
      setAlertFetchError("");
    }catch(e){
      if(requestSequence===paginationSequenceRef.current)setAlertFetchError(e instanceof Error?e.message:"Could not load older alert history");
    }finally{
      setLoadingMoreAlerts(false);
    }
  };
  const appendRuntimeChart=useCallback((nextRuntime:Runtime,sampled:number,marketOpen:boolean)=>{
      // Keep exact sampler source identities, not a newer dashboard spot paired with older IV.
      for(const [stream,symbol,setHistory] of [["NIFTY_WEEKLY","NIFTY",setChartHistory],["BANKNIFTY_MONTHLY","BANKNIFTY",setBankChartHistory]] as const){
        const chain=nextRuntime.option_chains?.[stream],expiry=String(chain?.option_feed?.expiry??"");
        const metrics=Array.isArray(chain?.sampler?.live_metrics)?chain!.sampler!.live_metrics as Row[]:[];
        if(!expiry||chain?.expiry_selection?.selected_expiry&&chain.expiry_selection.selected_expiry!==expiry||!runtimeFresh(nextRuntime,sampled,Date.now(),marketOpen))continue;
        const rows:IvChartObservation[]=metrics.filter(row=>row.token&&row.underlying===symbol&&row.expiry===expiry&&sourceFresh(row.source_timestamp_ns,Date.now(),5000)&&sourceFresh(row.spot_timestamp_ns,Date.now(),5000)).map(row=>({token:String(row.token),strike:Number(row.strike),option_type:String(row.option_type),timestamp_ns:Number(row.source_timestamp_ns),iv_timestamp_ns:row.iv_source==="ANGEL_ONE"&&row.iv_live===true&&sourceFresh(row.iv_timestamp_ns,Date.now(),90000)?n(row.iv_timestamp_ns)??undefined:undefined,spot_timestamp_ns:n(row.spot_timestamp_ns)??undefined,spot_price:n(row.spot_price),iv:row.iv_source==="ANGEL_ONE"&&row.iv_live===true&&sourceFresh(row.iv_timestamp_ns,Date.now(),90000)?n(row.iv):null,iv_source:row.iv_source==="ANGEL_ONE"?"ANGEL_ONE":null}));
        if(rows.length)setHistory(current=>mergeChartHistory(current,{expiry,underlying:symbol,observations:rows,data_status:rows.filter(row=>row.iv!=null&&row.iv_timestamp_ns).length===(symbol==="NIFTY"?26:22)?"LIVE":rows.some(row=>row.iv!=null)?"PARTIAL":"SPOT_ONLY"}));
      }
  },[]);
  const statusFetchSequenceRef=useRef(0);
  const refresh=useCallback(async()=>{
    if(refreshPending.current)return;
    refreshPending.current=true;
    const requestSequence=++statusFetchSequenceRef.current;
    setBusy(true);
    setError("");
    try{
      const response=await timedFetch(`${base}/api/v1/scanner/iv-skew-flip/status`,{cache:"no-store"});
      const body=await response.json();
      if(requestSequence!==statusFetchSequenceRef.current)return;
      if(!response.ok) throw new Error(apiError(body,`Status HTTP ${response.status}`));
      const sampled=n(body.sampled_at_ms)??0;
      if(!validSample(sampled,Date.now(),sampleRef.current))return;
      sampleRef.current=sampled; receivedRef.current=Date.now();setSessionClock(receivedRef.current);
      setSample({at:sampled,marketOpen:typeof body.market_open==="boolean"?body.market_open:null,source:"REST RECOVERY",publisher:body.page_push_publisher??{}});
      const sharedRunner=(body.shared_runner??{}) as Row;
      const baseRuntime=(body.runtime??{}) as Row;
      const existingChains=(baseRuntime.option_chains&&typeof baseRuntime.option_chains==="object"?baseRuntime.option_chains:{}) as Record<string,Chain>;
      const expirySelections=(sharedRunner.option_expiry_selection&&typeof sharedRunner.option_expiry_selection==="object"?sharedRunner.option_expiry_selection:{}) as Record<string,Row>;
      const withMasterExpiry=(stream:string,symbol:string,expiryType:string):Chain=>{
        const existing=existingChains[stream]??{};
        const selection=expirySelections[symbol];
        return {
          ...existing,
          symbol:existing.symbol??symbol,
          expiry_type:existing.expiry_type??expiryType,
          expiry_selection:existing.expiry_selection??selection,
          option_feed:existing.option_feed??{status:"WAITING_FOR_SPOT"},
          sampler:existing.sampler??{status:"WAITING"},
        };
      };
      const runnerStatus=String(body.runner_status??baseRuntime.status??"STARTING_SHARED_RUNNER");
      const health=(baseRuntime.health&&typeof baseRuntime.health==="object"?baseRuntime.health:body.runner_health) as Runtime["health"];
      setEarlyAlertLive((baseRuntime.early_entry_alerts_by_underlying as Record<string,Row>|undefined)?.NIFTY??null);
      setBankEarlyAlertLive((baseRuntime.early_entry_alerts_by_underlying as Record<string,Row>|undefined)?.BANKNIFTY??null);
      const nextRuntime:Runtime={
        ...baseRuntime,
        status:typeof baseRuntime.status==="string"?baseRuntime.status:runnerStatus,
        health:health??{status:runnerStatus,reason:"Waiting for market-data startup",worker_alive:false,shared_runner_ready:body.shared_runner_ready===true,degraded:false},
        option_chains:{
          ...existingChains,
          NIFTY_WEEKLY:withMasterExpiry("NIFTY_WEEKLY","NIFTY","WEEKLY"),
          BANKNIFTY_MONTHLY:withMasterExpiry("BANKNIFTY_MONTHLY","BANKNIFTY","MONTHLY"),
        },
        market_data_connection:{...((baseRuntime.market_data_connection??{}) as Row),runner:sharedRunner},
      };
      setRuntime(nextRuntime);
      appendRuntimeChart(nextRuntime,sampled,body.market_open===true);
      const recoveredAlerts=Object.values(nextRuntime.early_entry_alerts_by_underlying??{}).flatMap(item=>Array.isArray(item.alerts)?item.alerts as EarlyAlert[]:[]);
      if(recoveredAlerts.length){
        setEarlyAlerts(current=>mergeIvAlerts(current,recoveredAlerts,loadedOlderAlerts.current?500:100));
        recoveredAlerts.forEach(row=>seenAlertIds.current.add(row.id));
      }
    }catch(e){
      // Preserve the last valid runtime snapshot, but never hide a failed
      // status request behind the generic "Waiting for backend diagnostics" UI.
      if(requestSequence===statusFetchSequenceRef.current){
        setError(e instanceof Error ? e.message : "Volatility Pulse Pro status request failed");
      }
    }finally{
      refreshPending.current=false;setBusy(false);
    }
  },[base,appendRuntimeChart]);
  useEffect(()=>{
    let active=true;
    let timer:number;
    const poll=async()=>{
      if(!active)return;
      if(pagePushStatus!=="LIVE"||Date.now()-receivedRef.current>8000)await refresh();
      if(active)timer=window.setTimeout(()=>void poll(),3000);
    };
    void poll();
    return()=>{active=false;window.clearTimeout(timer);};
  },[refresh,pagePushStatus]);
  useEffect(()=>{audioRef.current=alertAudioEnabled;},[alertAudioEnabled]);
  useEffect(()=>{
    if(!pagePushData)return;
    if(String(pagePushData.__event??"").toUpperCase()==="REMOVE"){
      const removedKeys=Array.isArray(pagePushData.remove_keys)
        ? pagePushData.remove_keys.filter((key):key is string=>typeof key==="string")
        : Array.isArray(pagePushData.keys)
          ? pagePushData.keys.filter((key):key is string=>typeof key==="string")
          : [];
      if(removedKeys.includes("runtime")){
        statusFetchSequenceRef.current+=1;
        receivedRef.current=0;
        setSample({at:0,marketOpen:null,source:"WAITING",publisher:{}});
        setRuntime(null);
        setChartHistory(null);
        setBankChartHistory(null);
        setEarlyAlertLive(null);
        setBankEarlyAlertLive(null);
        // REMOVE is terminal for this frame. Never re-apply a runtime
        // included in the same malformed mixed REMOVE message.
        return;
      }
    }
    if(Object.prototype.hasOwnProperty.call(pagePushData,"runtime")){
      const sampled=n(pagePushData.sampled_at_ms)??0;
      if(!validSample(sampled,Date.now(),sampleRef.current))return;
      statusFetchSequenceRef.current+=1;
      sampleRef.current=sampled;receivedRef.current=Date.now();setSessionClock(receivedRef.current);
      setSample({at:sampled,marketOpen:typeof pagePushData.market_open==="boolean"?pagePushData.market_open:null,source:"PAGE PUSH",publisher:(pagePushData.page_push_publisher??{}) as Row});
      setError("");
      if(!pagePushData.runtime){setRuntime(null);setEarlyAlertLive(null);setBankEarlyAlertLive(null);return;}
      const pushedRuntime=pagePushData.runtime as Runtime;
      setRuntime(pushedRuntime);
      appendRuntimeChart(pushedRuntime,sampled,pagePushData.market_open===true);
      const alertsByUnderlying=pushedRuntime.early_entry_alerts_by_underlying as Row|undefined;
      setEarlyAlertLive((alertsByUnderlying?.NIFTY??pushedRuntime.early_entry_alerts??null) as Row|null);
      setBankEarlyAlertLive((alertsByUnderlying?.BANKNIFTY??null) as Row|null);
      const niftyAlerts=alertsByUnderlying?.NIFTY&&typeof alertsByUnderlying.NIFTY==="object"?(alertsByUnderlying.NIFTY as Row).alerts:[];
      const bankAlerts=alertsByUnderlying?.BANKNIFTY&&typeof alertsByUnderlying.BANKNIFTY==="object"?(alertsByUnderlying.BANKNIFTY as Row).alerts:[];
      const pushedAlerts=[...(Array.isArray(niftyAlerts)?niftyAlerts as EarlyAlert[]:[]),...(Array.isArray(bankAlerts)?bankAlerts as EarlyAlert[]:[])];
      const fresh=freshEarlyEntryAlerts(pushedAlerts,seenAlertIds.current);
      if(pushedAlerts.length){
        setEarlyAlerts(current=>mergeIvAlerts(current,pushedAlerts,loadedOlderAlerts.current?500:100));
        const newest=pushedAlerts.filter(alert=>Number.isFinite(alert.id));
        newest.forEach(alert=>seenAlertIds.current.add(alert.id));
        if(seenAlertIds.current.size>500){const keep=new Set(newest.map(alert=>alert.id));seenAlertIds.current=keep;}
        if(String(pagePushData.__event??"").toUpperCase()!=="SNAPSHOT"&&audioRef.current&&runtimeFresh(pushedRuntime,sampled,Date.now(),pagePushData.market_open===true)&&fresh.some(row=>{const symbol=row.underlying??"NIFTY";const stream=symbol==="NIFTY"?"NIFTY_WEEKLY":"BANKNIFTY_MONTHLY";return isActiveIvEntryAlert(row,alertsByUnderlying?.[symbol],pushedRuntime.option_chains?.[stream],symbol);}))playEarlyAlertTone();
      }
    }
  },[pagePushData,appendRuntimeChart]);
  async function fetchBrokerSnapshot(underlying: "NIFTY"|"BANKNIFTY" = "NIFTY"){
    const requestSequence=++brokerSnapshotSequenceRef.current;
    setSnapshotBusy(true);setSnapshotNotice("");setError("");
    try{
      const response=await timedFetch(`${base}/api/v1/scanner/iv-skew-flip/snapshot?underlying=${underlying}`,{method:"POST",cache:"no-store"});
      const body=await response.json();
      if(requestSequence!==brokerSnapshotSequenceRef.current)return;
      if(!response.ok)throw new Error(apiError(body,"Angel One broker snapshot failed"));
      setSnapshotNotice(`${underlying} Angel One saved ${fmt(body.saved_contracts,0)}/${fmt(body.expected_contracts,0)} contracts • IV received ${fmt(body.iv_received_contracts,0)} • ${String(body.expiry??"")}`);
      const expiry=String(body.expiry??(underlying==="NIFTY"?requestedExpiry:requestedBankExpiry));
      const historySequence=underlying==="NIFTY"?++durableHistoryFetchSequenceRef.current:++bankHistoryFetchSequenceRef.current;
      const history=await timedFetch(`${base}/api/v1/scanner/iv-skew-flip/history?underlying=${underlying}${expiry?`&expiry=${encodeURIComponent(expiry)}`:""}`,{cache:"no-store"});
      const saved=await history.json();
      if(requestSequence===brokerSnapshotSequenceRef.current&&expiryRef.current[underlying]===expiry&&history.ok&&saved.status==="ok"&&saved.expiry===expiry){
        if(underlying==="NIFTY"&&historySequence===durableHistoryFetchSequenceRef.current)setDurableHistory(saved as Row);
        if(underlying==="BANKNIFTY"&&historySequence===bankHistoryFetchSequenceRef.current)setBankDurableHistory(saved as Row);
      }
      if(requestSequence===brokerSnapshotSequenceRef.current){
        const chartSequence=underlying==="NIFTY"?++chartHistoryFetchSequenceRef.current:++bankChartHistoryFetchSequenceRef.current;
        const chartQuery=expiry?`&expiry=${encodeURIComponent(expiry)}`:"";
        const chart=await timedFetch(`${base}/api/v1/scanner/iv-skew-flip/timeseries?underlying=${underlying}&window_seconds=1800&limit=20000${chartQuery}`,{cache:"no-store"});
        const chartBody=await chart.json();
        if(requestSequence===brokerSnapshotSequenceRef.current&&expiryRef.current[underlying]===expiry&&chart.ok&&chartBody.status==="ok"&&chartBody.expiry===expiry){
          if(underlying==="NIFTY"&&chartSequence===chartHistoryFetchSequenceRef.current)setChartHistory(current=>mergeChartHistory(current,chartBody as Row));
          if(underlying==="BANKNIFTY"&&chartSequence===bankChartHistoryFetchSequenceRef.current)setBankChartHistory(current=>mergeChartHistory(current,chartBody as Row));
        }
      }
    }catch(e){if(requestSequence===brokerSnapshotSequenceRef.current)setSnapshotNotice(e instanceof Error?e.message:"Angel One broker snapshot failed");}
    finally{if(requestSequence===brokerSnapshotSequenceRef.current)setSnapshotBusy(false);}
  }
  const snapshotFresh=sample.at>0&&sessionClock-sample.at<12000&&sessionClock-sample.at>=-5000&&sessionClock-receivedRef.current<12000;
  const liveAllowed=snapshotFresh&&runtimeFresh(runtime,sample.at,sessionClock,sample.marketOpen);
  const liveNifty=runtime?.option_chains?.[selectedNifty];
  const liveBank=runtime?.option_chains?.BANKNIFTY_MONTHLY;
  const nifty=useMemo(()=>mergeChain(liveNifty??{},durableHistory,liveAllowed,sessionClock,"NIFTY"),[liveNifty,durableHistory,liveAllowed,sessionClock]);
  const bank=useMemo(()=>mergeChain(liveBank??{},bankDurableHistory,liveAllowed,sessionClock,"BANKNIFTY"),[liveBank,bankDurableHistory,liveAllowed,sessionClock]);
  const liveFeed=nifty.option_feed??{},liveNiftySampler=nifty.sampler??{};
  const spotFeed = runtime?.spot_feed && typeof runtime.spot_feed === "object" ? runtime.spot_feed as Row : {};
  const spot = spotFeed.spot && typeof spotFeed.spot === "object" ? spotFeed.spot as Row : {};
  const niftySpot=useMemo(()=>clockedSpot((spot.NIFTY??{}) as Row,liveAllowed,sessionClock),[spot.NIFTY,liveAllowed,sessionClock]);
  const bankSpot=useMemo(()=>clockedSpot((spot.BANKNIFTY??{}) as Row,liveAllowed,sessionClock),[spot.BANKNIFTY,liveAllowed,sessionClock]);
  const spotTransport=(spotFeed.transport&&typeof spotFeed.transport==="object"?spotFeed.transport:{}) as Row;
  const spotValidation=(spotFeed.record_validation&&typeof spotFeed.record_validation==="object"?spotFeed.record_validation:{}) as Row;
  const niftyExchangeAge=spotTransport.last_exchange_tick_received_age_seconds_by_exchange_type;
  const niftyRawFrameAge=spotTransport.last_raw_frame_age_seconds_by_exchange_group;
  const running=snapshotFresh&&runtime?.status==="RUNNING";
  const scheduledTradingWindow=snapshotFresh&&sample.marketOpen===true;
  const marketSessionLabel=!snapshotFresh||sample.marketOpen===null?"UNKNOWN":scheduledTradingWindow?"OPEN":"CLOSED";
  // Keep process lifecycle separate from market-data readiness. A disabled or
  // unavailable feed is not automatically a disconnected socket.
  const runnerSnapshot = snapshotFresh?runtime?.market_data_connection?.runner:undefined;
  const runnerTransport = runnerSnapshot?.event_transport && typeof runnerSnapshot.event_transport === "object" ? runnerSnapshot.event_transport as Row : {};
  const runnerLanes = runnerTransport.lanes && typeof runnerTransport.lanes === "object" ? runnerTransport.lanes as Row : {};
  const runnerJournal = runnerSnapshot?.observation_journal && typeof runnerSnapshot.observation_journal === "object" ? runnerSnapshot.observation_journal as Row : {};
  const runnerAdmission = runnerJournal.admission && typeof runnerJournal.admission === "object" ? runnerJournal.admission as Row : {};
  const runnerRecorder = runnerJournal.recorder && typeof runnerJournal.recorder === "object" ? runnerJournal.recorder as Row : {};
  const pagePushPublisher = snapshotFresh?sample.publisher:{};
  const laneStatuses = (["spot", "options", "futures"] as const).map((lane) => {
    const state = runnerLanes[lane] && typeof runnerLanes[lane] === "object" ? runnerLanes[lane] as Row : {};
    return lane.toUpperCase() + ": " + String(state.status ?? "UNKNOWN");
  }).join(" • ");
  const queueAges = (["spot", "options", "futures"] as const).map((lane) => {
    const state = runnerLanes[lane] && typeof runnerLanes[lane] === "object" ? runnerLanes[lane] as Row : {};
    return n(state.oldest_queued_age_ns) === null ? null : Number(state.oldest_queued_age_ns) / 1e6;
  });
  const oldestEventQueueAgeMs=queueAges.every((value):value is number=>value!==null)?Math.max(...queueAges):null;
  const runnerEnabled = runnerSnapshot?.enabled === true;
  const runnerKnown = !!runnerSnapshot && typeof runnerSnapshot === "object";
  const sharedRunnerReady = snapshotFresh&&runtime?.health?.shared_runner_ready === true;
  const telegramConfig = runtime?.telegram_configuration;
  const telegramConfigured = runtime?.telegram_configured === true || telegramConfig?.configured === true || (telegramConfig?.bot_token_present === true && telegramConfig?.chat_id_present === true);
  const telegramConfigKnown = runtime?.telegram_configured === true || runtime?.telegram_configured === false || typeof telegramConfig?.configured === "boolean" || typeof telegramConfig?.bot_token_present === "boolean" || typeof telegramConfig?.chat_id_present === "boolean";
  const telegramDeliveryStatus = String(runtime?.telegram_delivery?.status ?? (telegramConfigured ? "CHECKING" : "WAITING_CONFIG"));
  const brokerIvHealth = runtime?.broker_iv && typeof runtime.broker_iv === "object" ? runtime.broker_iv as Row : {};
  const brokerIvChains = brokerIvHealth.chains && typeof brokerIvHealth.chains === "object" ? brokerIvHealth.chains as Row : {};
  const niftyBrokerIv = brokerIvChains.NIFTY_WEEKLY && typeof brokerIvChains.NIFTY_WEEKLY === "object" ? brokerIvChains.NIFTY_WEEKLY as Row : {};
  const bankBrokerIv = brokerIvChains.BANKNIFTY_MONTHLY && typeof brokerIvChains.BANKNIFTY_MONTHLY === "object" ? brokerIvChains.BANKNIFTY_MONTHLY as Row : {};
  const brokerIvReady = liveAllowed&&niftyBrokerIv.status === "LIVE"&&bankBrokerIv.status === "LIVE"&&nifty.sampler?.iv_live_count===26&&bank.sampler?.iv_live_count===22;
  const brokerStatus=(item:Row)=>{if(!snapshotFresh)return "UNKNOWN";if(marketSessionLabel==="CLOSED"&&item.error_category==="BROKER_NO_DATA")return "CLOSED • NO BROKER IV";const status=String(item.status??"WAITING");if(status==="ERROR"||item.error_category)return status+" • "+String(item.error_category??"BROKER FAILURE");if(!liveAllowed)return marketSessionLabel==="CLOSED"?"LAST / WAITING • CLOSED":"NOT LIVE";const count=item===niftyBrokerIv?Number(nifty.sampler?.iv_live_count):Number(bank.sampler?.iv_live_count);return status==="LIVE"&&count!==(item===niftyBrokerIv?26:22)?count>0?"PARTIAL":"NOT LIVE":status;};
  const ivRunnerLabel = !snapshotFresh?"HEALTH UNKNOWN":runtime?.health?.status ?? (runtime?.status === "RUNNING" ? "STARTING" : "CHECKING");
  const sharedRunnerLabel = !runnerKnown ? "CHECKING"
    : runnerSnapshot?.state === "UNAVAILABLE" ? "UNAVAILABLE"
    : runnerSnapshot?.state === "NOT_INITIALIZED" ? "NOT INITIALIZED"
    : !runnerEnabled ? "STOPPED"
    : sharedRunnerReady ? "READY" : "BOOTSTRAPPING";
  // Session state never controls either runner lifecycle. Feed state is derived
  // independently from per-index fresh/stale spot records.
  const niftyFreshSpot = niftySpot.fresh === true;
  const bankFreshSpot = bankSpot.fresh === true;
  const anyFreshSpot = niftyFreshSpot || bankFreshSpot;
  const bothFreshSpots = niftyFreshSpot && bankFreshSpot;
  const anyStaleSpot = niftySpot.quote_status === "LAST_KNOWN_STALE" || bankSpot.quote_status === "LAST_KNOWN_STALE";
  const marketFeedLabel = !snapshotFresh?"HEALTH UNKNOWN":marketSessionLabel==="CLOSED"?n(niftySpot.price)!==null||n(bankSpot.price)!==null?"LAST KNOWN • MARKET CLOSED":"MARKET CLOSED • NO SAVED SPOT":bothFreshSpots ? "LIVE • BOTH INDICES"
    : niftyFreshSpot ? "PARTIAL • NIFTY LIVE"
    : bankFreshSpot ? "PARTIAL • BANKNIFTY LIVE"
    : anyStaleSpot ? "LAST DATA • STALE"
    : scheduledTradingWindow ? "WAITING FOR TICKS" : "NO LIVE TICKS";
  // Persisted alert history is not an active signal. A historical row may
  // retain EARLY_ENTRY after the live engine has returned to WATCH; gate both
  // active-entry panels on the current per-index runtime state.
  const activeNiftyAlert = liveAllowed
    ? earlyAlerts.find(row => isActiveIvEntryAlert(row,earlyAlertLive,liveNifty,"NIFTY")) ?? null
    : null;
  const activeBankAlert = liveAllowed
    ? earlyAlerts.find(row => isActiveIvEntryAlert(row,bankEarlyAlertLive,liveBank,"BANKNIFTY")) ?? null
    : null;
  const niftyExpiry=String((nifty.option_feed??{}).expiry_type??"");
  return <main className="space-y-4 p-3 sm:p-5 theme-text">
    <header className="flex flex-col gap-3 sm:flex-row sm:items-end sm:justify-between">
      <div><div className="flex items-center gap-2 text-xs font-bold uppercase tracking-[0.16em] theme-accent"><Activity size={15}/> Live Options Analytics</div><h1 className="mt-1 text-2xl font-extrabold tracking-tight sm:text-3xl">{runtime?.scanner_name??"Volatility Pulse Pro"}</h1><p className="mt-1 text-sm theme-muted">IV Skew · IV Flip · Gamma Blast • NIFTY Weekly + BANKNIFTY Monthly • Angel One broker-native IV + full option quotes • calculations use latest valid broker observations; source age is diagnostic • contract identity and sequence are validated • NIFTY Monthly remains disabled</p></div>
      <div className="flex flex-wrap items-center gap-2">
        <button type="button" onClick={()=>void refresh().catch(e=>setError(e instanceof Error?e.message:String(e)))} disabled={busy} aria-busy={busy} className="inline-flex items-center gap-2 rounded-xl border-2 border-slate-300 dark:border-slate-600 theme-surface px-3 py-2 text-sm disabled:opacity-60"><RefreshCw size={15} className={busy?"animate-spin":""}/> {busy?"Refreshing…":"Refresh"}</button>
        <button onClick={()=>void fetchBrokerSnapshot()} disabled={!running||snapshotBusy} className="rounded-xl border-2 border-slate-300 dark:border-slate-600 theme-surface px-3 py-2 text-sm font-bold disabled:opacity-50">{snapshotBusy?"Fetching broker…":"Fetch NIFTY Broker IV + Chain"}</button>
        <span className={`rounded-xl border-2 px-3 py-2 text-sm font-bold ${snapshotFresh?"border-emerald-500/40 text-emerald-700":"border-amber-500/40 text-amber-700"}`}>{!snapshotFresh?"RECOVERING":sample.source==="PAGE PUSH"?"PUSH LIVE":"REST RECOVERY"}</span>
      </div>
    </header>
      <section aria-label="System health" className="rounded-2xl border-2 border-slate-300 dark:border-slate-600 theme-surface p-3 space-y-3">
        <div className="flex flex-wrap items-center gap-2 text-xs">
          <span title={runtime?.health?.reason??"IV scanner process lifecycle"} className={`rounded-full border-2 px-3 py-2 font-bold ${ivRunnerLabel==="RUNNING"?"border-emerald-500/50 text-emerald-700":ivRunnerLabel==="ERROR"||ivRunnerLabel==="STOPPED"?"border-rose-500/50 text-rose-700":"border-amber-500/50 text-amber-700"}`}>{ivRunnerLabel==="RUNNING"?<Wifi size={13} className="inline"/>:<WifiOff size={13} className="inline"/>} IV RUNNER • {ivRunnerLabel}</span>
          <span title="Shared market-data runner lifecycle; independent of market session" className={`rounded-full border-2 px-3 py-2 font-bold ${sharedRunnerReady?"border-emerald-500/50 text-emerald-700":sharedRunnerLabel==="STOPPED"||sharedRunnerLabel==="UNAVAILABLE"?"border-rose-500/50 text-rose-700":"border-amber-500/50 text-amber-700"}`}><Wifi size={13} className="inline"/> SHARED RUNNER • {sharedRunnerLabel}</span>
          <span title="Derived from the freshest NIFTY and BANKNIFTY spot records" className={`rounded-full border-2 px-3 py-2 font-bold ${bothFreshSpots?"border-emerald-500/50 text-emerald-700":anyFreshSpot||anyStaleSpot?"border-amber-500/50 text-amber-700":"border-slate-400/60 theme-muted"}`}>MARKET FEED • {marketFeedLabel}</span>
          <span title={`Angel One Greeks worker ${String(brokerIvHealth.status??"CHECKING")} • NIFTY ${String(niftyBrokerIv.status??"WAITING")} ${fmt(niftyBrokerIv.fresh_contracts,0)}/${fmt(niftyBrokerIv.expected_contracts,0)} • BANKNIFTY ${String(bankBrokerIv.status??"WAITING")} ${fmt(bankBrokerIv.fresh_contracts,0)}/${fmt(bankBrokerIv.expected_contracts,0)} • capture timestamp is not an exchange tick`} className={`rounded-full border-2 px-3 py-2 font-bold ${brokerIvReady?"border-emerald-500/50 text-emerald-700":brokerIvHealth.status==="RUNNING"?"border-amber-500/50 text-amber-700":"border-slate-400/60 theme-muted"}`}>BROKER IV • {brokerIvReady?"BOTH LIVE":brokerStatus(niftyBrokerIv)+" / "+brokerStatus(bankBrokerIv)}</span>
          <span title="Server NSE session calendar • separate from transport" className={`rounded-full border-2 px-3 py-2 font-bold ${scheduledTradingWindow?"border-emerald-500/50 text-emerald-700":"border-slate-400/60 theme-muted"}`}>MARKET • {marketSessionLabel} • IST</span>
        </div>
        <div className="flex flex-wrap gap-2 text-[11px] theme-muted">
          <span className="rounded-lg border theme-border px-2 py-1">Universe refresh {fmt(runtime?.refresh_seconds,0)}s</span>
          <span className="rounded-lg border theme-border px-2 py-1">Signal evaluation {fmt(runtime?.signal_evaluation_seconds,0)}s</span>
          <span className="rounded-lg border theme-border px-2 py-1">Orders OFF</span>
          {runtime?.health?.last_refresh_age_ms!=null&&<span className="rounded-lg border theme-border px-2 py-1">IV refresh age {age(runtime.health.last_refresh_age_ms)}</span>}
        </div>
        <p className="text-xs theme-muted" role="status">{runtime?.health?.reason??"Waiting for backend health diagnostics."} {marketSessionLabel==="UNKNOWN"?"• Market state not confirmed.":scheduledTradingWindow?"• During the market window, fresh broker ticks are required for MARKET FEED • LIVE.":"• Market closed: no fresh ticks expected."} {runtime?.health?.worker_alive===true?"• IV worker alive":runtime?.health?.worker_alive===false?"• IV worker not alive":""} {sharedRunnerLabel==="BOOTSTRAPPING"?"• Shared feed bootstrap is pending":""}</p>
      </section>
    <div className="rounded-lg border theme-border theme-surface px-3 py-2 text-xs theme-muted"><span className="font-bold theme-text">Primary alert IV: Angel One Broker Native</span> • Model IV: independent source-labelled Skew / Flip signal lane • No automatic source switching or local IV fallback</div>
    <ModelIVPanel lane={runtime?.model_iv??{}} liveAllowed={liveAllowed} now={sessionClock}/>
    <div className="grid grid-cols-2 gap-2"><Metric label="Browser update" value={snapshotFresh?sample.source:"RECOVERING"} sub={`Source age ${age(sample.at?Math.max(0,sessionClock-sample.at):null)} • socket ${pagePushStatus}`}/><Metric label="Broker IV by index" value={`NIFTY ${brokerStatus(niftyBrokerIv)} / BANK ${brokerStatus(bankBrokerIv)}`} sub={`NIFTY ${fmt(nifty.sampler?.iv_live_count??0,0)}/26 • BANK ${fmt(bank.sampler?.iv_live_count??0,0)}/22 • ${String(niftyBrokerIv.broker_error_code??"")} ${String(bankBrokerIv.broker_error_code??"")}`}/></div>
    <section aria-label="Scanner at a glance" className="grid grid-cols-2 gap-2 sm:grid-cols-4"><Metric label="NIFTY Spot" value={fmt(niftySpot.price)} sub={`${niftySpot.fresh===true?"LIVE":n(niftySpot.price)!==null?"LAST KNOWN":"WAITING"} • Feed age ${age(niftySpot.age_ms)}`}/><Metric label="ATM Strike" value={fmt(liveFeed.atm_strike??nifty.option_feed?.atm_strike,0)} sub={`Expiry ${String(liveFeed.expiry??"—")}`}/><Metric label="Option Chain" value={String(liveFeed.status??"WAITING")} sub={`${fmt(liveFeed.fresh_contracts??liveFeed.available_contracts,0)} live contracts`}/><Metric label="IV Data" value={brokerStatus(niftyBrokerIv)} sub={`Broker IV ${fmt(liveNiftySampler.iv_live_count,0)}/${fmt(liveNifty?.universe_tokens??26,0)} • OI ${fmt(liveNiftySampler.oi_live_count,0)}`}/></section>
    <section className="rounded-2xl border-2 border-slate-300 dark:border-slate-600 theme-surface p-4 space-y-3" aria-live="polite">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div><h2 className="font-extrabold tracking-tight theme-text">NIFTY Weekly + BANKNIFTY Monthly Early-Entry Alerts</h2><p className="mt-1 text-xs theme-muted">Independent per-index history, cooldown and Telegram delivery • IV + volume momentum • OI wall rejection • live-data freshness guards • alert-only, no orders</p></div>
        <div className="flex flex-wrap items-center gap-2">
          <span className="rounded-full border-2 border-slate-300 dark:border-slate-600 px-2 py-1 text-xs">{activeNiftyAlert?"EARLY_ENTRY":"WATCH"}</span><span title={telegramConfigured?"Telegram credentials are configured; delivery state is shown separately":telegramConfigKnown?`Missing: ${(telegramConfig?.missing??["Telegram credentials"]).join(", ")}`:"Waiting for Telegram configuration diagnostics"} className={`rounded-full border-2 px-2 py-1 text-xs font-bold ${telegramConfigured&&runtime?.telegram_delivery?.worker_alive===true&&["READY","SENT"].includes(telegramDeliveryStatus)?"border-emerald-500/50 text-emerald-700":telegramConfigKnown?"border-amber-500/50 text-amber-700":"border-slate-400/60 theme-muted"}`}>Telegram {!snapshotFresh?"HEALTH UNKNOWN":telegramConfigured?`CONFIGURED • ${runtime?.telegram_delivery?.worker_alive===true?telegramDeliveryStatus:"WORKER NOT CONFIRMED"}`:telegramConfigKnown?"CONFIG REQUIRED":"CHECKING"}</span>
          <button type="button" onClick={()=>setAlertAudioEnabled(v=>!v)} className="rounded-lg border-2 border-slate-300 dark:border-slate-600 px-3 py-2 text-xs font-bold" aria-pressed={alertAudioEnabled}>{alertAudioEnabled?"Sound ON":"Sound OFF"}</button>
        </div>
      </div>
      {alertFetchError&&<p className="text-xs text-amber-600">{alertFetchError}</p>}
      {activeNiftyAlert ? (()=>{const alert=activeNiftyAlert;return <div className="rounded-xl border border-emerald-500/40 bg-emerald-500/10 p-3">
        <div className="flex flex-wrap items-center justify-between gap-2"><b className="text-sm text-emerald-700">{alert.underlying??"NIFTY"} EARLY ENTRY • {alert.direction}</b><span className="text-xs theme-muted">{alert.strategy.replaceAll("_"," ")}</span></div>
        <div className="mt-2 grid grid-cols-2 gap-2 sm:grid-cols-4 text-sm">
          <div><span className="theme-muted text-xs">Contract</span><b className="block">{alert.strike} {alert.option_type}</b></div>
          <div><span className="theme-muted text-xs">Expiry</span><b className="block">{alert.expiry}</b></div>
          <div><span className="theme-muted text-xs">Spot at signal</span><b className="block">{fmt(alert.spot)}</b></div>
          <div><span className="theme-muted text-xs">Premium</span><b className="block">{fmt(alert.premium)}</b></div>
        </div><p className="mt-2 text-xs theme-muted">{alert.reason??"Signal criteria met"} • IV Δ {delta(alert.iv_change_points," pt",3)} • Volume {fmt(alert.volume_ratio)}x</p>
      </div>;})() : <div className="rounded-xl border-2 border-slate-300 dark:border-slate-600 theme-surface-2 p-3 text-sm theme-muted">Abhi koi active EARLY_ENTRY alert nahi hai. WATCH / historical alerts ko active entry signal nahi maana jayega.</div>}
      <div className="flex flex-wrap gap-2">{["ALL","NIFTY","BANKNIFTY"].map(symbol=><button key={symbol} onClick={()=>setHistoryFilter(symbol)} className={`rounded-lg border px-3 py-2 text-xs ${historyFilter===symbol?"theme-surface-2 font-bold":""}`}>{symbol} alerts</button>)}</div>
      <div className="grid grid-cols-1 sm:grid-cols-2 gap-2">{(["NIFTY_WEEKLY","BANKNIFTY_MONTHLY"] as const).map(stream=>{
        const notice=runtime?.session_live_notice??{};
        const deliveries=(notice.by_stream??{}) as Record<string,Row>;
        const readiness=(notice.readiness??{}) as Record<string,unknown>;
        const delivery=deliveries[stream];
        const status=!snapshotFresh?"UNKNOWN":String(delivery?.status??"NOT CONFIRMED");
        return <Metric key={stream} label={`${stream.replace("_"," ")} · opening notice`} value={status} sub={!snapshotFresh?"Runtime status unavailable":`${String(notice.session_date??"—")} • ${String(readiness[stream]??"WAITING").replaceAll("_"," ")}${delivery?.last_error?` • ${String(delivery.last_error)}`:""}`}/>;
      })}</div>
      <p className="text-xs theme-muted">One readiness notice per index per NSE trading session, after actual spot, exact option roster and native IV coverage are verified. Readiness is not a trade entry. Telegram trade alerts keep priority.</p>
      <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">{(["NIFTY","BANKNIFTY"] as const).map(symbol=>{
        const live=symbol==="NIFTY"?earlyAlertLive:bankEarlyAlertLive;
        const warning=live?.pressure_warning as Row|null|undefined;
        const visible=snapshotFresh&&marketSessionLabel!=="CLOSED"&&["PRE_MOVE","CONTINUATION"].includes(String(warning?.state));
        const diagnostics=live?.evaluation_diagnostics as Row|undefined;
        const calibration=diagnostics?.volatility_calibration as Row|undefined;
        const structure=diagnostics?.market_structure as Row|undefined;
        const opening=structure?.opening_range as Row|null|undefined;
        const regime=structure?.regime as Row|null|undefined;
        const support=structure?.support as Row|null|undefined;
        const resistance=structure?.resistance as Row|null|undefined;
        const failedBreakout=structure?.failed_breakout as Row|null|undefined;
        const directional=diagnostics?.directional_context as Record<string,Row>|undefined;
        return <div key={symbol} className="rounded-lg border border-slate-400/30 p-2 text-xs">
          <b className="theme-text">{symbol} • Option pressure</b>
          {visible&&warning?<><p className="mt-1 font-bold text-amber-700 dark:text-amber-300">{warning.state==="CONTINUATION"?"CONTINUATION • NO NEW ENTRY":warning.reason==="OI_MISSING"?"PRE MOVE • OI MISSING":"PRE MOVE • OI PENDING"} • {String(warning.direction)}</p>
            <p className="mt-1 theme-muted">{fmt(warning.strike,0)} {String(warning.option_type)} · IV {fmt(warning.iv_change_points)} · Volume {fmt(warning.volume_ratio)}× · {fmt(warning.qualified_strikes,0)} strikes</p>
            <p className="theme-muted">Observation {sampleTime(warning.source_timestamp_ns)} • Watch only, no entry or Telegram trade alert.</p></>:<p className="mt-1 theme-muted">{!snapshotFresh?"Status unavailable":marketSessionLabel==="CLOSED"?"Market closed":String(diagnostics?.reason??"No qualified pressure or continuation")}</p>}
          {snapshotFresh&&marketSessionLabel!=="CLOSED"&&structure&&<div className="mt-2 border-t theme-border pt-2 theme-muted">
            <b>Market structure • advisory</b>
            <p>Opening high / low: {fmt(opening?.high)} / {fmt(opening?.low)} · {String(opening?.zone??"UNAVAILABLE")}</p>
            <p>Regime: {String(regime?.label??"UNAVAILABLE")} · Efficiency {fmt(regime?.efficiency)}</p>
            <p>Observed support {fmt(support?.price)} · Resistance {fmt(resistance?.price)}</p>
            {failedBreakout&&<p className="font-bold text-amber-700 dark:text-amber-300">Failed breakout observation: {String(failedBreakout.side)}</p>}
            {directional&&<p>Bullish: {String(directional.BULLISH?.label??"UNAVAILABLE").replaceAll("_"," ")} · Bearish: {String(directional.BEARISH?.label??"UNAVAILABLE").replaceAll("_"," ")}</p>}
            <p>No entry veto • {String(structure.quality??"UNAVAILABLE")}</p>
          </div>}
          {snapshotFresh&&marketSessionLabel!=="CLOSED"&&calibration&&<div className="mt-2 border-t theme-border pt-2 theme-muted">
            <b>Volatility calibration • research only</b>
            <p>{calibration.status==="READY"?`Range ${fmt(calibration.current_range)} / live ${fmt(calibration.fixed_limit)} / shadow ${fmt(calibration.shadow_limit)} pts`:String(calibration.status??"WARMING")}</p>
            {calibration.status==="READY"&&<p>Live range: {calibration.fixed_pass===true?"PASS":"FAIL"} · Shadow range: {calibration.shadow_pass===true?"PASS":"FAIL"} · No authorization change</p>}
          </div>}
        </div>;
      })}</div>
      {snapshotFresh&&n(runtime?.telegram_delivery?.provider_pause_until_ns)!==null&&Number(runtime?.telegram_delivery?.provider_pause_until_ns)/1e6>sessionClock&&<p className="rounded-lg border border-amber-500/40 px-2 py-1 text-xs text-amber-700 dark:text-amber-300">Telegram rate limit — queued messages paused until {sampleTime(runtime?.telegram_delivery?.provider_pause_until_ns)}. No new attempts consumed during pause.</p>}
      <div className="grid grid-cols-2 gap-2">{["NIFTY","BANKNIFTY"].map(symbol=><Metric key={symbol} label={`${symbol} Telegram`} value={!snapshotFresh?"UNKNOWN":telegramConfigured?runtime?.telegram_delivery?.worker_alive===true?"AUTO / "+String(((runtime.telegram_delivery.by_underlying??{}) as Record<string,Row>)[symbol]?.status??"READY"):"WORKER UNKNOWN":"CONFIG REQUIRED"} sub={`Last recorded delivery: ${earlyAlerts.find(row=>(row.underlying??"NIFTY")===symbol)?.delivery_status??"No saved alert"}`}/>)}</div>
      <div className="overflow-x-auto"><table className="w-full min-w-[880px] text-left text-xs">
        <thead className="theme-muted"><tr>{["Time (IST)","Index","Strategy","Contract","Direction","Spot","State","Delivery","Conditions / saved values"].map(label=><th key={label} className="border-b theme-border px-2 py-2">{label}</th>)}</tr></thead>
        <tbody>{earlyAlerts.filter(row=>historyFilter==="ALL"||(row.underlying??"NIFTY")===historyFilter).length===0?<tr><td colSpan={9} className="px-2 py-4 theme-muted">No saved early-entry alerts yet.</td></tr>:earlyAlerts.filter(alert=>historyFilter==="ALL"||(alert.underlying??"NIFTY")===historyFilter).map(alert=>{const checks=alert.metadata?.checks&&typeof alert.metadata.checks==="object"?alert.metadata.checks as Row:{};return <tr key={alert.id} className="border-b theme-border align-top">
          <td className="px-2 py-2 whitespace-nowrap">{sampleTime(alert.observed_at_ns)}</td><td className="px-2 py-2 font-bold">{alert.underlying??"NIFTY"}</td><td className="px-2 py-2">{alert.strategy.replaceAll("_"," ")}</td><td className="px-2 py-2">{alert.strike} {alert.option_type}<span className="block theme-muted">{alert.expiry}</span></td><td className="px-2 py-2">{alert.direction}</td><td className="px-2 py-2">{fmt(alert.spot)}</td><td className="px-2 py-2"><span className="rounded-md border-2 border-slate-300 dark:border-slate-600 px-2 py-1">{alert.state}</span></td><td className="px-2 py-2">{alert.delivery_status??"—"}</td>
          <td className="px-2 py-2"><details className="min-w-[220px]"><summary className="cursor-pointer font-bold text-blue-600">View {Object.keys(checks).length} checks</summary><div className="mt-2 space-y-2">{Object.entries(checks).map(([name,value])=>{const item=value&&typeof value==="object"?value as Row:{};return <div key={name} className="rounded border-2 border-slate-300 dark:border-slate-600 p-2"><div className="flex items-center justify-between gap-2"><b>{name.replaceAll("_"," ")}</b><span className={item.passed===true?"text-emerald-600":item.passed===false?"text-rose-600":"theme-muted"}>{item.passed===true?"PASS":item.passed===false?"FAIL":"RECORDED"}</span></div><pre className="mt-1 whitespace-pre-wrap break-words text-[10px] theme-muted">{JSON.stringify(item,null,2)}</pre></div>})}</div><pre className="mt-2 whitespace-pre-wrap break-words text-[10px] theme-muted">{JSON.stringify(alert.metadata?.live_quotes??{},null,2)}</pre></details></td>
        </tr>})}</tbody>
      </table></div>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="text-[11px] theme-muted">Showing {earlyAlerts.filter(row=>historyFilter==="ALL"||(row.underlying??"NIFTY")===historyFilter).length} saved alerts • newest first (swipe for checks)</span>
        {hasMoreAlerts&&<button type="button" onClick={()=>void loadMoreAlerts()} disabled={loadingMoreAlerts} className="rounded-lg border-2 border-slate-300 dark:border-slate-600 px-3 py-2 text-xs font-bold disabled:opacity-50">{loadingMoreAlerts?"Loading older alerts…":"Load older alerts"}</button>}
      </div>
      <p className="text-[10px] theme-muted">History is loaded from saved alert events using a timestamp + ID cursor, so equal timestamps do not skip or repeat rows. Sound browser permission ke bina default OFF hai. Sound ON karne par sirf naye EARLY_ENTRY alert par local beep hoga. Ye dashboard kisi broker order ko place nahi karta.</p>
    </section>
    {snapshotNotice&&<div role="status" className="rounded-xl border-2 border-slate-300 dark:border-slate-600 p-3 text-sm theme-muted">{snapshotNotice} • broker snapshot saved as LAST data</div>}
    {error&&<div role="alert" className="rounded-xl border border-rose-500/40 bg-rose-500/10 p-3 text-sm text-rose-600">{error}</div>}
    <section className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-3"><h2 className="text-xl font-bold theme-text">NIFTY Weekly Option Chain</h2><span className="rounded-lg border-2 border-slate-300 dark:border-slate-600 px-3 py-2 text-xs font-bold">NIFTY WEEKLY • 26 CONTRACTS</span></div>
      <div className="rounded-lg border-2 border-slate-300 dark:border-slate-600 px-3 py-2 text-xs theme-muted">Expiry selection date: {String(nifty.expiry_selection?.selection_date??"—")} • Selected: {String(nifty.expiry_selection?.selected_expiry??(liveFeed.expiry??"—"))} • Master candidates: {Array.isArray(nifty.expiry_selection?.available_expiries)?(nifty.expiry_selection!.available_expiries as string[]).join(", "):"Waiting for instrument-master diagnostics"} • Last Angel One snapshot: {sampleTime(durableHistory?.snapshot_at_ns)}</div>
      <OptionChain title={`NIFTY ${niftyExpiry|| (selectedNifty==="NIFTY_WEEKLY"?"Weekly":"Monthly")}`} chain={nifty} spot={niftySpot}/>
      <IndexOiVolumeChart symbol="NIFTY" title="NIFTY Weekly" chain={nifty} spot={niftySpot}/>
      <IndexSpotIvChart symbol="NIFTY" title="NIFTY Weekly" history={chartHistory} spot={niftySpot} chain={nifty}/>
      <SignalSummary title="NIFTY" chain={nifty} spot={niftySpot} liveAllowed={liveAllowed}/>
    </section>
    <section className="rounded-2xl border-2 border-slate-300 dark:border-slate-600 theme-surface p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2"><h3 className="font-bold theme-text">NIFTY Spot Feed Diagnostics</h3><span className="rounded-full border-2 border-slate-300 dark:border-slate-600 px-3 py-1 text-xs">{String(spotFeed.status??"WAITING")}</span></div>
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Metric label="NIFTY Receive Age" value={age(niftySpot.age_ms)} sub="Consumer source observation age (receive clock not separately reported)"/>
        <Metric label="NIFTY Source Age" value={age(niftySpot.source_age_ms)} sub="Broker exchange timestamp"/>
        <Metric label="NSE Exchange Tick Age" value={niftyExchangeAge&&Object.keys(niftyExchangeAge as Row).length?Object.entries(niftyExchangeAge as Row).map(([key,value])=>`${key}: ${age(n(value)===null?null:Number(value)*1000)}`).join(" • "):"NOT REPORTED"} sub="Age by exchange type, seconds"/>
        <Metric label="NSE Raw Frame Age" value={niftyRawFrameAge&&Object.keys(niftyRawFrameAge as Row).length?Object.entries(niftyRawFrameAge as Row).map(([key,value])=>`${key}: ${age(n(value)===null?null:Number(value)*1000)}`).join(" • "):"NOT REPORTED"} sub="Age by exchange group, seconds"/>
        <Metric label="IV Callbacks" value={fmt(spotValidation.callbacks_received,0)}/>
        <Metric label="IV Accepted" value={fmt(spotValidation.accepted_records,0)}/>
        <Metric label="IV Rejected" value={fmt(spotValidation.rejected_records,0)} sub={Object.entries((spotValidation.rejected_by_reason&&typeof spotValidation.rejected_by_reason==="object"?spotValidation.rejected_by_reason:{}) as Row).map(([key,value])=>`${key}: ${String(value)}`).join(" • ") || "Counters not reported"}/>
        <Metric label="Normalized Delivered" value={fmt(spotTransport.normalized_records_delivered,0)} sub="Shared manager process-wide"/>
      </div>
      <p className="text-[11px] theme-muted">Raw frame / exchange tick counters are shared-manager diagnostics, not NIFTY-only proof. Shared adapter counters are not per-index tick proof. NIFTY Weekly and BANKNIFTY Monthly use their own independent spot records and freshness gates.</p>
    </section>
    <section className="rounded-2xl border-2 border-slate-300 dark:border-slate-600 theme-surface p-4 shadow-sm space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div><h2 className="font-bold theme-text">Shared Runner Pipeline Health</h2><p className="mt-1 text-xs theme-muted">Read-only diagnostics • market ticks remain on the existing three broker socket groups</p></div>
        <span className="rounded-full border px-3 py-1 text-xs">{String(runnerTransport.enabled === true ? "TRANSPORT ENABLED" : runnerTransport.enabled===false?"TRANSPORT STOPPED":"TRANSPORT UNKNOWN")}</span>
      </div>
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-3 lg:grid-cols-6">
        <Metric label="Spot / Options / Futures" value={laneStatuses} sub="Independent transport lane state"/>
        <Metric label="Oldest Event Queue" value={age(oldestEventQueueAgeMs)} sub="Maximum queued event age"/>
        <Metric label="Recorder Worker" value={runnerRecorder.failed === true ? "FAILED" : runnerRecorder.running === true ? "RUNNING" : runnerRecorder.enabled === false ? "DISABLED" : "UNKNOWN"} sub={String(runnerRecorder.error ?? "Durable spool recorder")}/>
        <Metric label="Spool Pending" value={n(runnerRecorder.pending_bytes) === null ? "—" : String(fmt(runnerRecorder.pending_bytes, 0)) + " bytes"} sub="Bytes after last committed checkpoint"/>
        <Metric label="Admission Backlog" value={String(fmt(runnerAdmission.outstanding_depth, 0)) + " / " + String(fmt(runnerAdmission.queue_capacity, 0))} sub="Queued + pending + in-flight"/>
        <Metric label="Consumer Workers" value={fmt((runnerSnapshot?.consumer_hub as Row | undefined)?.consumer_count, 0)} sub="Registered read-only consumers"/>
        <Metric label="Page Push Writer" value={pagePushPublisher.worker_alive === true ? "RUNNING" : "UNKNOWN"} sub={`${fmt(pagePushPublisher.queue_depth, 0)} / ${fmt(pagePushPublisher.queue_capacity, 0)} queued`}/>
        <Metric label="Page Push Drops" value={fmt(pagePushPublisher.dropped_or_coalesced_updates, 0)} sub={`Persistence failures: ${fmt(pagePushPublisher.persistence_failures, 0)}`}/>
        <Metric label="Page Push Resync" value={Array.isArray(pagePushPublisher.pending_resync_pages) ? (pagePushPublisher.pending_resync_pages as unknown[]).join(", ") || "NONE" : "UNKNOWN"} sub="Pages fenced pending snapshot recovery"/>
      </div>
      <p className="text-[11px] theme-muted">A lane marked DEGRADED or a failed recorder requires recovery. Queue age is transport backlog, not exchange quote age. Spool pending bytes are accepted durable records not yet checkpointed. Unknown means diagnostics were not supplied, not that the subsystem is healthy.</p>
    </section>
    <section className="space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-3"><div><h2 className="text-xl font-extrabold theme-text">BANKNIFTY Monthly • Live Options Analytics</h2><p className="mt-1 text-xs theme-muted">Independent BANKNIFTY spot gate • selected monthly expiry • ATM-centred 11 strikes / 22 CE-PE contracts • same IV / OI / Gamma signal engine</p></div><div className="flex flex-wrap items-center gap-2"><span className="rounded-lg border-2 border-slate-300 dark:border-slate-600 px-3 py-2 text-xs font-bold">{String(bank.option_feed?.status??"WAITING")}</span><button onClick={()=>void fetchBrokerSnapshot("BANKNIFTY")} disabled={!running||snapshotBusy} className="rounded-xl border-2 border-slate-300 dark:border-slate-600 theme-surface px-3 py-2 text-xs font-bold disabled:opacity-50">{snapshotBusy?"Fetching broker…":"Fetch BANKNIFTY Broker IV + Chain"}</button></div></div>
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Metric label="BANKNIFTY Spot" value={fmt(bankSpot.price)} sub={bankSpot.fresh===true?"LIVE":bankSpot.quote_status==="LAST_KNOWN_STALE"?`LAST • ${age(bankSpot.age_ms)} old`:"WAITING"}/>
        <Metric label="ATM Strike" value={fmt(bank.option_feed?.atm_strike,0)}/>
        <Metric label="Monthly Expiry" value={String(bank.option_feed?.expiry??bank.expiry_selection?.selected_expiry??"—")}/>
        <Metric label="Spot Age" value={age(bankSpot.age_ms)} sub={`Source age ${age(bankSpot.source_age_ms)}`}/>
      </div>
      <div className="rounded-lg border-2 border-slate-300 dark:border-slate-600 px-3 py-2 text-xs theme-muted">Expiry selection date: {String(bank.expiry_selection?.selection_date??"—")} • Selected: {String(bank.expiry_selection?.selected_expiry??"—")} • Master candidates: {Array.isArray(bank.expiry_selection?.available_expiries)?(bank.expiry_selection!.available_expiries as string[]).join(", "):"Waiting for instrument-master diagnostics"} • Contracts: {fmt(bank.universe_tokens,0)} • Last broker snapshot: {sampleTime(bankDurableHistory?.snapshot_at_ns)}</div>
      <OptionChain title="BANKNIFTY Monthly" chain={bank} spot={bankSpot} strikeRadius={5}/>
      <IndexOiVolumeChart symbol="BANKNIFTY" title="BANKNIFTY Monthly" chain={bank} spot={bankSpot} strikeRadius={5}/>
      <IndexSpotIvChart symbol="BANKNIFTY" title="BANKNIFTY Monthly" history={bankChartHistory} spot={bankSpot} chain={bank} strikeRadius={5}/>
      <SignalSummary title="BANKNIFTY" chain={bank} spot={bankSpot} liveAllowed={liveAllowed}/>
      <div className="rounded-xl border-2 border-slate-300 dark:border-slate-600 theme-surface-2 p-3 space-y-2">
        <div className="flex flex-wrap items-center justify-between gap-2"><b className="text-sm theme-text">BANKNIFTY Monthly Early-Entry Alerts</b><span className="rounded-full border-2 border-slate-300 dark:border-slate-600 px-2 py-1 text-xs">{activeBankAlert?"EARLY_ENTRY":"WATCH"}</span></div>
        <p className="text-xs theme-muted">BANKNIFTY-specific 100-point strike grid and strike-scaled consolidation / wall-distance gates. Pilot thresholds; validate forward outcomes before treating alerts as calibrated.</p>
        {activeBankAlert ? (()=>{const alert=activeBankAlert;return <div className="rounded-lg border border-emerald-500/40 bg-emerald-500/10 p-3 text-sm"><b className="text-emerald-700">BANKNIFTY EARLY ENTRY • {alert.direction}</b><div className="mt-1">{alert.strike} {alert.option_type} • Expiry {alert.expiry} • Spot {fmt(alert.spot)} • Premium {fmt(alert.premium)}</div><p className="mt-1 text-xs theme-muted">{alert.strategy.replaceAll("_"," ")} • {alert.reason}</p></div>;})() : <p className="text-xs theme-muted">{marketSessionLabel==="CLOSED"?"Market closed • alerts are historical only":String(bankEarlyAlertLive?.reason??"No active BANKNIFTY early-entry alert. Waiting for valid source history and all validation gates.")}</p>}
      </div>
    </section>
    <section className="rounded-2xl border-2 border-slate-300 dark:border-slate-600 theme-surface p-4 space-y-3">
      <div className="flex flex-wrap items-center justify-between gap-2"><h3 className="font-bold theme-text">BANKNIFTY Spot Feed Diagnostics</h3><span className="rounded-full border-2 border-slate-300 dark:border-slate-600 px-3 py-1 text-xs">{String(spotFeed.status??"WAITING")}</span></div>
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Metric label="BANKNIFTY Receive Age" value={age(bankSpot.age_ms)} sub="Consumer source observation age (receive clock not separately reported)"/>
        <Metric label="BANKNIFTY Source Age" value={age(bankSpot.source_age_ms)} sub="Broker exchange timestamp"/>
        <Metric label="Spot Freshness" value={bankSpot.fresh===true?"LIVE":bankSpot.quote_status==="LAST_KNOWN_STALE"?"STALE":"WAITING"} sub={String(bankSpot.last_trade_time??"Time unavailable")}/>
        <Metric label="BANKNIFTY ATM" value={fmt(bank.option_feed?.atm_strike,0)} sub={String(bank.option_feed?.expiry??"Monthly expiry waiting")}/>
        <Metric label="IV Spot Callbacks" value={fmt(spotValidation.callbacks_received,0)} sub="Shared IV spot adapter counters"/>
        <Metric label="IV Accepted" value={fmt(spotValidation.accepted_records,0)} sub="Shared normalized spot delivery"/>
        <Metric label="IV Rejected" value={fmt(spotValidation.rejected_records,0)} sub="Shared adapter validation"/>
        <Metric label="Normalized Delivered" value={fmt(spotTransport.normalized_records_delivered,0)} sub="Process-wide shared manager"/>
      </div>
      <p className="text-[11px] theme-muted">Per-index BANKNIFTY freshness is taken from its own spot record. Callback and raw-frame counters are shared transport diagnostics, not BANKNIFTY-only counts. No missing or stale values are substituted.</p>
    </section>
    <section className="rounded-2xl border-2 border-slate-300 dark:border-slate-600 theme-surface p-4 shadow-sm">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div><h2 className="font-bold theme-text">Live Index Spot–Future Basis</h2><p className="mt-1 text-xs theme-muted">Future − Spot • active nearest Shared Runner expiry • paired fresh broker timestamps required</p></div>
        <span className="rounded-full border-2 border-slate-300 dark:border-slate-600 px-3 py-1 text-xs">Future feed: {liveAllowed?String(runtime?.index_future_feed?.status ?? "WAITING"):marketSessionLabel==="CLOSED"?"LAST KNOWN":"UNKNOWN"}</span>
      </div>
      <div className="mt-3 grid gap-3 md:grid-cols-2">
        {(["NIFTY","BANKNIFTY"] as const).map((symbol)=>{
          const analysis=runtime?.spot_future_basis?.[symbol]??{};
          const contracts=Array.isArray(analysis.expiry_contracts)?analysis.expiry_contracts as Row[]:[];
          return <div key={symbol} className="rounded-xl border-2 border-slate-300 dark:border-slate-600 p-3">
            <div className="flex items-center justify-between gap-2"><b className="text-sm theme-text">{symbol}</b><span className="rounded-full border-2 border-slate-300 dark:border-slate-600 px-2 py-1 text-xs">{liveAllowed?String(analysis.status??"WAITING"):"NOT LIVE"}</span></div>
            {contracts.length===0?<p className="mt-3 text-xs theme-muted">{String(analysis.error??"Waiting for future contracts and synchronized spot/future ticks.")}</p>:<div className="mt-3 space-y-2">
              {contracts.map((item,index)=>{
                const history=item.history&&typeof item.history==="object"?item.history as Row:{};
                const windows=history.windows&&typeof history.windows==="object"?history.windows as Row:{};
                const one=windows["1m"]&&typeof windows["1m"]==="object"?windows["1m"] as Row:{};
                const five=windows["5m"]&&typeof windows["5m"]==="object"?windows["5m"] as Row:{};
                const fifteen=windows["15m"]&&typeof windows["15m"]==="object"?windows["15m"] as Row:{};
                return <div key={String(item.expiry)+"-"+index} className="rounded-lg border-2 border-slate-300 dark:border-slate-600 p-2">
                  <div className="flex flex-wrap items-center justify-between gap-2"><b className="text-xs">{index===0?"NEAR EXPIRY":"NEXT EXPIRY"} • {String(item.expiry??"—")}</b><span className="text-[11px] theme-muted">{liveAllowed&&item.fresh===true&&sourceFresh(item.spot_timestamp_ns,sessionClock,5000)&&sourceFresh(item.future_timestamp_ns,sessionClock,5000)?"LIVE":String(item.status??"WAITING")==="LIVE"?"NOT LIVE":String(item.status??"WAITING")}</span></div>
                  <div className="mt-2 grid grid-cols-2 gap-2 sm:grid-cols-4">
                    <Metric label="Spot" value={fmt(item.spot)} />
                    <Metric label="Future" value={fmt(item.future)} />
                    <Metric label="Basis" value={liveAllowed&&item.fresh===true&&sourceFresh(item.spot_timestamp_ns,sessionClock,5000)&&sourceFresh(item.future_timestamp_ns,sessionClock,5000)?delta(item.basis_points," pt",2):"WITHHELD"} sub={!liveAllowed||item.fresh!==true||!sourceFresh(item.spot_timestamp_ns,sessionClock,5000)||!sourceFresh(item.future_timestamp_ns,sessionClock,5000)||n(item.basis_pct)===null?"—":delta(item.basis_pct,"% ",4)+" of spot"} />
                    <Metric label="Trend" value={liveAllowed&&item.fresh===true&&sourceFresh(item.spot_timestamp_ns,sessionClock,5000)&&sourceFresh(item.future_timestamp_ns,sessionClock,5000)?String(history.trend??"WARMING"):"NOT LIVE"} sub="Basis direction, not market direction" />
                  </div>
                  <div className="mt-2 grid grid-cols-3 gap-2 text-[11px] theme-muted"><div>1m Δ <b className="theme-text">{liveAllowed&&item.fresh===true&&sourceFresh(item.spot_timestamp_ns,sessionClock,5000)&&sourceFresh(item.future_timestamp_ns,sessionClock,5000)?delta(one.basis_change_points," pt",2):"—"}</b></div><div>5m Δ <b className="theme-text">{liveAllowed&&item.fresh===true&&sourceFresh(item.spot_timestamp_ns,sessionClock,5000)&&sourceFresh(item.future_timestamp_ns,sessionClock,5000)?delta(five.basis_change_points," pt",2):"—"}</b></div><div>15m Δ <b className="theme-text">{liveAllowed&&item.fresh===true&&sourceFresh(item.spot_timestamp_ns,sessionClock,5000)&&sourceFresh(item.future_timestamp_ns,sessionClock,5000)?delta(fifteen.basis_change_points," pt",2):"—"}</b></div></div>
                  <p className="mt-1 text-[10px] theme-muted">Spot age {age(sourceAge(item.spot_timestamp_ns,sessionClock))} • Future age {age(sourceAge(item.future_timestamp_ns,sessionClock))} • Pair skew {age(item.pair_skew_ms)} • {liveAllowed&&item.fresh===true&&sourceFresh(item.spot_timestamp_ns,sessionClock,5000)&&sourceFresh(item.future_timestamp_ns,sessionClock,5000)?"Fresh paired quotes":"Not eligible for live context"}</p>
                </div>;
              })}
            </div>}
          </div>;
        })}
      </div>
      <p className="mt-3 text-[11px] theme-muted">Basis is informational context only. It does not independently generate or authorize a signal or order. If either quote is stale or timestamp skew exceeds the limit, the pair is withheld.</p>
    </section>
    
    
    
    
  </main>;
}
