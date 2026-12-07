"use client";

import { memo, useCallback, useEffect, useRef, useState } from "react";
import { ArrowDownRight, ArrowUpRight, BellRing, Gauge, Layers3, RefreshCw, ShieldCheck, Radio } from "lucide-react";
import { getDashboardWsUrl } from "@/lib/config";

const regimes = [
  ["SHORT_COVERING", "Short covering", "Price ↑ · OI ↓", true],
  ["LONG_UNWINDING", "Long unwinding", "Price ↓ · OI ↓", false],
  ["LONG_BUILD_UP", "Long build-up", "Price ↑ · OI ↑", true],
  ["SHORT_BUILD_UP", "Short build-up", "Price ↓ · OI ↑", false],
] as const;
const indices = ["NIFTY", "BANKNIFTY"] as const;
type SymbolName = typeof indices[number];
type Regime = typeof regimes[number][0];
type Trap = { state:string; level:number|null; source:string; quality:number; penetration_units:number; reclaim_units:number; inside_observations:number; outside_observations:number };
type EntryQuality = { arm_ready:boolean; trigger_ready:boolean; arm_reasons:string[]; trigger_reasons:string[]; directional_margin:number; pivot_distance_units:number; observed_conflict:boolean; corroboration:number };
type Telegram = { status:string; configured:boolean; stream_attached?:boolean; status_age_ms?:number; sent?:number; pending?:number; unknown?:number; rejected?:number; missed?:number; overflow?:number; disabled?:number; rate_limited?:number; baseline_skipped?:number; stream_restarts?:number };
type Features = { price: number; spot_price: number|null; basis: number|null; basis_change: number|null; basis_acceleration:number|null; buy_absorption_proxy:boolean; sell_absorption_proxy:boolean; bid_depletion:number|null; ask_depletion:number|null; bid_refill:number|null; ask_refill:number|null; buy_impact:number|null; sell_impact:number|null; fast: number; slow: number; unit: number; regime: string; efficiency: number; expansion: number; low: number; high: number; bull_reclaim: boolean; bear_reclaim: boolean; flow: number|null; flow_coverage: number; imbalance: number|null; quote_quality: boolean; spread_bps: number|null; window_vwap: number|null; cross_move: number|null; window_observations: number; session_bull_reclaim?:string|null; session_bear_reclaim?:string|null; session_vwap?:number|null; bull_trap?:Trap; bear_trap?:Trap };
type OI = { value: number|null; delta: number|null; price_delta: number|null; classification: Regime|null; source_ns: number|null; interval_start_ns: number|null };
type Signal = { ordinal: number; state: string; direction: string; positioning: Regime|null; source_ns: number; price: number; score: number; reason?:string|null };
type Evidence = { score: number; coverage: number; groups: Record<string,number|null>; supporting_groups: number };
type LaneHealth = { observations: number; late: number; outside_window: number; partial: number; retained: number };
type Recovery = { missed: number; pending: number; count_matched: number; unresolved: number; status: string; replayed: number };
type OptionsContext = { expiry:string; atm:number; session_date:string; source_ns:number; expected_pairs:number; premium_pairs:number; iv_pairs:number; oi_pairs:number; volume_pairs:number; premium_tilt:number|null; iv_tilt:number|null; coverage:number; ce_iv_change:number|null; pe_iv_change:number|null; ce_iv_acceleration:number|null; pe_iv_acceleration:number|null; ce_volume_delta:number|null; pe_volume_delta:number|null; ce_oi_delta:number|null; pe_oi_delta:number|null; ce_oi_velocity:number|null; pe_oi_velocity:number|null; ce_oi_acceleration:number|null; pe_oi_acceleration:number|null; ce_centroid_shift:number|null; pe_centroid_shift:number|null; bullish_support:number|null; bearish_support:number|null };
type RangeJournal = { status:string; date:string|null; source:string|null; high:number|null; low:number|null; close:number|null; observations:number; pages:number; faults:number };
type SessionContext = { status:string; session_date:string|null; high:number|null; low:number|null; open:number|null; close:number|null; observations:number; first_source_ns:number|null; last_source_ns:number|null; opening_high:number|null; opening_low:number|null; opening_status:string; opening_observations:number; opening_journal:RangeJournal|null; prior:RangeJournal|null; vwap:number|null; vwap_upper:number|null; vwap_lower:number|null; observed_volume:number; profile_coverage:number|null; profile_overflow_volume:number; profile_bin_width:number; profile_bins:number; poc:number|null; hvn:number[]; lvn:number[]; value_area_low:number|null; value_area_high:number|null; volume_resets:number; missing_volume_edges:number; gap_edges:number; late_volume_unallocated:number; bootstrap_truncated:boolean; arrival_gaps:number; partial_price:number; outside_session_observations:number };
type IndexState = { underlying: SymbolName; status: string; futures_contract?: string; futures_expiry?: string; session_date?: string; latest_source_ns?: number; last_tick_age_ms?: number|null; features?: Features; positioning?: OI; regimes: Record<Regime,{score: number|null; status: string}>; bullish_score?: number; bearish_score?: number; conflict_score?: number; bullish_evidence?: Evidence; bearish_evidence?: Evidence; signal_state: string; signal_reason?:string|null; entry_quality?:{bullish:EntryQuality;bearish:EntryQuality}; signal_direction?: number; trigger_level?: number|null; entry_limit?:number|null; invalidation_level?: number|null; recent_alerts: Signal[]; options_status?: string; options_context?: OptionsContext|null; session_context?:SessionContext|null; evaluations?: number; faults?: number; transport_faults?:number; transport_reason?:string|null; session_rebuilds?:number; lanes?: Record<string,LaneHealth>; arrival_recovery?: Record<string,Recovery> };
type Live = { source: string; scanner_active: boolean; market_open: boolean; calendar_status?:string; runner_status: string; symbols: IndexState[]; worker_age_ms?: number; source_age_ms?: number|null; input_status?: string; telegram?:Telegram; notification_faults?:number|null; performance?: {cycles:number;reused_frames:number;cycle_cpu_ms:number;max_cpu_ms:number;input_faults:number;publication_faults:number;input_bytes:number; previous_total_cpu_ms?:number; previous_wall_ms?:number; max_total_cpu_ms?:number; max_wall_ms?:number; previous_publish_ms?:number; previous_background_ms?:number; peak_rss_kib?:number; cpu_budget_ms?:number; over_budget_cycles?:number; background_deferrals?:number; background_faults?:number; publication_fallbacks?:number; consecutive_publication_failures?:number} };
const fmt = new Intl.NumberFormat("en-IN",{maximumFractionDigits:2});
const clock = new Intl.DateTimeFormat("en-IN",{timeZone:"Asia/Kolkata",hour12:false,hour:"2-digit",minute:"2-digit",second:"2-digit"});
const n = (value?: number|null) => typeof value==="number" && Number.isFinite(value) ? fmt.format(value) : "—";
const signed = (value?: number|null) => typeof value==="number" && Number.isFinite(value) ? (value>0?"+":"")+fmt.format(value) : "—";
const pct = (value?: number|null) => typeof value==="number" && Number.isFinite(value) ? Math.round(value*100)+"%" : "—";
const stamp = (value?: number|null) => typeof value==="number" && Number.isFinite(value) && value>0 ? clock.format(value/1e6) : "—";
const age = (value?: number|null) => typeof value==="number" && Number.isFinite(value) ? value>=60000 ? n(value/60000)+" min" : n(value/1000)+" s" : "—";
const human = (value?: string|null) => value?.replaceAll("_"," ") ?? "—";

function validFrame(value: unknown): value is Live {
  if (!value || typeof value!=="object") return false;
  const data = value as Live;
  return data.source==="SHARED_INDEX_RUNNER" && typeof data.scanner_active==="boolean" &&
    typeof data.market_open==="boolean" && Array.isArray(data.symbols) && data.symbols.length===2 &&
    indices.every(i=>data.symbols.some(s=>s?.underlying===i && typeof s.status==="string" &&
      Array.isArray(s.recent_alerts) && s.regimes && regimes.every(([k])=>s.regimes[k])));
}

function usePositioning() {
  const [data,setData]=useState<Live|null>(null);
  const [error,setError]=useState<string|null>(null);
  const [connecting,setConnecting]=useState(false);
  const reconnect=useRef<()=>void>(()=>{});
  const refresh=useCallback(()=>reconnect.current(),[]);
  useEffect(()=>{
    let disposed=false, socket:WebSocket|null=null, retry:ReturnType<typeof setTimeout>|undefined, deadline:ReturnType<typeof setTimeout>|undefined;
    let failures=0;
    const close=()=>{
      clearTimeout(retry); clearTimeout(deadline);
      const old=socket; socket=null; old?.close();
    };
    const fail=(message:string)=>{
      close(); setError(message); setConnecting(false);
      if (!disposed && document.visibilityState!=="hidden") {
        retry=setTimeout(connect,Math.min(15000,1000*2**Math.min(failures++,4))+Math.random()*250);
      }
    };
    const connect=()=>{
      if(disposed || socket || document.visibilityState==="hidden") return;
      clearTimeout(retry); setConnecting(true);
      let ws:WebSocket;
      try { ws=new WebSocket(getDashboardWsUrl()+"/api/v1/scanner/positioning/live/ws"); }
      catch { fail("Connection unavailable"); return; }
      socket=ws;
      const valid=()=>!disposed && socket===ws;
      deadline=setTimeout(()=>{if(valid()) fail("Connection timed out");},6000);
      ws.onmessage=(event)=>{
        if(!valid()) return;
        try{
          const next:unknown=JSON.parse(event.data);
          if(!validFrame(next)) throw Error("Invalid frame");
          clearTimeout(deadline); setData(next); setError(null); setConnecting(false); failures=0;
          // Transport timeout is only browser health; keep the last result.
          deadline=setTimeout(()=>{if(valid()) fail("Browser stream interrupted");},10000);
        }catch{fail("Invalid live response");}
      };
      ws.onerror=ws.onclose=()=>{if(valid())fail("Browser stream disconnected");};
    };
    reconnect.current=()=>{close(); failures=0; connect();};
    const visibility=()=>{if(document.visibilityState==="hidden"){close();setConnecting(false);}else{failures=0;connect();}};
    document.addEventListener("visibilitychange",visibility); visibility();
    return ()=>{disposed=true;close();document.removeEventListener("visibilitychange",visibility);reconnect.current=()=>{};};
  },[]);
  return {data,error,connecting,refresh};
}

const Stat = memo(function Stat({label,value,detail}:{label:string;value:string;detail?:string}){
  return <div className="min-w-0 rounded-xl border theme-border p-3"><p className="text-[10px] font-semibold uppercase tracking-wider theme-muted">{label}</p><p className="mt-1 break-words text-lg font-bold tabular-nums">{value}</p>{detail&&<p className="mt-1 text-[10px] theme-muted">{detail}</p>}</div>;
});
const RegimeCard = memo(function RegimeCard({label,description,bullish,score,status,selected}:{label:string;description:string;bullish:boolean;score?:number|null;status?:string;selected:boolean}){
  const Icon=bullish?ArrowUpRight:ArrowDownRight;
  return <div className={"rounded-xl border p-3 sm:p-4 "+(selected?(bullish?"border-emerald-500/60 bg-emerald-500/5":"border-rose-500/60 bg-rose-500/5"):"theme-border")}>
    <div className="flex items-center justify-between gap-1"><Icon size={18} className={bullish?"text-emerald-500":"text-rose-500"}/><span className="text-[9px] font-semibold theme-muted">{human(status)}</span></div>
    <h3 className="mt-2 text-sm font-bold">{label}</h3><p className="text-xs theme-muted">{description}</p>
    <div className="mt-3 flex items-baseline gap-1"><span className="text-3xl font-extrabold tabular-nums">{n(score)}</span><span className="text-xs theme-muted">/ 100</span></div>
    <div className="mt-2 h-1.5 overflow-hidden rounded-full bg-slate-500/15"><div className={"h-full rounded-full "+(bullish?"bg-emerald-500":"bg-rose-500")} style={{width:Math.min(100,Math.max(0,score??0))+"%"}}/></div>
  </div>;
});
function EvidencePanel({title,evidence,bull}:{title:string;evidence?:Evidence;bull:boolean}){
  return <div className="rounded-xl border theme-border p-3"><div className="flex items-center justify-between"><p className={"text-sm font-bold "+(bull?"text-emerald-500":"text-rose-500")}>{title}</p><b className="tabular-nums">{n(evidence?.score)} / 100</b></div>
    <p className="my-2 text-[10px] theme-muted">Coverage {pct(evidence?.coverage)} · evidence score, not probability</p>
    {Object.entries(evidence?.groups??{}).map(([k,v])=><div key={k} className="flex justify-between gap-2 border-t theme-border py-1.5 text-xs"><span className="theme-muted">{human(k)}</span><b className="tabular-nums">{pct(v)}</b></div>)}
  </div>;
}

export default function PositioningPage(){
  const {data,error,connecting,refresh}=usePositioning();
  const [selected,setSelected]=useState<SymbolName>("NIFTY");
  const row=data?.symbols.find(s=>s.underlying===selected);
  const m=row?.features, oi=row?.positioning, opt=row?.options_context, session=row?.session_context;
  const transport=error?"CONNECTION INTERRUPTED":connecting?"CONNECTING":data?"CONNECTED":"WAITING";
  const marketStatus=data?.calendar_status==="UNVERIFIED_YEAR"?"CALENDAR UNVERIFIED":data?.market_open===false?"NO LIVE TICKS":error?"LAST KNOWN":row?.status==="CALCULATED"?"TRACKING":human(row?.status??"WAITING FOR DATA");
  const p=data?.performance, telegram=data?.telegram;
  return <main className="mx-auto w-full max-w-[1440px] space-y-3 p-3 sm:p-5">
    <header className="rounded-2xl border theme-border theme-surface p-4 sm:p-5">
      <div className="flex flex-wrap items-start justify-between gap-3"><div className="min-w-0"><p className="text-[10px] font-bold uppercase tracking-[.16em] text-sky-500">Shared Runner · Independent positioning intelligence</p><h1 className="mt-1 text-xl font-extrabold sm:text-2xl">Short Covering &amp; Positioning</h1><p className="mt-1 text-xs theme-muted">Short covering · Long unwinding · Long build-up · Short build-up</p></div><button onClick={refresh} className="flex items-center gap-2 rounded-lg border theme-border px-3 py-2 text-xs font-semibold"><RefreshCw size={15} className={connecting?"animate-spin":""}/>Refresh</button></div>
      <div className="mt-4 flex flex-wrap gap-2 text-[10px] font-bold uppercase tracking-wide"><span className="rounded-full border border-sky-500/35 px-2.5 py-1 text-sky-500">AUTO ON</span><span className="rounded-full border theme-border px-2.5 py-1 theme-muted">Orders OFF</span><span className="rounded-full border theme-border px-2.5 py-1 theme-muted">No age rejection</span><span className="rounded-full border theme-border px-2.5 py-1 theme-muted">{transport}</span></div>
      <div className="mt-4 grid grid-cols-2 gap-2 sm:grid-cols-4"><Stat label="Market" value={marketStatus}/><Stat label="Worker" value={human(data?.runner_status)} detail={"Worker age "+age(data?.worker_age_ms)+" · Source "+age(data?.source_age_ms)}/><Stat label="Market regime" value={human(m?.regime)}/><Stat label="Signal phase" value={human(row?.signal_state)}/></div>
      {error&&<p role="status" className="mt-3 rounded-lg border border-amber-500/30 px-3 py-2 text-xs text-amber-500">{error}. Last received calculations remain visible; not a current live signal.</p>}
    </header>
    <section className="rounded-2xl border theme-border theme-surface p-3 sm:p-4">
      <div className="grid grid-cols-2 gap-2">{indices.map(i=>{const x=data?.symbols.find(s=>s.underlying===i);return <button key={i} aria-pressed={selected===i} onClick={()=>setSelected(i)} className={"rounded-xl border px-3 py-3 text-left "+(selected===i?"border-sky-500/60 bg-sky-500/10":"theme-border")}><div className="flex flex-wrap items-center justify-between gap-1"><b>{i}</b><span className="text-[10px] theme-muted">{human(x?.status)}</span></div><div className="mt-1 text-lg font-bold tabular-nums">{n(x?.features?.price)}</div><div className="text-[10px] theme-muted">{human(x?.positioning?.classification)}</div></button>;})}</div>
      <div className="mt-3 grid grid-cols-2 gap-2 sm:grid-cols-4"><Stat label="Spot" value={n(m?.spot_price)}/><Stat label="Futures" value={n(m?.price)} detail={row?.futures_expiry??"Current contract pending"}/><Stat label="Futures OI" value={n(oi?.value)} detail={"Δ "+signed(oi?.delta)}/><Stat label="Last observation" value={stamp(row?.latest_source_ns)} detail={age(row?.last_tick_age_ms)+" ago (IST)"}/></div>
      <div className="mt-3 rounded-xl border theme-border p-3"><p className="text-[10px] uppercase tracking-wider theme-muted">Latest observed positioning · not individual trade intent</p><p className="mt-1 text-lg font-bold">{oi?.classification?human(oi.classification):"Waiting for distinct OI change"}</p><p className="mt-1 text-xs theme-muted">OI interval: {stamp(oi?.interval_start_ns)} → {stamp(oi?.source_ns)} IST · Futures Δ {signed(oi?.price_delta)} · OI Δ {signed(oi?.delta)}. Directional pressure continues independently between OI prints.</p></div>
      <div className="mt-3 grid grid-cols-2 gap-2 lg:grid-cols-4">{regimes.map(([k,label,desc,bull])=><RegimeCard key={k} label={label} description={desc} bullish={bull} score={row?.regimes[k]?.score} status={row?.regimes[k]?.status} selected={oi?.classification===k}/>)}</div>
    </section>
    <section className="rounded-2xl border theme-border theme-surface p-3 sm:p-4">
      <div className="flex items-center gap-2"><Gauge size={18}/><h2 className="font-bold">Early pressure &amp; structural trigger</h2></div><p className="mt-1 text-xs theme-muted">Pre-impulse watch can precede a new OI print. A watch is not a confirmed position or an execution instruction.</p>
      <div className="mt-3 grid grid-cols-2 gap-2 sm:grid-cols-4"><Stat label="Direction" value={row?.signal_direction===1?"BULLISH":row?.signal_direction===-1?"BEARISH":"—"}/><Stat label="Conflict" value={n(row?.conflict_score)}/><Stat label="Fixed trigger" value={n(row?.trigger_level)} detail={"No-chase boundary "+n(row?.entry_limit)}/><Stat label="Invalidation" value={n(row?.invalidation_level)}/></div>
      <div className="mt-3 grid grid-cols-1 gap-2 md:grid-cols-2"><EvidencePanel title="Bullish pressure" bull evidence={row?.bullish_evidence}/><EvidencePanel title="Bearish pressure" bull={false} evidence={row?.bearish_evidence}/></div>
      <div className="mt-3 grid grid-cols-1 gap-2 md:grid-cols-2">
        {([["Bullish",row?.entry_quality?.bullish,m?.bull_trap],["Bearish",row?.entry_quality?.bearish,m?.bear_trap]] as const).map(([label,q,trap])=><div key={label} className="min-w-0 rounded-xl border theme-border p-3"><div className="flex flex-wrap items-center justify-between gap-2"><b className="text-sm">{label} entry quality</b><span className={"text-[10px] font-bold "+(q?.arm_ready||q?.trigger_ready?"text-emerald-500":"theme-muted")}>{q?.trigger_ready?"BREAK READY":q?.arm_ready?"WATCH READY":"NOT READY"}</span></div><p className="mt-1 text-xs theme-muted">Margin {n(q?.directional_margin)} · pivot distance {signed(q?.pivot_distance_units)} units · corroboration {pct(q?.corroboration)}</p><div className="mt-2 rounded-lg border theme-border p-2 text-xs"><b>{human(trap?.state)} · {human(trap?.source)}</b><p className="mt-1 theme-muted">Level {n(trap?.level)} · quality {pct(trap?.quality)} · penetration {n(trap?.penetration_units)} units · inside observations {n(trap?.inside_observations)}</p></div><details className="mt-2 text-xs"><summary className="cursor-pointer font-semibold">Readiness reasons</summary><p className="mt-1 theme-muted">Watch: {q?.arm_reasons?.length?q.arm_reasons.map(human).join(" · "):q?"READY":"—"}</p><p className="mt-1 theme-muted">Trigger: {q?.trigger_reasons?.length?q.trigger_reasons.map(human).join(" · "):q?"READY":"—"}</p></details></div>)}
      </div>
      <p className="mt-3 text-xs theme-muted">Transition reason: {human(row?.signal_reason)}. Trap quality is observed structure, not known participant identity. Missing optional evidence is not a time cutoff.</p>
    </section>
    <section className="rounded-2xl border theme-border theme-surface p-3 sm:p-4">
      <div className="flex items-center gap-2"><Layers3 size={18}/><h2 className="font-bold">Microstructure layers</h2></div>
      <div className="mt-3 grid grid-cols-2 gap-2 sm:grid-cols-4"><Stat label="Futures pressure" value={signed(m?.fast)} detail="Last 5 observation changes"/><Stat label="Basis / change" value={n(m?.basis)} detail={signed(m?.basis_change)}/><Stat label="Quote flow proxy" value={pct(m?.flow)} detail={"Classified "+pct(m?.flow_coverage)}/><Stat label="Depth imbalance" value={pct(m?.imbalance)} detail={m?.quote_quality?"Quote available":"Unavailable / insufficient"}/><Stat label="Adaptive move unit" value={n(m?.unit)}/><Stat label="Rolling VWAP proxy" value={n(m?.window_vwap)}/><Stat label="Local liquidity" value={m?.bull_reclaim?"Downside reclaim":m?.bear_reclaim?"Upside rejection":"—"} detail={n(m?.low)+" – "+n(m?.high)}/><Stat label="Basis acceleration" value={signed(m?.basis_acceleration)}/><Stat label="Absorption proxy" value={m?.buy_absorption_proxy?"Sell absorption":m?.sell_absorption_proxy?"Buy absorption":"—"}/><Stat label="Bid / ask depletion" value={pct(m?.bid_depletion)+" / "+pct(m?.ask_depletion)}/><Stat label="Bid / ask refill" value={pct(m?.bid_refill)+" / "+pct(m?.ask_refill)}/><Stat label="Other index Δ" value={signed(m?.cross_move)} detail="Context only · not double-counted"/></div>
      <p className="mt-3 text-xs theme-muted">Quote and depth proxies only; native trade side and participant intent are not fabricated.</p>
    </section>
    <section className="rounded-2xl border theme-border theme-surface p-3 sm:p-4">
      <div className="flex flex-wrap items-center justify-between gap-2"><div className="flex items-center gap-2"><Layers3 size={18}/><h2 className="font-bold">Session liquidity map</h2></div><span className="text-[10px] font-bold text-sky-500">{human(session?.status??"WAITING")}</span></div>
      <p className="mt-1 text-xs theme-muted">Same futures contract · observed Shared Runner prices and volume · no additional data request</p>
      <div className="mt-3 grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Stat label="Prior session high / low" value={n(session?.prior?.high)+" / "+n(session?.prior?.low)} detail={(session?.prior?.date??"—")+" · "+human(session?.prior?.source??session?.prior?.status)}/>
        <Stat label="Prior observed close" value={n(session?.prior?.close)} detail={session?.prior?n(session.prior.observations)+" journal/live observations":"—"}/>
        <Stat label="Opening range H / L" value={n(session?.opening_high)+" / "+n(session?.opening_low)} detail={"09:15–09:30 IST · "+human(session?.opening_status)}/>
        <Stat label="Session observed H / L" value={n(session?.high)+" / "+n(session?.low)} detail={"Live samples "+n(session?.observations)}/>
        <Stat label="Observed VWAP proxy" value={n(session?.vwap)} detail={"Volume "+n(session?.observed_volume)}/>
        <Stat label="VWAP ±1σ bands" value={n(session?.vwap_lower)+" / "+n(session?.vwap_upper)}/>
        <Stat label="Volume POC proxy" value={n(session?.poc)} detail={n(session?.profile_bin_width)+" point bins"}/>
        <Stat label="70% value area" value={n(session?.value_area_low)+" / "+n(session?.value_area_high)}/>
        <Stat label="HVN proxy" value={session?.hvn?.length?session.hvn.map(n).join(" / "):"—"}/>
        <Stat label="LVN proxy" value={session?.lvn?.length?session.lvn.map(n).join(" / "):"—"}/>
        <Stat label="Profiled volume coverage" value={pct(session?.profile_coverage)} detail={n(session?.profile_bins)+" populated bins · observed volume only"}/>
        <Stat label="Session sweep / reclaim" value={m?.session_bull_reclaim?human(m.session_bull_reclaim):m?.session_bear_reclaim?human(m.session_bear_reclaim):"—"} detail="Shared liquidity score cap"/>
      </div>
      <details className="mt-3 rounded-lg border theme-border p-3">
        <summary className="cursor-pointer text-xs font-semibold">Session data integrity</summary>
        <p className="mt-2 text-xs theme-muted">Live observed from {stamp(session?.first_source_ns)} to {stamp(session?.last_source_ns)} IST · {session?.bootstrap_truncated?"Bootstrap ring truncated":"Only available observations"} · gaps {n(session?.arrival_gaps)} · counter resets {n(session?.volume_resets)} · missing volume edges {n(session?.missing_volume_edges)} · late unallocated {n(session?.late_volume_unallocated)} · outside profile {n(session?.profile_overflow_volume)}.</p>
        <p className="mt-2 text-xs theme-muted">Prior journal: {human(session?.prior?.status)} · {n(session?.prior?.pages)} pages · {n(session?.prior?.faults)} faults. Opening journal: {human(session?.opening_journal?.status)} · {n(session?.opening_journal?.observations)} observations · {n(session?.opening_journal?.pages)} pages.</p>
      </details>
      <p className="mt-3 text-xs theme-muted">Observed ranges are not certified exchange session highs/lows. VWAP and profile allocate changes in cumulative quote volume to observed prices; pre-bootstrap and unrecoverable volume are not invented. History reads never cause retrospective alerts.</p>
    </section>
    <section className="rounded-2xl border theme-border theme-surface p-3 sm:p-4">
      <div className="flex items-center justify-between gap-2"><div className="flex items-center gap-2"><Layers3 size={18}/><h2 className="font-bold">Options confirmation</h2></div><span className="text-[10px] font-bold text-sky-500">{human(row?.options_status??"WAITING")}</span></div>
      <p className="mt-1 text-xs theme-muted">{selected==="NIFTY"?"Weekly · ATM ±6":"Monthly · ATM ±5"} · Existing Shared Runner / IV projection · no new subscriptions</p>
      <div className="mt-3 grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Stat label="Expiry / ATM" value={opt?.expiry??"—"} detail={n(opt?.atm)}/>
        <Stat label="Premium pairs" value={opt?n(opt.premium_pairs)+" / "+n(opt.expected_pairs):"—"} detail={"Coverage "+pct(opt?.coverage)}/>
        <Stat label="OI confirmed pairs" value={opt?n(opt.oi_pairs)+" / "+n(opt.expected_pairs):"—"}/>
        <Stat label="Native IV pairs" value={opt?n(opt.iv_pairs)+" / "+n(opt.expected_pairs):"—"} detail={"Source "+stamp(opt?.source_ns)+" IST"}/>
        <Stat label="CE / PE OI Δ" value={signed(opt?.ce_oi_delta)+" / "+signed(opt?.pe_oi_delta)}/>
        <Stat label="OI velocity / sec" value={signed(opt?.ce_oi_velocity)+" / "+signed(opt?.pe_oi_velocity)}/>
        <Stat label="OI acceleration / sec²" value={signed(opt?.ce_oi_acceleration)+" / "+signed(opt?.pe_oi_acceleration)}/>
        <Stat label="CE / PE IV Δ (pp)" value={signed(opt?.ce_iv_change)+" / "+signed(opt?.pe_iv_change)}/>
        <Stat label="IV acceleration" value={signed(opt?.ce_iv_acceleration)+" / "+signed(opt?.pe_iv_acceleration)}/>
        <Stat label="CE / PE volume Δ" value={signed(opt?.ce_volume_delta)+" / "+signed(opt?.pe_volume_delta)} detail={opt?n(opt.volume_pairs)+" matched pairs":"—"}/>
        <Stat label="OI centroid shift" value={signed(opt?.ce_centroid_shift)+" / "+signed(opt?.pe_centroid_shift)} detail="Matched contracts only"/>
        <Stat label="Premium / IV tilt" value={pct(opt?.premium_tilt)+" / "+pct(opt?.iv_tilt)}/>
        <Stat label="Bull / bear support" value={pct(opt?.bullish_support)+" / "+pct(opt?.bearish_support)} detail="Optional score boost ≤8"/>
      </div>
      <p className="mt-3 text-xs theme-muted">Matched-contract changes with separate quote, OI and native-IV identities. Options are optional corroboration; OI cannot establish buyer/writer intent. No age cutoff. Missing option evidence never blocks futures calculations.</p>
    </section>
    <section className="rounded-2xl border theme-border theme-surface p-3 sm:p-4">
      <div className="flex items-center gap-2"><BellRing size={18}/><h2 className="font-bold">Recent event transitions</h2></div>
      <div className="mt-3 space-y-2">{[...(row?.recent_alerts??[])].reverse().map(e=><div key={e.ordinal} className="flex flex-wrap items-center justify-between gap-2 rounded-lg border theme-border p-2.5"><div><b className={"text-xs "+(e.direction==="BULLISH"?"text-emerald-500":"text-rose-500")}>{human(e.state)} · {e.direction}</b><p className="text-[10px] theme-muted">{e.positioning?human(e.positioning):"Direction only · OI not confirmed for setup"}</p><p className="text-[10px] theme-muted">{human(e.reason)}</p></div><div className="text-right text-xs tabular-nums">{n(e.price)} · {n(e.score)} / 100<p className="text-[10px] theme-muted">{stamp(e.source_ns)} IST</p></div></div>)}
      {!row?.recent_alerts.length&&<p className="rounded-lg border theme-border p-3 text-xs theme-muted">No new event transitions. Historical bootstrap does not emit alerts.</p>}</div>
    </section>
    <section className="rounded-2xl border theme-border theme-surface p-3 sm:p-4">
      <div className="flex flex-wrap items-center justify-between gap-2"><div className="flex items-center gap-2"><BellRing size={18}/><h2 className="font-bold">Telegram delivery</h2></div><span className="text-[10px] font-bold text-sky-500">{human(telegram?.status??"UNAVAILABLE")}</span></div>
      <div className="mt-3 grid grid-cols-2 gap-2 sm:grid-cols-4"><Stat label="Delivered" value={n(telegram?.sent)}/><Stat label="Pending" value={n(telegram?.pending)}/><Stat label="Delivery unknown" value={n(telegram?.unknown)}/><Stat label="Missed / overflow" value={n(telegram?.missed)+" / "+n(telegram?.overflow)}/></div>
      <p className="mt-3 text-xs theme-muted">Independent sender · source transitions only · first attach skips history · ambiguous delivery is not blindly retried. Status age {age(telegram?.status_age_ms)} · event faults {n(data?.notification_faults)}. Orders OFF.</p>
    </section>
    <details className="rounded-2xl border theme-border theme-surface p-3 sm:p-4"><summary className="cursor-pointer font-bold"><Radio className="mr-2 inline" size={16}/>Runtime &amp; delivery diagnostics</summary>
      <div className="mt-3 grid grid-cols-2 gap-2 sm:grid-cols-4">
        <Stat label="Calculation CPU" value={n(p?.cycle_cpu_ms)+" ms"}/>
        <Stat label="Full cycle CPU" value={n(p?.previous_total_cpu_ms)+" ms"} detail={"Peak "+n(p?.max_total_cpu_ms)+" ms"}/>
        <Stat label="Full cycle wall" value={n(p?.previous_wall_ms)+" ms"} detail={"Peak "+n(p?.max_wall_ms)+" ms"}/>
        <Stat label="Peak process RSS" value={p?.peak_rss_kib==null?"—":n(p.peak_rss_kib/1024)+" MiB"} detail="64 MiB service cap"/>
        <Stat label="CPU budget" value={n(p?.cpu_budget_ms)+" ms"} detail={n(p?.over_budget_cycles)+" over-budget cycles"}/>
        <Stat label="Publication / history" value={n(p?.previous_publish_ms)+" / "+n(p?.previous_background_ms)+" ms"} detail={n(p?.background_deferrals)+" optional deferrals"}/>
        <Stat label="Evaluation / input faults" value={n(row?.evaluations)+" / "+n(p?.input_faults)}/>
        <Stat label="Publication / history faults" value={n(p?.publication_faults)+" / "+n(p?.background_faults)} detail={n(p?.publication_fallbacks)+" safe fallbacks"}/>
        <Stat label="Transport faults" value={n(row?.transport_faults)} detail={human(row?.transport_reason??"NONE")}/>
        <Stat label="Session context recovery" value={n(row?.session_rebuilds)} detail="Bounded partial rebuilds"/>
      </div>
      {Object.entries(row?.lanes??{}).map(([k,l])=><div key={k} className="mt-2 rounded-lg border theme-border p-3 text-xs"><b>{human(k)}</b><p className="mt-1 theme-muted">Observations {l.observations} · retained {l.retained} · late {l.late} · outside bounded window {l.outside_window} · incomplete {l.partial}</p><p className="mt-1 theme-muted">{human(row?.arrival_recovery?.[k]?.status)} · gap {n(row?.arrival_recovery?.[k]?.missed)} · matched {n(row?.arrival_recovery?.[k]?.count_matched)} · unresolved {n(row?.arrival_recovery?.[k]?.unresolved)} · pending {n(row?.arrival_recovery?.[k]?.pending)}</p></div>)}
      <p className="mt-3 text-xs theme-muted">Ages are diagnostic only. Full-cycle metrics describe the previous completed cycle, including publication and history. Only optional history work defers under load; accepted market observations are not age-filtered. Journal recovery is non-actionable.</p></details>
    <footer className="flex gap-2 rounded-xl border theme-border p-3 text-xs theme-muted"><ShieldCheck size={17} className="shrink-0 text-sky-500"/><span>Scanner-only · NIFTY and BANKNIFTY · no broker subscription or order execution. Scores are heuristics, not calibrated probabilities. Offline validation is implemented; real market evidence and market-hours certification remain necessary.</span></footer>
  </main>;
}
