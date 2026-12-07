"use client";

import { memo, useState, type ReactNode } from "react";
import { Activity, ArrowDownRight, ArrowUpRight, BellRing, ChevronDown, CircleHelp, Gauge, Layers3, RefreshCw, ShieldCheck, SlidersHorizontal, Target, Waves } from "lucide-react";
import { age, human, indices, meter, n, pct, phaseView, presentation, recentEvents, regimes, signed, stamp, type Evidence, type IndexState, type Live, type SymbolName, type Tone } from "./model";
import { usePositioning } from "./use-positioning";

const panel="min-w-0 rounded-2xl border theme-border theme-surface p-3 sm:p-5";
const focus="focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-[var(--app-accent)] focus-visible:ring-offset-2 focus-visible:ring-offset-[var(--app-bg)]";
const tones:Record<Tone,string>={neutral:"theme-muted theme-surface-2",accent:"theme-accent theme-accent-bg",success:"theme-success theme-success-bg",warning:"theme-warning theme-warning-bg",danger:"theme-danger theme-danger-bg"};

function Badge({children,tone="neutral"}:{children:ReactNode;tone?:Tone}){
  return <span className={`inline-flex max-w-full items-center gap-1.5 rounded-md px-2 py-1 text-[10px] font-bold leading-4 tracking-wide ${tones[tone]}`}>{children}</span>;
}
function Section({title,description,icon:Icon,action,children}:{title:string;description?:string;icon:typeof Activity;action?:ReactNode;children:ReactNode}){
  return <section className={panel} aria-label={title}><div className="mb-4 flex flex-wrap items-start justify-between gap-2">
    <div className="flex min-w-0 flex-1 items-start gap-2.5"><div className="rounded-lg theme-accent-bg theme-accent p-2"><Icon size={17} aria-hidden/></div><div className="min-w-0"><h2 className="text-sm font-bold tracking-tight sm:text-base">{title}</h2>{description&&<p className="mt-1 text-xs leading-relaxed theme-muted">{description}</p>}</div></div>{action}</div>{children}</section>;
}
const Stat=memo(function Stat({label,value,detail,tone="neutral"}:{label:string;value:string;detail?:string;tone?:Tone}){
  return <div className="min-w-0 rounded-xl border theme-border theme-surface-2 px-3 py-2.5">
    <p className="text-[11px] font-medium theme-muted">{label}</p><p className={`mt-1 break-words text-base font-bold leading-tight tabular-nums sm:text-lg ${tone==="neutral"?"theme-text":`theme-${tone}`}`}>{value}</p>{detail&&<p className="mt-1 break-words text-[11px] leading-4 theme-subtle">{detail}</p>}
  </div>;
});
function Stats({children}:{children:ReactNode}){return <div className="grid grid-cols-2 gap-2 sm:grid-cols-3 xl:grid-cols-4">{children}</div>;}
function Bar({value,bull=true}:{value?:number|null;bull?:boolean}){
  return <div className="h-1.5 overflow-hidden rounded-full bg-slate-500/15" aria-hidden><div className={`h-full rounded-full ${bull?"bg-[var(--app-success)]":"bg-[var(--app-danger)]"}`} style={{width:meter(value)+"%"}}/></div>;
}
function Fold({title,children}:{title:string;children:()=>ReactNode}){
  const [open,setOpen]=useState(false);
  return <div className="mt-3 rounded-xl border theme-border"><button type="button" aria-expanded={open} onClick={()=>setOpen(v=>!v)} className={`flex min-h-11 w-full items-center justify-between gap-2 rounded-xl px-3 py-2 text-left text-xs font-semibold ${focus}`}>{title}<ChevronDown size={15} className={open?"rotate-180":""}/></button>{open&&<div className="border-t theme-border p-3">{children()}</div>}</div>;
}
function Placeholder({children}:{children:ReactNode}){return <div className="rounded-xl border border-dashed theme-border p-4 text-sm leading-relaxed theme-muted">{children}</div>;}
function DirectionScore({label,score,evidence,bull}:{label:string;score?:number|null;evidence?:Evidence;bull:boolean}){
  const Icon=bull?ArrowUpRight:ArrowDownRight;
  return <div className="min-w-0 rounded-xl border theme-border theme-surface-2 p-3 sm:p-4">
    <div className="flex items-center justify-between gap-2"><span className={`flex items-center gap-1.5 text-xs font-semibold ${bull?"theme-success":"theme-danger"}`}><Icon size={15}/>{label}</span><span className="text-[10px] theme-muted">Score</span></div>
    <p className="my-2 text-3xl font-bold tracking-tight tabular-nums">{n(score)}<span className="ml-1 text-xs font-normal theme-muted">/ 100</span></p><Bar value={score} bull={bull}/>
    <p className="mt-2 text-[11px] theme-muted">Coverage {pct(evidence?.coverage)} · {n(evidence?.supporting_groups)} supporting groups</p>
  </div>;
}
const RegimeCard=memo(function RegimeCard({definition,score,status,observed}:{definition:typeof regimes[number];score?:number|null;status?:string;observed:boolean}){
  const [,label,description,bull]=definition,Icon=bull?ArrowUpRight:ArrowDownRight;
  return <article className={`min-w-0 rounded-xl border p-3 sm:p-4 ${observed?bull?"border-[var(--app-success)] theme-success-bg":"border-[var(--app-danger)] theme-danger-bg":"theme-border theme-surface-2"}`}>
    <div className="flex flex-wrap items-center justify-between gap-1"><Icon size={19} className={bull?"theme-success":"theme-danger"} aria-hidden/><Badge tone={observed?(bull?"success":"danger"):"neutral"}>{status==="OBSERVED"?"OBSERVED":status==="NOT_OBSERVED"?"NOT OBSERVED":status==="OI_PENDING"?"OI PENDING":"UNAVAILABLE"}</Badge></div>
    <h3 className="mt-3 text-sm font-bold leading-tight">{label}</h3><p className="mt-1 text-[11px] theme-muted">{description}</p>
    <p className="mb-2 mt-3 text-2xl font-bold tabular-nums">{n(score)} <span className="text-[11px] font-normal theme-muted">/ 100</span></p><Bar value={score} bull={bull}/>
  </article>;
});
function EvidencePanel({title,evidence,bull}:{title:string;evidence?:Evidence;bull:boolean}){
  return <div className="min-w-0 rounded-xl border theme-border p-3"><h3 className={`text-xs font-bold ${bull?"theme-success":"theme-danger"}`}>{title}</h3>
    <div className="mt-2 space-y-2.5">{Object.entries(evidence?.groups??{}).map(([key,value])=><div key={key}><div className="mb-1 flex justify-between gap-2 text-xs"><span className="theme-muted">{human(key)}</span><b className="tabular-nums">{pct(value)}</b></div><Bar value={typeof value==="number"?Math.max(0,value)*100:null} bull={bull}/></div>)}</div>
    {!evidence&&<p className="mt-2 text-xs theme-muted">Evidence not available.</p>}
  </div>;
}

function SetupPanel({row,current}:{row?:IndexState;current:boolean}){
  const m=row?.features, state=row?.signal_state,phase=phaseView(state),direction=row?.signal_direction;
  const stateTone:Tone=!current?"neutral":phase.terminal?"warning":state==="TRIGGERED"||state==="ACTIVE"||state==="ACCELERATION"?"success":state==="PRE_IMPULSE"?"accent":"neutral";
  return <Section title="Early pressure & structural trigger" description="Independent directional evidence · watch precedes structural confirmation" icon={Target} action={<Badge tone={stateTone}>{row?.status==="CALCULATED"?human(state):"NO SETUP DATA"}{!current&&row?.status==="CALCULATED"?" · SNAPSHOT":""}</Badge>}>
    <div className="grid grid-cols-2 gap-2"><DirectionScore label="Bullish pressure" score={row?.bullish_score} evidence={row?.bullish_evidence} bull/><DirectionScore label="Bearish pressure" score={row?.bearish_score} evidence={row?.bearish_evidence} bull={false}/></div>
    <div className="mt-4 rounded-xl border theme-border p-3">
      <div className="flex flex-wrap items-center justify-between gap-2"><div><p className="text-[11px] font-semibold uppercase tracking-wide theme-muted">Setup lifecycle</p><p className="mt-1 text-sm font-bold">{direction===1?"Bullish":direction===-1?"Bearish":"Direction not armed"} · {row?.status==="CALCULATED"?human(state):"Awaiting evidence"}</p></div><Badge tone={phase.terminal?"warning":"neutral"}>Conflict {n(row?.conflict_score)} / 100</Badge></div>
      <ol className="mt-4 grid grid-cols-2 gap-2 sm:grid-cols-4" aria-label="Signal lifecycle">{phase.steps.map((s,i)=><li key={s.label} aria-current={s.active?"step":undefined} className={`min-w-0 rounded-lg border p-2.5 ${s.active&&current?"border-[var(--app-accent)] theme-accent-bg":s.completed?"theme-border theme-surface-2":"theme-border"}`}><span className={`text-[11px] font-bold ${s.active&&current?"theme-accent":"theme-muted"}`}>{String(i+1).padStart(2,"0")} · {s.label}</span><p className="mt-1 text-[10px] theme-subtle">{s.detail}</p></li>)}</ol>
      <div className="mt-3 grid grid-cols-2 gap-2 sm:grid-cols-3"><Stat label="Fixed trigger" value={n(row?.trigger_level)} tone="accent"/><Stat label="No-chase limit" value={n(row?.entry_limit)} tone="warning"/><Stat label="Invalidation" value={n(row?.invalidation_level)} tone="danger"/></div>
      <p className="mt-3 text-xs leading-relaxed theme-muted">Transition: {human(row?.signal_reason)}. An early watch is not a confirmed entry; these are observed scanner levels, not order instructions.</p>
    </div>
    <Fold title="Inspect directional evidence and readiness">{()=> <>
      <div className="grid gap-2 md:grid-cols-2"><EvidencePanel title="Bullish evidence groups" evidence={row?.bullish_evidence} bull/><EvidencePanel title="Bearish evidence groups" evidence={row?.bearish_evidence} bull={false}/></div>
      <div className="mt-2 grid gap-2 md:grid-cols-2">{([["Bullish",row?.entry_quality?.bullish,m?.bull_trap],["Bearish",row?.entry_quality?.bearish,m?.bear_trap]] as const).map(([label,q,trap])=><div key={label} className="rounded-xl border theme-border p-3"><div className="flex flex-wrap items-center justify-between gap-2"><b className="text-xs">{label} readiness</b><Badge tone={q&&(q.arm_ready||q.trigger_ready)&&current?"accent":"neutral"}>{!q?"UNAVAILABLE":q.trigger_ready?"BREAK READY":q.arm_ready?"WATCH READY":"NOT READY"}</Badge></div>
      <p className="mt-2 text-xs leading-relaxed theme-muted">Margin {n(q?.directional_margin)} · pivot distance {signed(q?.pivot_distance_units)} units · corroboration {pct(q?.corroboration)} · conflict {q?.observed_conflict===undefined?"—":q.observed_conflict?"Yes":"No"}</p>
      <div className="mt-2 rounded-lg theme-surface-2 p-2 text-xs"><b>{human(trap?.state)} · {human(trap?.source)}</b><p className="mt-1 leading-relaxed theme-muted">Level {n(trap?.level)} · quality {pct(trap?.quality)} · penetration {n(trap?.penetration_units)} · reclaim {n(trap?.reclaim_units)} units · inside/outside {n(trap?.inside_observations)} / {n(trap?.outside_observations)}</p></div>
      <p className="mt-2 text-xs leading-relaxed theme-muted">Watch: {q?q.arm_reasons.length?q.arm_reasons.map(human).join(" · "):"READY":"—"}</p><p className="mt-1 text-xs leading-relaxed theme-muted">Trigger: {q?q.trigger_reasons.length?q.trigger_reasons.map(human).join(" · "):"READY":"—"}</p></div>)}</div>
      <p className="mt-3 text-xs theme-muted">Evidence scores are not probabilities. Missing evidence never becomes fabricated trade intent.</p>
    </>}</Fold>
  </Section>;
}
function Overview({row,current}:{row?:IndexState;current:boolean}){
  const m=row?.features,oi=row?.positioning;
  return <div className="space-y-3">
    <Section title="Four-regime positioning" description="Same-contract futures Price × OI classification; independent pressure continues between distinct OI prints." icon={Layers3} action={<Badge tone={oi?.classification&&current?"accent":"neutral"}>{oi?.classification?human(oi.classification):"OI NOT CONFIRMED"}</Badge>}>
      <div className="grid grid-cols-2 gap-2 xl:grid-cols-4">{regimes.map(definition=><RegimeCard key={definition[0]} definition={definition} score={row?.regimes[definition[0]]?.score} status={row?.regimes[definition[0]]?.status} observed={oi?.classification===definition[0]}/>)}</div>
      <div className="mt-3 rounded-xl border theme-border p-3"><div className="grid grid-cols-2 gap-2 sm:grid-cols-4"><Stat label="Futures Δ (OI interval)" value={signed(oi?.price_delta)}/><Stat label="OI Δ" value={signed(oi?.delta)}/><Stat label="OI interval start" value={stamp(oi?.interval_start_ns)} detail="IST"/><Stat label="Latest OI print" value={stamp(oi?.source_ns)} detail="IST"/></div><p className="mt-3 text-xs leading-relaxed theme-muted">An observed quadrant does not identify individual traders’ opening or closing intent. Zero denotes a non-observed regime; unavailable evidence is shown as —.</p></div>
    </Section>
    <SetupPanel row={row} current={current}/>
    <Section title="Market context" description="Quick read of selected instrument; use detailed views for supporting evidence." icon={Activity}><Stats><Stat label="Regime" value={human(m?.regime)}/><Stat label="Basis" value={n(m?.basis)} detail={"Δ "+signed(m?.basis_change)}/><Stat label="Adaptive move unit" value={n(m?.unit)}/><Stat label="Observed VWAP" value={n(row?.session_context?.vwap)}/></Stats></Section>
  </div>;
}

function FlowView({row,selected}:{row?:IndexState;selected:SymbolName}){
  const m=row?.features,opt=row?.options_context;
  return <div className="space-y-3">
    <Section title="Futures & microstructure" description="Normalized quote and depth proxies, not native aggressor trades or participant intent." icon={Waves}>
      <Stats>
        <Stat label="Futures pressure" value={signed(m?.fast)} detail="Last 5 observation changes"/><Stat label="Slow pressure" value={signed(m?.slow)}/><Stat label="Basis / change" value={n(m?.basis)} detail={signed(m?.basis_change)}/><Stat label="Basis acceleration" value={signed(m?.basis_acceleration)}/>
        <Stat label="Quote flow proxy" value={pct(m?.flow)} detail={"Classified "+pct(m?.flow_coverage)}/><Stat label="Depth imbalance" value={pct(m?.imbalance)} detail={m?.quote_quality?"Quote available":"Unavailable / insufficient"}/><Stat label="Spread (bps)" value={n(m?.spread_bps)}/><Stat label="Absorption proxy" value={m?.buy_absorption_proxy&&m?.sell_absorption_proxy?"Both observed":m?.buy_absorption_proxy?"Sell absorption":m?.sell_absorption_proxy?"Buy absorption":"—"}/>
        <Stat label="Bid / ask depletion" value={pct(m?.bid_depletion)+" / "+pct(m?.ask_depletion)}/><Stat label="Bid / ask refill" value={pct(m?.bid_refill)+" / "+pct(m?.ask_refill)}/><Stat label="Buy / sell impact" value={n(m?.buy_impact)+" / "+n(m?.sell_impact)}/><Stat label="Other index Δ" value={signed(m?.cross_move)} detail="Context only · not double-counted"/>
        <Stat label="Efficiency" value={pct(m?.efficiency)}/><Stat label="Expansion" value={n(m?.expansion)}/><Stat label="Adaptive unit" value={n(m?.unit)}/><Stat label="Window observations" value={n(m?.window_observations)}/>
      </Stats>
    </Section>
    <Section title="Options confirmation" description={(selected==="NIFTY"?"NIFTY Weekly · ATM ±6":"BANKNIFTY Monthly · ATM ±5")+" · Existing IV projection, no new subscriptions"} icon={Layers3} action={<Badge tone={opt?"accent":"neutral"}>{human(row?.options_status??"WAITING")}</Badge>}>
      <Stats><Stat label="Expiry / ATM" value={opt?.expiry??"—"} detail={n(opt?.atm)}/><Stat label="Matched premium pairs" value={opt?n(opt.premium_pairs)+" / "+n(opt.expected_pairs):"—"} detail={"Coverage "+pct(opt?.coverage)}/><Stat label="OI matched pairs" value={opt?n(opt.oi_pairs)+" / "+n(opt.expected_pairs):"—"}/><Stat label="Native IV pairs" value={opt?n(opt.iv_pairs)+" / "+n(opt.expected_pairs):"—"} detail={"Source "+stamp(opt?.source_ns)+" IST"}/></Stats>
      <div className="mt-3 overflow-hidden rounded-xl border theme-border"><table className="w-full table-fixed text-left text-xs"><caption className="sr-only">Matched call and put option evidence</caption><thead className="theme-surface-2"><tr><th className="w-[46%] px-3 py-2.5 font-semibold theme-muted">Metric</th><th className="px-2 py-2.5 text-right font-bold theme-success">CE</th><th className="px-3 py-2.5 text-right font-bold theme-danger">PE</th></tr></thead><tbody>
        {([["OI change",opt?.ce_oi_delta,opt?.pe_oi_delta],["OI velocity / s",opt?.ce_oi_velocity,opt?.pe_oi_velocity],["OI acceleration / s²",opt?.ce_oi_acceleration,opt?.pe_oi_acceleration],["IV change (pp)",opt?.ce_iv_change,opt?.pe_iv_change],["IV acceleration",opt?.ce_iv_acceleration,opt?.pe_iv_acceleration],["Volume change",opt?.ce_volume_delta,opt?.pe_volume_delta],["OI centroid shift",opt?.ce_centroid_shift,opt?.pe_centroid_shift]] as const).map(([label,ce,pe])=><tr key={label} className="border-t theme-border"><th scope="row" className="px-3 py-2.5 font-medium theme-muted">{label}</th><td className="break-words px-2 py-2.5 text-right font-semibold tabular-nums">{signed(ce)}</td><td className="break-words px-3 py-2.5 text-right font-semibold tabular-nums">{signed(pe)}</td></tr>)}
      </tbody></table></div>
      <div className="mt-3"><Stats><Stat label="Premium / IV tilt" value={pct(opt?.premium_tilt)+" / "+pct(opt?.iv_tilt)}/><Stat label="Bull / bear support" value={pct(opt?.bullish_support)+" / "+pct(opt?.bearish_support)} detail="Optional boost ≤8 score points"/><Stat label="Matched volume pairs" value={n(opt?.volume_pairs)}/><Stat label="Session" value={opt?.session_date??"—"}/></Stats></div>
      <p className="mt-3 text-xs leading-relaxed theme-muted">Matched-contract quote, OI and native-IV identities are independent; options corroborate existing futures pressure. Missing options do not block the scanner.</p>
    </Section>
  </div>;
}

function LiquidityView({row}:{row?:IndexState}){
  const session=row?.session_context,m=row?.features;
  const levels=([{label:"Prior high",value:session?.prior?.high},{label:"Prior low",value:session?.prior?.low},{label:"Prior close",value:session?.prior?.close},{label:"Opening high",value:session?.opening_high},{label:"Opening low",value:session?.opening_low},{label:"Session high",value:session?.high},{label:"Session low",value:session?.low},{label:"Observed VWAP",value:session?.vwap},{label:"VWAP upper",value:session?.vwap_upper},{label:"VWAP lower",value:session?.vwap_lower},{label:"Volume POC",value:session?.poc},{label:"Value area high",value:session?.value_area_high},{label:"Value area low",value:session?.value_area_low},{label:"Futures",value:m?.price}]).filter(x=>typeof x.value==="number"&&Number.isFinite(x.value)).sort((a,b)=>b.value!-a.value!);
  const hi=levels[0]?.value,lo=levels[levels.length-1]?.value;
  return <div className="space-y-3"><Section title="Session liquidity map" description="Same futures contract · observed Shared Runner prices and cumulative-volume proxy" icon={Target} action={<Badge>{human(session?.status??"WAITING")}</Badge>}>
    {levels.length?<div className="rounded-xl border theme-border p-3"><div className="flex items-center justify-between gap-2"><p className="text-xs font-semibold">Observed price levels</p><span className="text-[10px] theme-muted">Highest to lowest</span></div><div className="mt-3 space-y-2">{levels.map(({label,value})=><div key={label} className="grid min-w-0 grid-cols-[minmax(0,1.1fr)_minmax(0,1fr)_auto] items-center gap-2 text-xs"><span className={label==="Futures"?"font-bold theme-accent":"theme-muted"}>{label}</span><div className="h-1.5 overflow-hidden rounded-full bg-slate-500/15" aria-hidden><div className={`h-full rounded-full ${label==="Futures"?"bg-[var(--app-accent)]":"bg-slate-500/50"}`} style={{width:(typeof hi==="number"&&typeof lo==="number"&&hi>lo?(value!-lo)/(hi-lo)*100:50)+"%"}}/></div><b className="tabular-nums">{n(value)}</b></div>)}</div></div>:<Placeholder>Price levels will appear when observed data is available. No levels are invented.</Placeholder>}
    <div className="mt-3"><Stats>
      <Stat label="Prior H / L" value={n(session?.prior?.high)+" / "+n(session?.prior?.low)} detail={(session?.prior?.date??"—")+" · "+human(session?.prior?.source??session?.prior?.status)}/>
      <Stat label="Opening H / L" value={n(session?.opening_high)+" / "+n(session?.opening_low)} detail={"09:15–09:30 IST · "+human(session?.opening_status)}/>
      <Stat label="Session H / L" value={n(session?.high)+" / "+n(session?.low)} detail={"Observed samples "+n(session?.observations)}/>
      <Stat label="Observed VWAP" value={n(session?.vwap)} detail={"Volume "+n(session?.observed_volume)}/>
      <Stat label="VWAP ±1σ" value={n(session?.vwap_lower)+" / "+n(session?.vwap_upper)}/><Stat label="Volume POC" value={n(session?.poc)} detail={n(session?.profile_bin_width)+" point bins"}/>
      <Stat label="70% value area" value={n(session?.value_area_low)+" / "+n(session?.value_area_high)}/><Stat label="Profile coverage" value={pct(session?.profile_coverage)} detail={n(session?.profile_bins)+" populated bins"}/>
      <Stat label="HVN proxy" value={session?.hvn?.length?session.hvn.map(n).join(" / "):"—"}/><Stat label="LVN proxy" value={session?.lvn?.length?session.lvn.map(n).join(" / "):"—"}/>
      <Stat label="Local liquidity" value={m?.bull_reclaim?"Downside reclaim":m?.bear_reclaim?"Upside rejection":"—"} detail={n(m?.low)+" – "+n(m?.high)}/><Stat label="Session sweep / reclaim" value={human(m?.session_bull_reclaim??m?.session_bear_reclaim)} detail="Shared liquidity score cap"/><Stat label="Rolling VWAP proxy" value={n(m?.window_vwap)}/>
    </Stats></div>
    <Fold title="Session provenance & journal integrity">{()=> <div className="space-y-2 text-xs leading-relaxed theme-muted"><p>Observed {stamp(session?.first_source_ns)} → {stamp(session?.last_source_ns)} IST · {session?.bootstrap_truncated?"Bootstrap truncated":"Available observations"} · gaps {n(session?.arrival_gaps)} · resets {n(session?.volume_resets)} · missing edges {n(session?.missing_volume_edges)} · late unallocated {n(session?.late_volume_unallocated)} · overflow {n(session?.profile_overflow_volume)}.</p><p>Prior journal: {human(session?.prior?.status)} · {n(session?.prior?.observations)} observations · {n(session?.prior?.pages)} pages · {n(session?.prior?.faults)} faults. Opening: {human(session?.opening_journal?.status)} · {n(session?.opening_journal?.observations)} observations · {n(session?.opening_journal?.pages)} pages.</p><p>Observed ranges and profile are not exchange-certified levels; pre-bootstrap and unrecoverable volume is not imputed. Historical recovery emits no retrospective alerts.</p></div>}</Fold>
  </Section></div>;
}

function EventsView({data}:{data:Live|null}){
  const [filter,setFilter]=useState<SymbolName|"ALL">("ALL");
  const events=recentEvents(data,filter),telegram=data?.telegram;
  return <div className="space-y-3"><Section title="Recent event transitions" description="Both instruments · source-order timestamps · bounded history, not current trade instructions" icon={BellRing} action={<Badge>{events.length} EVENTS</Badge>}>
    <div className="mb-3 flex flex-wrap gap-2" role="group" aria-label="Event instrument filter">{(["ALL",...indices] as const).map(x=><button type="button" key={x} aria-pressed={filter===x} onClick={()=>setFilter(x)} className={`min-h-10 rounded-lg px-3 py-2 text-xs font-semibold ${focus} ${filter===x?"theme-accent-bg theme-accent":"border theme-border theme-muted"}`}>{x==="ALL"?"All indices":x}</button>)}</div>
    {events.length?<ol className="space-y-2">{events.map(({underlying,event:e})=><li key={underlying+":"+e.ordinal+":"+e.source_ns} className="flex min-w-0 items-start gap-3 rounded-xl border theme-border p-3"><div className={`mt-0.5 rounded-lg p-2 ${e.direction==="BULLISH"?"theme-success-bg theme-success":"theme-danger-bg theme-danger"}`}>{e.direction==="BULLISH"?<ArrowUpRight size={17}/>:<ArrowDownRight size={17}/>}</div><div className="min-w-0 flex-1"><div className="flex flex-wrap items-center gap-1.5"><b className="text-xs">{underlying}</b><Badge tone={e.direction==="BULLISH"?"success":"danger"}>{human(e.state)}</Badge></div><p className="mt-1 text-xs theme-muted">{e.positioning?human(e.positioning):"Directional only · OI not confirmed"}</p><p className="mt-1 break-words text-[11px] theme-subtle">{human(e.reason)}</p></div><div className="shrink-0 text-right text-xs tabular-nums"><b>{n(e.price)}</b><p className="mt-1 theme-muted">{n(e.score)} / 100</p><p className="mt-1 text-[10px] theme-subtle">{stamp(e.source_ns)} IST</p></div></li>)}</ol>:<Placeholder>No recorded transitions in this snapshot. Bootstrap does not emit historical alerts.</Placeholder>}
  </Section><Section title="Telegram delivery" description="Independent sender · no scanner or market feed waiting · ambiguous delivery is not blindly retried." icon={BellRing} action={<Badge tone={telegram?.status==="READY"&&telegram.stream_attached?"success":telegram?.status==="WAITING_CONFIG"?"warning":"neutral"}>{human(telegram?.status??"UNAVAILABLE")}</Badge>}><Stats><Stat label="Delivered" value={n(telegram?.sent)}/><Stat label="Pending" value={n(telegram?.pending)}/><Stat label="Delivery unknown" value={n(telegram?.unknown)}/><Stat label="Missed / overflow" value={n(telegram?.missed)+" / "+n(telegram?.overflow)}/><Stat label="Rejected / disabled" value={n(telegram?.rejected)+" / "+n(telegram?.disabled)}/><Stat label="Rate limited" value={n(telegram?.rate_limited)}/><Stat label="Baseline skipped" value={n(telegram?.baseline_skipped)}/><Stat label="Stream restarts" value={n(telegram?.stream_restarts)}/></Stats><p className="mt-3 text-xs theme-muted">Status age {age(telegram?.status_age_ms)} · event faults {n(data?.notification_faults)} · stream {telegram?.stream_attached===undefined?"—":telegram.stream_attached?"attached":"not attached"}.</p></Section></div>;
}

function DiagnosticsView({row,data}:{row?:IndexState;data:Live|null}){
  const p=data?.performance;
  return <div className="space-y-3"><Section title="Runtime & resource diagnostics" description="Independent worker · complete prior cycle includes output publication and optional journal work." icon={Gauge}>
    <Stats><Stat label="Calculation CPU" value={p?.cycle_cpu_ms==null?"—":n(p.cycle_cpu_ms)+" ms"}/><Stat label="Full cycle CPU" value={p?.previous_total_cpu_ms==null?"—":n(p.previous_total_cpu_ms)+" ms"} detail={"Peak "+n(p?.max_total_cpu_ms)+" ms"}/><Stat label="Full cycle wall" value={p?.previous_wall_ms==null?"—":n(p.previous_wall_ms)+" ms"} detail={"Peak "+n(p?.max_wall_ms)+" ms"}/><Stat label="Peak process RSS" value={p?.peak_rss_kib==null?"—":n(p.peak_rss_kib/1024)+" MiB"} detail="64 MiB service cap"/>
      <Stat label="CPU budget" value={p?.cpu_budget_ms==null?"—":n(p.cpu_budget_ms)+" ms"} detail={n(p?.over_budget_cycles)+" over-budget cycles"}/><Stat label="Publish / history (ms)" value={n(p?.previous_publish_ms)+" / "+n(p?.previous_background_ms)} detail={n(p?.background_deferrals)+" optional deferrals"}/><Stat label="Evaluations / input faults" value={n(row?.evaluations)+" / "+n(p?.input_faults)}/><Stat label="Publication / history faults" value={n(p?.publication_faults)+" / "+n(p?.background_faults)} detail={n(p?.publication_fallbacks)+" safe fallbacks"}/>
      <Stat label="Calculation / transport faults" value={n(row?.faults)+" / "+n(row?.transport_faults)} detail={human(row?.transport_reason??"NONE")}/><Stat label="Session rebuilds" value={n(row?.session_rebuilds)}/><Stat label="Cycles / reused frames" value={n(p?.cycles)+" / "+n(p?.reused_frames)}/><Stat label="Input bytes" value={n(p?.input_bytes)}/></Stats>
    <p className="mt-3 text-xs leading-relaxed theme-muted">Only optional background work defers under load. Ages are diagnostics, never tick rejection or signal expiry. Historical recovery is non-actionable.</p>
  </Section><Section title="Arrival integrity" description="Spot and futures observations, gaps and count reconciliation for the selected instrument." icon={ShieldCheck}>
    {Object.entries(row?.lanes??{}).map(([key,lane])=><div key={key} className="mb-2 rounded-xl border theme-border p-3 last:mb-0"><div className="flex flex-wrap items-center justify-between gap-2"><b className="text-sm">{human(key).toUpperCase()}</b><Badge>{human(row?.arrival_recovery?.[key]?.status)}</Badge></div><div className="mt-3 grid grid-cols-2 gap-2 md:grid-cols-4"><Stat label="Observations" value={n(lane.observations)}/><Stat label="Retained" value={n(lane.retained)}/><Stat label="Late" value={n(lane.late)} detail={"Outside bounded window "+n(lane.outside_window)}/><Stat label="Incomplete" value={n(lane.partial)}/><Stat label="Missed" value={n(row?.arrival_recovery?.[key]?.missed)}/><Stat label="Matched" value={n(row?.arrival_recovery?.[key]?.count_matched)}/><Stat label="Unresolved" value={n(row?.arrival_recovery?.[key]?.unresolved)}/><Stat label="Pending" value={n(row?.arrival_recovery?.[key]?.pending)}/></div></div>)}
    {!Object.keys(row?.lanes??{}).length&&<Placeholder>No arrival diagnostics available.</Placeholder>}
  </Section></div>;
}

const views=[["overview","Overview",Gauge],["liquidity","Liquidity",Target],["flow","Flow & options",Waves],["events","Events",BellRing],["diagnostics","Diagnostics",SlidersHorizontal]] as const;
type View=typeof views[number][0];
const connectionText={waiting:"Waiting",connecting:"Connecting",connected:"Connected",disconnected:"Disconnected",paused:"Paused"};
export default function PositioningPage(){
  const {data,error,connection,refresh}=usePositioning();
  const [selected,setSelected]=useState<SymbolName>("NIFTY"),[view,setView]=useState<View>("overview");
  const row=data?.symbols.find(s=>s.underlying===selected),m=row?.features,oi=row?.positioning;
  const state=presentation(data,connection,row);
  return <div className="mx-auto min-w-0 max-w-[1440px] space-y-3">
    <header className="overflow-hidden rounded-2xl border theme-border theme-surface theme-shadow">
      <div className="flex flex-wrap items-center justify-between gap-3 border-b theme-border bg-[linear-gradient(120deg,var(--app-surface-2),var(--app-surface))] p-4 sm:p-5">
        <div className="min-w-0"><div className="flex items-center gap-2 text-[10px] font-bold uppercase tracking-[.16em] theme-accent"><Activity size={15}/> Independent strategy workspace</div><h1 className="mt-1.5 text-xl font-extrabold tracking-tight sm:text-2xl">Positioning Intelligence</h1><p className="mt-1 text-xs leading-relaxed theme-muted">Four-regime scanner · NIFTY & BANKNIFTY · Shared Index Runner</p></div>
        <button type="button" onClick={refresh} disabled={connection==="connecting"} className={`flex min-h-11 items-center gap-2 rounded-xl border theme-border theme-surface px-3 py-2 text-xs font-semibold disabled:opacity-60 ${focus}`}><RefreshCw size={15} className={connection==="connecting"?"animate-spin":""}/>Refresh</button>
      </div>
      <div className="p-3 sm:p-4">
        <div className="flex flex-wrap items-center gap-2 text-xs" aria-live="polite"><Badge tone={connection==="connected"?"success":connection==="disconnected"?"warning":"neutral"}><span className="h-1.5 w-1.5 rounded-full bg-current"/>{connectionText[connection]}</Badge><Badge tone={state.market==="OPEN"?"success":state.market==="UNVERIFIED"?"warning":"neutral"}>{state.market==="OPEN"?"MARKET OPEN":state.market==="CLOSED"?"MARKET CLOSED":state.market==="UNVERIFIED"?"CALENDAR UNVERIFIED":"MARKET UNKNOWN"}</Badge><Badge tone={data?.scanner_active?"accent":"neutral"}>Worker · {human(data?.runner_status??"WAITING")}</Badge><Badge><ShieldCheck size={12}/>ORDERS OFF</Badge><Badge>NO AGE FILTER</Badge></div>
        <div className="mt-3 flex flex-wrap items-center justify-between gap-2 rounded-xl border theme-border theme-surface-2 p-3"><div className="min-w-0"><p className={`text-xs font-bold ${state.current?"theme-success":state.market==="CLOSED"?"theme-muted":"theme-warning"}`}>{state.label} · {state.snapshot}</p><p className="mt-1 text-[11px] leading-relaxed theme-muted">{state.current?"Calculated data from the shared source.":!data?"Waiting for a verified worker publication.":row?.status!=="CALCULATED"?"No calculated snapshot is available for this instrument.":state.market==="CLOSED"?"Historical snapshot only; no live-market signal.":"Not a current live signal; last received observations remain visible."}</p></div><div className="text-[11px] leading-relaxed theme-subtle">Worker age {age(data?.worker_age_ms)} · source age {age(data?.source_age_ms)}</div></div>
        {error&&<p role="status" className="mt-2 rounded-lg theme-warning-bg px-3 py-2 text-xs theme-warning">{error}. Reconnecting automatically; stored snapshot is not promoted to live.</p>}
      </div>
    </header>
    <section aria-label="Select instrument" className="grid grid-cols-2 gap-2 sm:gap-3">{indices.map(index=>{const x=data?.symbols.find(s=>s.underlying===index),active=selected===index,viewState=presentation(data,connection,x);return <button type="button" key={index} aria-pressed={active} onClick={()=>setSelected(index)} className={`min-w-0 rounded-xl border p-3 text-left sm:p-4 ${focus} ${active?"border-[var(--app-accent)] theme-accent-bg":"theme-border theme-surface"}`}><div className="flex flex-wrap items-center justify-between gap-1"><b className="text-xs tracking-wide sm:text-sm">{index}</b><Badge tone={viewState.current?"success":"neutral"}>{viewState.current?"TRACKING":human(x?.status??"WAITING")}</Badge></div><p className="mt-2 text-xl font-bold tracking-tight tabular-nums sm:text-2xl">{n(x?.features?.price)}</p><p className="mt-1 text-[11px] break-words theme-muted">Futures · {human(x?.positioning?.classification??"OI pending")}</p><p className="mt-1 text-[11px] theme-subtle">Bull {n(x?.bullish_score)} · Bear {n(x?.bearish_score)}</p><p className="mt-2 text-[11px] font-semibold theme-muted">{x?.status==="CALCULATED"?human(x.signal_state):"No setup data"}{x?.status==="CALCULATED"&&!viewState.current?" · snapshot":""}</p></button>})}</section>
    <section aria-label="Selected instrument market snapshot" className={`${panel} !p-3`}><div className="mb-2 flex flex-wrap items-center justify-between gap-2"><h2 className="text-xs font-bold uppercase tracking-wide theme-muted">{selected} · {row?.session_date??"Session pending"}</h2><Badge tone={state.current?"accent":"neutral"}>{state.current?"CURRENT":"SNAPSHOT / UNAVAILABLE"}</Badge></div><Stats><Stat label="Spot" value={n(m?.spot_price)}/><Stat label="Futures" value={n(m?.price)} detail={row?.futures_expiry??"Contract pending"}/><Stat label="Futures OI" value={n(oi?.value)} detail={"Δ "+signed(oi?.delta)}/><Stat label="Last observation (IST)" value={stamp(row?.latest_source_ns)} detail={row?.last_tick_age_ms==null?"Age unavailable":age(row.last_tick_age_ms)+" ago · diagnostic"}/></Stats></section>
    <nav aria-label="Positioning analysis views" className="grid grid-cols-2 gap-1.5 rounded-xl border theme-border theme-surface p-1.5 sm:grid-cols-5">{views.map(([key,label,Icon])=><button type="button" key={key} aria-pressed={view===key} onClick={()=>setView(key)} className={`flex min-h-11 items-center justify-center gap-1.5 rounded-lg px-2 py-2 text-xs font-semibold ${focus} ${view===key?"theme-accent-bg theme-accent":"theme-muted hover:theme-surface-2"} ${key==="diagnostics"?"col-span-2 sm:col-span-1":""}`}><Icon size={15}/>{label}</button>)}</nav>
    <div aria-label={views.find(x=>x[0]===view)?.[1]}>{view==="overview"?<Overview row={row} current={state.current}/>:view==="liquidity"?<LiquidityView row={row}/>:view==="flow"?<FlowView row={row} selected={selected}/>:view==="events"?<EventsView data={data}/>:<DiagnosticsView row={row} data={data}/>}</div>
    <footer className="flex items-start gap-2 rounded-xl border theme-border theme-surface p-3 text-xs leading-relaxed theme-muted"><CircleHelp size={16} className="mt-0.5 shrink-0 theme-accent"/><span>Read-only scanner · no broker WebSocket or order execution · age is diagnostic only. Scores are heuristic evidence, not probabilities. Offline validation is implemented; market-hours certification and calibrated accuracy remain pending.</span></footer>
  </div>;
}
