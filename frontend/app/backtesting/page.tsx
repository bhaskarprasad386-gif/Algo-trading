"use client";

import { useCallback, useEffect, useState } from "react";
import { CalendarDays, ChevronLeft, ChevronRight, Clock3, History, Play, RefreshCw, ShieldCheck } from "lucide-react";

const API = "/api/v1/offline-backtesting";
type Index = "BOTH" | "NIFTY" | "BANKNIFTY";
type Kind = "accepted" | "qualified" | "crossings";
type Outcome = {status: string; reason?: string; directional_bps?: number; mfe_bps?: number; mae_bps?: number; move_points?: number};
type Row = {
  id?: number; time_ist: string; underlying: string; strategy?: string; direction: string;
  strike?: number; option_type?: string; expiry?: string; spot?: number; decision?: string; reason?: string;
  features?: Record<string, string | number | null>; outcomes?: Record<string, Outcome>;
  max_crossing_lead_seconds?: number; prior_candidate_lead_seconds?: number;
  window_seconds?: number; move_bps?: number; status?: string; lead_seconds?: number;
};
type Job = {
  id: string; session: string; status: string; proof_sha256?: string; error?: string;
  preflight?: {gate: string; blockers: string[]; coverage_errors: string[]; coverage: Record<string, Record<string, number | null>>};
  result?: {status: string; input_mode: string; runtime_parity: boolean; coverage_errors: string[];
    accepted_count: number; candidate_count: number; crossing_count: number; move_bps: number | null};
};
type Catalog = {sessions: string[]; jobs: Job[]; busy: boolean};
type Rows = {rows: Row[]; total: number; offset: number};

const card = "rounded-2xl border theme-border theme-surface p-4 sm:p-5";
const field = "min-h-11 w-full rounded-lg border theme-border theme-surface-2 px-3 py-2 text-sm theme-text";
const btn = "inline-flex min-h-11 items-center justify-center gap-2 rounded-lg border theme-border px-4 py-2 text-sm font-semibold disabled:opacity-40 disabled:cursor-not-allowed";
const active = (job?: Job | null) => ["PREFLIGHT_RUNNING","REPLAY_RUNNING"].includes(job?.status || "");
const fmt = (n: unknown, digits = 2) => typeof n === "number" && Number.isFinite(n) ? n.toLocaleString("en-IN", {maximumFractionDigits: digits}) : "—";
const name = (s?: string | null) => s ? s.replaceAll("_", " ") : "—";
const labels: Record<string,string> = {
  iv_change_points: "IV change (volatility points)", volume_ratio: "Volume expansion (×)",
  option_oi_change_pct: "Option OI change (%)", futures_alignment: "Futures alignment",
  futures_positioning: "Futures positioning", futures_price_change_bps: "Futures price change (bps)",
  futures_oi_change: "Futures OI change", basis_change_bps: "Basis change (bps)",
  regime: "Market regime", regime_efficiency: "Regime efficiency",
  support_distance_bps: "Support distance (bps)", resistance_distance_bps: "Resistance distance (bps)",
};

async function request<T>(token: string, path: string, body?: object, signal?: AbortSignal): Promise<T> {
  const response = await fetch(API + path, {
    method: body === undefined ? "GET" : "POST", cache: "no-store", credentials: "omit", signal,
    headers: {Authorization: "Bearer " + token, ...(body === undefined ? {} : {"Content-Type":"application/json"})},
    ...(body === undefined ? {} : {body: JSON.stringify(body)}),
  });
  const data = await response.json().catch(() => null);
  if (!response.ok || !data) throw new Error(data?.error || "Backtesting service unavailable. Check independent gateway setup.");
  return data as T;
}

export default function BacktestingPage() {
  const [draft, setDraft] = useState("");
  const [token, setToken] = useState("");
  const [catalog, setCatalog] = useState<Catalog | null>(null);
  const [date, setDate] = useState("");
  const [job, setJob] = useState<Job | null>(null);
  const [kind, setKind] = useState<Kind>("accepted");
  const [index, setIndex] = useState<Index>("BOTH");
  const [offset, setOffset] = useState(0);
  const [rows, setRows] = useState<Rows | null>(null);
  const [expanded, setExpanded] = useState<string | null>(null);
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [rowError, setRowError] = useState("");
  const [approved, setApproved] = useState(false);

  const refresh = useCallback(async (key: string) => {
    const next = await request<Catalog>(key, "/catalog");
    setCatalog(next);
    setDate(d => next.sessions.includes(d) ? d : next.sessions[0] || "");
    return next;
  }, []);

  async function connect() {
    if (!/^[0-9a-f]{64}$/.test(draft.trim())) { setError("Enter the dedicated backtesting owner token."); return; }
    setPending(true); setError("");
    try {
      const key = draft.trim();
      await refresh(key);
      setToken(key); setDraft(""); setJob(null); setRows(null);
    } catch (e) { setError((e as Error).message); }
    finally { setPending(false); }
  }

  async function action(execute: boolean) {
    if (!token || pending || (execute && (!job?.proof_sha256 || !approved || job.status !== "READY")) || (!execute && !date)) return;
    setPending(true); setError(""); setRows(null); setApproved(false);
    try {
      const next = execute
        ? await request<Job>(token, "/jobs/" + job!.id + "/execute", {proof_sha256:job!.proof_sha256})
        : await request<Job>(token, "/preflight", {session:date});
      setJob(next); setKind("accepted"); setOffset(0); setExpanded(null);
      setCatalog(c => c ? {...c,busy:true,jobs:[next,...c.jobs.filter(j => j.id !== next.id)]} : c);
    } catch (e) { setError((e as Error).message); }
    finally { setPending(false); }
  }

  // Poll only a user-selected running job, not the live feed. No replay on mount.
  useEffect(() => {
    if (!token || !job || !active(job)) return;
    const id = job.id;
    const controller = new AbortController();
    let retry: ReturnType<typeof setTimeout>;
    async function poll() {
      try {
        const next = await request<Job>(token,"/jobs/"+id,undefined,controller.signal);
        if (controller.signal.aborted) return;
        setJob(current => current?.id === id ? next : current);
        setError("");
        if (!active(next)) {
          setCatalog(c => c ? {...c,busy:false,jobs:[next,...c.jobs.filter(j=>j.id!==id)]} : c);
          return;
        }
      } catch (e) {
        if (controller.signal.aborted) return;
        setError((e as Error).message + " — status unknown; no replay retried.");
      }
      retry = setTimeout(poll, 5000);
    }
    retry = setTimeout(poll, 2500);
    return () => { controller.abort(); clearTimeout(retry); };
  }, [token,job?.id,job?.status]); // job payload changes must not restart polling

  useEffect(() => {
    setRows(null); setRowError(""); setExpanded(null);
    if (!token || job?.status !== "COMPLETE") return;
    const c = new AbortController();
    request<Rows>(token, "/jobs/"+job.id+"/rows?"+new URLSearchParams({kind,index,offset:String(offset)}),undefined,c.signal)
      .then(result => { if (!c.signal.aborted) setRows(result); })
      .catch(e => { if (!c.signal.aborted) setRowError((e as Error).message); });
    return () => c.abort();
  }, [token,job?.status,job?.id,kind,index,offset]);

  const running = active(job);
  return <div className="space-y-5">
    <header className="flex flex-wrap items-start justify-between gap-3">
      <div><h1 className="text-2xl font-bold tracking-tight sm:text-3xl">Backtesting</h1>
        <p className="mt-1 text-sm theme-muted">IV Scanner · Volatility Pulse Pro · Historical opportunity replay</p></div>
      <span className="inline-flex items-center gap-2 rounded-full border theme-border px-3 py-2 text-xs theme-muted"><ShieldCheck size={15}/> Manual offline research</span>
    </header>
    {!token ? <section className={card}>
      <h2 className="font-semibold">Connect to backtesting</h2>
      <p className="mt-2 max-w-xl text-sm theme-muted">Use the dedicated backtesting token. This does not use your broker credentials or live scanner session.</p>
      <form className="mt-4 flex flex-col gap-2 sm:flex-row" onSubmit={e => {e.preventDefault(); void connect();}}>
        <input aria-label="Backtesting owner token" className={field + " max-w-md"} type="password" autoComplete="off" value={draft} onChange={e=>setDraft(e.target.value)} placeholder="Owner token"/>
        <button disabled={pending} className={btn+" theme-accent-bg theme-accent"} type="submit">Connect</button>
      </form>
    </section> : <>
      <section className={card}>
        <div className="flex flex-wrap items-center justify-between gap-3"><h2 className="flex items-center gap-2 font-semibold"><CalendarDays size={18}/> Replay configuration</h2>
          <button className={btn+" text-xs theme-muted"} disabled={pending || running} onClick={async()=>{setPending(true);setError("");try{await refresh(token);}catch(e){setError((e as Error).message);}finally{setPending(false);}}}><RefreshCw size={14}/> Refresh dates</button></div>
        <div className="mt-4 grid gap-4 md:grid-cols-3">
          <label className="space-y-2"><span className="text-xs font-semibold theme-muted">Scanner</span><input className={field} readOnly value="IV Scanner — Volatility Pulse Pro"/></label>
          <label className="space-y-2"><span className="text-xs font-semibold theme-muted">Historical session (IST)</span>
            <select className={field} disabled={!catalog?.sessions.length || pending || running || catalog.busy} value={date} onChange={e=>{setDate(e.target.value);setJob(null);setApproved(false);}}>
              {!catalog?.sessions.length && <option value="">No verified detached dates</option>}
              {catalog?.sessions.map(d=><option key={d} value={d}>{d}</option>)}
            </select></label>
          <label className="space-y-2"><span className="text-xs font-semibold theme-muted">Replay scope</span><input className={field} readOnly value="NIFTY + BANKNIFTY"/></label>
        </div>
        <div className="mt-4 flex flex-wrap items-center gap-3"><button className={btn+" theme-accent-bg theme-accent"} disabled={!date || pending || running || catalog?.busy} onClick={()=>void action(false)}><History size={16}/> Check historical data</button>
          <span className="text-xs theme-muted">Off-market only · no automatic runs · no live orders or Telegram</span></div>
        {catalog?.sessions.length === 0 && <p className="mt-3 text-sm theme-warning">Waiting for operator-verified detached historical input. No live database will be queried.</p>}
        {!!catalog?.jobs.length && <label className="mt-4 block space-y-2"><span className="text-xs font-semibold theme-muted">Previous manual jobs</span>
          <select className={field} value={job?.id || ""} disabled={pending} onChange={async e=>{const id=e.target.value;setApproved(false);setOffset(0);setRows(null);if(!id){setJob(null);return;}setPending(true);try{const selected=await request<Job>(token,"/jobs/"+id);setJob(selected);if(catalog.sessions.includes(selected.session))setDate(selected.session);}catch(err){setError((err as Error).message);}finally{setPending(false);}}}>
            <option value="">Select a job</option>{catalog.jobs.map(j=><option key={j.id} value={j.id}>{j.session} · {name(j.status)} · {j.id.slice(0,8)}</option>)}
          </select></label>}
      </section>
      {job && <section className={card} aria-live="polite">
        <div className="flex flex-wrap items-center justify-between gap-2"><h2 className="font-semibold">{job.session} · Replay status</h2><span className="rounded-full border theme-border px-3 py-1.5 text-xs font-semibold theme-muted">{name(job.status)}</span></div>
        {running && <p className="mt-3 flex items-center gap-2 text-sm theme-muted"><RefreshCw className="animate-spin" size={16}/>{job.status==="PREFLIGHT_RUNNING"?"Checking historical coverage and isolated worker evidence…":"Scanning historical data with the isolated IV evaluator…"}</p>}
        {job.error && <p className="mt-3 text-sm theme-danger">{job.error}</p>}
        {job.status==="INTERRUPTED" && <p className="mt-3 text-sm theme-warning">The job was interrupted. It has not been restarted automatically.</p>}
        {job.preflight && <div className="mt-4 space-y-3">
          <div className="grid gap-3 sm:grid-cols-2">{Object.entries(job.preflight.coverage).map(([s,c])=><div key={s} className="rounded-xl border theme-border theme-surface-2 p-3"><div className="font-medium">{s}</div><div className="mt-1 text-sm theme-muted">{fmt(c.joint_minutes,0)} / 375 joint minutes · {fmt(c.frames,0)} frames</div></div>)}</div>
          {[...job.preflight.blockers,...job.preflight.coverage_errors].map((r,i)=><p key={i} className="text-sm theme-warning">{r}</p>)}
          {job.status==="READY" && <div className="space-y-3 rounded-xl border theme-border p-3">
            <div className="text-sm font-semibold theme-success">Eligible for explicit manual execution</div>
            <label className="flex items-start gap-2 text-sm theme-muted"><input className="mt-1" type="checkbox" checked={approved} onChange={e=>setApproved(e.target.checked)}/> I reviewed the historical coverage and understand this is reconstructed research, not exact live alert history.</label>
            <button className={btn+" theme-accent-bg theme-accent"} disabled={!approved || pending || catalog?.busy} onClick={()=>void action(true)}><Play size={16}/> Run IV replay</button>
          </div>}
        </div>}
      </section>}
      {job?.status==="COMPLETE" && job.result && <>
        <div className="grid gap-3 sm:grid-cols-3">
          {([["Accepted replay alerts",job.result.accepted_count],["Qualified setups",job.result.candidate_count],["Observed threshold crossings",job.result.move_bps===null?"Not configured":job.result.crossing_count]] as const).map(([label,val])=><div key={label} className={card}><p className="text-xs theme-muted">{label}</p><p className="mt-2 text-2xl font-bold tabular-nums">{typeof val==="number"?fmt(val,0):val}</p></div>)}
        </div>
        <section className={card}>
          <h2 className="flex items-center gap-2 font-semibold"><Clock3 size={18}/> Historical opportunities (IST)</h2>
          <p className="mt-2 text-xs theme-muted">Reconstructed sampler replay · no exact live-runtime parity. Qualified setups include repeated observations and may not be alerts or independent trades. Outcomes are historical underlying spot moves, not option P&amp;L.</p>
          {job.result.coverage_errors.map((r,i)=><p className="mt-2 text-xs theme-warning" key={i}>{r}</p>)}
          <div className="my-4 flex flex-wrap items-center justify-between gap-2">
            <div className="flex flex-wrap gap-1" role="group" aria-label="Result population">
              {([["accepted","Accepted alerts"],["qualified","All qualified setups"],["crossings","Observed crossings"]] as const).map(([k,l])=><button key={k} aria-pressed={kind===k} className={btn+" "+(kind===k?"theme-accent-bg theme-accent":"theme-muted")} onClick={()=>{setKind(k);setOffset(0);}}>{l}</button>)}
            </div>
            <select aria-label="Filter opportunities by index" className={field+" !w-auto"} value={index} onChange={e=>{setIndex(e.target.value as Index);setOffset(0);}}>
              <option value="BOTH">Both indices</option><option>NIFTY</option><option>BANKNIFTY</option>
            </select>
          </div>
          {kind==="crossings" && <p className="mb-3 text-xs theme-muted">{job.result.move_bps===null?"No operator-defined movement threshold for this research job.":`Threshold: ${job.result.move_bps} bps. Crossings are recorded observations, not proven movement onset or scanner recall.`}</p>}
          {rowError ? <p className="text-sm theme-danger">{rowError}</p> : !rows ? <p className="text-sm theme-muted">Loading report…</p> : !rows.rows.length ? <p className="py-8 text-center text-sm theme-muted">No rows in this result population.</p> : <>
            <div className="overflow-x-auto">
              <table className="w-full min-w-[720px] text-left text-sm">
                <thead className="border-b theme-border text-xs theme-muted"><tr>
                  {["Time (IST)","Index","Direction",kind==="crossings"?"Window / move":"Strategy / contract","Decision / status",kind==="crossings"?"Alert lead":"5m / 10m move","Evidence"].map(x=><th scope="col" className="px-2 py-3 font-medium" key={x}>{x}</th>)}
                </tr></thead>
                <tbody>{rows.rows.map((r,i)=>{
                  const key=String(r.id ?? offset+i);
                  const visible=expanded===key;
                  return <OpportunityRow key={key} row={r} kind={kind} expanded={visible} toggle={()=>setExpanded(visible?null:key)}/>;
                })}</tbody>
              </table>
            </div>
            <div className="mt-4 flex items-center justify-between gap-3 text-xs theme-muted"><span>{offset+1}–{Math.min(offset+50,rows.total)} of {rows.total}</span>
              <div className="flex gap-2"><button className={btn} aria-label="Previous page" disabled={offset===0} onClick={()=>setOffset(v=>Math.max(0,v-50))}><ChevronLeft size={16}/></button><button className={btn} aria-label="Next page" disabled={offset+50>=rows.total} onClick={()=>setOffset(v=>v+50)}><ChevronRight size={16}/></button></div></div>
          </>}
        </section>
      </>}
    </>}
    {error && <p role="alert" className="rounded-xl border theme-border theme-surface-2 p-3 text-sm theme-danger">{error}</p>}
  </div>;
}

function direction(r: Row) { return r.direction==="BULLISH"?"theme-success":r.direction==="BEARISH"?"theme-danger":"theme-muted"; }
function move(o?: Outcome) { return o?.status==="OBSERVED" ? fmt(o.directional_bps)+" bps" : o?.status==="CENSORED"?"Censored":"—"; }

function OpportunityRow({row:r,kind,expanded,toggle}:{row:Row;kind:Kind;expanded:boolean;toggle:()=>void}) {
  const crossing=kind==="crossings";
  return <>
    <tr className="border-b theme-border">
      <td className="whitespace-nowrap px-2 py-3 tabular-nums">{r.time_ist.slice(11,23)}</td>
      <td className="px-2 py-3 font-medium">{r.underlying}</td>
      <td className={"px-2 py-3 font-semibold "+direction(r)}>{r.direction==="BULLISH"?"Bullish":r.direction==="BEARISH"?"Bearish":name(r.direction)}</td>
      <td className="px-2 py-3">{crossing?<>{fmt((r.window_seconds||0)/60,0)}m · {fmt(r.move_bps)} bps</>:<>{name(r.strategy)}<div className="text-xs theme-muted">{fmt(r.strike,0)} {r.option_type} · {r.expiry}</div></>}</td>
      <td className="px-2 py-3">{name(crossing?r.status:r.decision)}</td>
      <td className="px-2 py-3 tabular-nums">{crossing?(r.lead_seconds==null?"—":fmt(r.lead_seconds)+"s"):<>{move(r.outcomes?.["300"])}<div className="text-xs theme-muted">{move(r.outcomes?.["600"])}</div></>}</td>
      <td className="px-2 py-3"><button className="rounded-lg px-2 py-2 text-xs font-semibold theme-accent" aria-expanded={expanded} onClick={toggle}>{expanded?"Hide":"Details"}</button></td>
    </tr>
    {expanded && <tr><td colSpan={7} className="border-b theme-border theme-surface-2 p-4">
      <div className="space-y-3"><div className="text-sm font-semibold">{r.time_ist} · {r.underlying} · {name(r.direction)}</div>
        {crossing ? <p className="text-sm theme-muted">Observed crossing at {fmt(r.move_bps)} bps. Matching status: {name(r.status)}. Prior matching alert lead: {fmt(r.lead_seconds)} seconds.</p> : <>
          <p className="text-sm theme-muted">Spot {fmt(r.spot)} · {name(r.decision)}{r.reason?" · "+name(r.reason):""} · maximum observed crossing lead {fmt(r.max_crossing_lead_seconds)}s · prior same-contract candidate lead {fmt(r.prior_candidate_lead_seconds)}s</p>
          <dl className="grid grid-cols-2 gap-3 lg:grid-cols-4">{Object.entries(r.features || {}).map(([k,v])=><div key={k}><dt className="text-xs theme-muted">{labels[k]||name(k)}</dt><dd className="font-medium">{typeof v==="string"?name(v):fmt(v)}</dd></div>)}</dl>
          <div className="grid grid-cols-2 gap-2 sm:grid-cols-2">{["300","600"].map(h=>{const o=r.outcomes?.[h];return <div className="rounded-lg border theme-border p-2" key={h}><div className="text-xs theme-muted">{Number(h)/60}-minute outcome</div><div className="mt-1 font-semibold">{move(o)}</div>{o?.status==="OBSERVED"?<p className="text-xs theme-muted">MFE {fmt(o.mfe_bps)} · MAE {fmt(o.mae_bps)} bps</p>:<p className="text-xs theme-muted">{name(o?.reason||o?.status)}</p>}</div>;})}</div>
        </>}
      </div>
    </td></tr>}
  </>;
}
