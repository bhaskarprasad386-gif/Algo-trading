"""Replay copied Shared Runner journal with the actual positioning engine.

No broker, database writer, live mailbox, Telegram, API route or service.
Single-arrival simulation is causal but not an exact historical live replay:
original mailbox batching, IV projections and live context gaps are absent.
"""
from collections import Counter
from datetime import date

from app.scanner.vptx_daily_context import context, day as parse_day, validate
from app.scanner.vptx_daily_research import frozen_geometry

from .live_engine import SYMBOLS, Setup, epoch, key, valid_price
from .live_worker import PositioningScanner
from .replay_journal import detached_paths, file_identity, ordered_rows, MAX_ROWS
from .research_metrics import Research, HORIZONS
from .oi_confirmation import confirmation

VERSION = "positioning-journal-research-v1"
MAX_IDENTITIES = 512
MAX_SESSIONS = 64


class Replay:
    def __init__(self, research, *, warmup=48, futures_intelligence=False, daily_snapshot=None):
        if type(warmup) is not int or not 12 <= warmup <= 180:
            raise ValueError("warmup must be 12–180 futures observations")
        self.scanner=PositioningScanner(futures_intelligence=futures_intelligence)
        self.scanner.reset("offline:research")
        self.research=research
        self.daily_snapshot=(validate(daily_snapshot,parse_day(daily_snapshot['for_session']))
                             if daily_snapshot is not None else None)
        self.warmup=warmup
        self.stats=Counter()
        self.entry_diagnostics={(s,d):Counter() for s in SYMBOLS for d in ("bullish","bearish")}
        self.lane_stats={(s,k):Counter() for s in SYMBOLS for k in ("index","future")}
        self.contracts={}
        self.session_days=set()
        self.retired=set()

    def daily_labels(self,event):
        snapshot=self.daily_snapshot
        spot=self.scanner.lanes[event['underlying'],'index']
        direction={'BULLISH':'BUY','BEARISH':'SELL'}.get(event['direction'])
        if (snapshot is None or snapshot['for_session']!=event['session_date']
                or not spot.epoch or not spot.epoch[1] or spot.epoch[-1]!=event['session_date']
                or spot.partial or not spot.tape.rows):
            return 'UNKNOWN','UNKNOWN'
        row=spot.tape.rows[-1]
        if not valid_price(row) or key(row)[0]>=event['source_ns']:
            return 'UNKNOWN','UNKNOWN'
        return frozen_geometry(context(snapshot,event['underlying'],row['price']),direction)

    def consume(self,symbol,kind,row,*,journal_sequence=None):
        lane_id=(symbol,kind)
        lane=self.scanner.lanes[lane_id]
        c=self.lane_stats[lane_id]
        c["recorded"]+=1
        identity=epoch(row)
        day=identity[-1]
        if day is None:raise ValueError("unavailable session-day identity")
        self.session_days.add(day)
        if len(self.session_days)>MAX_SESSIONS:
            raise ValueError("research session limit exceeded")
        # No guess as to which of two same-day futures contracts was active.
        # A separate corpus for each contract is required in this case.
        contract=self.contracts.setdefault((symbol,kind,day),(identity[0],identity[2]))
        if contract!=(identity[0],identity[2]):
            raise ValueError("multiple active contract candidates for a symbol/day; partition corpus")
        if (lane.epoch and day<lane.epoch[-1]) or (lane_id,identity) in self.retired:
            c["retired_identity"]+=1
            return
        if identity!=lane.epoch:
            if lane.epoch is not None:
                self.retired.add((lane_id,lane.epoch))
                if len(self.retired)>MAX_IDENTITIES:raise ValueError("too many provider epochs")
                self.research.fence(symbol,"IDENTITY_CHANGE")
            lane.reset(identity)
            self.scanner._reset_pressure(symbol)
            self.scanner.setups[symbol]=Setup()
            if kind=="future":
                self.scanner._session_call(symbol,"reset",identity,True)
            c["epochs"]+=1
        if not identity[1]:
            c["missing_provider_session"]+=1
        before=self.scanner.notifications.ordinal
        partial=lane.partial
        # Keep even a late same-epoch observation as a causal context revision.
        advanced=lane.add(row)
        c["consumed"]+=1
        if kind=="future":
            self.scanner._session_call(symbol,"add",row)
        if lane.partial>partial:
            c["partial_price"]+=1
            # Missing price cannot establish an outcome; no fabricated path.
            self.research.fence(symbol,"PARTIAL_PRICE")
            self.scanner._reset_pressure(symbol)
            self.scanner.setups[symbol]=Setup()
            return
        if not advanced:c["late_or_duplicate"]+=1
        if kind!="future":return
        if advanced:
            self.scanner._advance_pressure(symbol,row)
        else:
            self.scanner.pressure_latest.pop(symbol,None)
        valid=valid_price(row)
        if advanced and valid:self.research.observe(symbol,row,day)
        spot=self.scanner.lanes[(symbol,"index")]
        actionable=(advanced and valid and lane.observations>self.warmup and
                    spot.epoch is not None and spot.epoch[-1]==day and bool(spot.tape.rows))
        # Same feature/execution state machine, but one observed arrival at
        # a time; no read of future spot/IV context from later arrivals.
        result=self.scanner._result(symbol,actionable)
        if result.get("status")=="CALCULATED":
            c["evaluated"]+=1
            if actionable:
                c["actionable"]+=1
                for direction in ("bullish","bearish"):
                    q=result["entry_quality"][direction]
                    counts=self.entry_diagnostics[(symbol,direction)]
                    counts["observations"]+=1
                    for stage in ("arm","trigger","direct_entry"):
                        counts[stage+"_ready"]+=int(q[stage+"_ready"])
                    for stage,field in (("arm","arm_reasons"),("trigger","trigger_reasons"),("direct_entry","direct_entry_blockers")):
                        for reason in set(q[field]):counts[stage+":"+reason]+=1
                    if q["direct_entry_ready"] and not q["trigger_ready"]:
                        counts["direct_ready_outer_trigger_blocked"]+=1
        stream=self.scanner.notifications
        if stream.ordinal>before:
            for e in stream.events:
                if e["ordinal"]>before:
                    if e["state"]=="TRIGGERED":
                        self.stats["confirmed_entries"]+=1
                        if confirmation(e.get("oi_confirmation"),e["positioning"],e["arm_source_ns"],e["source_ns"]) is None:
                            raise ValueError("triggered replay event lacks valid OI proof")
                        self.stats["oi_proof_valid"]+=1
                    evidence={**e,"journal_sequence":journal_sequence,"source_key":key(row),
                              "provider_session":identity[1]}
                    if self.daily_snapshot is not None:
                        evidence["daily_geometry"],evidence["month_geometry"]=self.daily_labels(e)
                    self.research.event(evidence,result["features"]["regime"])
        if self.scanner.sessions[symbol].faulted:
            self.stats["session_context_fault_observations"]+=1

    def report(self):
        return {"lanes":[{"symbol":s,"kind":k,**dict(c)} for (s,k),c in sorted(self.lane_stats.items())],
                "sessions":sorted(self.session_days),
                "entry_diagnostics":[{"underlying":s,"direction":d,**dict(c)} for (s,d),c in sorted(self.entry_diagnostics.items())],
                "entry_diagnostics_definition":"Counts of actionable observations, not distinct setups, trades or measured recall; direct entry is shadow-only.",
                "notification_faults":self.scanner.notifications.faults,**dict(self.stats),
                **self.research.finish()}


def run(paths,*,max_rows=100_000,warmup=48,move_bps=5.,cost=None,holdout_from=None,trace=None,
        compare_futures_intelligence=False,daily_snapshot=None):
    if type(max_rows) is not int or not 1<=max_rows<=MAX_ROWS:
        raise ValueError("max_rows outside 1–1000000")
    if holdout_from is not None and date.fromisoformat(holdout_from).isoformat()!=holdout_from:
        raise ValueError("holdout_from must be an ISO session date")
    paths=detached_paths(paths)
    manifest=[file_identity(p) for p in paths]
    counts={"rows":0,"outside_scope":0,"sequence_gaps":0,"truncated":False,
            "first_sequence":None,"last_sequence":None}
    sim=Replay(Research(cost=cost,move_bps=move_bps,holdout_from=holdout_from,trace=trace),warmup=warmup,daily_snapshot=daily_snapshot)
    variant=Replay(Research(cost=cost,move_bps=move_bps,holdout_from=holdout_from,
                           trace=(lambda event: trace({**event,"policy":"FUTURES_INTELLIGENCE_ON"})) if trace else None),
                   warmup=warmup,futures_intelligence=True,daily_snapshot=daily_snapshot) if compare_futures_intelligence else None
    if variant is not None and trace:
        sim.research.trace=lambda event: trace({**event,"policy":"FUTURES_INTELLIGENCE_OFF"})
    for seq,symbol,kind,row in ordered_rows(paths,max_rows,counts):
        sim.consume(symbol,kind,row,journal_sequence=seq)
        if variant is not None:
            variant.consume(symbol,kind,row,journal_sequence=seq)
    if manifest!=[file_identity(p) for p in paths] or detached_paths(paths)!=paths:
        raise ValueError("detached input changed during replay")
    result=sim.report()
    if variant is not None:
        enabled=variant.report()
        if result["lanes"]!=enabled["lanes"]:
            # Compare input counts only; calculation/actionable diagnostics may differ.
            fields=("symbol","kind","recorded","consumed","partial_price","late_or_duplicate","epochs","retired_identity")
            def accounting(report):
                return [tuple(x.get(k,0) for k in fields) for x in report["lanes"]]
            if accounting(result)!=accounting(enabled):
                raise ValueError("paired journal accounting mismatch")
        result={**result,"futures_comparison":{"baseline_policy":"FUTURES_INTELLIGENCE_OFF",
                "enabled_policy":"FUTURES_INTELLIGENCE_ON","enabled":enabled,
                "paired_input":True,"production_accuracy_certified":False}}
    return {"version":VERSION,"source_kind":"DETACHED_SHARED_RUNNER_JOURNAL",
            "status":"RESEARCH_ONLY" if any(x.get("evaluated",0) for x in result["lanes"]) else "INSUFFICIENT_EVIDENCE",
            "live_engine_modified":False,"exact_live_reconstruction":False,
            "options_replayed":False,"original_alert_delivery_verified":False,
            "corpus_complete_proven":False,"probability_calibrated":False,
            "orders_enabled":False,"time_freshness_gate":False,
            "parameters":{"max_rows":max_rows,"warmup_futures":warmup,"outcome_horizons_seconds":HORIZONS,
                          "move_reference_bps":move_bps,"move_window_seconds":180,
                          "round_trip_cost_points":cost,"holdout_from":holdout_from},
            "definitions":{"outcome":"observed one-R first touch from triggered price vs fixed invalidation; later source frontier beyond horizon and at least one in-window price required; MFE/MAE are observed lower bounds",
                           "precision":"target-first / complete windows; not probability or real trade win rate",
                           "non_target_rate":"stop first or neither / complete windows",
                           "recall":"first independent price displacement from first observed price in each 180s source bucket (including warmup); same-direction alert strictly earlier in that bucket",
                           "expectancy":"hypothetical next observed executable quote to last later quote within horizon, minus explicit round-trip points; no fill guarantee",
                           "coverage":"same source epoch and forward timestamps only for outcomes; late accepted same-epoch data still revises engine evidence",
                           "split":"chronological source session cutoff; no fitting or automatic threshold changes",
                           "limitations":"journal sequence is not proof of complete live publication; original batching, sampled IV, prior journal recovery and actual alert delivery not reproduced"},
            "daily_context_study":{"enabled":daily_snapshot is not None,
                "target_session":sim.daily_snapshot["for_session"] if sim.daily_snapshot else None,
                "independent_pre_session_availability_verified":False,
                "signal_policy_changed":False,
                "spot_rule":"already observed, same session, strictly earlier source; partial or uncertain spot is UNKNOWN"},
            "input":{"files":manifest,**counts},**result}
