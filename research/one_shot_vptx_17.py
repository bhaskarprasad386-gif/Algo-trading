import sys, json, hashlib, time
from collections import Counter,defaultdict
from datetime import datetime,timezone,timedelta
from pathlib import Path
import pyarrow.parquet as pq
from app.scanner.vptx_historical_field_adapter import map_journal_research_row
from app.scanner.vptx_causal_multitimeframe_research import build_sealed_candles,ordered_as_of,analyze_causal_context,_latest_contiguous,_leg_context,_compare_legs,MINUTE,SECOND
from app.scanner.vptx_rsi_bb_research import _closed_bars,_confirmed_pivots
from app.scanner.vptx_rsi_timeframe_comparison import compare_timeframes
from app.scanner.vptx_market_context_research import describe_market_regime,describe_pressure_transfer
from app.scanner.vptx_pattern_structure_research import describe_pattern_structure
from app.scanner.vptx_closed_bar_retest_research import analyze_closed_bar_retest
from app.scanner.vptx_evidence_alignment_research import describe_aligned_evidence,compare_timeframe_context
from statistics import mean,median

DAY='2026-12-17'
IST=timezone(timedelta(hours=5,minutes=30))
def stamp(hm):return int(datetime.fromisoformat(DAY+'T'+hm+':00').replace(tzinfo=IST).timestamp())*SECOND
def clock(ns):return datetime.fromtimestamp(ns/SECOND,IST).strftime('%H:%M')
START,END=stamp('09:15'),stamp('15:30')
FIRST,LAST=stamp('09:45'),stamp('15:15')
p=Path(sys.argv[1])
if not p.is_file():raise SystemExit("17-Dec archive is not available")
with p.open('rb') as f:h=hashlib.file_digest(f,'sha256').hexdigest()
if h!='379723cbc98bfd7890a90ef516179406c316dee765cbf817011c844e5dbe399a' or p.stat().st_size!=303025569:raise SystemExit("17-Dec archive checksum or size mismatch")
archive_rows=pq.ParquetFile(p).metadata.num_rows
tokens={'NIFTY':('NSE:NSE:99926000','NFO:NFO:58875'),'BANKNIFTY':('NSE:NSE:99926009','NFO:NFO:58872')}
result={'scope':'17-Dec verified archive; descriptive historical research, not exact deployed alert replay','sha256':h,'rows':archive_rows,'coverage':{},'records':[],'parity':{}}
for symbol,(spotid,futid) in tokens.items():
    tab=pq.read_table(sys.argv[1],filters=[('instrument','in',[spotid,futid]),('timestamp_ns','>=',START),('timestamp_ns','<',END)],columns=['source','instrument','timeframe','timestamp_ns','sequence','payload_json','ingested_at_ns'])
    tapes={spotid:[],futid:[]}
    errors=Counter()
    for batch in tab.to_batches(max_chunksize=8192):
        for row in batch.to_pylist():
            tok=row['instrument']; payload=json.loads(row['payload_json'])
            try:
                item=map_journal_research_row(row,expected_instrument=tok,expected_underlying=symbol,expected_kind='index' if tok==spotid else 'future',session_date=DAY,session_start_ns=START,session_end_ns=END,as_of_ns=max(row['ingested_at_ns'],payload['journal_received_at_ns'],payload['received_at_wall_ns']))
            except ValueError as e:
                errors[(tok,str(e))]+=1
                continue
            tapes[tok].append(item)
    # Invalid rows aren't filled. Exclude only events failing explicit schema checks; report.
    spot=ordered_as_of(tapes[spotid],as_of_ns=END)['rows']
    fut=ordered_as_of(tapes[futid],as_of_ns=END)['rows']
    candles=build_sealed_candles(spot,session_start_ns=START,session_end_ns=END,as_of_ns=END)
    one_all=candles['one_minute'];five_all=candles['five_minute']
    one_end={r['available_at_ns']:r for r in one_all}
    future_minutes={START+(r['source_timestamp_ns']-START)//MINUTE*MINUTE for r in fut}
    result['coverage'][symbol]={'spot_rows':len(spot),'futures_rows':len(fut),'spot_sealed_1m':len(one_all),'spot_sealed_5m':len(five_all),'futures_minutes':len(future_minutes),'futures_first':clock(min(future_minutes)),'futures_last':clock(max(future_minutes)+MINUTE),'invalid_rows':{str(k):v for k,v in errors.items()},'late_spot':candles['excluded_after_minute_seal'],'repeated_timestamp_spot':candles['equal_event_timestamp_repeats']}
    print(symbol,result['coverage'][symbol],flush=True)
    # Calculate exact same research snapshot components as production research
    # function, reusing immutable sealed candles rather than resealing every tick.
    # Check against full direct reference at one frontier for each symbol.
    seen=set()
    leg_cache={}
    for frontier in range(FIRST,LAST+1,MINUTE):
        if any(t not in future_minutes for t in range(frontier-3*MINUTE,frontier,MINUTE)):continue
        one=_latest_contiguous([x for x in one_all if x['available_at_ns']<=frontier],MINUTE,frontier-MINUTE)
        five=_latest_contiguous([x for x in five_all if x['available_at_ns']<=frontier],5*MINUTE,START+((frontier-START)//(5*MINUTE)-1)*5*MINUTE)
        five=[b for b in five if one and b['start_timestamp_ns']>=one[0]['start_timestamp_ns']]
        if not one or not five or any(frontier+i*MINUTE not in one_end for i in range(1,16)):continue
        indicators=compare_timeframes(one,five)
        regimes={tf:describe_market_regime(bars,timeframe=tf) for tf,bars in [('1m',one),('5m',five)]}
        ft=[r for r in fut if r['available_at_ns']<=frontier]
        st=[r for r in spot if r['available_at_ns']<=frontier]
        window=one[-45:];pivots=_confirmed_pivots(_closed_bars(window,'1m'),3);swings={}
        for kind in ('HIGH','LOW'):
            legs=[]
            for j,(i,k,price) in enumerate(pivots):
                if k!=kind:continue
                a=next((a for a,k,_ in reversed(pivots[:j]) if k!=kind),None)
                if a is None:continue
                start,end=window[a]['start_timestamp_ns'],window[i]['start_timestamp_ns']+MINUTE
                seal=window[i]['available_at_ns']
                cache_key=(start,end,seal)
                if cache_key not in leg_cache:
                    leg_cache[cache_key]=_leg_context(st,[r for r in ft if r['available_at_ns']<=seal],start,end,30*SECOND,5*SECOND)
                key=leg_cache[cache_key]
                legs.append({**key,'pivot_price':price,'confirmed_at_ns':window[i+3]['available_at_ns']})
            if len(legs)<2 or legs[-1]['start_ns']<legs[-2]['end_ns']:swings[kind]={'status':'TWO_DISTINCT_CONFIRMED_LEGS_REQUIRED'}
            else:
                a,b=legs[-2:];swings[kind]={'status':'OBSERVED' if a['status']==b['status']=='OBSERVED' else 'PARTIAL_OR_INSUFFICIENT','previous':a,'current':b,'comparison':_compare_legs(a,b,kind)}
        aligned={}
        for tf,bars,key in [('1m',one,'one_minute'),('5m',five,'five_minute')]:
            f=bars[-1]['available_at_ns']
            transfer=describe_pressure_transfer(ft,as_of_ns=f,session_start_ns=START,session_end_ns=END)
            aligned[tf]=describe_aligned_evidence(bars,timeframe=tf,indicators=indicators[key],structure=describe_pattern_structure(bars,timeframe=tf),regime=regimes[tf],retests=analyze_closed_bar_retest(bars,timeframe=tf),swings=swings,transfer=transfer)
        if symbol not in result['parity']:
            reference=analyze_causal_context(spot,fut,session_start_ns=START,session_end_ns=END,as_of_ns=frontier)
            assert reference['aligned_evidence']==aligned, 'snapshot parity failed'
            result['parity'][symbol]=clock(frontier)
        # Fixed 30m horizon for both TFs; 5m evaluated only at its own seal.
        # First observed favorable price response per symbol/TF/pattern/side/anchor.
        for tf in ('1m','5m'):
            if tf=='5m' and frontier%(5*MINUTE):continue
            w=aligned[tf]['windows'].get(30,{})
            for direction in ('bullish','bearish'):
                side=1 if direction=='bullish' else -1
                for pattern,item in w.get(direction,{}).items():
                    if item.get('status')!='OBSERVED':continue
                    p=item['confirmation_profile']
                    if p['spot_response_state']!='ALIGNED':continue
                    key=(tf,direction,pattern,item['anchor_bar_start_ns'])
                    if key in seen:continue
                    seen.add(key)
                    rel=p['futures_horizon_relation']
                    states=set(p['futures_joint_by_horizon'].values())
                    pressure='CONFLICT_OR_CONTINUATION' if states.intersection({'CONFLICTING','CONTINUATION_PRESSURE'}) else 'ALIGNED_MEASURED_WINDOW' if 'ALIGNED' in states else 'UNRESOLVED'
                    # One explicit group comparison. No threshold optimization or simulated orders.
                    price=one_end[frontier]['close']
                    outcome={str(n):round(side*(one_end[frontier+n*MINUTE]['close']-price),4) for n in (5,10,15)}
                    path=[one_end[frontier+i*MINUTE] for i in range(1,11)]
                    mfe=max(0,max(side*((b['high'] if side==1 else b['low'])-price) for b in path))
                    mae=max(0,max(-side*((b['low'] if side==1 else b['high'])-price) for b in path))
                    rec={'symbol':symbol,'tf':tf,'pattern':pattern,'side':direction,'time':clock(frontier),'anchor':clock(item['anchor_bar_start_ns']),'price':price,'pressure':pressure,'pressure_detail':rel,'joint_windows':p['futures_joint_by_horizon'],'divergence':p['rsi_divergence'],'extreme':p['rsi_extreme'],'bb':p['bb_squeeze_then_expansion'],'swing_deterioration':p['swing_efficiency_deterioration'],'structure':p['structure_sequence'].get('sequence_state','UNKNOWN'),'pressure_transition':list(p['pressure_transition_by_horizon'].values()),'pretrend':p['pre_anchor_trend_context'][30]['relation'],'outcome':outcome,'mfe10':round(mfe,4),'mae10':round(mae,4),'anchor_age_s':p['timing_context']['elapsed_since_anchor_seal_ns']/SECOND}
                    result['records'].append(rec)
        if frontier% (15*MINUTE)==0:print(symbol,clock(frontier),'events',len(result['records']),flush=True)
    Path('/tmp/vptx_17_backtest_result.json').write_text(json.dumps(result,indent=2))
print('DONE',len(result['records']),flush=True)
