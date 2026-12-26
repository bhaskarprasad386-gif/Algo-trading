"""Focused synthetic regressions; no production DB, orders, broker or Telegram."""
from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo
import unittest

from app.core.live_exchange_calendar import exchange_is_open, nfo_scanner_is_open
from app.scanner.iv_skew_flip.alerts.aggregation import SourceMinuteAggregator
from app.scanner.iv_skew_flip.alerts.conditions import evaluate_strategy_a
from app.scanner.iv_skew_flip.alerts.models import OptionObservation, SpotBar
from app.scanner.vptx_candle_context import CandleContext
from app.scanner.vptx_live_worker import LiveScanner, market_open, same_epoch_suffix, SOURCE
from app.scanner.vptx_telegram import Outbox

IST = ZoneInfo("Asia/Kolkata")
NS = 10**9
NOW = int(datetime(2026, 12, 24, 10, tzinfo=IST).timestamp() * NS)
MS = NOW // 10**6


def obs(side, stamp, iv, vol, *, capture=None, oi_stamp=None, oi=1000, ask=100):
    return OptionObservation(side, "NIFTY", "2026-12-29", 26000, side,
        stamp, NOW, stamp, 26000, iv, "BROKER_NATIVE", ask-1, ask, ask,
        oi, stamp if oi_stamp is None else oi_stamp, vol, "ANGEL_ONE",
        stamp if capture is None else capture)


def reversal(direction, price, shift):
    buy = direction == "BUY"
    return dict(direction=direction, pattern="V_REVERSAL", setup_ready=True,
                control_shift=shift, invalidation_price=99.5 if buy else 105,
                extreme_price=99 if buy else 102, micro_pivot=100.1 if buy else 100.9,
                entry_limit=104 if buy else 97, unit=1, score=5, price=price)


class ScannerAuditRegressions(unittest.TestCase):
    def test_distinct_iv_clock_survives_same_quote(self):
        first = obs("CE", NOW-30*NS, 18, 100)
        next_capture = replace(first, iv=18.7, iv_timestamp_ns=NOW)
        a = SourceMinuteAggregator()
        a.ingest_observations([first, next_capture], None, now_ns=NOW)
        self.assertEqual(a.previous_iv_capture(next_capture, now_ns=NOW), first)
        self.assertEqual(len(a.option_history("CE", now_ns=NOW)), 1)

    def test_distinct_oi_history_and_late_spot(self):
        a = SourceMinuteAggregator()
        events = [obs("PE", NOW-100*NS+i*NS, 18, 100+i,
                      oi_stamp=NOW-100*NS+(i//10)*10*NS) for i in range(30)]
        a.ingest_observations(events, None, now_ns=NOW)
        rows = a.option_tail("PE", before=(NOW, NOW), now_ns=NOW, limit=3, oi_only=True)
        self.assertEqual(len({x.oi_timestamp_ns for x in rows}), 3)
        for offset, price in ((1, 100), (40, 101), (20, 110), (0, 99)):
            a.ingest_observations([], SimpleNamespace(timestamp_ns=NOW+offset*NS, price=price),
                                  now_ns=NOW+50*NS)
        bar = a.spot_bars(now_ns=NOW+61*NS)[0]
        self.assertEqual((bar.open, bar.high, bar.low, bar.close), (99,110,99,101))

    def test_corrected_oi_representative_uses_remaining_actual_capture(self):
        a = SourceMinuteAggregator()
        stamp = NOW-20*NS
        first = obs("CE", stamp, 18, 100, oi_stamp=stamp)
        later = obs("CE", stamp+NS, 18, 120, oi_stamp=stamp)
        a.ingest_observations([first, later], None, now_ns=NOW)
        def tail():
            return a.option_tail("CE", before=(NOW,NOW), now_ns=NOW, limit=3, oi_only=True)
        self.assertEqual(tail(), (first,))
        a.ingest_observations([replace(first, oi=None)], None, now_ns=NOW)
        self.assertEqual(tail(), (later,))
        a.ingest_observations([replace(later, oi=None)], None, now_ns=NOW)
        self.assertEqual(tail(), ())

    def test_option_history_does_not_modify_authoritative_spot_journal(self):
        row = replace(obs("CE", NOW-NS, 18, 100), spot_timestamp_ns=NOW-NS, spot_price=999)
        a = SourceMinuteAggregator()
        sampler = SimpleNamespace(history_snapshot=lambda token: [row],
            spot_history_snapshot=lambda **kwargs: [(NOW-30*NS, 100)])
        a.restore_sampler_history(sampler,("CE",),now_ns=NOW)
        self.assertEqual(a.spot_bars(now_ns=NOW)[0].close, 100)
        row = replace(row, spot_timestamp_ns=NOW+NS, source_timestamp_ns=NOW+NS)
        a.restore_sampler_history(sampler,("CE",),now_ns=NOW+2*NS,restore_spot=False)
        self.assertNotIn(NOW+NS, a._spot_events)

    def test_restored_spot_context_is_asof_not_sample_time(self):
        delayed = replace(obs("CE",NOW-20*NS,18,100),spot_timestamp_ns=NOW,spot_price=110)
        sampler = SimpleNamespace(history_snapshot=lambda token: [delayed],
                                  spot_history_snapshot=lambda **kwargs: [(NOW-30*NS,99),(NOW,110)])
        a = SourceMinuteAggregator()
        a.restore_sampler_history(sampler,("CE",),now_ns=NOW)
        restored = a.option_history("CE",now_ns=NOW)[0]
        self.assertEqual((restored.spot_timestamp_ns,restored.spot_price),(NOW-30*NS,99))
        self.assertEqual(delayed.spot_price,110)

    def test_normalized_surge_and_distinct_capture(self):
        # IV is independently sampled; recent quotes already contain current
        # capture. Prior capture remains available independently.
        stamps = [NOW-i*NS for i in (6,5,4,3)]
        ce = [obs("CE", t, 18.4, 100+i*10, capture=NOW-10*NS, ask=100) for i,t in enumerate(stamps)]
        pe = [obs("PE", t, 18.0, 100+i*10, capture=NOW-10*NS, ask=100) for i,t in enumerate(stamps)]
        earlier_ce = obs("CE", NOW-40*NS, 18, 10, capture=NOW-40*NS)
        earlier_pe = obs("PE", NOW-40*NS, 18, 10, capture=NOW-40*NS)
        live_pe = obs("PE", NOW, 18.0, 160, capture=NOW-10*NS)
        live_ce = obs("CE", NOW, 18.4, 160, capture=NOW-10*NS, oi=900, ask=105)
        bars = [SpotBar(NOW-(15-i)*60*NS,26000,26001,25999,26000) for i in range(15)]
        kwargs = dict(now_ns=NOW,expiry="2026-12-29",bars=bars,ce=ce,pe=pe,target=ce,
                      direction="BULLISH",live_ce=live_ce,live_pe=live_pe,live_target=live_ce,
                      ce_iv_previous=earlier_ce,pe_iv_previous=earlier_pe,
                      max_iv_comparison_interval_ns=120*NS)
        result = evaluate_strategy_a(**kwargs)
        self.assertEqual(result.reasons, ("VOLUME_EXPANSION_MISSING",))
        surge = replace(live_ce, volume=230)
        result = evaluate_strategy_a(**{**kwargs,"live_ce":surge,"live_target":surge})
        self.assertIsNotNone(result.candidate, result.reasons)
        self.assertGreater(result.candidate.volume_ratio, 2.5)

    def test_calendar_is_exchange_specific(self):
        normal = datetime(2027,1,4,10,tzinfo=IST)
        holiday = datetime(2027,1,26,10,tzinfo=IST)
        self.assertFalse(exchange_is_open("NFO",normal))
        self.assertTrue(nfo_scanner_is_open(normal))
        self.assertTrue(market_open(int(normal.timestamp()*1000)))
        self.assertFalse(nfo_scanner_is_open(holiday))
        self.assertFalse(exchange_is_open("BFO",normal))
        self.assertFalse(exchange_is_open("MCX",normal))
        self.assertFalse(exchange_is_open("NFO",datetime(2028,1,3,10,tzinfo=IST)))

    def test_minute_gap_rewarms_indicator(self):
        c = CandleContext()
        for i in range(31):
            snap = c.observe(100+i%7, MS+i*5*60000)
        self.assertFalse(snap["ready"])
        for i in range(1,31):
            snap = c.observe(100+i%7, MS+150*60000+i*60000)
        self.assertTrue(snap["ready"])

    def test_same_provider_cannot_bridge_session(self):
        rows=[dict(key="FUT",session="same",timestamp_ns=NOW,price=100),
              dict(key="FUT",session="same",timestamp_ns=NOW+4*86400*NS,price=101)]
        self.assertEqual(same_epoch_suffix(rows),rows[-1:])

    def test_structural_opposite_block_preserves_arm(self):
        s = LiveScanner()
        def step(i, cs):
            prior = dict(s.states.get("NIFTY",{}))
            ts = MS+i*1000
            rows = [s._lifecycle("NIFTY",c,ts,ts,event_key=i,notify=False) for c in cs]
            s._arbitrate_entries("NIFTY",rows,prior)
            s._notify_transitions("NIFTY",rows,{c["signal_id"] for c in prior.values()},ts,ts,i)
            return rows
        step(1,[reversal("BUY",100,False)])
        step(2,[reversal("BUY",101,True),reversal("SELL",101,False)])
        r = step(3,[reversal("BUY",100.5,True),reversal("SELL",100.5,True)])
        self.assertEqual([c["status"] for c in r],["TRIGGERED","ARMED"])
        self.assertEqual([e["direction"] for e in s.notification_events if e["status"]=="TRIGGERED"],["BUY"])
        # An actual structural break permits a new opposite entry.
        r = step(4,[reversal("BUY",99.4,False),reversal("SELL",99.4,True)])
        self.assertEqual([c["status"] for c in r],["INVALIDATED","TRIGGERED"])

    def test_actual_worker_separates_mailbox_heartbeat_from_quote_age(self):
        prices = [25020-i*.5 for i in range(25)] + [
            25007.8,25007.65,25007.55,25007.45,25007.4,25007.35,25007.3]
        def frame(values, base):
            now = base+(len(values)-1)*500
            def row(i,p,kind,sym):
                stamp = (base+i*500)*10**6
                return dict(key=f"NSE:{kind}:{sym}",session="p:3:2:1" if kind=="future" else "p:3:0:1",
                            timestamp_ns=stamp,received_ns=stamp,price=p,bid=p-.05,ask=p+.05,
                            bid_qty=100,ask_qty=80,volume=1000+i*20,oi=1000,expiry="2026-12-29")
            return dict(version=1,source=SOURCE,enabled=True,generation="g",published_at_ms=now,
                        tapes={sym:{"future":[row(i,p,"future",sym) for i,p in enumerate(values)],
                                    "index":[row(i,p-30,"index",sym) for i,p in enumerate(values)]}
                               for sym in ("NIFTY","BANKNIFTY")}),now
        for mode in ("fresh","stale","weekend"):
            scanner=LiveScanner()
            base=MS+2*86400000 if mode=="weekend" else MS
            f,now=frame(prices,base)
            scanner.step(f,now)
            f,now=frame(prices+[prices[-1]+i for i in (.4,.8,1.2)],base)
            if mode=="fresh":
                f["published_at_ms"]=now+180000
            result=scanner.step(f,now+180000)
            entries=[e for e in result["notification_stream"]["events"] if e["status"]=="TRIGGERED"]
            self.assertEqual(bool(entries),mode=="fresh",mode)

    def test_outbox_revalidates_after_queue_and_across_sessions(self):
        def frame(events, *, market=True, current="TRIGGERED", ms=MS+2000):
            return dict(version=1, source=SOURCE, scanner_only=True, order_routing_enabled=False,
                        market_open=market, source_heartbeat_ok=True, published_at_ms=ms,
                        source_published_at_ms=ms,
                        symbols=[dict(underlying="NIFTY",status="LIVE",quote_age_ms=2000,candidates=[
                            dict(signal_id="s1",status=current,last_price=101)])],
                        notification_stream=dict(id="a"*32,last_ordinal=len(events),events=events))
        event = dict(ordinal=1,group_id="b"*64,signal_id="s1",underlying="NIFTY",
                     pattern="V_REVERSAL",direction="BUY",status="TRIGGERED",
                     source_at_ms=MS,observed_at_ms=MS,reference_price=101,
                     micro_pivot=100,invalidation_price=95,entry_limit=105)
        for mode in ("valid","invalid","stale","stale_quote","old_signal","next_session"):
            out=Outbox(":memory:",enforce_entry_identity=True)
            try:
                out.ingest(frame([]),configured=True)
                out.ingest(frame([event]),configured=True)
                now=(MS+2000)/1000
                view=frame([event])
                if mode=="invalid":
                    view=frame([event],current="INVALIDATED")
                elif mode=="stale":
                    view["source_heartbeat_ok"]=False
                elif mode=="stale_quote":
                    view["symbols"][0]["quote_age_ms"]=45*60*1000
                elif mode=="old_signal":
                    now+=45*60
                    view=frame([event],ms=int(now*1000))
                elif mode=="next_session":
                    now+=4*86400
                item=out.claim(now,frame=view)
                self.assertEqual(item is not None,mode=="valid",mode)
                if mode=="old_signal":
                    self.assertEqual(out.status(True, True, int(now*1000))["retired_stale_entries"],1)
            finally:
                out.close()


if __name__ == "__main__":
    unittest.main()
