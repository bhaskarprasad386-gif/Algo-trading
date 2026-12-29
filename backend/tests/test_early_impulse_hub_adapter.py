"""Production hub integration; real hub workers, no broker or network."""
from contextlib import contextmanager
from dataclasses import replace
from threading import Event, RLock, Thread
from time import monotonic, monotonic_ns, sleep, time_ns
from unittest import TestCase
from unittest.mock import patch

from app.market_data.contracts import InstrumentKey
from app.market_data.normalizer import AngelOneTickNormalizer
from app.market_data.registry import InstrumentDescriptor
from app.market_data.shared_index_consumer_hub import SharedIndexConsumerHub
from app.scanner.early_impulse_hub_adapter import CONSUMER, EarlyImpulseHubAdapter


def descriptor(token, kind, underlying, *, expiry=None, strike=None, side=None, family=None):
    market = "NSE" if kind == "index" else "NFO"
    return InstrumentDescriptor(
        key=InstrumentKey(market, market, token), symbol=f"{underlying}-{token}",
        instrument_type=kind, exchange=market, segment=market, underlying=underlying,
        expiry=expiry, strike=strike, option_type=side, expiry_type=family,
    )


def wait_for(predicate, timeout=2.0):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        sleep(.005)
    return bool(predicate())


class Owner:
    """Minimal owner contract backed by the real latest-main consumer hub."""
    def __init__(self):
        self.lock = RLock()
        self.hub = SharedIndexConsumerHub()
        self.hub.start()
        self.state = self
        self.generation = 1
        self.enabled = True
        self.spot = descriptor("1", "index", "NIFTY")
        self.cross = descriptor("2", "index", "BANKNIFTY")
        self.future = descriptor("3", "future", "NIFTY", expiry="2026-12-31")
        self.ce = descriptor("4", "option", "NIFTY", expiry="2026-12-10", strike=26000, side="CE", family="WEEKLY")
        self.pe = descriptor("5", "option", "NIFTY", expiry="2026-12-10", strike=26000, side="PE", family="WEEKLY")
        self.other = descriptor("6", "future", "BANKNIFTY", expiry="2026-12-31")
        self.spot_price = 26000
        self.fresh = True
        self.registrations = 0
        self.unregistrations = 0

    def strategy_epoch_snapshot(self):
        with self.lock:
            return self.enabled, self.generation

    @contextmanager
    def strategy_epoch_guard(self, generation):
        with self.lock:
            yield self.enabled and self.generation == generation

    def strategy_universe_snapshot(self):
        with self.lock:
            rows = (self.spot, self.cross, self.future, self.ce, self.pe, self.other)
            return {
                "enabled": self.enabled, "run_generation": self.generation,
                "initial_option_bootstrap_done": self.enabled,
                "active_descriptors": {d.key.value: d for d in rows},
                "option_descriptors": (self.ce, self.pe),
                "latest_spots": {"NIFTY": {"price": self.spot_price, "fresh": self.fresh}},
            }

    def is_instrument_allowed(self, key):
        return key.value in self.strategy_universe_snapshot()["active_descriptors"]

    def register_consumer(self, name, callback, *, capacity):
        self.registrations += 1
        self.hub.register(name, callback, capacity=capacity)

    def unregister_consumer(self, name, *, timeout):
        self.unregistrations += 1
        return self.hub.unregister(name, timeout=timeout)

    def consumer_snapshot(self, name):
        snapshot = self.hub.snapshot()
        snapshot["consumers"] = {k: v for k, v in snapshot["consumers"].items() if k == name}
        snapshot["consumer_count"] = len(snapshot["consumers"])
        return snapshot

    def record(self, d, *, price=100, volume=100):
        return AngelOneTickNormalizer().normalize(d, {
            "token": d.key.token, "timestamp_ns": time_ns(),
            "last_traded_price": int(price * 100), "volume_trade_for_the_day": volume,
            "buy_price": int(price * 100) - 1, "sell_price": int(price * 100) + 1,
            "buy_quantity": 10, "sell_quantity": 5,
        })

    def publish(self, d, **kwargs):
        record = self.record(d, **kwargs)
        self.hub.publish(record)
        return record


class HubAdapterTests(TestCase):
    def setUp(self):
        self.owner = Owner()
        self.adapter = EarlyImpulseHubAdapter(self.owner)
        self.roles = {self.owner.spot.key.value: "spot", self.owner.future.key.value: "future", self.owner.cross.key.value: "cross"}
        self.adapter.configure_roles(self.roles)

    def tearDown(self):
        self.adapter.stop()
        self.owner.hub.stop(timeout=2, drain=False)

    def processed(self, count):
        return wait_for(lambda: self.owner.consumer_snapshot(CONSUMER)["consumers"].get(CONSUMER, {}).get("processed", 0) >= count)

    def test_opt_in_history_shadow_uses_existing_hub_without_alert_authority(self):
        self.adapter.stop()
        with patch.dict("os.environ", {"EARLY_IMPULSE_HISTORY_SHADOW":"1"}):
            self.adapter = EarlyImpulseHubAdapter(self.owner)
        self.adapter.configure_roles(self.roles)
        peers = []
        self.owner.hub.register("iv-peer", peers.append, capacity=32)
        self.adapter.start()
        for d in (self.owner.spot, self.owner.future, self.owner.cross):
            self.owner.publish(d, price=26000)
        self.assertTrue(self.processed(3))
        self.assertTrue(wait_for(lambda: len(peers)==3))
        self.assertTrue(wait_for(lambda: self.adapter.snapshot()["history_shadow"]["worker"]["processed"]==3, timeout=5))
        self.owner.publish(self.owner.ce)
        self.owner.publish(self.owner.pe)
        self.assertTrue(self.processed(5))
        self.assertTrue(wait_for(lambda: self.adapter.snapshot()["history_shadow"]["worker"]["option_processed"]==2, timeout=5))
        shadow=self.adapter.snapshot()["history_shadow"]
        self.assertTrue(shadow["current_plan"])
        self.assertFalse(shadow["live_alert_authority"])
        self.assertEqual(self.owner.registrations,1)
        worker=self.adapter._shadow
        self.adapter.stop()
        self.assertTrue(wait_for(lambda:worker.retired,timeout=5))
        self.assertFalse(self.adapter.snapshot()["history_shadow"]["current_plan"])

    def test_breadth_shadow_observes_only_active_pairs_without_core_rebind_on_peripheral_session_change(self):
        self.adapter.stop()
        with patch.dict("os.environ", {"EARLY_IMPULSE_OPTION_BREADTH_SHADOW":"1"}):
            self.adapter=EarlyImpulseHubAdapter(self.owner,impulse_lifecycle=True,confirmation_only=True)
        expiry=self.owner.ce.expiry
        extra=tuple(descriptor(str(token),"option","NIFTY",expiry=expiry,
                               strike=strike,side=side,family="WEEKLY")
                    for token,strike,side in ((21,25950,"CE"),(22,25950,"PE"),
                                              (23,26050,"CE"),(24,26050,"PE"),
                                              (25,26000+350,"CE"),(26,26000+350,"PE")))
        original=self.owner.strategy_universe_snapshot
        def universe():
            u=original()
            u["active_descriptors"].update({d.key.value:d for d in extra})
            u["option_descriptors"]+=extra
            return u
        with patch.object(self.owner,"strategy_universe_snapshot",side_effect=universe):
            self.adapter.configure_roles(self.roles)
            self.adapter.start()
            self.assertEqual(self.adapter.snapshot()["option_breadth_shadow"]["evidence"]["selected_contracts"],6)
            for d in (self.owner.spot,self.owner.future,self.owner.cross,self.owner.ce,self.owner.pe,*extra):
                self.owner.hub.publish(replace(self.owner.record(d),provider_session_id="a"))
            self.assertTrue(self.processed(11))
            state=self.adapter.snapshot()
            shadow=state["option_breadth_shadow"]
            self.assertFalse(shadow["live_alert_authority"])
            self.assertEqual(shadow["evidence"]["cached_contracts"],6)
            self.assertEqual(state["option_context"]["selected_contract_count"],2)
            generation=state["runner"]["consumer_generation"]
            self.owner.hub.publish(replace(self.owner.record(extra[0]),provider_session_id="b"))
            self.assertTrue(self.processed(12))
            state=self.adapter.snapshot()
            self.assertEqual(state["runner"]["consumer_generation"],generation)
            self.assertEqual(state["option_breadth_shadow"]["evidence"]["cached_contracts"],1)
            self.owner.hub.publish(replace(self.owner.record(extra[0]),provider_session_id="a"))
            self.assertTrue(self.processed(13))
            self.assertEqual(self.adapter.snapshot()["option_breadth_shadow"]["evidence"]["rejected"],1)
            self.assertEqual(self.owner.registrations,1)
            self.adapter.stop()
            self.assertIsNone(self.adapter.snapshot()["option_breadth_shadow"]["evidence"])

    def test_hub_only_delivery_and_peer_isolation(self):
        peers = []
        self.owner.hub.register("iv-peer", peers.append, capacity=32)
        self.assertEqual(self.adapter.start()["transport"], "SHARED_INDEX_CONSUMER_HUB")
        self.owner.publish(self.owner.other)
        self.owner.publish(self.owner.spot, price=26000)
        self.owner.publish(self.owner.future, price=26010)
        self.owner.publish(self.owner.cross, price=59000)
        self.assertTrue(self.processed(4))
        self.assertEqual(self.adapter.snapshot()["runner"]["fresh_quote_count"], 3)
        self.assertTrue(wait_for(lambda: len(peers) == 4))
        self.assertEqual(self.adapter.snapshot()["runner"]["history_sizes"].keys(), self.roles.keys())
        self.adapter.stop()
        self.assertNotIn(CONSUMER, self.owner.hub.snapshot()["consumers"])
        self.owner.publish(self.owner.other)
        self.assertTrue(wait_for(lambda: len(peers) == 5))
        self.assertFalse(self.adapter.recovery_requested())

    def test_core_provider_session_switch_fences_all_local_evidence_without_owner_restart(self):
        peers = []
        self.owner.hub.register("iv-peer", peers.append, capacity=32)
        self.adapter.start()

        def publish(d, session=None, sequence=1):
            r = replace(self.owner.record(d), provider_session_id=session,
                        provider_sequence_number=sequence if session else None)
            self.owner.hub.publish(r)

        for d in (self.owner.spot, self.owner.future, self.owner.cross, self.owner.ce, self.owner.pe):
            publish(d, "session-a")
        self.assertTrue(self.processed(5))
        before = self.adapter.snapshot()
        self.assertEqual(before["runner"]["fresh_quote_count"], 3)
        self.assertEqual(before["option_context"]["fresh_quote_count"], 2)
        generation = before["runner"]["consumer_generation"]
        queued_old = replace(self.owner.record(self.owner.spot),
                             provider_session_id="session-a", provider_sequence_number=2)
        publish(self.owner.future, "session-b")
        self.assertTrue(self.processed(6))
        after = self.adapter.snapshot()
        self.assertEqual(after["runner"]["feed_epoch"], before["runner"]["feed_epoch"])
        self.assertEqual(after["runner"]["consumer_generation"], generation + 1)
        self.assertEqual(after["runner"]["history_sizes"], {self.owner.future.key.value: 1})
        self.assertEqual(after["option_context"]["fresh_quote_count"], 0)
        self.assertEqual(after["provider_session_fence"]["changes_total"], 1)
        self.owner.hub.publish(queued_old)  # older receive than the new local fence
        publish(self.owner.future, "session-a", 2)  # retired ID, even with a fresh clock
        publish(self.owner.future, "session-b", 2)
        publish(self.owner.spot, "session-a", 3)
        publish(self.owner.cross, "session-a", 2)
        self.assertTrue(self.processed(11))
        final = self.adapter.snapshot()
        self.assertEqual(final["runner"]["consumer_generation"], generation + 1)
        self.assertEqual(final["provider_session_fence"]["rejections_total"], 1)
        self.assertEqual(final["runner"]["fresh_quote_count"], 3)
        self.assertEqual(self.owner.registrations, 1)
        self.assertEqual(self.owner.unregistrations, 0)
        self.assertTrue(wait_for(lambda: len(peers) == 11))

    def test_stale_first_spot_tick_seeds_new_generation(self):
        peers = []
        self.owner.hub.register("iv-peer", peers.append, capacity=32)
        self.adapter.start()
        for d in (self.owner.spot,self.owner.cross,self.owner.future,self.owner.ce,self.owner.pe):
            self.owner.hub.publish(replace(self.owner.record(d),provider_session_id="a"))
        self.assertTrue(self.processed(5))
        old=self.adapter.snapshot()
        stale=self.owner.record(self.owner.spot)
        self.owner.hub.publish(replace(stale,provider_session_id="b",
                                       exchange_timestamp_ns=stale.exchange_timestamp_ns-3_000_000_000))
        self.assertTrue(self.processed(6))
        now=self.adapter.snapshot()
        self.assertEqual(now["runner"]["consumer_generation"],old["runner"]["consumer_generation"]+1)
        self.assertEqual(now["runner"]["feed_epoch"],old["runner"]["feed_epoch"])
        self.assertEqual(now["runner"]["history_sizes"],{self.owner.spot.key.value:1})
        self.assertEqual(now["option_context"]["fresh_quote_count"],0)
        self.assertEqual(now["role_clock_diagnostics"]["spot"]["exchange_lag"],1)
        self.assertEqual(now["role_clock_diagnostics"]["spot"]["source_lag_at_ingress"],1)
        self.assertEqual(now["role_clock_diagnostics"]["spot"]["session_changes_on_invalid_source"],1)
        self.owner.hub.publish(replace(self.owner.record(self.owner.spot),provider_session_id="a"))
        self.assertTrue(self.processed(7))
        self.assertEqual(self.adapter.snapshot()["runner"]["history_sizes"],{self.owner.spot.key.value:1})
        self.owner.hub.publish(replace(self.owner.record(self.owner.spot),provider_session_id="b"))
        self.assertTrue(self.processed(8))
        self.assertEqual(self.adapter.snapshot()["runner"]["history_sizes"],{self.owner.spot.key.value:2})
        self.assertEqual(self.owner.registrations,1)
        self.assertTrue(wait_for(lambda:len(peers)==8))

    def test_missing_source_clock_retires_new_session_not_old_queued_ingress(self):
        self.adapter.start()
        self.owner.hub.publish(replace(self.owner.record(self.owner.future),provider_session_id="a"))
        self.assertTrue(self.processed(1))
        old=self.adapter.snapshot()["runner"]["consumer_generation"]
        delayed=self.owner.record(self.owner.future)
        self.owner.hub.publish(replace(delayed,provider_session_id="other",
            received_at_monotonic_ns=delayed.received_at_monotonic_ns-3_000_000_000))
        self.assertTrue(self.processed(2))
        self.assertEqual(self.adapter.snapshot()["runner"]["consumer_generation"],old)
        self.owner.hub.publish(replace(self.owner.record(self.owner.future),
                                       provider_session_id="b",exchange_timestamp_ns=None))
        self.assertTrue(self.processed(3))
        state=self.adapter.snapshot()
        self.assertEqual(state["runner"]["consumer_generation"],old+1)
        self.assertEqual(state["runner"]["history_sizes"],{self.owner.future.key.value:1})
        self.assertEqual(state["role_clock_diagnostics"]["future"]["pre_floor"],1)
        self.assertEqual(state["role_clock_diagnostics"]["future"]["exchange_missing"],1)
        self.assertEqual(state["role_clock_diagnostics"]["future"]["session_changes_on_invalid_source"],1)

    def test_option_provider_session_switch_retires_both_legs_and_core_generation(self):
        self.adapter.start()
        for d in (self.owner.spot, self.owner.future, self.owner.cross, self.owner.ce, self.owner.pe):
            self.owner.hub.publish(replace(self.owner.record(d), provider_session_id="a", provider_sequence_number=1))
        self.assertTrue(self.processed(5))
        old = self.adapter.snapshot()
        self.owner.hub.publish(replace(self.owner.record(self.owner.ce), provider_session_id="b", provider_sequence_number=1))
        self.assertTrue(self.processed(6))
        result = self.adapter.snapshot()
        self.assertEqual(result["runner"]["consumer_generation"], old["runner"]["consumer_generation"] + 1)
        self.assertEqual(result["runner"]["history_sizes"], {})
        self.assertEqual(result["option_context"]["fresh_quote_count"], 1)
        self.assertFalse(result["option_context"]["pair_ready"])
        self.assertEqual(self.owner.registrations, 1)

    def test_unselected_and_missing_provider_ids_do_not_retire_selected_generation(self):
        self.adapter.start()
        self.owner.hub.publish(replace(self.owner.record(self.owner.spot), provider_session_id="a", provider_sequence_number=1))
        self.assertTrue(self.processed(1))
        before = self.adapter.snapshot()["runner"]["consumer_generation"]
        for session in ("a", "b"):
            self.owner.hub.publish(replace(self.owner.record(self.owner.other), provider_session_id=session, provider_sequence_number=1))
        self.owner.publish(self.owner.spot)  # no provider ID must not erase a
        self.owner.hub.publish(replace(self.owner.record(self.owner.spot), provider_session_id="a", provider_sequence_number=2))
        self.assertTrue(self.processed(5))
        self.assertEqual(self.adapter.snapshot()["runner"]["consumer_generation"], before)
        self.assertEqual(self.adapter.snapshot()["provider_session_fence"]["changes_total"], 0)

    def test_provider_fence_exhaustion_retires_lane_and_normal_recovery_is_isolated(self):
        peers = []
        self.owner.hub.register("iv-peer", peers.append, capacity=32)
        self.adapter.start()
        with patch("app.scanner.early_impulse_provider_session.MAX_RETIRED_SESSIONS_PER_KEY", 1):
            for session in ("a","b","c"):
                self.owner.hub.publish(replace(self.owner.record(self.owner.future),
                                               provider_session_id=session, provider_sequence_number=1))
            self.assertTrue(self.processed(3))
        stopped = self.adapter.snapshot()
        self.assertFalse(stopped["runner"]["enabled"])
        self.assertTrue(self.adapter.recovery_requested())
        self.assertEqual(stopped["provider_session_fence"]["exhaustions_total"], 1)
        self.assertEqual(self.owner.registrations,1)
        self.adapter.recover(1)
        self.assertEqual(self.owner.registrations,2)
        self.assertEqual(self.owner.unregistrations,1)
        self.assertTrue(wait_for(lambda: len(peers)==3))
        self.assertIn("iv-peer",self.owner.hub.snapshot()["consumers"])

    def test_rollover_same_token_retires_old_identity_and_preserves_peer_lane(self):
        self.adapter.start()
        old = self.owner.future
        self.owner.publish(old)
        self.assertTrue(self.processed(1))
        generation = self.adapter.snapshot()["runner"]["consumer_generation"]
        self.owner.future = replace(old, expiry="2027-01-28", symbol="NIFTY-new-future")
        self.assertFalse(self.adapter.snapshot()["runner"]["enabled"])
        self.adapter.reconcile_active_universe()
        snap = self.adapter.snapshot()
        self.assertGreater(snap["runner"]["consumer_generation"], generation)
        self.assertEqual(snap["runner"]["history_sizes"], {})
        self.assertEqual(self.owner.registrations, 1)
        self.owner.publish(old)
        self.owner.publish(self.owner.future)
        self.assertTrue(self.processed(3))
        self.assertEqual(self.adapter.snapshot()["runner"]["history_sizes"][old.key.value], 1)

    def test_option_pair_rollover_rejects_old_contract_even_with_reused_tokens(self):
        self.adapter.start()
        old_ce, old_pe = self.owner.ce, self.owner.pe
        self.owner.publish(old_ce)
        self.owner.publish(old_pe)
        self.assertTrue(self.processed(2))
        self.assertEqual(self.adapter.snapshot()["option_context"]["fresh_quote_count"], 2)
        self.owner.ce = replace(old_ce, strike=26100, expiry="2026-12-17")
        self.owner.pe = replace(old_pe, strike=26100, expiry="2026-12-17")
        self.owner.spot_price = 26100
        self.adapter.reconcile_active_universe()
        self.assertEqual(self.adapter.snapshot()["option_context"]["fresh_quote_count"], 0)
        self.owner.publish(old_ce)
        self.owner.publish(self.owner.ce)
        self.owner.publish(self.owner.pe)
        self.assertTrue(self.processed(5))
        context = self.adapter.snapshot()["option_context"]
        self.assertEqual(context["selection"]["NIFTY"]["strike"], 26100)
        self.assertEqual(context["fresh_quote_count"], 2)
        self.assertEqual(self.owner.registrations, 1)

    def test_option_pair_rollover_preserves_core_frame_ready_and_history(self):
        self.adapter.start()
        self.owner.publish(self.owner.spot)
        self.owner.publish(self.owner.future)
        self.owner.publish(self.owner.cross)
        self.assertTrue(self.processed(3))
        before = self.adapter.snapshot()["runner"]
        self.assertTrue(before["core_frame_ready"])
        from app.scanner.early_impulse_provider_session import SessionDecision
        old_ce, old_pe = self.owner.ce, self.owner.pe
        fence = self.adapter._provider_fence
        core_floor = self.adapter._floor_ns
        self.assertEqual(fence.observe(old_ce.key.value, "A", monotonic_ns()), SessionDecision.ACCEPT)
        self.assertEqual(fence.observe(old_ce.key.value, "B", monotonic_ns()), SessionDecision.CHANGED)
        self.owner.ce = replace(old_ce, strike=26100, expiry="2026-12-17")
        self.owner.pe = replace(old_pe, strike=26100, expiry="2026-12-17")
        self.owner.spot_price = 26100
        self.adapter.reconcile_active_universe()
        self.assertEqual(self.adapter._floor_ns, core_floor)
        self.assertGreater(self.adapter._option_floor_ns, core_floor)
        self.assertEqual(fence.observe(old_ce.key.value, "A", monotonic_ns()), SessionDecision.REJECT)
        after = self.adapter.snapshot()["runner"]
        self.assertTrue(after["core_frame_ready"])
        self.assertEqual(after["history_sizes"], before["history_sizes"])
        self.assertEqual(after["consumer_generation"], before["consumer_generation"])

    def test_owner_epoch_change_during_evaluation_cannot_publish_candidate(self):
        self.adapter.start()
        entered, release = Event(), Event()
        committed = []
        def evaluate(*args, **kwargs):
            entered.set()
            self.assertTrue(release.wait(2))
            return {"eligible": True}
        with patch.object(self.adapter.signal_runner, "on_tick", side_effect=evaluate), \
             patch.object(self.adapter.signal_runner, "commit_candidate", side_effect=committed.append):
            self.owner.publish(self.owner.spot)
            self.assertTrue(entered.wait(1))
            # The real engine callback must not hold the owner generation lock.
            with self.owner.lock:
                self.owner.generation += 1
            release.set()
            self.assertTrue(self.processed(1))
        self.assertEqual(committed, [])
        self.assertFalse(self.adapter.snapshot()["runner"]["enabled"])
        self.adapter.reconcile_active_universe()
        self.assertTrue(self.adapter.recovery_requested())
        self.adapter.recover(1)
        self.assertEqual(self.adapter.snapshot()["runner"]["feed_epoch"], 2)

    def test_off_during_evaluation_cannot_publish_or_recover(self):
        self.adapter.start()
        entered, release, stopped = Event(), Event(), Event()
        committed = []
        def evaluate(*args, **kwargs):
            entered.set()
            self.assertTrue(release.wait(2))
            return {"eligible": True}
        with patch.object(self.adapter.signal_runner, "on_tick", side_effect=evaluate), \
             patch.object(self.adapter.signal_runner, "commit_candidate", side_effect=committed.append):
            self.owner.publish(self.owner.spot)
            self.assertTrue(entered.wait(1))
            worker = Thread(target=lambda: (self.adapter.stop(), stopped.set()))
            worker.start()
            self.assertTrue(wait_for(self.adapter._off.is_set))
            release.set()
            self.assertTrue(stopped.wait(2))
            worker.join(1)
        self.assertEqual(committed, [])
        self.assertFalse(self.adapter.recovery_requested())
        self.assertEqual(self.adapter.snapshot()["status"], "STOPPED")

    def test_failed_queue_is_fenced_and_recovery_uses_fresh_lane(self):
        peers = []
        self.owner.hub.register("iv-peer", peers.append, capacity=32)
        entered, release = Event(), Event()
        with patch("app.scanner.early_impulse_hub_adapter.CAPACITY", 1):
            self.adapter.start()
        def evaluate(*args, **kwargs):
            entered.set()
            self.assertTrue(release.wait(2))
            return None
        with patch.object(self.adapter.signal_runner, "on_tick", side_effect=evaluate):
            self.owner.publish(self.owner.spot)
            self.assertTrue(entered.wait(1))
            self.owner.publish(self.owner.future)
            self.owner.publish(self.owner.cross)
            self.assertEqual(self.owner.consumer_snapshot(CONSUMER)["consumers"][CONSUMER]["status"], "FAILED")
            release.set()
            self.assertTrue(wait_for(lambda: len(peers) == 3))
        self.assertFalse(self.adapter.snapshot()["runner"]["enabled"])
        self.adapter.reconcile_active_universe()
        self.assertTrue(self.adapter.recovery_requested())
        self.adapter.recover(1)
        self.assertEqual(self.adapter.snapshot()["runner"]["history_sizes"], {})
        self.assertEqual(self.owner.registrations, 2)
        self.assertEqual(self.owner.hub.snapshot()["consumers"]["iv-peer"]["status"], "RUNNING")

    def test_registration_race_rolls_back_only_scanner(self):
        original = self.owner.register_consumer
        def raced(*args, **kwargs):
            original(*args, **kwargs)
            self.owner.generation += 1
        with patch.object(self.owner, "register_consumer", side_effect=raced):
            with self.assertRaises(RuntimeError):
                self.adapter.start()
        self.assertNotIn(CONSUMER, self.owner.hub.snapshot()["consumers"])
        self.assertTrue(self.adapter.recovery_requested())
        self.adapter.recover(1)
        self.assertEqual(self.adapter.snapshot()["runner"]["feed_epoch"], 2)

    def test_stale_spot_does_not_deselect_atm_pair(self):
        self.owner.fresh = False
        result = self.adapter.start()
        self.assertEqual(result["status"], "RUNNING")
        self.assertEqual(result["option_context"]["selected_contract_count"], 2)
        self.assertFalse(result["runner"]["option_pair_ready"])
        self.assertFalse(result["runner"]["core_frame_ready"])


    def test_aged_lone_leg_retains_volume_baseline(self):
        self.adapter.start()
        self.owner.publish(self.owner.ce, volume=100)
        self.assertTrue(self.processed(1))
        self.assertEqual(self.adapter.snapshot()["option_context"]["fresh_quote_count"], 1)
        with patch("app.scanner.early_impulse_signal_runner.monotonic_ns", return_value=monotonic_ns()+3_000_000_000), \
             patch("app.scanner.early_impulse_signal_runner.time_ns", return_value=time_ns()+3_000_000_000):
            self.assertEqual(self.adapter.snapshot()["option_context"]["fresh_quote_count"], 0)
            self.assertEqual(self.adapter.snapshot()["option_context"]["available_quote_count"], 1)
        self.owner.publish(self.owner.ce, volume=150)
        self.assertTrue(self.processed(2))
        row = self.adapter.snapshot()["option_context"]["quotes"][self.owner.ce.key.value]
        self.assertEqual(row["volume_delta"], 50)
        self.assertIsNone(row["oi_delta"])

    def test_production_hub_uses_observation_count_and_compact_page_state(self):
        self.adapter.start()
        snapshot, history = self.adapter.page_state()
        self.assertIsNone(snapshot["runner"]["primary_window_seconds"])
        self.assertEqual(snapshot["runner"]["age_policy"], "INFORMATION_ONLY")
        self.assertEqual(snapshot["runner"]["calculation_window_samples"], 120)
        self.assertEqual(set(snapshot["runner"]["time_windows"]), {"30", "60", "180"})
        self.assertFalse(any(w["ready"] for w in snapshot["runner"]["time_windows"].values()))
        self.assertEqual(history["signal_count"], 0)
        self.adapter.stop()
        snapshot, _ = self.adapter.page_state()
        self.assertFalse(snapshot["runner"]["enabled"])
        self.assertFalse(any(w["ready"] for w in snapshot["runner"]["time_windows"].values()))

    def test_clock_only_changes_never_block_calculation_or_pair(self):
        self.owner.fresh = False
        self.adapter.start()
        # Genuine broker records with old, future, missing and regressing
        # source clocks; no timing alignment or 30s warm-up required.
        inputs = [(self.owner.future, -10), (self.owner.cross, None),
                  (self.owner.spot, 20), (self.owner.spot, -50),
                  (self.owner.spot, None), (self.owner.ce, -60),
                  (self.owner.pe, None)]
        for i, (d, offset) in enumerate(inputs, 1):
            r = self.owner.record(d, price=100+i, volume=100+i)
            self.owner.hub.publish(replace(r, exchange_timestamp_ns=None if offset is None
                                           else r.exchange_timestamp_ns + offset * 1_000_000_000))
            self.assertTrue(self.processed(i))
        before = self.adapter.snapshot()
        self.assertTrue(before["runner"]["core_frame_ready"])
        self.assertEqual(before["runner"]["available_quote_count"], 3)
        self.assertEqual(before["runner"]["fresh_quote_count"], 0)
        self.assertEqual(before["runner"]["history_sizes"][self.owner.spot.key.value], 3)
        self.assertEqual(before["runner"]["history_sizes"][self.owner.future.key.value], 1)
        self.assertTrue(before["runner"]["last_result"]["data_valid"])
        self.assertTrue(before["runner"]["last_result"]["option_pair_evaluation_usable"])
        self.assertFalse(before["runner"]["time_windows"]["30"]["ready"])
        self.assertEqual(before["option_context"]["available_quote_count"], 2)
        self.assertEqual(before["latency"]["rejected_records"], 0)
        with patch("app.scanner.early_impulse_signal_runner.monotonic_ns", return_value=monotonic_ns()+3600*1_000_000_000), \
             patch("app.scanner.early_impulse_signal_runner.time_ns", return_value=time_ns()+3600*1_000_000_000):
            later = self.adapter.snapshot()
            self.assertEqual(before["runner"]["last_result"], later["runner"]["last_result"])
            self.assertTrue(later["runner"]["core_frame_ready"])
            self.assertEqual(later["option_context"]["available_quote_count"], 2)
        self.adapter.stop()
        self.assertFalse(self.adapter.snapshot()["runner"]["core_frame_ready"])
        self.assertIsNone(self.adapter.snapshot()["runner"]["last_result"])


class AutoRuntimeTests(TestCase):
    def setUp(self):
        from app.scanner.early_impulse_auto_runtime import EarlyImpulseAutoRuntime
        self.owner = Owner()
        self.runtime = EarlyImpulseAutoRuntime(self.owner)

    def tearDown(self):
        self.runtime.stop()
        self.owner.hub.stop(timeout=2, drain=False)

    def test_both_indices_auto_start_and_keep_separate_roles(self):
        self.runtime.reconcile_active_universe()
        snapshot = self.runtime.snapshot()
        self.assertEqual(set(snapshot["indices"]), {"NIFTY", "BANKNIFTY"})
        self.assertEqual(self.owner.registrations, 2)
        for row in (self.owner.spot, self.owner.cross, self.owner.future, self.owner.other):
            self.owner.publish(row, price=26000 if row.underlying == "NIFTY" else 59000)
        self.assertTrue(wait_for(lambda: all(
            item["runner"]["core_frame_ready"]
            for item in self.runtime.snapshot()["indices"].values()
        )))
        indices = self.runtime.snapshot()["indices"]
        self.assertNotEqual(indices["NIFTY"]["consumer"], indices["BANKNIFTY"]["consumer"])
        self.assertEqual(indices["NIFTY"]["configured_roles"][self.owner.future.key.value], "future")
        self.assertEqual(indices["BANKNIFTY"]["configured_roles"][self.owner.other.key.value], "future")
        self.assertFalse(indices["NIFTY"]["owns_broker_websocket"])
        self.assertFalse(indices["BANKNIFTY"]["order_routing_enabled"])
        self.runtime.stop()
        self.runtime.reconcile_active_universe()
        self.assertEqual(self.owner.registrations, 2)
        self.assertFalse(self.runtime.snapshot()["desired_enabled"])

    def test_one_missing_future_does_not_prevent_peer_start(self):
        original = self.owner.strategy_universe_snapshot
        def partial():
            result = original()
            result["active_descriptors"].pop(self.owner.other.key.value)
            return result
        self.owner.strategy_universe_snapshot = partial
        self.runtime.reconcile_active_universe()
        rows = self.runtime.snapshot()["indices"]
        self.assertEqual(rows["NIFTY"]["status"], "RUNNING")
        self.assertNotEqual(rows["BANKNIFTY"]["status"], "RUNNING")
        self.owner.strategy_universe_snapshot = original
        self.runtime.reconcile_active_universe()
        self.assertEqual(self.runtime.snapshot()["indices"]["BANKNIFTY"]["status"], "RUNNING")
        self.assertEqual(self.owner.registrations, 2)


    def test_market_close_retires_both_lanes_and_next_session_auto_starts(self):
        opened = True
        self.runtime._session_open = lambda: opened
        self.runtime.reconcile_active_universe()
        self.assertEqual(self.owner.registrations, 2)
        opened = False
        self.runtime.reconcile_active_universe()
        self.assertTrue(self.runtime.snapshot()["desired_enabled"])
        self.assertEqual(self.owner.hub.snapshot()["consumers"], {})
        opened = True
        self.runtime.reconcile_active_universe()
        self.assertEqual(self.owner.registrations, 4)
