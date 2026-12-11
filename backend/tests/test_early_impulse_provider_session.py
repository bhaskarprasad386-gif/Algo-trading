"""Selected-contract session fences: stale work and bounded identity memory."""
from unittest import TestCase

from app.scanner.early_impulse_provider_session import ProviderSessionFence, SessionDecision, MAX_RETIRED_SESSIONS_PER_KEY


class ProviderFenceTests(TestCase):
    def test_transition_global_floor_retired_id_and_missing_id(self):
        f = ProviderSessionFence(("spot","future","cross"))
        self.assertEqual(f.observe("spot","a",100), SessionDecision.ACCEPT)
        self.assertEqual(f.observe("future","a",101), SessionDecision.ACCEPT)
        self.assertEqual(f.observe("future",None,102), SessionDecision.ACCEPT)
        self.assertEqual(f.observe("future","a",103), SessionDecision.ACCEPT)
        self.assertEqual(f.observe("future","b",104), SessionDecision.CHANGED)
        self.assertEqual(f.floor_ns,104)
        self.assertEqual(f.observe("spot","a",103), SessionDecision.REJECT)
        self.assertEqual(f.observe("future","a",105), SessionDecision.REJECT)
        self.assertEqual(f.observe("future","b",105), SessionDecision.ACCEPT)
        self.assertEqual(f.observe("future","b",105), SessionDecision.REJECT)
        self.assertEqual(f.observe("spot","a",106), SessionDecision.ACCEPT)
        self.assertEqual(f.observe("unselected","b",107), SessionDecision.REJECT)

    def test_exhaustion_latches_fail_closed(self):
        f = ProviderSessionFence(("spot",))
        self.assertEqual(f.observe("spot","s0",1), SessionDecision.ACCEPT)
        for i in range(1,MAX_RETIRED_SESSIONS_PER_KEY+1):
            self.assertEqual(f.observe("spot",f"s{i}",i+1), SessionDecision.CHANGED)
        self.assertEqual(f.observe("spot","overflow",1000), SessionDecision.EXHAUSTED)
        self.assertTrue(f.exhausted)
        self.assertEqual(f.observe("spot","overflow",1001), SessionDecision.EXHAUSTED)

    def test_invalid_provenance_is_not_coerced(self):
        f = ProviderSessionFence(("spot",))
        for session in ("", " ", 5, "a"*257):
            self.assertEqual(f.observe("spot",session,1), SessionDecision.REJECT)
        for timestamp in (False,0,-1,1.0):
            self.assertEqual(f.observe("spot","a",timestamp), SessionDecision.REJECT)
        self.assertEqual(f.observe("spot",None,1), SessionDecision.ACCEPT)
