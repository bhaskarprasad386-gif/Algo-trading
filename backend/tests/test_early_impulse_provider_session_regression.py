"""ATM reselection must not resurrect retired provider sessions."""
from unittest import TestCase

from app.scanner.early_impulse_provider_session import ProviderSessionFence, SessionDecision


class ProviderSessionReselectionTests(TestCase):
    def test_retired_session_rejected_after_deselect_and_reselect(self):
        fence = ProviderSessionFence({"CE-A"})
        self.assertEqual(fence.observe("CE-A", "session-A", 100), SessionDecision.ACCEPT)
        self.assertEqual(fence.observe("CE-A", "session-B", 200), SessionDecision.CHANGED)
        fence.rotate_keys({"CE-B"})
        self.assertEqual(fence.observe("CE-A", "session-A", 250), SessionDecision.REJECT)
        fence.rotate_keys({"CE-A"})
        self.assertEqual(fence.observe("CE-A", "session-A", 300), SessionDecision.REJECT)
        self.assertEqual(fence.observe("CE-A", "session-B", 301), SessionDecision.ACCEPT)

    def test_explicit_reset_does_not_resurrect_retired_session(self):
        fence = ProviderSessionFence({"CE-A"})
        fence.observe("CE-A", "session-A", 100)
        fence.observe("CE-A", "session-B", 200)
        fence.rotate_keys({"CE-A"}, reset_keys={"CE-A"})
        self.assertEqual(fence.observe("CE-A", "session-A", 300), SessionDecision.REJECT)
