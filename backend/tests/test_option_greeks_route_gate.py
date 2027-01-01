"""Pure Python regression tests; no network, login or broker SDK required."""
import unittest
from concurrent.futures import ThreadPoolExecutor

from app.market_data.option_greeks_route import (
    OptionGreeksRouteGate, normalize_expiry, route_rejected,
)


class RouteGateTests(unittest.TestCase):
    def setUp(self):
        self.now = 0.0
        self.gate = OptionGreeksRouteGate(clock=lambda: self.now)

    def reject(self):
        self.gate.finish(self.gate.admit(), "route_rejected")

    def test_gateway_payload_without_status(self):
        self.assertTrue(route_rejected({"message": "no Route matched with those values"}))
        self.assertTrue(route_rejected(RuntimeError("no Route matched with those values")))
        self.assertFalse(route_rejected({"status": False, "message": "No Data Available"}))
        self.assertFalse(route_rejected({"status": True, "message": "no Route matched with those values"}))

    def test_single_probe_and_old_completions_are_fenced(self):
        old = self.gate.admit()
        self.reject()
        self.gate.finish(old, "response")
        self.assertEqual(self.gate.snapshot()["state"], "OPEN")
        self.assertIsNone(self.gate.admit())
        self.now = 60
        with ThreadPoolExecutor(max_workers=8) as pool:
            tickets = list(pool.map(lambda _: self.gate.admit(), range(32)))
        tickets = [ticket for ticket in tickets if ticket is not None]
        self.assertEqual(len(tickets), 1)
        self.gate.finish(old, "response")
        self.assertEqual(self.gate.snapshot()["state"], "HALF_OPEN")
        self.gate.finish(tickets[0], "response")
        self.assertEqual(self.gate.snapshot()["state"], "CLOSED")

    def test_bounded_backoff_and_nonresponse_cannot_recover(self):
        self.reject()
        for expected in (120, 240, 300, 300):
            self.now += self.gate.snapshot()["cooldown_remaining_seconds"]
            self.gate.finish(self.gate.admit(), "neutral")
            self.assertEqual(self.gate.snapshot()["cooldown_remaining_seconds"], expected)
        self.now += 300
        self.gate.finish(self.gate.admit(), "response")
        self.reject()
        self.assertEqual(self.gate.snapshot()["cooldown_remaining_seconds"], 60)

    def test_expiry_calendar_validation(self):
        self.assertEqual(normalize_expiry(" 05jan2027 "), "05JAN2027")
        self.assertEqual(normalize_expiry("29FEB2028"), "29FEB2028")
        for bad in ("", "31FEB2027", "29FEB2027", "5JAN2027", "05FOO2027"):
            with self.assertRaises(ValueError):
                normalize_expiry(bad)


if __name__ == "__main__":
    unittest.main()
