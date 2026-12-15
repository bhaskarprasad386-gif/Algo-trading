"""Clock boundary tests: source age is not ingress or session provenance."""
from unittest import TestCase
from app.scanner.early_impulse_clock import exchange_status, receive_status
from app.scanner.early_impulse_time_windows import NS

class ClockTests(TestCase):
    def test_exact_boundaries_and_malformed_values(self):
        now = 10*NS
        for invalid in (None,0,-1,True,1.0):
            self.assertEqual(receive_status(invalid,now,2*NS),"receive_missing")
            self.assertEqual(exchange_status(invalid,now,2*NS),"exchange_missing")
        self.assertEqual(receive_status(now-2*NS,now,2*NS),"fresh")
        self.assertEqual(receive_status(now-2*NS-1,now,2*NS),"receive_outside")
        self.assertEqual(receive_status(now+1,now,2*NS),"receive_outside")
        self.assertEqual(exchange_status(now-2*NS,now,2*NS),"fresh")
        self.assertEqual(exchange_status(now-2*NS-1,now,2*NS),"exchange_lag")
        self.assertEqual(exchange_status(now+NS,now,2*NS),"fresh")
        self.assertEqual(exchange_status(now+NS+1,now,2*NS),"exchange_future")
