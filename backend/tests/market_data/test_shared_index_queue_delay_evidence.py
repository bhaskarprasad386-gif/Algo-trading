import unittest

from benchmarks.shared_index_queue_delay_evidence import queue_delay_evidence


class QueueDelayEvidenceTests(unittest.TestCase):
    def test_same_event_dispatch_and_enqueue_bucket(self):
        # Delayed events can arrive in the completion list after newer samples.
        rows = [(22, 10, 12, "A", 2_000_000_000),
                (280, 270, 10, "B", 1_000_000_000),
                (310, 20, 290, "A", 1_100_000_000),
                (290, 280, 10, "B", 1_200_000_000)]
        report = queue_delay_evidence(rows, 250)
        self.assertEqual(report["events"],4)
        self.assertEqual(report["instrument_count"],2)
        self.assertEqual(report["instruments_with_dispatch_over_budget"],1)
        self.assertEqual(report["seconds_with_dispatch_over_budget"],1)
        self.assertEqual(report["first_dispatch_over_budget_second"],0)
        self.assertEqual(report["last_dispatch_over_budget_second"],0)
        self.assertEqual(report["worst_instruments"][0]["instrument"],"B")
        self.assertEqual(report["worst_instruments"][0]["dispatch_over_budget"],2)
        self.assertEqual(report["worst_enqueue_seconds"][0]["total_over_budget"],3)
        self.assertEqual(report["worst_enqueue_seconds"][0]["dispatch_over_budget"],2)

    def test_pass_does_not_invent_incident_and_output_bounded(self):
        rows = [(10, 1, 9, str(i),i*1_000_000_000) for i in range(20)]
        report = queue_delay_evidence(rows,250,top=3)
        self.assertEqual(report["instrument_count"],20)
        self.assertEqual(report["seconds_with_dispatch_over_budget"],0)
        self.assertIsNone(report["first_dispatch_over_budget_second"])
        self.assertEqual(len(report["worst_instruments"]),3)
        self.assertEqual(len(report["worst_enqueue_seconds"]),3)


if __name__ == "__main__":
    unittest.main()
