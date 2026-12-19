from datetime import date
import unittest
from unittest.mock import patch

from app.backtesting import drive_stream_verify as verify
from app.backtesting import journal_schedule as schedule


class CalendarTest(unittest.TestCase):
    def test_segment_and_special_sessions(self):
        for day, expected in [
            ("2026-12-19", "WEEKEND"), ("2026-12-25", "HOLIDAY"),
            ("2026-11-08", "SPECIAL_SESSION"), ("2026-04-01", "SEGMENT_REVIEW"),
            ("2027-01-01", "UNKNOWN"), ("2026-12-18", "REGULAR")
        ]:
            self.assertEqual(schedule.schedule_hint(date.fromisoformat(day)), expected)

    def test_year_and_weekend_archive(self):
        def lookup(state_dir, *, sessions):
            return dict(generation=1, multiple=[],
                        sessions={d: [1] if d == "2026-12-19" else [] for d in sessions})
        with patch.object(schedule, "lookup_drive_sessions", side_effect=lookup) as read:
            result = schedule.plan_journal_range(".", start="2026-01-01", end="2026-12-31")
            self.assertEqual(len(result["schedule"]), 365)
            read.assert_called_once()
            self.assertEqual(result["closed_with_archives"], ["2026-12-19"])
            self.assertNotIn("2026-12-19", result["missing_expected"])
            self.assertIn("2026-12-18", result["missing_expected"])
            self.assertIn("2026-11-08", result["missing_expected"])
            special = schedule.plan_journal_range(".", start="2026-12-19", end="2026-12-20",
                                                   special_sessions=["2026-12-19"])
            self.assertEqual(special["candidates"], ["2026-12-19"])
            self.assertFalse(special["replay_qualified"])
            with self.assertRaises(ValueError):
                schedule.plan_journal_range(".", start="2026-01-01", end="2027-01-02")

    def test_comparison_requires_complete_sets(self):
        day = "2026-12-19"
        for digest, expected in [("a", "SAME_SET"), ("b", "DIFFERENT_SET"), (None, "UNKNOWN")]:
            versions = [{day: dict(snapshot_id=i, manifest_sha256=i, manifest_remote=i,
                                   declared_bytes=9, payload_set_sha256=value, journal_rows=count)}
                        for i, value, count in [("1", "a", 102), ("2", digest, 274)]]
            with patch.object(verify, "plan_drive_verification", side_effect=versions), \
                    patch.object(verify, "verify_drive_sessions", side_effect=versions):
                result = verify.compare_drive_snapshots(".", session=day, first_id="1",
                                                        second_id="2", guard=lambda: True)
                self.assertEqual(result["broker_payload_relation"], expected)
                self.assertEqual(result["observation_delta"], 172)
                self.assertFalse(result["replay_qualified"])
