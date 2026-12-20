"""No production paths or remote calls."""
import datetime as dt
from pathlib import Path
import runpy
import tempfile
import unittest
from unittest.mock import patch

import drive_snapshot as snap
from offline_retention import retire


class Sunday(dt.datetime):
    @classmethod
    def now(cls, tz=None):
        return cls(2026, 12, 20, 17, tzinfo=tz)


def shard(day):
    return Path(f'shared_index_observations_2026_12_{day}.sqlite3')


class ArchiveDays(unittest.TestCase):
    def test_calendar_parity(self):
        root = Path(__file__).resolve().parents[1] / 'backend/app/backtesting'
        closed, special = set(), set()
        for path in root.glob('nse_????_holidays.py'):
            year = path.name[4:8]
            data = runpy.run_path(str(path))
            closed.update(data[f'NSE_EQUITY_TRADING_HOLIDAYS_{year}'] &
                          data[f'NSE_FNO_TRADING_HOLIDAYS_{year}'])
            special.update(data[f'NSE_MUHURAT_TRADING_DATES_{year}'])
        for worker in (snap, retire):
            self.assertEqual(worker.CLOSED, set(map(str, closed)))
            self.assertEqual(set(worker.SPECIAL), set(map(str, special)))
            self.assertFalse(worker.skip_closed(Path('shared_index_observations_2026_11_08.sqlite3')))
            self.assertTrue(worker.skip_closed(shard(25)))

    def test_no_io_for_closed_shard(self):
        for day in (19, 20, 25):
            snap.physical_snapshot(shard(day), None)
            snap.snapshot(shard(day), None, online=True)
            retire.retire(shard(day), shard(28), None)
            retire.retire(shard(18), shard(day), None)

    def test_sunday_still_processes_friday(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(dt, 'datetime', Sunday), \
                patch.object(snap, 'BASE', Path(tmp)), patch.object(snap, 'STATE', Path(tmp)), \
                patch.object(snap, 'report'), patch.object(snap, 'snapshot') as online, \
                patch.object(snap, 'physical_snapshot') as physical:
            for day in (18, 19, 20):
                (Path(tmp)/shard(day)).touch()
            for bootstrap, worker in ((True, online), (False, physical)):
                snap.batch(bootstrap)
                worker.assert_called_once()
                self.assertEqual(worker.call_args.args[0], Path(tmp)/shard(18))
            with patch.object(retire, 'BASE', Path(tmp)):
                self.assertEqual(retire.inventory(), [Path(tmp)/shard(18)])
            self.assertTrue((Path(tmp)/shard(19)).exists())
