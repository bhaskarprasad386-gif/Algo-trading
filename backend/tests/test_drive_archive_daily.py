from unittest.mock import patch
from app.market_data import drive_archive_daily as m

def test_daily_generation_is_bounded(tmp_path):
    base=tmp_path/"journal.sqlite3"
    root=tmp_path/"archive"
    root.mkdir()
    for day in ("2020_01_01","2020_01_02","2999_01_01"):
        (tmp_path/f"journal_{day}.sqlite3").write_bytes(b"data")
    with patch.object(m,"_guard"),patch.object(m,"archive_shard") as archive:
        assert m.generate_daily(base,root)==1
        archive.assert_called_once_with(base,"journal_2020_01_01.sqlite3",root,seconds=300)
    assert len(list(tmp_path.glob("journal_*.sqlite3")))==3
