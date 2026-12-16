from unittest.mock import patch
from app.market_data import drive_archive_quota as m

def test_quota_warning():
    with patch.object(m,"_guard"),patch.object(m.subprocess,"run") as run:
        run.return_value.stdout=b'{"total":100,"used":81,"free":19}'
        assert m.quota("drive:archive")["warning"]
        run.return_value.stdout=b'{}'
        assert not m.quota("drive:archive")["known"]
