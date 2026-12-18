import pytest
from pathlib import Path

from app.backtesting.early_impulse_normalized_events import (
    iter_verified_early_impulse_events,
)
from app.backtesting.verified_replay_cache import CacheEntry


def test_reject_non_cache_entry():
    with pytest.raises(TypeError):
        list(iter_verified_early_impulse_events(object()))


def test_reject_unsafe_symlink(tmp_path):
    target = tmp_path / "target"
    target.mkdir()
    link = tmp_path / "link"
    link.symlink_to(target, target_is_directory=True)
    entry = CacheEntry(link, "2026-12-16", 1, 10, True)
    with pytest.raises(ValueError):
        list(iter_verified_early_impulse_events(entry))


def test_reject_invalid_row_limit(tmp_path):
    entry = CacheEntry(tmp_path, "2026-12-16", 1, 10, True)
    with pytest.raises(ValueError):
        list(iter_verified_early_impulse_events(entry, max_rows=0))
