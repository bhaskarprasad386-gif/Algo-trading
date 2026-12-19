from dataclasses import replace
import pytest
from app.backtesting.physical_archive_inventory import ArchiveCandidate
from app.backtesting.physical_manifest_inspector import InspectedManifest
from app.backtesting.durable_archive_catalog import (
    CatalogStoreError, publish_catalog, query_catalog,
)

DB = "shared_index_observations_2026_12_17.sqlite3"
REMOTE = f"gdrive:AlgoTrading-Historical/physical-snapshots-v2/{DB}/" + "a"*32 + "/manifest.json"
C = ArchiveCandidate("2026-12-17", "physical-snapshots-v2", DB, "a"*32, REMOTE)
M = InspectedManifest("2026-12-17", REMOTE, "b"*64, "sqlite-physical-v2", 1880471, 8891224064, 1)


def test_catalog_generations_and_range(tmp_path):
    db = tmp_path / "catalog.sqlite3"
    first = publish_catalog(db, (C,))
    second = publish_catalog(db, (C,), (M,))
    assert second.generation_id > first.generation_id
    result = query_catalog(db, start="2026-01-01", end="2026-12-31")
    assert result["generation"] == second.generation_id
    assert result["total"] == 1
    row = result["records"][0]
    assert row["metadata_status"] == "METADATA_VALID"
    assert row["payload_status"] == "UNVERIFIED"
    assert row["coverage_status"] == "UNKNOWN"
    assert row["declared_bytes"] == 8891224064


def test_failed_refresh_preserves_prior_generation(tmp_path):
    db = tmp_path / "catalog.sqlite3"
    first = publish_catalog(db, (C,))
    with pytest.raises(CatalogStoreError):
        publish_catalog(db, (C, C))
    assert query_catalog(db, start="2026-12-17", end="2026-12-17")["generation"] == first.generation_id


def test_inspection_must_match_candidate(tmp_path):
    db = tmp_path / "catalog.sqlite3"
    with pytest.raises(CatalogStoreError):
        publish_catalog(db, (C,), (replace(M, session="2026-12-18"),))


def test_catalog_rejects_symlink(tmp_path):
    actual = tmp_path / "real.sqlite3"
    link = tmp_path / "linked.sqlite3"
    link.symlink_to(actual)
    with pytest.raises(CatalogStoreError):
        publish_catalog(link, (C,))


def test_query_rejects_unbounded_range(tmp_path):
    db = tmp_path / "catalog.sqlite3"
    publish_catalog(db, (C,))
    with pytest.raises(ValueError):
        query_catalog(db, start="2020-01-01", end="2036-01-01")
