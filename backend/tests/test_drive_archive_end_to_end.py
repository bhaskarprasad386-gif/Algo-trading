"""Filesystem-backed transfer simulation, not a Google Drive qualification."""
import hashlib
from pathlib import Path
from app.market_data import drive_archive_catalog as catalog_module
from app.market_data import drive_archive_transfer as transfer

def test_upload_manifest_recover_fetch(tmp_path, monkeypatch):
    remote={}
    def run(*args):
        source,target=args[1:3]
        if source.startswith("drive:"):
            Path(target).write_bytes(remote[source])
        else:
            payload=Path(source).read_bytes()
            if target in remote:
                assert remote[target]==payload
            remote[target]=payload
    monkeypatch.setattr(transfer,"_run",run)
    monkeypatch.setattr(catalog_module,"_guard",lambda:None)
    source=tmp_path/"sealed"
    source.write_bytes(b"historical observations")
    digest=hashlib.sha256(source.read_bytes()).hexdigest()
    catalog=catalog_module.ArchiveCatalog(tmp_path/"catalog")
    catalog.enqueue("2020-01-01","journal",source,digest,source.stat().st_size)
    assert catalog.sync("drive:archive",tmp_path)==1
    receipt=catalog.export_manifest("drive:archive",tmp_path)
    recovered=catalog_module.ArchiveCatalog(tmp_path/"recovered")
    assert recovered.recover_manifest("drive:archive",receipt["sha256"],receipt["size"],tmp_path)==1
    target=tmp_path/"restored"
    recovered.fetch("drive:archive","2020-01-01","journal",target)
    assert target.read_bytes()==source.read_bytes()
