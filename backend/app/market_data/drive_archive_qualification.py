"""Independent cloud readback qualification against original roster evidence."""
from pathlib import Path
import tempfile
from .drive_archive_transfer import _guard, _digest
from .drive_archive_compression import transform
from .shared_replay_archive import verify_archive

def qualify(catalog, remote, stream, shard, identity, candidate, scratch, *, max_bytes):
    _guard()
    if type(max_bytes) is not int or max_bytes<=0:
        raise ValueError("invalid budget")
    if Path(shard).name!=shard or shard in (".",".."):
        raise ValueError("invalid shard")
    name=shard+".archive.sqlite3"
    filename=candidate["name"]
    if filename not in (name,name+".gz") or not 0<candidate["size"]<=max_bytes:
        raise ValueError("invalid candidate")
    with tempfile.TemporaryDirectory(dir=scratch) as tmp:
        root=Path(tmp)
        seal_path=root/(name+".seal.json")
        catalog.fetch(remote,candidate["day"],seal_path.name,seal_path)
        if seal_path.stat().st_size>1024*1024 or _digest(seal_path)!=candidate["seal_sha256"]:
            raise ValueError("seal mismatch")
        import json
        seal=json.loads(seal_path.read_bytes())
        if (seal["stream_id"]!=stream or seal["source"]!=shard or
            seal["roster_verified"] is not True or
            (seal["source_device"],seal["source_inode"],seal["report"]["proof_floor"])!=tuple(identity) or
            seal["sha256"]!=candidate["original_sha256"] or
            not 0<seal["size"]<=max_bytes):
            raise ValueError("original identity mismatch")
        downloaded=root/filename
        catalog.fetch(remote,candidate["day"],filename,downloaded)
        if downloaded.stat().st_size!=candidate["size"] or _digest(downloaded)!=candidate["sha256"]:
            raise ValueError("candidate mismatch")
        artifact=root/name
        if filename.endswith(".gz"):
            transform(downloaded,artifact,expected_sha256=seal["sha256"],expected_size=seal["size"],max_output_bytes=max_bytes,decompress=True)
        checked=verify_archive(artifact)
        report=checked["report"]
        for field in ("logical_sha256","records","max_sequence"):
            if report[field]!=candidate[field]:
                raise ValueError("logical evidence mismatch")
        return {"state":"CLOUD_READBACK_QUALIFIED","shard":shard,"sha256":seal["sha256"],"deletion_allowed":False}
