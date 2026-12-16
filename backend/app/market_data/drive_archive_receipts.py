"""Durable, discoverable manifest receipts for a dedicated archive remote.

Receipt filenames are content addressed. Discovery never trusts a receipt as
proof of artifact availability or as permission to delete a recorder shard.
"""
import hashlib
import json
from pathlib import Path
import re
import tempfile
from .drive_archive_transfer import _run, _remote, _guard

MAX_RECEIPT = 1024

def publish_receipt(remote, receipt, scratch):
    _guard()
    digest, size = receipt["sha256"], receipt["size"]
    _remote(remote, digest)
    if type(size) is not int or not 0 < size <= 32*1024*1024:
        raise ValueError("invalid manifest size")
    payload = json.dumps(receipt, sort_keys=True, separators=(",",":")).encode()
    if len(payload)>MAX_RECEIPT:
        raise ValueError("oversize receipt")
    key=hashlib.sha256(payload).hexdigest()
    target=_remote(remote,key).rsplit("/",1)[0]+"/receipts/"+key+".json"
    with tempfile.TemporaryDirectory(dir=scratch) as directory:
        path=Path(directory)/"receipt.json"
        path.write_bytes(payload)
        _run("copyto",str(path),target,"--immutable")
        restored=Path(directory)/"verified.json"
        _run("copyto",target,str(restored),"--max-transfer",str(MAX_RECEIPT),"--cutoff-mode","hard")
        if restored.read_bytes()!=payload:
            raise ValueError("receipt readback mismatch")
    return key

def recover_receipt(remote, key, catalog, scratch):
    _guard()
    target=_remote(remote,key).rsplit("/",1)[0]+"/receipts/"+key+".json"
    with tempfile.TemporaryDirectory(dir=scratch) as directory:
        path=Path(directory)/"receipt.json"
        _run("copyto",target,str(path),"--max-transfer",str(MAX_RECEIPT),"--cutoff-mode","hard")
        if path.stat().st_size>MAX_RECEIPT:
            raise ValueError("oversize receipt")
        payload=path.read_bytes()
        if hashlib.sha256(payload).hexdigest()!=key:
            raise ValueError("receipt checksum mismatch")
        receipt=json.loads(payload)
    return catalog.recover_manifest(remote,receipt["sha256"],receipt["size"],scratch)

def discover_receipts(remote, *, limit=4096):
    """List content-addressed receipt candidates, never deletion authority."""
    import subprocess
    _guard()
    if type(limit) is not int or not 1<=limit<=4096:
        raise ValueError("invalid discovery limit")
    root=_remote(remote,"0"*64).rsplit("/",1)[0]+"/receipts"
    with tempfile.TemporaryFile() as output:
        subprocess.run(["rclone","lsf",root,"--files-only","--max-depth","1","--contimeout","15s","--timeout","30s"],stdout=output,check=True,timeout=90)
        if output.tell()>limit*70:
            raise ValueError("receipt listing exceeds budget")
        output.seek(0)
        names=output.read().decode("ascii").splitlines()
    if len(names)>limit or len(set(names))!=len(names):
        raise ValueError("invalid receipt inventory")
    if any(not re.fullmatch(r"[0-9a-f]{64}\.json",name) for name in names):
        raise ValueError("unexpected receipt name")
    return sorted(name[:-5] for name in names)
