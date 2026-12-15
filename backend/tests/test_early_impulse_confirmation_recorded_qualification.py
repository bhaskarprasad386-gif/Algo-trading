"""Synthetic export-contract tests; do not represent actual market evidence."""
from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
import hashlib
import json
import sqlite3
from contextlib import closing
import pytest
from app.backtesting import early_impulse_recorded_qualification as q
from impulse_test_support import structure

def spec():
    segments=[]
    for partition in ("development","holdout"):
        for u in ("NIFTY","BANKNIFTY"):
            segments.append(dict(id=partition+u,underlying=u,partition=partition,
                owner_boundary_verified=True,journal="sample.sqlite",start_sequence=1,
                end_sequence=2,structure_context=structure(),
                option_pair={"explicit":True},research_option_roster=[{"explicit":True}]))
    return dict(dataset_kind="recorded",compare_confirmation_only=True,segments=segments)

def test_copy_reused_and_removed_even_on_replay_error():
    with TemporaryDirectory() as folder:
        root=Path(folder)
        src=root/"source"
        work=root/"work"
        src.mkdir()
        work.mkdir()
        path=src/"sample.sqlite"
        with closing(sqlite3.connect(path)) as db:
            db.execute("CREATE TABLE data_catalog (source TEXT,instrument TEXT,timeframe TEXT,timestamp_ns INTEGER,payload_json TEXT,sequence INTEGER)")
            db.execute("CREATE INDEX idx_data_catalog_source_instrument_timeframe_sequence ON data_catalog(source,instrument,timeframe,sequence)")
            db.executemany("INSERT INTO data_catalog VALUES (?,?,?,?,?,?)",[
                ("shared-index-runner","NSE:NSE:1","tick",i,json.dumps({"instrument_type":"index","underlying":"NIFTY","symbol":"NIFTY"}),i) for i in (1,2)])
            db.commit()
        original=hashlib.sha256(path.read_bytes()).hexdigest()
        def replay(manifest,*,directory):
            assert len(list(directory.iterdir()))==1
            assert len({s["journal"] for s in manifest["segments"]})==1
            assert manifest["segments"][0]["sha256"]==hashlib.sha256((directory/manifest["segments"][0]["journal"]).read_bytes()).hexdigest()
            raise RuntimeError("intentional replay failure")
        with patch.object(q,"MIN_FREE_BYTES",0),patch.object(q,"MAX_COPY_BYTES",1024*1024),patch.object(q,"replay_manifest",side_effect=replay):
            with pytest.raises(RuntimeError,match="intentional replay failure"):
                q.qualify(spec(),source_root=src,work=work)
        assert not list(work.iterdir())
        assert hashlib.sha256(path.read_bytes()).hexdigest()==original

def test_refuses_unverified_boundary_and_missing_partition_before_copy():
    with TemporaryDirectory() as folder:
        root=Path(folder)
        src=root/"source"
        work=root/"work"
        src.mkdir()
        work.mkdir()
        (src/"sample.sqlite").touch()
        for field,value in (("owner_boundary_verified",False),("end_sequence",q.MAX_RANGE+1),("journal","../sample.sqlite"),("research_option_roster",None)):
            data=spec()
            data["segments"][0][field]=value
            with pytest.raises(ValueError):
                q.qualify(data,source_root=src,work=work)
        data=spec()
        data["segments"][-1]["partition"]="development"
        with pytest.raises(ValueError,match="both indices and both partitions"):
            q.qualify(data,source_root=src,work=work)
        assert not list(work.iterdir())
