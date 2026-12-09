from threading import Event

import pytest

from app.scanner.iv_skew_flip import external_sampler_worker as worker


def paths(tmp_path):
    feed,snap,private,rosters=[tmp_path/name for name in ("feed","snap","private","rosters")]
    for directory in (feed,snap,private,rosters):
        directory.mkdir()
    return feed/"journal.sqlite3",snap/"feed.json",private,rosters


def arguments(items):
    journal,snapshot,private,rosters=items
    return ["--journal-path",str(journal),"--snapshot-path",str(snapshot),
            "--checkpoint-directory",str(private),"--roster-dictionary-directory",str(rosters)]


def test_config_check_is_read_only_and_requires_explicit_mode(tmp_path,capsys):
    items=paths(tmp_path)
    assert worker.main(arguments(items)+["--check-config"])==0
    assert "no checkpoint, broker or replay opened" in capsys.readouterr().out
    assert not list(items[2].iterdir())
    with pytest.raises(SystemExit):
        worker.main(arguments(items))
    with pytest.raises(SystemExit):
        worker.main(arguments(items)+["--check-config","--page-size","65"])
    with pytest.raises(SystemExit):
        worker.main(arguments(items)+["--check-config","--cpu-budget-fraction","0"])


def test_private_input_overlap_refused(tmp_path):
    journal,snapshot,private,rosters=paths(tmp_path)
    for bad in (journal.parent,snapshot.parent,rosters,tmp_path):
        with pytest.raises(ValueError,match="overlaps"):
            worker.validate_paths(journal,snapshot,bad,rosters)
    nested=rosters/"nested"
    nested.mkdir()
    with pytest.raises(ValueError,match="overlaps"):
        worker.validate_paths(journal,snapshot,nested,rosters)


def test_worker_opens_private_checkpoint_and_stops_without_feed(tmp_path,capsys):
    items=paths(tmp_path)
    stop=Event()
    stop.set()
    calls=[]
    class Watchdog:
        def ready(self):
            calls.append("ready")
        def pulse(self):
            calls.append("pulse")
        def stopping(self):
            calls.append("stopping")
    worker.run_worker(*items,name="qualification",page_size=32,cpu_fraction=.15,
                      stop=stop,watchdog=Watchdog())
    assert calls==["ready","stopping"]
    assert (items[2]/"qualification.sqlite3").is_file()
    assert not items[0].exists() and not items[1].exists()
    assert '"orders_enabled": false' in capsys.readouterr().out
