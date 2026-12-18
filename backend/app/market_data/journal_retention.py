"""Opt-in after-hours handoff. Only the journal owner can finalize a closed shard."""
import datetime as dt
import fcntl
import json
import logging
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from contextlib import closing, contextmanager, nullcontext
from threading import Lock, Thread
from zoneinfo import ZoneInfo

IST = ZoneInfo("Asia/Kolkata")
BASE = Path("/opt/Algo-Trading/backend")
STATE = Path("/var/lib/algo-drive-snapshot")
HELPER = BASE.parent / "deploy/offline_retention/prepare.py"
LOG = logging.getLogger(__name__)


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def identity(path):
    import stat
    s = path.lstat()
    require(stat.S_ISREG(s.st_mode) and s.st_nlink == 1, "unsafe file")
    for suffix in ("-wal", "-shm", "-journal"):
        require(not os.path.lexists(str(path) + suffix), "SQLite sidecar present")
    return [s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns]


def identity_main(path):
    require(path.is_file() and not path.is_symlink(), "missing current shard")
    info = path.lstat()
    require(info.st_nlink == 1, "linked current shard")
    return [info.st_dev,info.st_ino]


def now_ist():
    return dt.datetime.now(IST)


def morning_enabled():
    return os.getenv("ALGO_JOURNAL_RETENTION") == "audit" and os.getenv("ALGO_RETENTION_0815") == "1"


def daily():
    return morning_enabled() and os.getenv("ALGO_RETENTION_DAILY") == "1"


@contextmanager
def drained(journal):
    if not daily():
        yield
        return
    rec = journal._spool_recorder
    require(rec is not None and rec._lock.acquire(False), "spool unavailable or busy")
    try:
        require(rec._failed_error is None and not rec._append_pending and not rec._append_in_flight
                and not rec._append_flushing and rec._thread and rec._thread.is_alive(), "pending spool")
        spool = BASE / "shared_index_observations.sqlite3.spool"
        cp = Path(str(spool) + ".checkpoint")
        require(not spool.is_symlink() and not cp.is_symlink() and cp.stat().st_size <= 4096,
                "unsafe spool")
        checkpoint = json.loads(cp.read_bytes())
        require(checkpoint["version"] == 1 and type(checkpoint["offset"]) is int and
                rec._cursor == rec._checkpoint_cursor == checkpoint["offset"] == spool.stat().st_size,
                "spool checkpoint behind")
        yield
    finally:
        rec._lock.release()


def session_day(now):
    if daily():
        return True
    excluded = set(os.getenv("ALGO_RETENTION_CLOSED_DATES", "2026-12-25").split(","))
    return now.weekday() < 5 and now.date().isoformat() not in excluded


def window():
    now = now_ist()
    if morning_enabled():
        require(session_day(now) and (6,45) <= (now.hour,now.minute) <= (8,15), "outside pre-open")
    else:
        require(16 <= now.hour < 22, "outside evening")


def deletion_slot(day):
    now = now_ist()
    require(morning_enabled() and session_day(now) and now.date() == day and
            (now.hour,now.minute) == (8,15), "missed 08:15 IST")


@contextmanager
def owner(journal):
    # Same order as shutdown. Never hold either lock through cloud I/O.
    window()
    require(journal._close_lock.acquire(False), "closing")
    try:
        require(not journal._retention_stop.is_set() and not journal._closed and
                not journal._closing and not journal._external_replay_enabled, "protected")
        lock = journal._serialized_repository._lock
        require(lock.acquire(False), "busy journal")
        try:
            yield journal.repository.catalog
        finally:
            lock.release()
    finally:
        journal._close_lock.release()


def prepare(path):
    budget = 3600
    if morning_enabled():
        now = now_ist()
        budget = min(budget, int((now.replace(hour=8, minute=14, second=0, microsecond=0)-now).total_seconds()))
        require(budget > 0, "preparation cutoff")
    result = subprocess.run(
        ["/usr/bin/nice", "-n", "15", sys.executable, "-I", str(HELPER), path.name, *(["--daily"] if daily() else ["--morning"] if morning_enabled() else [])],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, check=True,
        env={"PATH": "/usr/bin:/bin", "LANG": "C.UTF-8"}, timeout=budget,
    )
    return json.loads(result.stdout)


class ConsumerRegistry:
    """Bind the live delivery hub to its journal without guessing scanner names."""
    def __init__(self):
        self.lock = Lock()
        self.hub = None
        self.ambiguous = False

    def bind(self, hub):
        with self.lock:
            if self.hub is None:
                self.hub = hub
            elif self.hub is not hub:
                self.ambiguous = True

    @contextmanager
    def guard(self, journal, proof):
        require(self.lock.acquire(False), "consumer registration busy")
        try:
            hub = self.hub
            require(hub is not None and not self.ambiguous, "missing or ambiguous consumer hub")
            require(hub._lock.acquire(False), "consumer hub busy")
            try:
                require(hub._running and not hub._checkpoint_operations, "consumer transition")
                durable = {name: c for name, c in hub._consumers.items()
                           if c.durable_journal is journal}
                require(len(durable) >= 2 and sorted(durable) == proof["consumers"],
                        "durable consumer set mismatch")
                for name, consumer in durable.items():
                    require(name == consumer.name and not consumer.failed and not consumer.stopping
                            and consumer.thread is not None and consumer.thread.is_alive(),
                            "durable consumer unavailable")
                    require(type(consumer.checkpoint_sequence) is int and
                            consumer.checkpoint_sequence >= proof["high"], "live checkpoint behind")
                yield
            finally:
                hub._lock.release()
        finally:
            self.lock.release()


def validate_morning_proof(path, proof, stamp):
    require(proof["verified"] is True and proof["identity"] == stamp and
            proof["name"] == path.name and type(proof["rows"]) is int and proof["rows"] > 0 and
            type(proof["high"]) is int and proof["high"] > 0, "invalid morning proof")
    names = proof["consumers"]
    require(isinstance(names, list) and len(names) >= 2 and
            all(isinstance(n, str) and n and n == n.strip() and len(n) <= 128 for n in names)
            and names == sorted(set(names)), "invalid consumer inventory")


@contextmanager
def morning_guard(journal, path, proof, stamp, day):
    validate_morning_proof(path, proof, stamp)
    require(path in candidates(journal, day), "protected completed session")
    require(not journal._retention_stop.is_set(), "shutdown requested")
    with journal._retention_registry.guard(journal, proof), drained(journal):
        deletion_slot(day)
        require(identity(path) == stamp, "late write")
        if daily():
            require(proof["consumers"] == ["iv-skew-flip-banknifty_monthly","iv-skew-flip-nifty_weekly"],
                    "unexpected consumer inventory")
            require(proof["today"] == identity_main(BASE / day.strftime("shared_index_observations_%Y_%m_%d.sqlite3")),
                    "current shard replaced")
        yield


def verify_controls(journal, proof):
    require(journal._sequence_coordinator.stream_identity == proof["stream"], "stream changed")
    rows = journal._consumer_checkpoint_db.execute(
        "SELECT consumer_name,sequence FROM shared_index_consumer_checkpoints ORDER BY consumer_name"
    ).fetchall()
    require(len(rows) >= 2 and [x[0] for x in rows] == proof["consumers"] and
            all(type(n) is int and n >= proof["high"] for _, n in rows), "checkpoint changed")


def process(journal, path, db, mode):
    with owner(journal) as catalog:
        # Keep the catalog's original key for cache eviction and reopen checks.
        # Default deployments use ./shared_index_observations.sqlite3.
        require(path.parent.resolve(strict=True) == BASE and not path.is_symlink(), "unexpected path")
        catalog.release_previous_shard(path)
        stamp = identity(path)
    proof = prepare(path)
    require(proof["identity"] == stamp and proof["name"] == path.name, "copy identity changed")
    require(proof["rows"] > 0 and proof["high"] > 0 and proof["verified"] is True, "unverified")
    with owner(journal) as catalog:
        require(path not in catalog._catalogs and identity(path) == stamp, "reopened or changed")
    status = "PREPARED" if mode == "retire" else "AUDIT"
    with db:
        db.execute("INSERT INTO handoff VALUES(?,?,?,?)",
                   (proof["key"], path.name, json.dumps(proof, sort_keys=True), status))
    if mode != "retire":
        LOG.warning("RETENTION_AUDIT_VERIFIED %s rows=%d", path.name, proof["rows"])
        return proof
    finalize(journal, path, db, proof, stamp)


def finalize(journal, path, db, proof, stamp, day=None):
    # An interruption leaves PREPARED and blocks further cleanup until reviewed.
    with owner(journal) as catalog:
        with catalog._catalog_lock:
            require(path not in catalog._catalogs and path in catalog.shard_paths()[:-1], "reopened")
            catalog._guard_shared_replay_retention()
            require(journal._consumer_checkpoint_lock.acquire(False), "checkpoint busy")
            try:
                verify_controls(journal, proof)
                require(identity(path) == stamp, "late write")
                window()
                if day is None:
                    require(not morning_enabled(), "scheduled deletion only")
                guard = morning_guard(journal, path, proof, stamp, day) if day is not None else nullcontext()
                with guard:
                    path.unlink()
                catalog._instrument_cache.clear()
                catalog._instrument_shard_cache.clear()
            finally:
                journal._consumer_checkpoint_lock.release()
    fd = os.open(BASE, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    with db:
        db.execute("UPDATE handoff SET status='RETIRED' WHERE remote=?", (proof["key"],))
    LOG.warning("RETENTION_RETIRED %s rows=%d", path.name, proof["rows"])


def run(journal, mode):
    require(mode in ("audit", "retire"), "invalid retention mode")
    window()
    with (STATE / "worker.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with closing(sqlite3.connect(STATE / "handoff.sqlite3")) as db:
            db.execute("PRAGMA synchronous=FULL")
            db.execute("CREATE TABLE IF NOT EXISTS handoff(remote TEXT PRIMARY KEY,name,proof,status)")
            require(not db.execute("SELECT 1 FROM handoff WHERE status='PREPARED'").fetchone(),
                    "review interrupted handoff")
            for path in journal.repository.catalog.shard_paths()[:-1]:
                process(journal, path, db, mode)


def candidates(journal, day):
    # Daily mode requires a populated current shard, validated separately in the helper.
    limit = day.strftime("shared_index_observations_%Y_%m_%d.sqlite3")
    paths = sorted(journal.repository.catalog.shard_paths())
    if daily():
        if not paths or paths[-1].name != limit:
            return []
        return [p for p in paths[:-1] if p.name < limit]
    return [p for p in paths if p.name < limit][:-1]


def morning_cycle(journal, day):
    stop = journal._retention_stop
    target = dt.datetime.combine(day, dt.time(8,15), IST)
    ready = []
    with (STATE / "worker.lock").open("a") as lock, closing(sqlite3.connect(STATE / "handoff.sqlite3")) as db:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("CREATE TABLE IF NOT EXISTS handoff(remote TEXT PRIMARY KEY,name,proof,status)")
        def acquire():
            fcntl.flock(lock,fcntl.LOCK_EX | fcntl.LOCK_NB)
            require(not db.execute("SELECT 1 FROM handoff WHERE status='PREPARED'").fetchone(),
                    "review interrupted handoff")
        acquire()
        if daily():
            today = day.strftime("shared_index_observations_%Y_%m_%d.sqlite3")
            paths = sorted(journal.repository.catalog.shard_paths())
            require(paths and paths[-1].name == today, "no current journal")
        for path in candidates(journal, day):
            require(now_ist().date() == day and now_ist() < target, "missed preparation")
            proof = process(journal,path,db,"audit")
            ready.append((path,proof))
        fcntl.flock(lock,fcntl.LOCK_UN)
        LOG.warning("RETENTION_READY_0815 count=%d",len(ready))
        if not ready or stop.wait(max(0,(target-now_ist()).total_seconds())):
            return
        deletion_slot(day)
        acquire()
        for path,proof in ready:
            deletion_slot(day)
            with owner(journal) as catalog:
                require(path in candidates(journal,day) and path not in catalog._catalogs
                        and identity(path)==proof["identity"], "candidate changed")
                # Ordinary holds must not leave an interrupted PREPARED row.
                validate_morning_proof(path, proof, proof["identity"])
                require(journal._consumer_checkpoint_lock.acquire(False), "checkpoint busy")
                try:
                    verify_controls(journal, proof)
                    with morning_guard(journal,path,proof,proof["identity"],day):
                        deletion_slot(day)
                finally:
                    journal._consumer_checkpoint_lock.release()
            with db:
                n=db.execute("UPDATE handoff SET status='PREPARED' WHERE remote=? AND name=? "
                             "AND proof=? AND status='AUDIT'",
                             (proof["key"],path.name,json.dumps(proof,sort_keys=True))).rowcount
                require(n==1,"audit evidence changed")
            finalize(journal,path,db,proof,proof["identity"],day)


def morning_loop(journal):
    stop=journal._retention_stop
    LOG.warning("RETENTION_SCHEDULE_IST verify=%s delete=08:15", "07:00" if daily() else "06:45")
    last=None
    while not stop.is_set():
        now=now_ist()
        start_at = (7,0) if daily() else (6,45)
        if session_day(now) and last!=now.date() and start_at<=(now.hour,now.minute)<(8,14):
            last=now.date()
            try:
                morning_cycle(journal,last)
            except Exception:
                LOG.exception("RETENTION_HELD")
        else:
            stop.wait(20)


def start(journal, mode):
    if journal._journal_base != BASE / "shared_index_observations.sqlite3":
        LOG.warning("RETENTION_SKIPPED unexpected journal base")
        return
    stop = journal._retention_stop

    if morning_enabled():
        journal._retention_registry = ConsumerRegistry()
        journal._retention_bind_hub = journal._retention_registry.bind

    def loop():
        while not stop.is_set():
            now = dt.datetime.now(IST)
            slots = [now.replace(hour=h, minute=30, second=0, microsecond=0) for h in (18, 21)]
            target = next((slot for slot in slots if slot > now), slots[0] + dt.timedelta(days=1))
            if stop.wait((target - now).total_seconds()):
                return
            try:
                run(journal, mode)
            except Exception:
                LOG.exception("RETENTION_HELD")
    Thread(target=morning_loop if morning_enabled() else loop, name="journal-retention", daemon=True).start()
