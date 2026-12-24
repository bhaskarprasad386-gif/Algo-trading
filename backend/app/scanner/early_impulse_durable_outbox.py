"""Detached durable Early Impulse alert admission, Linux single-owner contract.

Only an isolated delivery owner may open this store. No scanner/feed callback,
broker, credentials, network or wall-clock age gate. Explicit adoption by a
separate writer/sender is required; this module alone does not change runtime.
"""
from dataclasses import dataclass
from pathlib import Path
import fcntl
import re
import sqlite3
import time
from uuid import uuid4

SYMBOLS = {"NIFTY", "BANKNIFTY"}
STAGES = {"ENTRY", "WARNING"}
HEX = re.compile(r"[0-9a-f]{64}")
MAX_MESSAGE = 4096


@dataclass(frozen=True, slots=True)
class Claim:
    event_id: str
    attempt_id: str
    message: str
    symbol: str
    stage: str


class DurableImpulseOutbox:
    """Bounded WAL outbox with fenced claims and explicit destination identity.

    A successful enqueue means committed to SQLite, not sent. Restart marks
    ambiguous in-flight delivery UNKNOWN, never retries it. Pending warnings
    are conservatively retired across restart. Pending entries are retained
    only for an explicitly identical destination and session; caller must
    verify those identities before claiming. Terminal dedup is bounded.
    """

    def __init__(self, path, *, destination, session, capacity=128,
                 warning_capacity=16, terminal_capacity=2048, confirmation_only=False):
        if not isinstance(destination,str) or not HEX.fullmatch(destination):
            raise ValueError("destination digest required")
        if not isinstance(session,str) or not 0<len(session)<=128:
            raise ValueError("session identity required")
        if (type(capacity) is not int or not 1<=capacity<=1024 or
            type(warning_capacity) is not int or not 1<=warning_capacity<=128 or
            type(terminal_capacity) is not int or not 1<=terminal_capacity<=8192):
            raise ValueError("bounded capacities required")
        if type(confirmation_only) is not bool:
            raise ValueError("invalid durable delivery policy")
        self.confirmation_only=confirmation_only
        policy="CONFIRMATION_ONLY_V1" if confirmation_only else "LEGACY_SCORE"
        self.capacity=capacity
        self.warning_capacity=warning_capacity
        self.terminal_capacity=terminal_capacity
        self._lock_file=Path(str(path)+".owner").open("a+b")
        self.db=None
        try:
            fcntl.flock(self._lock_file,fcntl.LOCK_EX|fcntl.LOCK_NB)
            self.db=sqlite3.connect(path,timeout=1)
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=FULL")
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS alerts(
                    id TEXT PRIMARY KEY, symbol TEXT NOT NULL, stage TEXT NOT NULL,
                    message TEXT NOT NULL, source_ns INTEGER NOT NULL,
                    status TEXT NOT NULL, attempt TEXT,
                    attempts INTEGER NOT NULL DEFAULT 0,
                    next_attempt_at REAL NOT NULL DEFAULT 0.0);
                CREATE INDEX IF NOT EXISTS pending_stage ON alerts(status,stage);
            """)
            existing_cols={row[1] for row in self.db.execute("PRAGMA table_info(alerts)").fetchall()}
            if "attempts" not in existing_cols:
                self.db.execute("ALTER TABLE alerts ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0")
            if "next_attempt_at" not in existing_cols:
                self.db.execute("ALTER TABLE alerts ADD COLUMN next_attempt_at REAL NOT NULL DEFAULT 0.0")
            with self.db:
                self._count("unknown",self.db.execute(
                    "UPDATE alerts SET status='UNKNOWN' WHERE status='IN_FLIGHT'").rowcount)
                # Old databases without policy metadata are legacy.
                changed=(self._get("destination","")!=destination or self._get("session","")!=session
                         or self._get("decision_policy","LEGACY_SCORE")!=policy)
                self._count("cancelled",self.db.execute(
                    "UPDATE alerts SET status='CANCELLED' WHERE status='PENDING' AND (? OR stage='WARNING')",
                    (int(changed),)).rowcount)
                self._put("destination",destination)
                self._put("session",session)
                self._put("decision_policy",policy)
                self._prune()
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.db is not None:
            self.db.close()
            self.db=None
        if not self._lock_file.closed:
            self._lock_file.close()

    def _get(self,key,default="0"):
        row=self.db.execute("SELECT value FROM meta WHERE key=?",(key,)).fetchone()
        return row[0] if row else default

    def _put(self,key,value):
        self.db.execute("INSERT INTO meta VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (key,str(value)))

    def _count(self,key,n=1):
        if n:self._put(key,int(self._get(key))+n)

    def _prune(self):
        self.db.execute("""DELETE FROM alerts WHERE rowid IN
            (SELECT rowid FROM alerts WHERE status NOT IN ('PENDING','IN_FLIGHT')
             ORDER BY rowid DESC LIMIT -1 OFFSET ?)""",(self.terminal_capacity,))

    def enqueue(self,event_id,symbol,stage,message,source_ns):
        if (not isinstance(event_id,str) or not HEX.fullmatch(event_id)
            or not isinstance(symbol,str) or symbol not in SYMBOLS
            or not isinstance(stage,str) or stage not in STAGES
            or not isinstance(message,str) or not 0<len(message)<=MAX_MESSAGE
            or type(source_ns) is not int or not 0<source_ns<2**63):
            raise ValueError("invalid durable alert")
        if self.confirmation_only and stage != "ENTRY":
            raise ValueError("confirmation-only outbox cannot accept warnings")
        with self.db:
            if self.db.execute("SELECT 1 FROM alerts WHERE id=?",(event_id,)).fetchone():
                self._count("duplicate")
                return "DUPLICATE"
            cap=self.capacity if stage=="ENTRY" else self.warning_capacity
            n=self.db.execute("SELECT count(*) FROM alerts WHERE stage=? AND status IN ('PENDING','IN_FLIGHT')",
                              (stage,)).fetchone()[0]
            if n>=cap:
                self._count("overflow")
                return "OVERFLOW"
            if stage=="ENTRY":
                # Same-index earlier warnings are no longer actionable. This
                # is deliberately conservative, not a causal setup match.
                self._count("cancelled",self.db.execute(
                    "UPDATE alerts SET status='CANCELLED' WHERE status='PENDING' AND stage='WARNING' AND symbol=? AND source_ns<=?",
                    (symbol,source_ns)).rowcount)
            elif self.db.execute("""SELECT 1 FROM alerts WHERE stage='ENTRY' AND symbol=?
                    AND source_ns>=? AND status IN ('PENDING','IN_FLIGHT','SENT','UNKNOWN','REJECTED') LIMIT 1""",
                    (symbol,source_ns)).fetchone():
                self._count("superseded")
                return "SUPERSEDED"
            self.db.execute("INSERT INTO alerts VALUES(?,?,?,?,?,'PENDING',NULL,0,0.0)",
                            (event_id,symbol,stage,message,source_ns))
            self._count("committed")
            self._prune()
            return "COMMITTED"

    def claim(self,*,now=None):
        now_ts=time.time() if now is None else float(now)
        with self.db:
            # One unresolved network attempt at a time per durable owner.
            if self.db.execute("SELECT 1 FROM alerts WHERE status='IN_FLIGHT' LIMIT 1").fetchone():
                return None
            row=self.db.execute("""SELECT id,message,symbol,stage FROM alerts
                WHERE status='PENDING' AND next_attempt_at<=?
                ORDER BY (stage='WARNING'),rowid LIMIT 1""",(now_ts,)).fetchone()
            if not row:return None
            attempt=uuid4().hex
            self.db.execute("UPDATE alerts SET status='IN_FLIGHT',attempt=? WHERE id=? AND status='PENDING'",
                            (attempt,row[0]))
            return Claim(row[0],attempt,row[1],row[2],row[3])

    def finish(self,claim,outcome,*,retry_after=0.0,now=None,max_attempts=4):
        if outcome not in ("SENT","UNKNOWN","REJECTED","RETRY"):
            raise ValueError("terminal or RETRY delivery outcome required")
        now_ts=time.time() if now is None else float(now)
        with self.db:
            if outcome=="RETRY":
                row=self.db.execute(
                    "SELECT attempts FROM alerts WHERE id=? AND status='IN_FLIGHT' AND attempt=?",
                    (claim.event_id,claim.attempt_id),
                ).fetchone()
                if not row:
                    return False
                next_attempts=int(row[0] or 0)+1
                if next_attempts<max_attempts:
                    delay=max(1.0,float(retry_after or 1.0))
                    self.db.execute(
                        "UPDATE alerts SET status='PENDING',attempt=NULL,attempts=?,next_attempt_at=? "
                        "WHERE id=? AND status='IN_FLIGHT' AND attempt=?",
                        (next_attempts,now_ts+delay,claim.event_id,claim.attempt_id),
                    )
                    self._count("retried")
                    return True
                outcome="UNKNOWN"
                self.db.execute(
                    "UPDATE alerts SET status='UNKNOWN',attempts=? WHERE id=? AND status='IN_FLIGHT' AND attempt=?",
                    (next_attempts,claim.event_id,claim.attempt_id),
                )
                self._count("unknown")
                self._prune()
                return True
            n=self.db.execute("UPDATE alerts SET status=? WHERE id=? AND status='IN_FLIGHT' AND attempt=?",
                              (outcome,claim.event_id,claim.attempt_id)).rowcount
            if n:self._count(outcome.lower())
            self._prune()
            return bool(n)

    def status(self):
        pending={stage:0 for stage in STAGES}
        for stage,n in self.db.execute("SELECT stage,count(*) FROM alerts WHERE status IN ('PENDING','IN_FLIGHT') GROUP BY stage"):
            pending[stage]=n
        return {"pending_entries":pending["ENTRY"],"pending_warnings":pending["WARNING"],
                **{k:int(self._get(k)) for k in ("committed","duplicate","overflow","cancelled",
                                                 "superseded","sent","unknown","rejected","retried")}}
