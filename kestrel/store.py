"""Durable state in SQLite (WAL): runs, events, memory entries, commitments, outbox, approvals, prospects, traces.

Everything an agent needs after a crash is here, not in a chat history. One lock serialises writes; every write is a
single transaction, so a crash leaves either the old row or the new one."""
from __future__ import annotations

import json
import sqlite3
import threading
import time

from . import config

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs(run_id TEXT PRIMARY KEY, client_name TEXT, brief TEXT, goal TEXT, world TEXT,
  virtual_now TEXT, state TEXT, started_at REAL, stopped INTEGER DEFAULT 0, stop_id TEXT, first_answer TEXT, memory_version INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS events(run_id TEXT, event_id TEXT, kind TEXT, virtual_now TEXT, payload TEXT, status TEXT,
  answer TEXT, seq INTEGER, received REAL, PRIMARY KEY(run_id, event_id));
CREATE TABLE IF NOT EXISTS memory(id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, scope TEXT, subject TEXT, key TEXT,
  value TEXT, source TEXT, at TEXT, superseded_by INTEGER, forgotten INTEGER DEFAULT 0);
CREATE TABLE IF NOT EXISTS commitments(id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, prospect TEXT, text TEXT,
  due TEXT, status TEXT DEFAULT 'open', source TEXT, created TEXT);
CREATE TABLE IF NOT EXISTS outbox(key TEXT PRIMARY KEY, run_id TEXT, kind TEXT, prospect TEXT, payload TEXT,
  status TEXT, world_ref TEXT, created REAL, updated REAL);
CREATE TABLE IF NOT EXISTS approvals(id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, action TEXT, prospect TEXT,
  status TEXT DEFAULT 'pending', world_id TEXT, created TEXT, decided TEXT, key TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS prospects(run_id TEXT, pid TEXT, name TEXT, company TEXT, email TEXT, stage TEXT,
  optout INTEGER DEFAULT 0, touches INTEGER DEFAULT 0, last_contact TEXT, next_due TEXT, data TEXT, PRIMARY KEY(run_id, pid));
CREATE TABLE IF NOT EXISTS traces(id INTEGER PRIMARY KEY AUTOINCREMENT, run_id TEXT, wall REAL, virtual_now TEXT, trigger TEXT,
  agent TEXT, context TEXT, model TEXT, cost REAL, action TEXT, reason TEXT, tier TEXT, outcome TEXT);
CREATE TABLE IF NOT EXISTS costs(run_id TEXT, day TEXT, agent TEXT, usd REAL, tokens_in INTEGER, tokens_out INTEGER, calls INTEGER,
  PRIMARY KEY(run_id, day, agent));
CREATE INDEX IF NOT EXISTS ix_mem ON memory(run_id, scope, subject);
"""


class Store:
    def __init__(self, path=config.DB_PATH):
        self.path = str(path)
        self._lock = threading.RLock()
        self.db = sqlite3.connect(self.path, check_same_thread=False, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(SCHEMA)

    def q(self, sql: str, *args) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self.db.execute(sql, args).fetchall()]

    def one(self, sql: str, *args) -> dict | None:
        r = self.q(sql, *args)
        return r[0] if r else None

    def x(self, sql: str, *args) -> int:
        with self._lock:
            return self.db.execute(sql, args).lastrowid

    # ---- runs ----
    def run(self, run_id: str) -> dict | None:
        return self.one("SELECT * FROM runs WHERE run_id=?", run_id)

    def create_run(self, run_id, client, brief, goal, world, virtual_now, first_answer) -> bool:
        """True if created now; False if the run already existed (a repeat start_session)."""
        with self._lock:
            if self.run(run_id):
                return False
            self.x("INSERT INTO runs(run_id,client_name,brief,goal,world,virtual_now,state,started_at,first_answer) VALUES(?,?,?,?,?,?,?,?,?)",
                   run_id, client, json.dumps(brief), json.dumps(goal), json.dumps(world), virtual_now, "working", time.time(), json.dumps(first_answer))
            return True

    def set_state(self, run_id: str, **kw):
        sets = ", ".join(f"{k}=?" for k in kw)
        self.x(f"UPDATE runs SET {sets} WHERE run_id=?", *[v if not isinstance(v, (dict, list)) else json.dumps(v) for v in kw.values()], run_id)

    # ---- events: dedupe by event_id; the first answer is kept ----
    def claim_event(self, run_id, event_id, kind, virtual_now, payload) -> tuple[bool, dict | None]:
        """(is_new, existing_row). A second delivery of the same event_id never acts twice."""
        with self._lock:
            row = self.one("SELECT * FROM events WHERE run_id=? AND event_id=?", run_id, event_id)
            if row:
                return False, row
            seq = (self.one("SELECT COALESCE(MAX(seq),0)+1 AS n FROM events WHERE run_id=?", run_id) or {"n": 1})["n"]
            self.x("INSERT INTO events(run_id,event_id,kind,virtual_now,payload,status,seq,received) VALUES(?,?,?,?,?,?,?,?)",
                   run_id, event_id, kind, virtual_now, json.dumps(payload), "received", seq, time.time())
            return True, None

    def finish_event(self, run_id, event_id, answer: dict):
        self.x("UPDATE events SET status='done', answer=? WHERE run_id=? AND event_id=?", json.dumps(answer), run_id, event_id)

    def event_status(self, run_id, event_id, status):
        self.x("UPDATE events SET status=? WHERE run_id=? AND event_id=?", status, run_id, event_id)

    def unfinished_events(self, run_id) -> list[dict]:
        return self.q("SELECT * FROM events WHERE run_id=? AND status!='done' ORDER BY seq", run_id)

    # ---- outbox: intent -> sent -> done; the key is the idempotency key sent to the world ----
    def outbox_get(self, key): return self.one("SELECT * FROM outbox WHERE key=?", key)

    def outbox_intent(self, key, run_id, kind, prospect, payload) -> tuple[bool, dict]:
        """(is_new, row). Recording the intent BEFORE sending is what lets a restart ask 'did this already go out?'"""
        with self._lock:
            row = self.outbox_get(key)
            if row:
                return False, row
            now = time.time()
            self.x("INSERT INTO outbox(key,run_id,kind,prospect,payload,status,created,updated) VALUES(?,?,?,?,?,?,?,?)",
                   key, run_id, kind, prospect, json.dumps(payload), "intent", now, now)
            return True, self.outbox_get(key)

    def outbox_mark(self, key, status, world_ref=None):
        self.x("UPDATE outbox SET status=?, world_ref=COALESCE(?, world_ref), updated=? WHERE key=?", status, world_ref, time.time(), key)

    # ---- traces / costs ----
    def trace(self, run_id, virtual_now, trigger, agent, context, model, cost, action, reason, tier, outcome):
        return self.x("INSERT INTO traces(run_id,wall,virtual_now,trigger,agent,context,model,cost,action,reason,tier,outcome) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                      run_id, time.time(), virtual_now, trigger, agent, json.dumps(context, default=str)[:4000], model, cost,
                      json.dumps(action, default=str)[:9000], reason[:500], tier, outcome[:500])

    def add_cost(self, run_id, day, agent, usd, tin, tout):
        with self._lock:
            self.x("INSERT INTO costs(run_id,day,agent,usd,tokens_in,tokens_out,calls) VALUES(?,?,?,?,?,?,1) ON CONFLICT(run_id,day,agent) DO UPDATE SET "
                   "usd=usd+excluded.usd, tokens_in=tokens_in+excluded.tokens_in, tokens_out=tokens_out+excluded.tokens_out, calls=calls+1",
                   run_id, day, agent, usd, tin, tout)

    def spent_today(self, run_id, day) -> float:
        r = self.one("SELECT COALESCE(SUM(usd),0) AS s FROM costs WHERE run_id=? AND day=?", run_id, day)
        return r["s"] if r else 0.0
