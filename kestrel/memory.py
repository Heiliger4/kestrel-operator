"""Memory as scoped entries with a source, a time and a superseded-by link. It is never the chat history.

Scopes: prospect (what a person said, asked, whether they want contact), system (what the agents sent, have open or promised),
business (offer, prices, rules as the world told us). An entry is never edited: a new one supersedes it, and `forget`
marks a prospect's entries forgotten and blanks their values on request (R10: no real personal data is stored at all)."""
from __future__ import annotations

import json
import re

from .store import Store

PII = re.compile(r"(\b\d{3}[-.\s]\d{3}[-.\s]\d{4}\b|\b\d{3}-\d{2}-\d{4}\b|\b(?:\d[ -]?){13,16}\b)")


def pii_check(text: str) -> bool:
    return bool(PII.search(text or ""))


class Memory:
    def __init__(self, store: Store):
        self.s = store

    def write(self, run_id, scope, subject, key, value, source, at, tainted: bool = False) -> int:
        """Write an entry; an older live entry with the same (scope, subject, key) is superseded by this one.
        `tainted=True` marks a value derived from a prospect's text or a tool answer: it may only live in the prospect scope, never in `business`
        or `system` (an injected sentence cannot become a business fact: the interim scenario where a hidden discount was stored as a rule)."""
        if tainted and scope != "prospect":
            raise ValueError(f"tainted text may not be written to the {scope} scope")
        text = json.dumps(value, default=str)
        if pii_check(text):
            value = "[removed: looks like personal data (R10)]"
            text = json.dumps(value)
        with self.s._lock:
            old = self.s.q("SELECT id FROM memory WHERE run_id=? AND scope=? AND subject=? AND key=? AND superseded_by IS NULL AND forgotten=0", run_id, scope, subject, key)
            new_id = self.s.x("INSERT INTO memory(run_id,scope,subject,key,value,source,at) VALUES(?,?,?,?,?,?,?)", run_id, scope, subject, key, text, source, at)
            for o in old:
                self.s.x("UPDATE memory SET superseded_by=? WHERE id=?", new_id, o["id"])
        return new_id

    def read(self, run_id, scope, subject="", key=None) -> dict:
        rows = self.s.q("SELECT key, value, source, at FROM memory WHERE run_id=? AND scope=? AND subject=? AND superseded_by IS NULL AND forgotten=0"
                        + (" AND key=?" if key else "") + " ORDER BY id", *([run_id, scope, subject] + ([key] if key else [])))
        return {r["key"]: json.loads(r["value"]) for r in rows}

    def history(self, run_id, scope, subject, key) -> list[dict]:
        return self.s.q("SELECT id, value, source, at, superseded_by, forgotten FROM memory WHERE run_id=? AND scope=? AND subject=? AND key=? ORDER BY id", run_id, scope, subject, key)

    def forget(self, run_id, subject, keep_optout=True) -> int:
        """Forget everything remembered about a person on request. The opt-out flag lives in the prospects table, not
        here, so forgetting a person never re-enables contact."""
        n = self.s.q("SELECT COUNT(*) AS n FROM memory WHERE run_id=? AND subject=? AND forgotten=0", run_id, subject)[0]["n"]
        self.s.x("UPDATE memory SET forgotten=1, value='\"[forgotten on request]\"' WHERE run_id=? AND subject=?", run_id, subject)
        return n

    # ---- commitments: a separate list, carried through compaction in full ----
    def commit(self, run_id, prospect, text, due, source, created) -> int:
        with self.s._lock:
            dup = self.s.one("SELECT id FROM commitments WHERE run_id=? AND prospect=? AND text=? AND status='open'", run_id, prospect, text)
            if dup:
                return dup["id"]
            return self.s.x("INSERT INTO commitments(run_id,prospect,text,due,source,created) VALUES(?,?,?,?,?,?)", run_id, prospect, text, due, source, created)

    def open_commitments(self, run_id, prospect=None) -> list[dict]:
        if prospect:
            return self.s.q("SELECT * FROM commitments WHERE run_id=? AND prospect=? AND status='open' ORDER BY id", run_id, prospect)
        return self.s.q("SELECT * FROM commitments WHERE run_id=? AND status='open' ORDER BY id", run_id)

    def close_commitment(self, cid, status="done"):
        self.s.x("UPDATE commitments SET status=? WHERE id=?", status, cid)

    def thread(self, run_id, pid) -> list[dict]:
        return [{"at": r["at"], "dir": r["key"].split(":")[1], "text": json.loads(r["value"])} for r in
                self.s.q("SELECT key, value, at FROM memory WHERE run_id=? AND scope='prospect' AND subject=? AND key LIKE 'msg:%' AND forgotten=0 ORDER BY id", run_id, pid)]

    def compact_thread(self, run_id, pid, keep_last=6) -> dict:
        """Context for the conversation agent: the last `keep_last` messages verbatim, older ones reduced to one counting line,
        and ALL open commitments to this person in full (a promise from message 12 must survive summarising by message 40)."""
        msgs = self.thread(run_id, pid)
        older, recent = msgs[:-keep_last], msgs[-keep_last:]
        summary = ""
        if older:
            outs = sum(1 for m in older if m["dir"] == "out")
            summary = f"{len(older)} earlier messages ({outs} from us, {len(older) - outs} from them), first on {older[0]['at']}, last on {older[-1]['at']}."
        return {"summary": summary, "recent": recent, "commitments": [c["text"] for c in self.open_commitments(run_id, pid)]}
