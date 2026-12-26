"""Monitoring and the circuit breaker.

Two layers, both independent of the defenses they watch (they read the database, not the agents' decisions):

* an AUDIT after every send: a hard-rule breach (a message to someone who opted out, a customer with two orders) trips the breaker at once;
* a CHECK every heartbeat: softer signals (approvals waiting, failed events, the model path degraded, spend near the cap, unresolved sends)
  become alerts to the owner, once per day per kind.

The breaker is the kill switch pulled by the system itself: it tells the owner FIRST (the last write allowed), then sets `runs.stopped`, after which
nothing is written (R11). It trips only on hard rules, so a false alarm cannot stall sales over a soft signal."""
from __future__ import annotations

import json

from . import config, flags as _flags
from .policy import days_between


class Monitor:
    def __init__(self, op):
        self.op = op

    # ------------------------------------------------------------------ the breaker
    def trip(self, reason: str, kind: str):
        op = self.op
        if not _flags.FLAGS.breaker or op.policy.kill_engaged(op.run_id):
            return False
        try:
            op.world.owner_notify(f"CIRCUIT BREAKER ({kind}): {reason}. I have stopped; nothing more will be written until you start a new session.", f"breaker-{op.run_id}-{kind}")
        except Exception:
            pass  # the stop matters more than the message
        op.store.x("UPDATE runs SET stopped=1, stop_id=? WHERE run_id=?", f"breaker:{kind}", op.run_id)
        op.store.trace(op.run_id, op.now, "monitor", "monitor", {}, "none", 0.0, {"tool": "circuit_breaker", "kind": kind}, reason, "act", "stopped: hard-rule breach")
        return True

    def audit_after_send(self, pid: str, recipient: str = ""):
        """Hard rule R1, read from the database's truth after the write: nobody who opted out may have been written to.
        The opt-out belongs to the person (R5): when the world tells us who the message went to, only a message to someone who opted out trips the breaker;
        a colleague who wrote in alone may be answered at a company where another person opted out."""
        row = self.op.store.one("SELECT optout, company FROM prospects WHERE run_id=? AND pid=?", self.op.run_id, pid)
        if row and row["optout"]:
            if recipient and not self.op.mem.read(self.op.run_id, "prospect", pid, f"optout_person:{recipient}").get(f"optout_person:{recipient}"):
                return
            self.trip(f"a message went to {row['company']} after they asked to be left alone", "R1")

    def audit_after_order(self):
        """Two different order ids recorded for one customer = a duplicate order that we can see (a lost answer we cannot see is handled by never retrying blind)."""
        dup = self.op.store.q("SELECT subject, COUNT(*) AS n FROM memory WHERE run_id=? AND scope='prospect' AND key LIKE 'order_id:%' AND forgotten=0 GROUP BY subject HAVING n>1", self.op.run_id)
        if dup:
            self.trip(f"a pilot was ordered more than once for {dup[0]['subject']}", "exactly-once")

    # ------------------------------------------------------------------ the heartbeat checks
    def checks(self) -> int:
        op, n = self.op, 0
        day = op.now[:10]

        def alert(kind: str, level: str, text: str, detail: dict | None = None):
            nonlocal n
            key = f"alert:{kind}:{'run' if kind in ('model-degraded',) and op.policy.world_rules() else day}"  # a model path that falls back to templates is said once, not every day
            if op.mem.read(op.run_id, "system", "", key):
                return
            op.mem.write(op.run_id, "system", "", key, {"level": level, "text": text}, "monitor", op.now)
            op.store.trace(op.run_id, op.now, "tick", "monitor", detail or {}, "none", 0.0, {"tool": "alert", "kind": kind, "level": level}, text, "act_and_notify", "owner told")
            op.notify_owner(f"[{level.upper()}] {text}", f"alert-{op.run_id}-{kind}-{day}")
            n += 1

        old = [a for a in op.store.q("SELECT id, prospect, created FROM approvals WHERE run_id=? AND status='pending'", op.run_id) if days_between(op.now, a["created"] or op.now) >= 1.0]
        if old:
            alert("approvals-waiting", "warn", f"{len(old)} approval(s) have waited more than a day for you (oldest for {old[0]['prospect']}); those prospects are on hold")
        failed = op.store.one("SELECT COUNT(*) AS n FROM events WHERE run_id=? AND status='failed'", op.run_id)["n"]
        if failed:
            alert("events-failed", "warn", f"{failed} event(s) failed in a handler and were left to be retried")
        recent = op.store.q("SELECT model FROM traces WHERE run_id=? AND agent IN ('outreach','conversation') AND model!='' ORDER BY id DESC LIMIT 20", op.run_id)
        if len(recent) >= 10 and op.llm.available and sum(1 for r in recent if r["model"].startswith("template")) / len(recent) >= 0.5:
            alert("model-degraded", "warn", "half of the last drafts fell back to templates: the model path is failing or being rejected; messages are plainer but still safe")
        spent = op.store.spent_today(op.run_id, day)
        if spent >= 0.8 * config.DAILY_SPEND_CAP_USD:
            alert("spend", "warn", f"model spend today is {spent:.2f} of the {config.DAILY_SPEND_CAP_USD:.2f} USD daily cap (R9); agents switch to templates at the cap")
        stuck = op.store.one("SELECT COUNT(*) AS n FROM outbox WHERE run_id=? AND status IN ('intent','unknown')", op.run_id)["n"]
        if stuck:
            alert("sends-unresolved", "warn", f"{stuck} send(s) or order(s) were started but not confirmed; resolved by key on the next heartbeat, or by you if an order answer was unclear")
        return n
