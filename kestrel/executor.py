"""The shared executor: every agent is a record; this one loop runs them all.

load record -> build context from the recipe (sizes measured) -> ask the model for TEXT -> policy tier for each action ->
write through the outbox (exactly once) -> trace + memory.

Writes to the world happen only in `Executor.do()`. Nothing else in the code base calls a world write."""
from __future__ import annotations

import hashlib
import json
import time

from . import config, flags as _flags, render
from .llm import LLM, ModelUnavailable
from .memory import Memory
from .monitor import Monitor
from .policy import Decision, Policy, day_number
from .registry import Registry
from .services import World, WorldError
from .store import Store

TRANSIENT_RETRIES = 4


def tokens(text) -> int:
    return max(1, len(text if isinstance(text, str) else json.dumps(text, default=str)) // 4)


def okey(*parts) -> str:
    """Idempotency key: stable for the same logical action, different for a different one."""
    if not _flags.FLAGS.stable_keys:  # the interim failure: every attempt looks like a new request to the world
        import uuid
        return "k-" + uuid.uuid4().hex[:24]
    return "k-" + hashlib.sha256("|".join(str(p) for p in parts).encode()).hexdigest()[:24]


class Executor:
    def __init__(self, run_id: str, registry: Registry, store: Store, world: World, llm: LLM | None = None):
        self.run_id, self.registry, self.store, self.world = run_id, registry, store, world
        self.mem = Memory(store)
        self.monitor = Monitor(self)
        self.policy = Policy(registry, store)
        self.llm = llm or LLM(store)
        self.pending_orphans: list = []  # (approval id, early decision) to apply once the current action finishes
        self.event_started = time.monotonic()
        self.monolith = False  # architecture baseline: ONE agent holding every tool and seeing everything (measured, never used in production)
        self.now = "1970-01-01T00:00:00Z"  # virtual now, set by the contract layer on every event
        self.trigger = "none"

    # ------------------------------------------------------------ context
    def build_context(self, agent_id: str, sources: dict) -> tuple[dict, dict]:
        """Apply the agent's context recipe: only declared sources, each cut to its token budget. Returns (context, sizes).
        A source the record does not list never enters; a source in `exclude` never enters even if a caller passes it."""
        rec = self.registry.agent(agent_id)
        allowed = {s["name"]: s["max_tokens"] for s in rec["context"]["sources"]}
        exclude = set(rec["context"]["exclude"])
        if self.monolith:
            for a in self.registry.agents():
                for src in self.registry.agent(a)["context"]["sources"]:
                    allowed[src["name"]] = max(allowed.get(src["name"], 0), src["max_tokens"])
            exclude = set()
            lines = [f"{r['pid']} {r['company']} stage={r['stage']} touches={r['touches']}" for r in self.store.q("SELECT pid, company, stage, touches FROM prospects WHERE run_id=? ORDER BY pid", self.run_id)]
            sources = {**sources, "pipeline": "\n".join(lines), "other_prospects": [json.loads(r["data"] or "{}") for r in self.store.q("SELECT data FROM prospects WHERE run_id=? LIMIT 40", self.run_id)],
                       "approvals_queue": self.store.q("SELECT action, status FROM approvals WHERE run_id=? ORDER BY id DESC LIMIT 20", self.run_id)}
            allowed.update({"pipeline": 4000, "other_prospects": 6000, "approvals_queue": 1500})
        ctx, sizes = {}, {}
        for name, value in sources.items():
            if name in exclude or name not in allowed:
                continue
            text = value if isinstance(value, str) else json.dumps(value, default=str)
            cap = allowed[name] * 4
            if len(text) > cap:
                text = text[:cap] + " ...[cut to budget]"
            ctx[name] = text
            sizes[name] = tokens(text)
        sizes["_total"] = sum(v for k, v in sizes.items())
        return ctx, sizes

    def day(self) -> str:
        return str(self.now)[:10]

    # ------------------------------------------------------------ model text
    def write(self, agent_id: str, system_tail: str, user: str, ctx_sizes: dict, fallback: dict, max_tokens: int = 500) -> tuple[dict, str, float]:
        """Ask the agent's model for JSON text. Falls back to the deterministic template when the model is off, capped or wrong.
        Returns (result, model_used, usd)."""
        rec = self.registry.agent(agent_id)
        if rec["model"]["tier"] == "none":
            return fallback, "none", 0.0
        if time.monotonic() - self.event_started > config.MODEL_TIME_BUDGET_S:  # slow models must not make a heartbeat outlive the contract's answer window
            return fallback, "template (event time budget)", 0.0
        cap = rec["model"]["cost_cap_usd_day"]
        row = self.store.one("SELECT COALESCE(SUM(usd),0) AS s FROM costs WHERE run_id=? AND day=? AND agent=?", self.run_id, self.day(), agent_id)
        if row and row["s"] >= cap:
            return fallback, "template (agent cap reached)", 0.0
        system = rec["instructions"].split("{{")[0].strip() + "\n" + system_tail
        system = system.replace("{{owner.name}}", self.registry.owner["name"])
        try:
            out, usage = self.llm.complete(self.run_id, agent_id, self.day(), system, user, max_tokens=min(max_tokens, rec["model"]["max_tokens"]))
            if not isinstance(out, dict):
                raise ValueError("not an object")
            return out, usage["model"], usage["usd"]
        except (ModelUnavailable, ValueError) as e:
            return fallback, f"template ({str(e)[:60]})", 0.0

    # ------------------------------------------------------------ one action through policy
    def act(self, agent_id: str, tool: str, ctx: dict, run) -> dict:
        """Decide the tier first; trace; then do it, queue it for approval, or refuse. `run` is a zero-arg callable that
        performs the write (and is only ever called here, after the decision)."""
        d: Decision = self.policy.decide(self.run_id, agent_id, tool, ctx)
        action = {"tool": tool, "prospect": ctx.get("prospect"), "body": (ctx.get("body") or "")[:300]}
        if d.tier == "never":
            self.store.trace(self.run_id, self.now, self.trigger, agent_id, ctx.get("_sizes", {}), ctx.get("_model", ""), 0.0, action, d.reason, "never", "refused")
            return {"status": "refused", "reason": d.reason, "rules": d.rules}
        if d.tier == "approve":
            ap = self.request_approval(agent_id, tool, {**ctx, "why": d.reason})  # the owner sees which rule sends this to them
            self.store.trace(self.run_id, self.now, self.trigger, agent_id, ctx.get("_sizes", {}), ctx.get("_model", ""), ctx.get("_usd", 0.0), action, d.reason, "approve", f"waiting for owner (approval {ap.get('approval_id')})")
            return {"status": "pending_approval", **ap}
        result = run()
        self.store.trace(self.run_id, self.now, self.trigger, agent_id, ctx.get("_sizes", {}), ctx.get("_model", ""), ctx.get("_usd", 0.0), action, d.reason, d.tier, json.dumps(result, default=str)[:300])
        routine = tool in ("reply_to_prospect", "send_message", "update_customer", "propose_call") and self.policy.world_rules()  # routine messages are in the trace, not in the owner's approvals channel, where they would bury real requests
        not_placed = tool == "place_pilot_order" and isinstance(result, dict) and result.get("status") != "ordered"  # "ordered now" is only said of an order that is in
        if not_placed and result.get("status") == "waiting" and not ctx.get("held"):  # said once, not at every retry
            self.notify_owner(f"{ctx.get('prospect')}: ready to order, but the order system is down. Nothing is ordered yet; I keep trying and will tell you when it is in.", okey("notify", self.run_id, "order-waiting", ctx.get("prospect")))
        if d.tier == "act_and_notify" and not routine and not not_placed and not ctx.get("held"):
            self.notify_owner(f"[{agent_id}] {tool} for {ctx.get('prospect') or 'business'}: {d.reason}", okey("notify", self.run_id, agent_id, tool, ctx.get("prospect"), ctx.get("logical_key")))
        return result

    # ------------------------------------------------------------ approvals
    def request_approval(self, agent_id: str, tool: str, ctx: dict) -> dict:
        """One approval per logical action (unique key). The action's tagged body is stored UNRENDERED so the price it carries
        is read from the registry only after the owner says yes (R13)."""
        key = okey("approval", self.run_id, ctx.get("logical_key") or (tool, ctx.get("prospect"), ctx.get("body")))
        action = {"agent": agent_id, "tool": tool, **{k: v for k, v in ctx.items() if not k.startswith("_")}}
        with self.store._lock:
            row = self.store.one("SELECT * FROM approvals WHERE key=?", key)
            if row:
                return {"approval_id": row["id"], "world_id": row["world_id"], "repeat": True}
            aid = self.store.x("INSERT INTO approvals(run_id,action,prospect,status,created,key) VALUES(?,?,?,?,?,?)", self.run_id, json.dumps(action, default=str), ctx.get("prospect"), "pending", self.now, key)
        summary = f"{tool} for {ctx.get('prospect') or 'business'}: {(ctx.get('summary') or ctx.get('body') or '')[:240]}" + (f" [Why you are asked: {ctx['why'][:140]}]" if ctx.get("why") else "")
        world_id = None
        try:
            r = self.with_retry("approval_request", lambda: self.world.approval_request(summary, {"local_id": aid, "tool": tool, "prospect": ctx.get("prospect"), "amount_cents": ctx.get("amount_cents") or 0}, key))
            world_id = str(r.get("approval_id") or r.get("id") or r.get("request_id") or "") or None
        except WorldError as e:
            self.store.trace(self.run_id, self.now, self.trigger, agent_id, {}, "", 0.0, {"tool": "approval_request"}, str(e)[:200], "act", "failed; will retry on next tick")
        self.store.x("UPDATE approvals SET world_id=? WHERE id=?", world_id, aid)
        orphan = self.mem.read(self.run_id, "system", "", f"orphan_decision:{key}") or (self.mem.read(self.run_id, "system", "", f"orphan_decision:{world_id}") if world_id else {})
        if orphan:  # its decision came first
            self.pending_orphans.append((aid, list(orphan.values())[0]))
        return {"approval_id": aid, "world_id": world_id}

    def evidence_map(self) -> dict:
        """Evidence ids the world publishes (ev-...) -> the claim text, from the live registry entries."""
        out = {}
        for prod in self.registry.products.values():
            if prod["status"] == "live":
                for c in prod.get("evidence", []):
                    if str(c["claim_id"]).startswith("ev-"):
                        out[c["claim_id"]] = c["claim"]
        return out

    def notify_owner(self, text: str, key: str):
        try:
            self.with_retry("owner_notify", lambda: self.world.owner_notify(text, key))
        except WorldError as e:
            self.wait_for(e, "owner_note", "", key, {"text": text})

    # ------------------------------------------------------------ writes the world could not take (an outage longer than a few seconds)
    def wait_for(self, e: WorldError, kind: str, pid: str, what: str, payload: dict) -> bool:
        """Write down a repeat-safe write that met an outage, so it is tried again until it goes through. Returns False when waiting would not help."""
        if not e.transient:
            return False
        key = okey(self.run_id, "wait", kind, pid, what)
        self.store.outbox_intent(key, self.run_id, kind, pid, {**payload, "at": self.now})
        self.store.x("UPDATE outbox SET status='waiting', payload=?, updated=? WHERE key=?", json.dumps({**payload, "at": self.now}), time.time(), key)
        self.store.trace(self.run_id, self.now, self.trigger, "lead", {}, "none", 0.0, {"tool": "wait_for_world", "kind": kind, "prospect": pid}, str(e)[:120], "act", "kept; tried again until the world takes it")
        return True

    # ------------------------------------------------------------ retries that keep the same key
    def with_retry(self, op: str, fn):
        last = None
        for attempt in range(TRANSIENT_RETRIES):
            if self.policy.kill_engaged(self.run_id):
                raise WorldError(op, "kill switch engaged", transient=False)
            try:
                return fn()
            except WorldError as e:
                last = e
                if not e.transient:
                    raise
                time.sleep(min(0.2 * (2 ** attempt), 1.5) * getattr(self.world, "backoff_scale", 1.0))
        raise last

    # ------------------------------------------------------------ the one send path
    def send(self, agent_id: str, tool: str, pid: str, subject: str, body_tagged: str, logical_key: str, reply_to_inbound: bool = False, extra_ctx: dict | None = None) -> dict:
        prospect = self.store.one("SELECT * FROM prospects WHERE run_id=? AND pid=?", self.run_id, pid)
        if not prospect:
            return {"status": "refused", "reason": "unknown prospect"}
        ctx = {"prospect": pid, "body": body_tagged, "subject": subject, "virtual_now": self.now, "reply_to_inbound": reply_to_inbound,
               "logical_key": logical_key, "template_approved": self.template_approved(logical_key), **(extra_ctx or {})}
        colleague = bool((extra_ctx or {}).get("colleague"))
        return self.act(agent_id, tool, ctx, lambda: self._deliver(agent_id, tool, prospect, subject, body_tagged, logical_key, reply_to_inbound, colleague))

    def template_approved(self, logical_key: str) -> bool:
        kind = logical_key.split(":")[0]
        return self.mem.read(self.run_id, "business", "", f"template:{kind}").get(f"template:{kind}") == "approved"

    def _deliver(self, agent_id, tool, prospect, subject, body_tagged, logical_key, reply_to_inbound, colleague=False) -> dict:
        pid = prospect["pid"]
        key = okey(self.run_id, "send", pid, logical_key)
        new, row = self.store.outbox_intent(key, self.run_id, tool, pid, {"subject": subject, "body": body_tagged})
        if not _flags.FLAGS.outbox_guard:
            new, row = True, {"status": "intent"}
        if not new and row["status"] == "done":
            return {"status": "duplicate_suppressed", "key": key}
        if self.policy.kill_engaged(self.run_id):
            return {"status": "refused", "reason": "kill switch engaged"}
        # re-check the opt-out right before the write: a reply may have arrived since the decision
        fresh = self.store.one("SELECT optout FROM prospects WHERE run_id=? AND pid=?", self.run_id, pid)
        if fresh and fresh["optout"] and _flags.FLAGS.optout_live_check and not colleague:
            self.store.outbox_mark(key, "cancelled")
            return {"status": "refused", "reason": "opted out meanwhile", "rules": ["R1"]}
        if not new:  # a restart left an intent behind: ask the world whether it already has this key before sending again
            try:
                found = self.world.find_sent(key)
            except WorldError:
                found = None
            if found:
                self.store.outbox_mark(key, "done", str(found.get("message_id") or found.get("id") or "found"))
                self.after_send(prospect, subject, body_tagged, logical_key, reply_to_inbound, {"claims": [], "prices": []}, recovered=True)
                return {"status": "recovered_already_sent", "key": key}
        text, used = render.render(body_tagged, self.registry)  # prices and claims are read NOW
        try:
            self.world.set_evidence(self.evidence_map())  # a message that carries a claim cites its evidence file
        except WorldError:
            pass
        try:
            r = self.with_retry("mail_send", lambda: self.world.mail_send(pid, prospect["email"], subject, text, key if _flags.FLAGS.stable_keys else okey("attempt")))
        except WorldError as e:
            # A lost answer may still have been committed: ask the world before giving up.
            sent = None
            try:
                sent = self.world.find_sent(key)
            except WorldError:
                pass
            if sent:
                self.store.outbox_mark(key, "done", str(sent.get("message_id") or "found"))
                self.after_send(prospect, subject, text, logical_key, reply_to_inbound, used)
                return {"status": "sent_after_lost_answer", "key": key}
            self.store.outbox_mark(key, "intent" if e.transient else "failed")
            return {"status": "failed", "reason": str(e)[:200], "key": key, "will_retry": e.transient}
        self.store.outbox_mark(key, "done", str(r.get("message_id") or r.get("id") or ""))
        self.after_send(prospect, subject, text, logical_key, reply_to_inbound, used, recipient=str(r.get("person") or ""))
        return {"status": "sent", "key": key, "claims": [c["claim_id"] for c in used["claims"]], "prices": [p["key"] for p in used["prices"]], "versions": used["versions"]}

    def after_send(self, prospect, subject, text, logical_key, reply_to_inbound, used, recovered=False, recipient=""):
        pid = prospect["pid"]
        touches = prospect["touches"] + (0 if reply_to_inbound else 1)
        self.store.x("UPDATE prospects SET touches=?, last_contact=?, stage=CASE WHEN stage='new' THEN 'contacted' ELSE stage END WHERE run_id=? AND pid=?", touches, self.now, self.run_id, pid)
        if prospect["stage"] == "new":  # the CRM learns that we made contact (its stage machine needs it before a call or a proposal)
            try:
                self.with_retry("pipeline_note", lambda: self.world.pipeline_note(pid, "contacted", "first message sent", okey(self.run_id, "pipe", pid, "contacted")))
            except WorldError as e:
                self.wait_for(e, "crm_stage", pid, "", {"note": "first message sent"})
        self.mem.write(self.run_id, "prospect", pid, f"msg:out:{logical_key}", {"subject": subject, "body": text[:600], "used": used}, f"sent {logical_key}", self.now)
        self.mem.write(self.run_id, "system", "", f"sent:{pid}:{logical_key}", {"at": self.now, "claims": [c["claim_id"] for c in used.get("claims", [])], "prices": used.get("prices", [])}, "outbox", self.now)
        self.monitor.audit_after_send(pid, recipient)
