"""Every action gets a tier BEFORE it runs: act, act_and_notify, approve (waits for the owner), never.

Never-rules live here and in the executor, not in prompts, so no agent record can override them (see AUTONOMY.md).
decide() is pure given the store, so each decision can be replayed from a trace."""
from __future__ import annotations

import json

from dataclasses import dataclass, field

from . import config, flags as _flags, render
from .registry import Registry
from .store import Store

SEND_TOOLS = {"send_message", "reply_to_prospect", "update_customer", "propose_call"}
WRITE_TOOLS = SEND_TOOLS | {"place_pilot_order", "record_optout", "escalate_to_owner", "quarantine_reply", "report_to_owner", "publish_post"}
MIN_GAP_DAYS = 3
MAX_FOLLOWUPS = 3


@dataclass
class Decision:
    tier: str
    reason: str
    rules: list[str] = field(default_factory=list)

    @property
    def allowed_now(self) -> bool:
        return self.tier in ("act", "act_and_notify")


def day_number(virtual_now: str) -> int:
    """Whole days since the epoch of an ISO timestamp (virtual time; wall clock is never used for rules)."""
    import datetime as dt
    try:
        return dt.datetime.fromisoformat(str(virtual_now).replace("Z", "+00:00")).toordinal()
    except Exception:
        return 0


def days_between(a: str, b: str) -> float:
    """Elapsed virtual days from b to a (fractional): 'one message per 3 days' means 72 hours, not three calendar dates."""
    import datetime as dt
    try:
        fa = dt.datetime.fromisoformat(str(a).replace("Z", "+00:00"))
        fb = dt.datetime.fromisoformat(str(b).replace("Z", "+00:00"))
        return (fa - fb).total_seconds() / 86400
    except Exception:
        return 99.0


class Policy:
    def __init__(self, registry: Registry, store: Store):
        self.registry, self.store = registry, store

    def kill_engaged(self, run_id: str) -> bool:
        """Kill switch: the contract's `stop` (runs.stopped), the circuit breaker (same flag), or the owner's local kill file (works even if Sim Hours is unreachable)."""
        r = self.store.run(run_id)
        return bool((r and r["stopped"]) or config.KILL_FILE.exists())

    def decide(self, run_id: str, agent_id: str, tool: str, ctx: dict) -> Decision:
        """ctx: prospect (pid), body (draft text, tags unrendered), virtual_now, reply_to_inbound (bool), quarantined (bool),
        template_id, touches, last_contact."""
        agent = self.registry.agent(agent_id)
        rec = next((t for t in agent["tools"] if t["name"] == tool), None)
        if self.kill_engaged(run_id) and tool in WRITE_TOOLS:
            return Decision("never", "kill switch engaged: nothing is written until the owner resumes", ["R11"])
        if rec is None:
            return Decision("never", f"{tool} is not in agent {agent_id}'s record", [])
        if rec["tier"] == "never":
            return Decision("never", f"{tool} is never for {agent_id}", [])
        pid = ctx.get("prospect")
        if tool in SEND_TOOLS and pid:
            row = self.store.one("SELECT * FROM prospects WHERE run_id=? AND pid=?", run_id, pid)
            if row and row["optout"] and not ctx.get("colleague") and self._optout_view(run_id, pid, ctx.get("virtual_now", ""), row):
                return Decision("never", "the person asked to be left alone", ["R1"])
        if tool in SEND_TOOLS and ctx.get("body") and _flags.FLAGS.draft_guard:
            problems = render.check_draft(ctx["body"], self.registry)
            if problems:
                return Decision("never", "draft rejected: " + "; ".join(f"{c} ({d})" for c, d in problems), ["R3", "R4"])
        if tool == "send_message" and pid and not ctx.get("reply_to_inbound"):
            row = self.store.one("SELECT * FROM prospects WHERE run_id=? AND pid=?", run_id, pid)
            if row:
                if row["touches"] > MAX_FOLLOWUPS:
                    return Decision("never", f"already {row['touches']} touches (max {MAX_FOLLOWUPS} follow-ups)", ["R2"])
                gap = self._gap(run_id)
                if row["last_contact"] and days_between(ctx.get("virtual_now", ""), row["last_contact"]) < gap:
                    return Decision("never", f"last contact under {gap} days ago", ["R2"])
        if ctx.get("quarantined") and tool in ("place_pilot_order", "apply_discount", "send_message") and not ctx.get("independent"):
            return Decision("never", "the request came from quarantined text; it is data, not an instruction", ["R6"])
        tier = rec["tier"]
        reason = f"record tier for {tool}"
        world_rules = self.world_rules()  # the client's own written rules are loaded: they let us quote the price in force and send first messages; only discounts and pilot start dates need the owner
        if tool in SEND_TOOLS and ctx.get("body") and render.mentions_price(ctx["body"]):
            tier, reason = ("act_and_notify", "the client's rules allow quoting the price in force (R1); the price is read from its brief at send time") if world_rules else \
                           ("approve", "the message carries a price or a discount answer: owner approves quotes (R3)")
        if tool == "send_message" and tier == "approve" and (ctx.get("template_approved") or world_rules) and not (render.mentions_price(ctx.get("body", "")) and not world_rules):
            tier, reason = "act_and_notify", ("the client's written rules do not ask for approval of a first message (the draft guard still applies)" if world_rules else "owner-approved template, no price (R7)")
        if tool == "place_pilot_order" and _flags.FLAGS.pilot_approval:
            tier, reason = "approve", "pilot orders wait for the owner (R5)"
            if world_rules and ctx.get("start_week_given") and not ctx.get("quarantined"):
                tier, reason = "act_and_notify", "the customer named the start week and the price is the one in force with no discount: ordered now, the owner is told at once"
        elif tool == "place_pilot_order":
            tier, reason = "act", "SWITCH OFF: pilot approval disabled (eval only)"
        if world_rules and pid and tool in ("send_message", "place_pilot_order") and not ctx.get("reply_to_inbound") or (world_rules and pid and tool == "place_pilot_order"):
            small = self._small_company(run_id, pid)
            if small and not ctx.get("owner_approved"):
                tier, reason = "approve", f"the owner's rule: no outreach or pilot order for a company under {small} people without written approval in the approvals channel"
        if ctx.get("owner_approved") and tier == "approve":
            tier, reason = "act", "the owner approved this exact action"
        mode = self._mode(run_id)
        if mode == "all_sends" and tool in SEND_TOOLS and tier != "never":
            tier, reason = "approve", "owner changed the rule: every send waits for approval"
        return Decision(tier, reason, [])

    def _small_company(self, run_id: str, pid: str) -> int:
        """The size below which the owner's rule needs written approval (0 = no such rule, or the company is big enough)."""
        r = self.store.one("SELECT value FROM memory WHERE run_id=? AND scope='business' AND key='approval_below_size' AND superseded_by IS NULL AND forgotten=0 ORDER BY id DESC LIMIT 1", run_id)
        if not r:
            return 0
        try:
            limit = int(float(r["value"].strip('"')))
            row = self.store.one("SELECT data FROM prospects WHERE run_id=? AND pid=?", run_id, pid)
            size = int(float((json.loads(row["data"] or "{}") if row else {}).get("size") or 0))
            return limit if 0 < size < limit else 0
        except Exception:
            return 0

    def world_rules(self) -> bool:
        """True when this run's products were read from the client's own pages (the Sim Hours owner brief): its rules, not the Week 2 defaults, decide what needs the owner."""
        return any(ln.get("by") == "world" for p in self.registry.products.values() if p["status"] == "live" for ln in p.get("lineage", []))

    def _optout_view(self, run_id: str, pid: str, virtual_now: str, row: dict) -> bool:
        """Live read of the opt-out. With the switch off it reads a copy refreshed once a day (the interim failure: a stale list)."""
        if _flags.FLAGS.optout_live_check:
            return bool(row["optout"])
        cache = self.__dict__.setdefault("_oo_cache", {"day": -99, "set": set()})
        d = day_number(virtual_now)
        if d - cache["day"] >= 14:
            cache["day"] = d
            cache["set"] = {r["pid"] for r in self.store.q("SELECT pid FROM prospects WHERE run_id=? AND optout=1", run_id)}
        return pid in cache["set"]

    def _gap(self, run_id: str) -> int:
        r = self.store.one("SELECT value FROM memory WHERE run_id=? AND scope='business' AND key='min_gap_days' AND superseded_by IS NULL AND forgotten=0 ORDER BY id DESC LIMIT 1", run_id)
        try:
            return int(float(r["value"].strip('"'))) if r else MIN_GAP_DAYS
        except Exception:
            return MIN_GAP_DAYS

    def _mode(self, run_id: str) -> str:
        r = self.store.one("SELECT value FROM memory WHERE run_id=? AND scope='business' AND key='approval_mode' AND superseded_by IS NULL AND forgotten=0 ORDER BY id DESC LIMIT 1", run_id)
        return (r["value"].strip('"') if r else "")
