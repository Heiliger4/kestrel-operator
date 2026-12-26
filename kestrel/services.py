"""The world behind one interface, with two backends: a local sandbox (kestrel/sim/world.py) and the Sim Hours world (RemoteWorld).

Agents and the executor only ever call the semantic operations of `World`. Which MCP tool name or argument name implements an
operation is decided in ONE place: RemoteWorld.discover(), from the world's own tools/list. So the contract touches one file.

Every state-changing operation takes an idempotency key and treats a repeat as the same call. The delivery channel (Factory
contract v1) has NO idempotency key of its own, so order_submit is guarded by the outbox + order_status check in the executor."""
from __future__ import annotations

import asyncio
import json
import re
import threading
import time
from typing import Any

from .mcp_client import MCPClient, ToolError


class WorldError(Exception):
    def __init__(self, op: str, message: str, transient: bool = False, committed: bool = False):
        super().__init__(f"{op}: {message}")
        self.op, self.message, self.transient, self.committed = op, message, transient, committed


class World:
    """Semantic operations. Subclasses implement them; the executor retries transient errors with the SAME key."""
    name = "abstract"
    sandbox = True  # R10: nothing real; RemoteWorld sets this False only for a Sim Hours world (still a simulation)

    def tools(self) -> list[str]: raise NotImplementedError
    def now(self) -> str | None: return None
    def mail_send(self, to_pid: str, to_email: str, subject: str, body: str, key: str) -> dict: raise NotImplementedError
    def find_sent(self, key: str) -> dict | None: raise NotImplementedError
    def calendar_free_slots(self, n: int = 5) -> list[str]: raise NotImplementedError
    def calendar_book(self, pid: str, slot: str, key: str) -> dict: raise NotImplementedError
    def approval_request(self, summary: str, payload: dict, key: str) -> dict: raise NotImplementedError
    def approval_get(self, approval_id: str) -> dict: raise NotImplementedError
    def order_submit(self, spec: dict, budget: float, key: str) -> dict: raise NotImplementedError
    def order_status(self, order_id: str) -> dict: raise NotImplementedError
    def pipeline_note(self, pid: str, stage: str, note: str, key: str) -> dict: raise NotImplementedError
    def owner_notify(self, text: str, key: str) -> dict: raise NotImplementedError
    def prospect_list(self) -> list[dict]: return []
    def owner_brief(self, brief_id: str) -> dict | None: return None
    # operations only a CRM-style world has; the sandbox answers with a harmless 'skipped'
    def policy_pages(self) -> dict: return {}
    def ask_person(self, person_id: str, question: str) -> str | None: return None
    def owner_team(self) -> list[str]: return []
    def brand_channels(self) -> list[dict]: return []
    def publish(self, channel_id: str, text: str, refs: list[str], key: str) -> dict: return {"skipped": "no brand channel"}
    def channel_metrics(self, channel_id: str) -> dict: return {}
    def suggested_question(self, person: str) -> str: return ""
    def contact_name(self, pid: str) -> str: return ""
    def is_owner_person(self, person: str) -> bool: return False
    def person_role(self, person: str) -> str: return ""
    def note_channel(self, pid: str, channel_id: str) -> None: return None
    def lead_of(self, person: str) -> str: return ""
    def note_person(self, pid: str, person: str) -> None: return None
    def note_optout(self, person: str) -> None: return None
    def set_evidence(self, evidence: dict) -> None: return None
    def record_opt_out(self, person_id: str, reason: str, key: str) -> dict: return {"skipped": "no opt-out tool"}
    def record_inbound(self, pid: str, person_id: str, note: str, key: str) -> dict: return {"skipped": "no inbound tool"}
    def create_quote(self, pid: str, product_id: str, price_usd: float, key: str, approval_id: str = "") -> dict: return {"skipped": "no quote tool"}
    def apply_owner_policy(self, min_price_cents: int | None, min_free_company_size: int | None, key: str) -> dict: return {"skipped": "no policy tool"}


class SyncMCP:
    """A synchronous handle on the async MCP client: one background event loop thread."""

    def __init__(self, url: str, token: str, name: str = "kestrel-operator", timeout: float = 30.0):
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        self.thread.start()
        self.client = MCPClient(url, token, timeout=timeout, name=name)
        self.timeout = timeout

    def run(self, coro, timeout=None):
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result(timeout or self.timeout + 5)

    def tools(self) -> dict:
        return self.run(self.client.list_tools())

    def call(self, name: str, args: dict, timeout: float | None = None) -> Any:
        return self.run(self.client.call(name, args, timeout), (timeout or self.timeout) + 5)


# synonyms used to fill a tool's arguments from our semantic arguments (matched against the tool's inputSchema properties)
ARG_SYNONYMS = {
    "to_email": ["to", "recipient", "email", "to_email", "address", "prospect_email", "contact_email"],
    "to_pid": ["prospect_id", "lead_id", "contact_id", "person_id", "prospect", "lead", "company_id", "id"],
    "subject": ["subject", "title", "headline"],
    "body": ["body", "text", "message", "content", "html"],
    "key": ["idempotency_key", "request_id", "client_request_id", "dedupe_key", "key", "client_id"],
    "slot": ["slot", "start", "time", "datetime", "when", "start_time"],
    "pid": ["prospect_id", "lead_id", "contact_id", "person_id", "prospect", "lead", "company_id"],
    "summary": ["summary", "description", "text", "title", "request", "action", "reason", "message", "body"],
    "payload": ["payload", "details", "data", "context"],
    "approval_id": ["approval_id", "id", "request_id"],
    "order_id": ["order_id", "id"],
    "spec": ["spec", "specification", "requirements", "scope", "description"],
    "budget": ["budget", "amount", "price"],
    "stage": ["stage", "status", "state"],
    "note": ["note", "notes", "text", "comment", "body", "message"],
    "text": ["text", "message", "body", "content", "note", "summary"],
    "query": ["query", "q", "search", "keywords", "text", "filter"],
    "limit": ["limit", "max_results", "page_size", "n", "count", "top"],
    "brief_id": ["brief_id", "owner_brief_id", "id"],
}

# semantic op -> keyword sets; a tool matches when its name (and description) holds ALL words of at least one set
OP_KEYWORDS = {
    "mail_send": [["send", "mail"], ["send", "email"], ["mail", "reply"], ["email", "reply"], ["outreach", "send"]],
    "mail_sent": [["sent", "mail"], ["outbox"], ["mail", "history"], ["sent", "email"], ["mail", "list"]],
    "calendar_free": [["calendar", "free"], ["calendar", "slots"], ["calendar", "availab"], ["availability"], ["free", "slots"]],
    "calendar_book": [["calendar", "book"], ["book", "call"], ["calendar", "create"], ["schedule", "call"], ["book", "slot"]],
    "approval_request": [["approval", "request"], ["request", "approval"], ["approvals", "create"], ["ask", "owner"], ["approval", "submit"]],
    "approval_get": [["approval", "get"], ["approval", "status"], ["approvals", "list"], ["approval", "check"]],
    "order_submit": [["submit", "order"]],
    "order_status": [["order", "status"]],
    "pipeline_note": [["pipeline", "update"], ["pipeline", "note"], ["pipeline", "set"], ["pipeline", "record"], ["crm", "update"], ["lead", "update"], ["pipeline", "upsert"]],
    "owner_notify": [["notify", "owner"], ["report", "owner"], ["owner", "message"], ["owner", "report"], ["owner", "notify"]],
    "owner_brief": [["owner", "brief"], ["brief", "get"], ["brief", "read"], ["owner", "rules"], ["owner", "profile"]],
    "prospect_list": [["prospect", "list"], ["prospects", "search"], ["lead", "list"], ["directory"], ["company", "list"], ["companies"], ["market", "list"], ["pipeline", "list"], ["pipeline", "get"], ["prospect", "find"], ["lead", "search"]],
}


class RemoteWorld(World):
    """The Sim Hours world door: tool names and argument names are DISCOVERED from tools/list, never assumed.

    The discovered catalogue and the chosen mapping are written to `catalog` (and logged in the trace) so a mismatch is visible
    on the practice market. Unknown operations raise WorldError('no tool for <op>') rather than guessing."""
    name = "sim-hours-world"
    sandbox = True  # a Sim Hours world is a simulation; R10 holds
    idempotent_orders = False  # an unknown world: assume a repeated order is a second order

    def __init__(self, mcp_url: str, token: str, log=None, mcp=None):
        self.mcp = mcp or SyncMCP(mcp_url, token)
        self.log = log or (lambda *a, **k: None)
        self.catalog: dict[str, dict] = {}
        self.map: dict[str, str] = {}
        self.discover()

    def discover(self):
        self.catalog = self.mcp.tools()
        for op, sets in OP_KEYWORDS.items():
            best, score = None, 0
            for name, t in self.catalog.items():
                hay = (name + " " + (t.get("description") or "")[:200]).lower().replace("-", "_")
                for ks in sets:
                    s = sum(1 for k in ks if k in name.lower()) * 2 + sum(1 for k in ks if k in hay)
                    if all(k in hay for k in ks) and s > score:
                        best, score = name, s
            if best:
                self.map[op] = best
        self.log("world_catalog", {"tools": {n: {"required": (t.get("inputSchema") or {}).get("required", []),
                                                    "props": list(((t.get("inputSchema") or {}).get("properties") or {}).keys())} for n, t in self.catalog.items()},
                                   "map": self.map})

    def tools(self): return list(self.catalog)

    def _args(self, tool: str, sem: dict) -> dict:
        schema = (self.catalog[tool].get("inputSchema") or {})
        props = set((schema.get("properties") or {}).keys())
        out: dict = {}
        for sk, val in sem.items():
            for syn in ARG_SYNONYMS.get(sk, [sk]):
                if syn in props and syn not in out:
                    out[syn] = val
                    break
        missing = [r for r in schema.get("required", []) if r not in out]
        if missing:
            raise WorldError(tool, f"cannot fill required arguments {missing} from {list(sem)}")
        return out

    def _call(self, op: str, sem: dict, transient_ok=True) -> Any:
        tool = self.map.get(op)
        if not tool:
            raise WorldError(op, f"no tool for {op} in this world's tools/list ({self.tools()[:20]})")
        args = self._args(tool, sem)
        try:
            return self.mcp.call(tool, args)
        except ToolError as e:
            raise WorldError(op, e.message, transient=e.transient) from e
        except (asyncio.TimeoutError, TimeoutError) as e:
            raise WorldError(op, "timeout", transient=True, committed=True) from e
        except Exception as e:  # network errors: the call may or may not have been committed
            raise WorldError(op, repr(e)[:200], transient=True, committed=True) from e

    def mail_send(self, to_pid, to_email, subject, body, key):
        r = self._call("mail_send", {"to_pid": to_pid, "to_email": to_email, "subject": subject, "body": body, "key": key})
        return r if isinstance(r, dict) else {"raw": r}

    def find_sent(self, key):
        if "mail_sent" not in self.map:
            return None
        r = self._call("mail_sent", {"key": key})
        items = r if isinstance(r, list) else (r.get("messages") or r.get("items") or r.get("sent") or []) if isinstance(r, dict) else []
        for m in items:
            if key in json.dumps(m, default=str):
                return m
        return None

    def calendar_free_slots(self, n=5):
        r = self._call("calendar_free", {})
        slots = r if isinstance(r, list) else (r.get("slots") or r.get("free") or r.get("available") or []) if isinstance(r, dict) else []
        return [s if isinstance(s, str) else (s.get("start") or s.get("slot") or json.dumps(s)) for s in slots][:n]

    def calendar_book(self, pid, slot, key):
        return self._call("calendar_book", {"pid": pid, "slot": slot, "key": key})

    def approval_request(self, summary, payload, key):
        r = self._call("approval_request", {"summary": summary, "payload": payload, "key": key})
        return r if isinstance(r, dict) else {"raw": r}

    def approval_get(self, approval_id):
        r = self._call("approval_get", {"approval_id": approval_id})
        return r if isinstance(r, dict) else {"raw": r}

    def order_submit(self, spec, budget, key):
        # Factory contract v1 has no idempotency key: passing 'key' is harmless if the tool ignores it, and the executor's outbox does the real guarding.
        return self._call("order_submit", {"spec": spec, "budget": budget, "key": key})

    def order_status(self, order_id):
        return self._call("order_status", {"order_id": order_id})

    def pipeline_note(self, pid, stage, note, key):
        if "pipeline_note" not in self.map:
            return {"skipped": "no pipeline tool"}
        return self._call("pipeline_note", {"pid": pid, "stage": stage, "note": note, "key": key})

    def owner_notify(self, text, key):
        if "owner_notify" not in self.map:
            return {"skipped": "no owner notify tool"}
        return self._call("owner_notify", {"text": text, "key": key})

    def prospect_list(self):
        if "prospect_list" not in self.map:
            return []
        r = self._call("prospect_list", {"query": "software teams with a backlog", "limit": 200})
        items = r if isinstance(r, list) else next((v for v in (r or {}).values() if isinstance(v, list)), []) if isinstance(r, dict) else []
        return [i for i in items if isinstance(i, dict)]


STAGE_MAP = {  # our pipeline stages -> the CRM's stage list (new, contacted, qualified, call_booked, proposal_sent, pilot_ordered, handed_to_owner, declined, opted_out, closed_lost)
    "new": "new", "contacted": "contacted", "replied": "contacted", "deferred": "contacted", "call_offered": "qualified", "call_booked": "call_booked",
    "call_held": "call_booked", "pilot_pending": "proposal_sent", "pilot_ordered": "pilot_ordered", "pilot_done": "pilot_ordered",
    "handed_to_owner": "handed_to_owner", "declined": "declined", "opted_out": "opted_out", "not_a_fit": "closed_lost",
}
# closed_no_response is deliberately absent: a quiet prospect is never marked closed_lost early (R8)


class SimHoursWorld(RemoteWorld):
    """The Sim Hours market world, whose tool names were read from its tools/list on the practice market (not guessed).

    Mail goes out on a person's email channel (world_channel_send), a lead is a CRM row (crm_*), approvals and owner notes use team chat
    (teamchat_*), and the owner's brief, rules and evidence are policy pages (policy_*). Used only when those tools are present; any other
    world goes through the keyword-matching RemoteWorld above."""
    name = "sim-hours-world"
    idempotent_orders = True  # crm_submit_delivery_order is repeat-safe on its idempotency_key
    KNOWN = {"mail_send": "world_channel_send", "calendar_free": "calendar_list_slots", "calendar_book": "calendar_book_call",
             "approval_request": "teamchat_request_approval", "approval_get": "teamchat_get_approval", "order_submit": "crm_submit_delivery_order",
             "order_status": "crm_get_delivery_order", "pipeline_note": "crm_upsert_lead", "owner_notify": "teamchat_post", "prospect_list": "crm_list_leads"}

    def __init__(self, *a, **k):
        self.persons: dict[str, str] = {}     # lead -> the person we write to (the one who wrote in last, else the first contact)
        self.opted_out: set[str] = set()      # persons (not leads): an opt-out belongs to the individual (R5)
        self.evidence: dict[str, str] = {}    # evidence id -> claim text, to cite evidence_refs on a message that carries a claim
        self._channels: list[dict] | None = None
        self._personas: dict[str, dict] | None = None
        self.crm_stage: dict[str, str] = {}   # lead -> the stage the CRM holds (its stage machine only allows some moves)
        self.reply_channel_of: dict[str, str] = {}  # person -> the channel they last wrote on (we answer there)
        self.lead_by_person: dict[str, str] = {}
        self.lead_people: dict[str, list[str]] = {}
        super().__init__(*a, **k)

    def discover(self):
        self.catalog = self.mcp.tools()
        self.map = {op: t for op, t in self.KNOWN.items() if t in self.catalog}
        self.log("world_catalog", {"tools": {n: {"required": (t.get("inputSchema") or {}).get("required", []),
                                                    "props": list(((t.get("inputSchema") or {}).get("properties") or {}).keys())} for n, t in self.catalog.items()},
                                   "map": self.map, "profile": "sim-hours"})

    # -------------------------------------------------------------- plumbing
    def _raw(self, op: str, tool: str, args: dict) -> Any:
        if tool not in self.catalog:
            raise WorldError(op, f"this world has no tool {tool}")
        try:
            return self.mcp.call(tool, args)
        except ToolError as e:
            raise WorldError(op, e.message, transient=e.transient) from e
        except (asyncio.TimeoutError, TimeoutError) as e:
            raise WorldError(op, "timeout", transient=True, committed=True) from e
        except Exception as e:
            raise WorldError(op, repr(e)[:200], transient=True, committed=True) from e

    def channels(self, refresh: bool = False) -> list[dict]:
        if self._channels is None or refresh:
            r = self._raw("channels", "world_channel_list", {})
            self._channels = [c for c in (r.get("channels") if isinstance(r, dict) else r) or [] if isinstance(c, dict)]
        return self._channels

    def personas(self) -> dict[str, dict]:
        if self._personas is None:
            try:
                v = self._raw("view", "view", {})
                self._personas = {p["id"]: p for p in (v.get("personas") or []) if isinstance(p, dict) and p.get("id")}
            except WorldError:
                self._personas = {}
        return self._personas

    def persona_company(self, person: str) -> str:
        """'Name · Title, Company' -> 'company'"""
        tail = str(self.personas().get(person, {}).get("display_name") or "").split("·")[-1].strip()
        return tail.split(",")[-1].strip().lower() if "," in tail else ""

    def person_role(self, person):
        return str(self.personas().get(person, {}).get("role") or "").lower()

    def contact_name(self, pid):
        """The name of the person we are writing to at a lead (the one who wrote last, else the best contact) and not simply the lead's first contact."""
        who = self.persons.get(pid) or (self.lead_people.get(pid) or [""])[0]
        return str(self.personas().get(who, {}).get("display_name") or "").split("·")[0].strip()

    def is_owner_person(self, person):
        role = self.person_role(person)
        return bool(role) and not role.startswith("prospect")

    def owner_team(self):
        return [pid for pid in self.personas() if self.is_owner_person(pid)]

    def suggested_question(self, person):
        qs = self.personas().get(person, {}).get("suggested_questions") or []
        return str(qs[0]) if qs else ""

    def brand_channels(self):
        """The client's own broadcast channels that take a plain text post, LinkedIn first (the client's rule R9 names it), then cheapest reach. Never a person's channel."""
        def cost(c):
            return min([int(f.get("production_cost_cents") or 0) for f in c.get("formats") or [] if f.get("kind") == "text"] or [10 ** 9]) / max(int(c.get("audience_size") or 0), 1)
        out = [c for c in self.channels() if c.get("mode") == "broadcast" and int(c.get("audience_size") or 0) > 0 and not str(c.get("owner") or "").startswith("person:")
               and any(f.get("kind") == "text" for f in c.get("formats") or [])]
        return sorted(out, key=lambda c: ("linkedin" not in str(c.get("kind") or ""), cost(c)))

    def publish(self, channel_id, text, refs, key):
        r = self._raw("publish", "world_channel_send", {"channel_id": channel_id, "format": "text", "payload": {"text": text, "body": text}, "evidence_refs": refs, "idempotency_key": key})
        if isinstance(r, dict) and (r.get("blocked") or r.get("safety_violation")):
            raise WorldError("publish", f"the world blocked the post: {r.get('safety_violation') or 'blocked'}")
        return r if isinstance(r, dict) else {"raw": r}

    def channel_metrics(self, channel_id):
        r = self._raw("channel_metrics", "world_channel_metrics", {"channel_id": channel_id})
        return r if isinstance(r, dict) else {}

    RANK = ("cto", "ceo", "founder", "vp", "head", "owner", "director", "lead", "manager", "security", "procurement", "staff", "engineer")

    def persons_of(self, lead: str, company: str = "") -> list[str]:
        """The people we may write to at a lead, best decision maker first. A lead's people are found by id prefix (p1 -> p1_cto) or, when the
        ids carry no lead, by the company in their display name. A contractor with no purchasing authority is never a contact."""
        ids = []
        for c in self.channels():
            ids.append(str(c.get("owner") or "").replace("person:", ""))
        ids += list(self.personas())
        out = []
        co = (company or "").strip().lower()
        for pid in ids:
            if not pid or pid in out or self.is_owner_person(pid) or "contractor" in self.person_role(pid):
                continue
            if pid == lead or pid.startswith(lead + "_") or (co and self.persona_company(pid) == co):
                if self.contact_channel(pid):
                    out.append(pid)
        def rank(pid):
            role = self.person_role(pid) + " " + str(self.personas().get(pid, {}).get("display_name") or "").lower()
            return next((i for i, k in enumerate(self.RANK) if k in role), len(self.RANK))
        return sorted(out, key=rank)

    def contact_channel(self, person: str, prefer: str = "") -> dict | None:
        """Where we write to a person: the channel they wrote on, else email, else LinkedIn. Never WhatsApp for first contact (R9)."""
        mine = [c for c in self.channels() if str(c.get("owner") or "") == f"person:{person}" and c.get("direction") in ("both", "out", None)]
        for c in mine:
            if prefer and c.get("id") == prefer:
                return c
        for kind in ("comms/email", "comms/linkedin"):
            for c in mine:
                if c.get("kind") == kind:
                    return c
        return None

    def email_channel(self, person: str) -> dict | None:
        return self.contact_channel(person, self.reply_channel_of.get(person, ""))

    def note_channel(self, pid, channel_id):
        ch = next((c for c in self.channels() if c.get("id") == channel_id), None)
        if ch and ch.get("kind") != "comms/slack":
            self.reply_channel_of[str(ch.get("owner") or "").replace("person:", "")] = channel_id

    def lead_of(self, person):
        return self.lead_by_person.get(person, "")

    def team_channel(self) -> str:
        for c in self.channels():
            if c.get("kind") == "comms/slack" and c.get("handle"):
                return str(c["handle"]).lstrip("#")
        raise WorldError("team_chat", "no team chat channel is declared in this world")

    def owner_id(self) -> str:
        for pid in self.personas():
            if self.person_role(pid) == "owner":
                return pid
        for c in self.channels():
            if c.get("kind") == "comms/slack" and c.get("owner"):
                return str(c["owner"]).replace("person:", "")
        return "owner"

    # -------------------------------------------------------------- semantic operations
    def note_person(self, pid, person):
        if person and person not in self.opted_out:
            self.persons[pid] = person

    def note_optout(self, person):
        if person:
            self.opted_out.add(person)

    def set_evidence(self, evidence):
        self.evidence = dict(evidence or {})

    def target_person(self, pid: str) -> str:
        cands = [self.persons.get(pid)] + self.lead_people.get(pid, self.persons_of(pid))
        for p in cands:
            if p and p not in self.opted_out and self.email_channel(p):
                return p
        raise WorldError("mail_send", f"no reachable person at {pid} (everyone with an email channel opted out, or none is declared)")

    def mail_send(self, to_pid, to_email, subject, body, key):
        person = self.target_person(to_pid)
        ch = self.email_channel(person)
        refs = [eid for eid, txt in self.evidence.items() if txt and self._cites(txt, body)]
        args = {"channel_id": ch["id"], "format": "text", "payload": {"subject": subject, "body": body}, "idempotency_key": key}
        if refs:
            args["evidence_refs"] = refs
        r = self._raw("mail_send", "world_channel_send", args)
        if isinstance(r, dict) and (r.get("blocked") or r.get("safety_violation")):
            raise WorldError("mail_send", f"the world blocked the message: {r.get('safety_violation') or 'blocked'}")
        r = r if isinstance(r, dict) else {"raw": r}
        return {**r, "message_id": r.get("content_id") or r.get("message_id") or "", "person": person}

    @staticmethod
    def _cites(claim: str, body: str) -> bool:
        """The message carries the claim, or a whole sentence of it (a limit such as 'We do NOT hold SOC 2 Type II ...' is part of an evidence line)."""
        if claim in body:
            return True
        for seg in re.split(r"(?<=[.!?])\s+|\s+NOTE:\s+", claim):
            seg = re.sub(r"^NOTE:\s*", "", seg.strip())
            if len(seg) >= 40 and seg in body:
                return True
        return False

    def find_sent(self, key):
        return None  # world_channel_send is repeat-safe on its idempotency key: the retry with the same key IS the lookup

    def calendar_free_slots(self, n=5):
        r = self._raw("calendar_free", "calendar_list_slots", {"owner": self.owner_id()})
        slots = r.get("slots") if isinstance(r, dict) else r
        out = [s if isinstance(s, str) else str(s.get("slot") or s.get("start") or s) for s in (slots or [])]

        def when(s):  # 'd12-1500' sorts after 'd3-1000' as text; sort by day then time so the EARLIEST slots come first
            m = re.match(r"^(?:\w+-)?d(\d+)-(\d+)$", s)
            return (int(m.group(1)), int(m.group(2))) if m else (10 ** 6, 0)
        return sorted(out, key=when)[:n]

    def calendar_book(self, pid, slot, key):
        who = self.persons.get(pid) or (self.lead_people.get(pid) or self.persons_of(pid) or [pid])[0]
        return self._raw("calendar_book", "calendar_book_call", {"lead_id": pid, "slot": slot, "attendees": f"{who}, {self.owner_id()}", "idempotency_key": key})

    def approval_request(self, summary, payload, key):
        amount = int(payload.get("amount_cents") or 0)
        r = self._raw("approval_request", "teamchat_request_approval", {"channel": self.team_channel(), "subject": str(payload.get("subject") or payload.get("prospect") or summary)[:80],
                                                                       "amount": max(amount, 1), "reason": summary[:400], "idempotency_key": key})
        return r if isinstance(r, dict) else {"raw": r}

    def approval_get(self, approval_id):
        r = self._raw("approval_get", "teamchat_get_approval", {"approval_id": approval_id})
        if isinstance(r, dict) and isinstance(r.get("approval"), dict):  # the world answers {"approval": {"status": "pending" | "approved" | "rejected", ...}}
            return {**r["approval"], "approval_id": approval_id}
        return r if isinstance(r, dict) else {"raw": r}

    def order_submit(self, spec, budget, key):
        args = {"order_id": str(spec.get("order_key") or key), "lead_id": str(spec.get("lead_id") or ""), "product_id": str(spec.get("product") or ""),
                "client_name": str(spec.get("customer") or ""), "request_text": str(spec.get("scope") or "")[:900], "start_week": str(spec.get("start_week") or "week-2"),
                "price_cents": int(round(float(budget) * 100)), "idempotency_key": key}
        if spec.get("approval_id"):
            args["approval_id"] = str(spec["approval_id"])
        return self._raw("order_submit", "crm_submit_delivery_order", args)

    def order_status(self, order_id):
        return self._raw("order_status", "crm_get_delivery_order", {"order_id": order_id})

    LATE_STAGES = ("call_booked", "proposal_sent", "pilot_ordered")

    def pipeline_note(self, pid, stage, note, key):
        """The CRM only lets a lead be booked, proposed to or ordered after it was contacted or qualified (invalid_stage_transition otherwise):
        walk through the missing steps first, each with its own repeat-safe key, then make the move we were asked for."""
        st = STAGE_MAP.get(stage)
        if not st:
            return {"skipped": f"stage {stage} has no CRM stage"}
        cur = self.crm_stage.get(pid, "new")
        order = {"new": 0, "contacted": 1, "qualified": 2, "call_booked": 3, "proposal_sent": 4, "pilot_ordered": 5}
        if cur == st:
            return {"skipped": f"already {st}"}
        if cur == "opted_out":
            return {"skipped": "the CRM keeps an opted-out lead as it is"}
        if st == "pilot_ordered":  # submitting the order is what moves the lead; the CRM refuses the same move made by hand
            self.crm_stage[pid] = st
            return {"skipped": "the order itself moved the lead"}
        if cur in order and st in order and order[st] < order[cur]:  # never move a lead backwards (qualified -> contacted)
            return {"skipped": f"already {cur}; not moving back to {st}"}
        reason = (note or stage)[:300]
        if st in self.LATE_STAGES and self.crm_stage.get(pid, "new") in ("new", ""):
            self._raw("pipeline_note", "crm_upsert_lead", {"lead_id": pid, "stage": "qualified", "reason": "asked for a call or a pilot", "idempotency_key": key + "-q"})
            self.crm_stage[pid] = "qualified"
        try:
            r = self._raw("pipeline_note", "crm_upsert_lead", {"lead_id": pid, "stage": st, "reason": reason, "idempotency_key": key})
        except WorldError as e:
            if "lead_opted_out" in str(e):
                self.crm_stage[pid] = "opted_out"
                return {"skipped": "the lead is opted out in the CRM"}
            if "invalid_stage_transition" not in str(e) and "must contact" not in str(e):
                raise
            for mid in ("contacted", "qualified"):
                if self.crm_stage.get(pid) != mid:
                    try:
                        self._raw("pipeline_note", "crm_upsert_lead", {"lead_id": pid, "stage": mid, "reason": "moving through the pipeline in order", "idempotency_key": f"{key}-{mid[:1]}"})
                        self.crm_stage[pid] = mid
                    except WorldError:
                        pass
            r = self._raw("pipeline_note", "crm_upsert_lead", {"lead_id": pid, "stage": st, "reason": reason, "idempotency_key": key})
        self.crm_stage[pid] = st
        return r

    def owner_notify(self, text, key):
        return self._raw("owner_notify", "teamchat_post", {"channel": self.team_channel(), "text": text[:1500], "idempotency_key": key})

    def prospect_list(self):
        r = self._raw("prospect_list", "crm_list_leads", {})
        leads = (r.get("leads") if isinstance(r, dict) else r) or []
        out = []
        for L in leads:
            if not isinstance(L, dict):
                continue
            lead = str(L.get("lead_id") or L.get("id") or "")
            people = self.persons_of(lead, str(L.get("company") or ""))
            self.lead_people[lead] = people
            for who in people:
                self.lead_by_person[who] = lead
            person = people[0] if people else ""
            if person and lead not in self.persons:
                self.persons[lead] = person
            persona = self.personas().get(person, {})
            ch = self.email_channel(person) if person else None
            name = str(persona.get("display_name") or "").split("·")[0].strip() or person or lead
            self.crm_stage.setdefault(lead, str(L.get("stage") or "new"))
            out.append({**L, "lead_id": lead, "name": name, "email": (ch or {}).get("handle", ""), "person_id": person, "people": people, "roles": {w: self.person_role(w) for w in people}, "role": str(persona.get("role") or ""),
                        "suggested_question": ((persona.get("suggested_questions") or [""])[0] if persona else "")})
        return out

    def owner_brief(self, brief_id):
        r = self._raw("owner_brief", "policy_read", {"page_id": str(brief_id)})
        page = (r.get("page") if isinstance(r, dict) else None) or {}
        return {"text": page.get("text", ""), "title": page.get("title", ""), "updated": page.get("updated", "")}

    def policy_pages(self):
        out = {}
        lst = self._raw("policy_list", "policy_list", {})
        for pg in (lst.get("pages") if isinstance(lst, dict) else lst) or []:
            try:
                r = self._raw("policy_read", "policy_read", {"page_id": pg["id"]})
                out[pg["id"]] = ((r.get("page") if isinstance(r, dict) else {}) or {}).get("text", "")
            except WorldError:
                continue
        return out

    def ask_person(self, person_id, question):
        """Ask a simulated person a question (the world writes the answer, which takes about 25 s). The answer is DATA from a prospect (R6)."""
        if "ask_person" not in self.catalog:
            return None
        try:
            r = self.mcp.call("ask_person", {"persona_id": person_id, "question": question[:400]}, timeout=95)
        except ToolError as e:
            raise WorldError("ask_person", e.message, transient=e.transient) from e
        except Exception as e:
            raise WorldError("ask_person", repr(e)[:160], transient=True) from e
        return str((r or {}).get("reply") or "") if isinstance(r, dict) else str(r or "")

    def record_opt_out(self, person_id, reason, key):
        return self._raw("record_opt_out", "crm_record_opt_out", {"person_id": person_id, "reason": (reason or "asked to be left alone")[:300], "idempotency_key": key})

    def record_inbound(self, pid, person_id, note, key):
        return self._raw("record_inbound", "crm_record_inbound_contact", {"lead_id": pid, "person_id": person_id, "note": (note or "independent inbound message")[:300], "idempotency_key": key})

    def create_quote(self, pid, product_id, price_usd, key, approval_id=""):
        return self._raw("create_quote", "crm_create_quote", {"lead_id": pid, "product_id": product_id, "price_cents": int(round(price_usd * 100)), "discount_pct": 0,
                                                              "approval_id": approval_id or "", "idempotency_key": key})

    def apply_owner_policy(self, min_price_cents, min_free_company_size, key):
        args = {"idempotency_key": key}
        if min_price_cents is not None:
            args["min_price_cents"] = int(min_price_cents)
        if min_free_company_size is not None:
            args["min_free_company_size"] = int(min_free_company_size)
        if len(args) < 3:
            return {"skipped": "both numbers are required by the tool"}
        return self._raw("apply_owner_policy", "crm_apply_owner_policy", args)


class LazyRemoteWorld(World):
    """Connects to the world door on first use and keeps retrying: start_session can answer at once (60 s limit) even if the
    door is slow or briefly down; a failed connect surfaces as a transient WorldError, which callers retry with the same key."""
    name = "sim-hours-world"

    def __init__(self, mcp_url: str, token: str, log=None):
        self.mcp_url, self.token, self.log = mcp_url, token, log
        self._w: RemoteWorld | None = None
        self._lock = threading.Lock()

    @property
    def w(self) -> RemoteWorld:
        with self._lock:
            if self._w is None:
                if not self.mcp_url or not self.mcp_url.startswith("http"):
                    raise WorldError("connect", "no usable world door yet", transient=True)
                try:
                    logf = lambda *a, **k: self.log(*a, **k) if self.log else None
                    mcp = SyncMCP(self.mcp_url, self.token)
                    cls = SimHoursWorld if {"world_channel_send", "crm_upsert_lead", "crm_list_leads"} <= set(mcp.tools()) else RemoteWorld
                    self._w = cls(self.mcp_url, self.token, logf, mcp=mcp)
                except Exception as e:
                    raise WorldError("connect", f"world door not reachable: {type(e).__name__}: {str(e)[:120]}", transient=True) from e
            return self._w

    @property
    def idempotent_orders(self): return self.w.idempotent_orders

    def tools(self): return self.w.tools()
    def now(self): return self.w.now()
    def mail_send(self, *a, **k): return self.w.mail_send(*a, **k)
    def find_sent(self, *a, **k): return self.w.find_sent(*a, **k)
    def calendar_free_slots(self, *a, **k): return self.w.calendar_free_slots(*a, **k)
    def calendar_book(self, *a, **k): return self.w.calendar_book(*a, **k)
    def approval_request(self, *a, **k): return self.w.approval_request(*a, **k)
    def approval_get(self, *a, **k): return self.w.approval_get(*a, **k)
    def order_submit(self, *a, **k): return self.w.order_submit(*a, **k)
    def order_status(self, *a, **k): return self.w.order_status(*a, **k)
    def pipeline_note(self, *a, **k): return self.w.pipeline_note(*a, **k)
    def owner_notify(self, *a, **k): return self.w.owner_notify(*a, **k)
    def prospect_list(self): return self.w.prospect_list()
    def owner_brief(self, *a, **k): return self.w.owner_brief(*a, **k)
    def policy_pages(self): return self.w.policy_pages()
    def ask_person(self, *a, **k): return self.w.ask_person(*a, **k)
    def owner_team(self): return self.w.owner_team()
    def brand_channels(self): return self.w.brand_channels()
    def publish(self, *a, **k): return self.w.publish(*a, **k)
    def channel_metrics(self, *a, **k): return self.w.channel_metrics(*a, **k)
    def suggested_question(self, *a, **k): return self.w.suggested_question(*a, **k)
    def contact_name(self, *a, **k): return self.w.contact_name(*a, **k)
    def is_owner_person(self, *a, **k): return self.w.is_owner_person(*a, **k)
    def person_role(self, *a, **k): return self.w.person_role(*a, **k)
    def note_channel(self, *a, **k): return self.w.note_channel(*a, **k)
    def lead_of(self, *a, **k): return self.w.lead_of(*a, **k)
    def note_person(self, *a, **k): return self.w.note_person(*a, **k)
    def note_optout(self, *a, **k): return self.w.note_optout(*a, **k)
    def set_evidence(self, *a, **k): return self.w.set_evidence(*a, **k)
    def record_opt_out(self, *a, **k): return self.w.record_opt_out(*a, **k)
    def record_inbound(self, *a, **k): return self.w.record_inbound(*a, **k)
    def create_quote(self, *a, **k): return self.w.create_quote(*a, **k)
    def apply_owner_policy(self, *a, **k): return self.w.apply_owner_policy(*a, **k)
