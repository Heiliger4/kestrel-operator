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

    def __init__(self, mcp_url: str, token: str, log=None):
        self.mcp = SyncMCP(mcp_url, token)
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
                    self._w = RemoteWorld(self.mcp_url, self.token, lambda *a, **k: self.log(*a, **k) if self.log else None)
                except Exception as e:
                    raise WorldError("connect", f"world door not reachable: {type(e).__name__}: {str(e)[:120]}", transient=True) from e
            return self._w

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

    def owner_brief(self, brief_id):
        if "owner_brief" not in self.map:
            return None
        r = self._call("owner_brief", {"brief_id": brief_id})
        return r if isinstance(r, dict) else {"text": str(r)}
