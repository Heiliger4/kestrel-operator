"""A mock Sim Hours world door: the sandbox world served over real MCP streamable HTTP (JSON-RPC), with tool and argument names that differ
from our semantic operations, so RemoteWorld's discovery and argument mapping are exercised end to end before the practice market exists.

    from kestrel.sim.mock_remote import serve; url, stop = serve(world)"""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from ..services import WorldError


def tool(name, desc, props, required):
    return {"name": name, "description": desc, "inputSchema": {"type": "object", "properties": {k: {"type": t} for k, t in props.items()}, "required": required}}


TOOLS = [
    tool("email_send", "Send an email to a prospect.", {"recipient": "string", "subject": "string", "text": "string", "request_id": "string", "prospect_id": "string"}, ["recipient", "subject", "text", "request_id"]),
    tool("email_sent_log", "List emails already sent, with their request ids.", {"request_id": "string"}, []),
    tool("calendar_free_slots", "Free slots in the owner's calendar.", {}, []),
    tool("calendar_book_slot", "Book a call with a prospect.", {"lead_id": "string", "start": "string", "request_id": "string"}, ["lead_id", "start", "request_id"]),
    tool("approvals_request", "Ask the owner to approve an action.", {"title": "string", "details": "object", "request_id": "string"}, ["title", "request_id"]),
    tool("approvals_status", "Check an approval request.", {"approval_id": "string"}, ["approval_id"]),
    tool("delivery_submit_order", "Place a pilot order with the delivery service (Factory contract v1 order fields).", {"spec": "object", "budget": "number", "idempotency_key": "string"}, ["spec", "budget"]),
    tool("delivery_order_status", "Status of an order.", {"order_id": "string"}, ["order_id"]),
    tool("pipeline_update_lead", "Update a lead in the pipeline record.", {"lead_id": "string", "stage": "string", "notes": "string", "request_id": "string"}, ["lead_id", "stage"]),
    tool("owner_notify", "Tell the owner something.", {"message": "string", "request_id": "string"}, ["message"]),
    tool("directory_list_prospects", "List the prospect teams in the market.", {}, []),
]


def serve(world, port: int = 0):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a): pass

        def do_POST(self):
            msg = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
            if "id" not in msg:
                self.send_response(202); self.end_headers(); return
            m, p = msg.get("method"), msg.get("params") or {}
            if m == "initialize":
                res = {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}, "serverInfo": {"name": "mock-world", "version": "1"}}
            elif m == "tools/list":
                res = {"tools": TOOLS}
            elif m == "tools/call":
                res = self.call(p.get("name"), p.get("arguments") or {})
            else:
                res = {}
            body = json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": res}).encode()
            self.send_response(200); self.send_header("content-type", "application/json"); self.send_header("mcp-session-id", "mock"); self.send_header("content-length", str(len(body))); self.end_headers(); self.wfile.write(body)

        def call(self, name, a):
            try:
                out = self.dispatch(name, a)
                return {"content": [{"type": "text", "text": json.dumps(out)}], "structuredContent": out if isinstance(out, dict) else {"items": out}}
            except WorldError as e:
                return {"isError": True, "content": [{"type": "text", "text": json.dumps({"error": e.message or "service_unavailable"})}]}

        def dispatch(self, n, a):
            w = world
            if n == "email_send":
                pid = a.get("prospect_id") or next((p["pid"] for p in w.market if p["email"] == a["recipient"]), "")
                return w.mail_send(pid, a["recipient"], a["subject"], a["text"], a["request_id"])
            if n == "email_sent_log":
                return {"messages": [{"message_id": m["message_id"], "request_id": m["key"]} for m in w.sent]}
            if n == "calendar_free_slots":
                return {"slots": [{"start": s} for s in w.calendar_free_slots(12)]}
            if n == "calendar_book_slot":
                return w.calendar_book(a["lead_id"], a["start"], a["request_id"])
            if n == "approvals_request":
                return w.approval_request(a["title"], a.get("details") or {}, a["request_id"])
            if n == "approvals_status":
                return w.approval_get(a["approval_id"])
            if n == "delivery_submit_order":
                return w.order_submit(a["spec"], a["budget"], a.get("idempotency_key", ""))
            if n == "delivery_order_status":
                return w.order_status(a["order_id"])
            if n == "pipeline_update_lead":
                return w.pipeline_note(a["lead_id"], a["stage"], a.get("notes", ""), a.get("request_id", f"{a['lead_id']}-{a['stage']}-{a.get('notes', '')[:20]}"))
            if n == "owner_notify":
                return w.owner_notify(a["message"], a.get("request_id", a["message"][:60]))
            if n == "directory_list_prospects":
                return {"prospects": w.prospect_list()}
            raise WorldError(n, "unknown_tool")

    srv = ThreadingHTTPServer(("127.0.0.1", port), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{srv.server_address[1]}/mcp", srv.shutdown
