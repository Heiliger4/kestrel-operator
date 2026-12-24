"""The relay transport: connect OUT to Sim Hours (no public URL), take items from the inbox, answer them with the five tools.

Loop (adapted from the Week 2 harness's factory/relay.py, same author): endpoint_inbox_next (long poll) -> endpoint_inbox_ack ->
handle by kind (call | health | probe) -> endpoint_reply. An item not acknowledged comes back after 30 s with the same message_id,
so a message_id already answered is answered again from memory, never handled twice. The nothing-is-signed relay needs no HMAC;
the contract's own idempotency (run_id / event_id / stop_id) is still enforced by OperatorService."""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import time
import traceback
from collections import OrderedDict

from . import config
from .contract import OperatorService
from .mcp_client import MCPClient

LOG = config.RUNTIME / "relay.jsonl"


def _log(e: dict):
    e = {"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), **e}
    with LOG.open("a") as f:
        f.write(json.dumps(e, default=str)[:20000] + "\n")


def first(d, *keys, default=None):
    for k in keys:
        if isinstance(d, dict) and d.get(k) is not None:
            return d[k]
    return default


class Relay:
    def __init__(self, svc: OperatorService, url: str = config.RELAY_URL, key: str = config.RELAY_KEY, workers: int = 3):
        self.svc, self.url, self.key, self.workers = svc, url, key, workers
        self.client = MCPClient(url, key, timeout=60, name="kestrel-operator-relay")
        self.answered: OrderedDict[str, dict] = OrderedDict()
        self.handling: set[str] = set()
        self.stop_flag = False
        self.last_ok = time.time()

    async def run(self):
        wait = 2
        while not self.stop_flag:
            try:
                await asyncio.wait_for(self.client.initialize(), timeout=30)
                tools = await asyncio.wait_for(self.client.list_tools(), timeout=30)
                _log({"event": "relay_connected", "tools": list(tools)})
                break
            except Exception as e:
                _log({"event": "relay_connect_error", "error": repr(e)[:300]})
                await asyncio.sleep(wait)
                wait = min(wait * 2, 30)
        await asyncio.gather(*(self.poll(i) for i in range(self.workers)))

    async def poll(self, n: int):
        backoff = 1
        while not self.stop_flag:
            try:
                res = await asyncio.wait_for(self.client.call("endpoint_inbox_next", {"wait_s": 20}, timeout=30), timeout=35)
                backoff = 1
                self.last_ok = time.time()
            except Exception as e:
                _log({"event": "poll_error", "worker": n, "error": repr(e)[:200]})
                if isinstance(e, asyncio.TimeoutError) or time.time() - self.last_ok > 60:
                    self.last_ok = time.time()
                    self.client = MCPClient(self.url, self.key, timeout=60, name="kestrel-operator-relay")
                    _log({"event": "relay_reconnect"})
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)
                continue
            for item in self.items(res):
                asyncio.create_task(self.take(item))

    @staticmethod
    def items(res) -> list[dict]:
        if not res:
            return []
        if isinstance(res, list):
            return [i for i in res if isinstance(i, dict)]
        if isinstance(res, dict):
            if isinstance(res.get("items"), list):
                return res["items"]
            if isinstance(res.get("item"), dict):
                return [res["item"]]
            if res.get("message_id"):
                return [res]
        return []

    async def take(self, item: dict):
        mid = str(first(item, "message_id", "id", default=""))
        kind = str(first(item, "kind", "type", default="call"))
        _log({"event": "item", "message_id": mid, "kind": kind, "tool": item.get("tool"), "deadline_ms": item.get("deadline_ms")})
        if not mid:
            return
        if mid in self.answered:
            await self.reply(mid, self.answered[mid])
            return
        if mid in self.handling:
            return
        self.handling.add(mid)
        try:
            ack = asyncio.create_task(asyncio.wait_for(self.client.call("endpoint_inbox_ack", {"message_id": mid}, timeout=15), timeout=20))
            out = await asyncio.to_thread(self.handle, kind, item)
            try:
                await ack
            except Exception as e:
                _log({"event": "ack_error", "message_id": mid, "error": repr(e)[:200]})
                if "claimed" in str(e).lower():
                    return
            self.answered[mid] = out
            while len(self.answered) > 5000:
                self.answered.popitem(last=False)
            await self.reply(mid, out)
        finally:
            self.handling.discard(mid)

    def handle(self, kind: str, item: dict) -> dict:
        try:
            if kind in ("health", "probe"):
                return {"output": self.svc.describe()}
            call = first(item, "call", "request", default=item)
            if isinstance(call, dict) and call.get("method") == "tools/call":
                call = call.get("params") or {}
            name = first(call, "tool", "name", "tool_name")
            args = first(call, "arguments", "input", "args", "params", default={}) or {}
            if isinstance(args, str):
                args = json.loads(args)
            def logged(tool, out):
                _log({"event": "output", "tool": tool, "args_keys": sorted(args)[:12], "output": out})
                return {"output": out}
            if name == "describe" or not name:
                return logged("describe", self.svc.describe())
            if name == "start_session":
                return logged("start_session", self.svc.start_session(args))
            if name == "deliver":
                wait = config.DELIVER_ANSWER_WITHIN_S
                try:
                    sent = dt.datetime.fromisoformat(str(item.get("sent_at")).replace("Z", "+00:00")).timestamp()
                    wait = max(5.0, min(wait, config.DELIVER_ANSWER_WITHIN_S - (time.time() - sent)))
                except Exception:
                    pass
                return logged("deliver", self.svc.deliver(args, wait_s=wait))
            if name == "status":
                return logged("status", self.svc.status(args))
            if name == "stop":
                return logged("stop", self.svc.stop(args))
            return {"error": {"code": "unknown_tool", "message": str(name)}}
        except Exception as e:
            _log({"event": "handle_error", "kind": kind, "error": repr(e), "tb": traceback.format_exc()[-1500:]})
            return {"error": {"code": "internal_error", "message": repr(e)[:500]}}

    async def reply(self, mid: str, out: dict) -> bool:
        args = {"message_id": mid, **out}
        for attempt in range(9):
            try:
                await asyncio.wait_for(self.client.call("endpoint_reply", args, timeout=20), timeout=25)
                _log({"event": "replied", "message_id": mid})
                return True
            except Exception as e:
                _log({"event": "reply_error", "message_id": mid, "attempt": attempt, "error": repr(e)[:200]})
                await asyncio.sleep(min(1 + attempt, 6))
        return False
