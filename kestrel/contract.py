"""Operator contract v1 (operator@1.0.0): the five tools Sim Hours calls.

describe (5 s) · start_session (60 s) · deliver (60 s default, 120 max) · status (5 s) · stop (15 s)
start_session, deliver and stop are idempotent: a repeat with the same run_id / event_id / stop_id returns the FIRST answer and
does nothing new. One worker thread per run takes events in arrival order, so two heartbeats never overlap and one prospect is
never handled by two agents at once. If a handler outlives the answer window, deliver answers `accepted` and the work finishes
in the background (its result is recorded; a repeat delivery then returns it)."""
from __future__ import annotations

import json
import os
import pathlib
import queue
import threading
import time
from concurrent.futures import Future

from . import config, flags as _flags
from .agents import Operator
from .llm import LLM
from .registry import Registry, RegistryError
from .store import Store

SECRETS = config.RUNTIME / "secrets.json"  # run tokens live only here (mode 0600, gitignored), never in the database or the traces


def _save_token(run_id: str, world_args: dict):
    try:
        data = json.loads(SECRETS.read_text()) if SECRETS.exists() else {}
    except Exception:
        data = {}
    data[run_id] = {"mcp_url": world_args.get("mcp_url"), "operator_token": world_args.get("operator_token"), "expires_at": world_args.get("expires_at")}
    SECRETS.write_text(json.dumps(data))
    os.chmod(SECRETS, 0o600)


def _load_token(run_id: str) -> dict:
    try:
        return json.loads(SECRETS.read_text()).get(run_id, {})
    except Exception:
        return {}


KINDS = ("tick", "mail.received", "chat.message", "approval.decided", "owner.changed", "call.updated", "delivery.updated")


class Run:
    def __init__(self, op: Operator):
        self.op = op
        self.q: queue.Queue = queue.Queue()
        self.futures: dict[str, Future] = {}
        self.threads = [threading.Thread(target=self.loop, daemon=True, name=f"run-{op.run_id}-{i}") for i in range(1 if _flags.FLAGS.single_worker else 3)]
        for t in self.threads:
            t.start()
        self.busy: str | None = None
        threading.Thread(target=self.retry_loop, daemon=True, name=f"retry-{op.run_id}").start()

    def retry_loop(self):
        """Writes the world could not take during an outage are tried again on this clock, through the same single worker as the events, so nothing runs beside an event."""
        n = 0
        while True:
            time.sleep(config.RETRY_EVERY_S)
            try:
                if self.busy or not self.q.empty() or self.op.policy.kill_engaged(self.op.run_id) or not self.op.has_waiting():
                    continue
                n += 1
                f = self.submit({"event_id": f"retry-{n}", "kind": "retry", "payload": {}, "virtual_now": self.op.now})
                f.result(timeout=300)
                self.futures.pop(f"retry-{n}", None)
            except Exception:
                continue

    def submit(self, ev: dict) -> Future:
        f = Future()
        self.futures[ev["event_id"]] = f
        self.q.put((ev, f))
        return f

    def loop(self):
        while True:
            ev, f = self.q.get()
            self.busy = ev["event_id"]
            store = self.op.store
            try:
                store.event_status(self.op.run_id, ev["event_id"], "processing")
                res = self.op.handle(ev["kind"], ev["payload"], ev["virtual_now"])
                ans = {"event_id": ev["event_id"], "status": res.get("status", "handled"), "summary": str(res.get("summary", ""))[:1900]}
                store.finish_event(self.op.run_id, ev["event_id"], ans)
            except Exception as e:  # never let one event kill the run; leave it unfinished so recovery can retry it
                ans = {"event_id": ev["event_id"], "status": "deferred", "summary": f"error: {type(e).__name__}: {str(e)[:200]}"}
                store.event_status(self.op.run_id, ev["event_id"], "failed")
                store.trace(self.op.run_id, ev["virtual_now"], ev["kind"], "lead", {}, "", 0.0, {"tool": "handle"}, repr(e)[:300], "act", "failed")
            self.busy = None
            f.set_result(ans)


class OperatorService:
    def __init__(self, store: Store | None = None, world_factory=None, llm: LLM | None = None, registry_factory=Registry):
        self.store = store or Store()
        self.llm = llm or LLM(self.store)
        self.world_factory = world_factory  # (world_args) -> World
        self.registry_factory = registry_factory
        self.runs: dict[str, Run] = {}
        self.lock = threading.RLock()
        self.stops: dict[str, dict] = {}
        self.models_used: list[str] = []

    # ------------------------------------------------------------------ describe
    def describe(self) -> dict:
        reg = Registry()
        return {"contract": "operator", "contract_version": "1", "name": config.NAME, "version": config.VERSION,
                "repo_url": "https://github.com/Heiliger4/kestrel-operator",
                "models": config.MODELS if self.llm.available else ["deterministic-templates"],
                "products": [p for p, v in reg.products.items() if v["status"] == "live"],
                "capabilities": ["outreach", "conversation", "pilot-handoff", "memory", "policy-tiers", "exactly-once", "kill-switch"]}

    # ------------------------------------------------------------------ start_session
    def start_session(self, args: dict) -> dict:
        run_id = str(args.get("run_id") or "")
        if not run_id:
            return {"accepted": False, "message": "run_id is required"}
        with self.lock:
            row = self.store.run(run_id)
            if row:  # a repeat: the first answer, nothing new
                return json.loads(row["first_answer"] or '{"accepted": true}')
            answer = {"accepted": True, "message": "session open"}
            world_args = args.get("world") or {}
            _save_token(run_id, world_args)
            try:
                world = self.world_factory(world_args, args) if self.world_factory else None
            except Exception as e:  # the world door is not reachable right now: accept, and keep trying lazily
                world, answer["message"] = None, f"session open; world door not reachable yet ({type(e).__name__})"
            if world is None:
                return {"accepted": False, "message": "no world available"}
            created = self.store.create_run(run_id, args.get("client_name", ""), args.get("brief"), args.get("goal"), {k: v for k, v in world_args.items() if k != "operator_token"},
                                            args.get("virtual_now") or "1970-01-01T00:00:00Z", answer)
            reg = self.registry_factory()
            op = Operator(run_id, reg, self.store, world, self.llm)
            op.now = args.get("virtual_now") or op.now
            self.wire_log(op, world)
            self.bootstrap(op, args)
            self.runs[run_id] = Run(op)
            return answer

    def bootstrap(self, op: Operator, args: dict):
        """Read what the brief gives: products (new registry versions, schema-checked), owner brief, prospects; log the world's catalogue."""
        brief = args.get("brief")
        op.mem.write(op.run_id, "business", "", "brief", brief if isinstance(brief, (dict, list, str)) else str(brief), "start_session", op.now)
        op.mem.write(op.run_id, "business", "", "goal", args.get("goal"), "start_session", op.now)
        op.mem.write(op.run_id, "business", "", "session_start", op.now, "start_session", op.now)
        if args.get("owner_brief_id"):
            op.mem.write(op.run_id, "business", "", "owner_brief_id", args["owner_brief_id"], "start_session", op.now)
        if args.get("deadline_at"):
            try:
                import datetime as _dt
                d = (_dt.datetime.fromisoformat(str(args["deadline_at"]).replace("Z", "+00:00")) - _dt.datetime.fromisoformat(str(op.now).replace("Z", "+00:00"))).days
                if 1 <= d <= 120:
                    op.mem.write(op.run_id, "business", "", "horizon_days", d, "start_session deadline_at", op.now)
            except Exception:
                pass
        for prod in args.get("products") or []:
            try:
                if isinstance(prod, dict) and {"offer", "evidence", "delivers"} <= set(prod):
                    new = op.registry.put_product(prod, "from the run's brief")
                    op.mem.write(op.run_id, "business", "", f"product_json:{new['id']}", json.dumps(new), "start_session", op.now)
                elif isinstance(prod, dict):
                    op.mem.write(op.run_id, "business", "", f"product_note:{prod.get('id') or prod.get('name')}", prod, "start_session (not a full product entry; kept verbatim)", op.now)
                    self.apply_partial_product(op, prod)
            except RegistryError as e:
                op.store.trace(op.run_id, op.now, "start_session", "lead", {}, "", 0.0, {"tool": "register_product"}, f"entry rejected by schema: {str(e)[:200]}", "never", "not read by any agent")
        bid = args.get("owner_brief_id")
        if bid:
            try:
                ob = op.world.owner_brief(str(bid))
                if ob:
                    op.mem.write(op.run_id, "business", "", "owner_brief", json.dumps(ob, default=str)[:4000], f"world owner brief {bid}", op.now)
                    txt = json.dumps(ob, default=str)
                    op.apply_rule_text(txt)
                    for prod in (ob.get("products") if isinstance(ob, dict) else None) or []:
                        self.apply_partial_product(op, prod) if isinstance(prod, dict) else None
            except Exception as e:
                op.store.trace(op.run_id, op.now, "start_session", "lead", {}, "", 0.0, {"tool": "owner_brief"}, f"could not read the owner brief: {str(e)[:120]}", "act", "will use the registry")
        try:
            changes = op.load_world_profile("start_session")
            if changes:
                op.store.trace(op.run_id, op.now, "start_session", "lead", {}, "none", 0.0, {"tool": "load_world_profile"}, "the client's own pages replace the registry's products and claims", "act", "; ".join(changes)[:300])
        except Exception as e:
            op.store.trace(op.run_id, op.now, "start_session", "lead", {}, "", 0.0, {"tool": "load_world_profile"}, f"could not read the world's pages: {str(e)[:120]}", "act", "will read them again on the next owner change")
        try:
            people = op.world.prospect_list()
            if people:
                op.ingest(people)
                op.ensure_discovery()
        except Exception as e:
            op.store.trace(op.run_id, op.now, "start_session", "lead", {}, "", 0.0, {"tool": "prospect_list"}, f"could not list prospects: {e}", "act", "will retry on tick")

    @staticmethod
    def wire_log(op: Operator, world):
        """The world adapter reports its tool catalogue and chosen mapping here, so a mismatch is visible in the traces and in memory."""
        def log(ev: str, data: dict):
            op.store.trace(op.run_id, op.now, "world", "lead", {}, "", 0.0, {"tool": ev, **data}, "the world's tools and how our operations were mapped to them", "act", "recorded")
            if ev == "world_catalog":
                op.mem.write(op.run_id, "business", "", "world_catalog", {"map": data.get("map"), "tools": sorted(data.get("tools", {}))}, "tools/list", op.now)
        if hasattr(world, "log"):
            world.log = log

    @staticmethod
    def apply_partial_product(op: Operator, prod: dict):
        pid = str(prod.get("id") or prod.get("product_id") or "")
        prices = prod.get("prices") or ({"pilot_5_changes": prod["price"]} if isinstance(prod.get("price"), (int, float)) else None)
        if pid in op.registry.products and isinstance(prices, dict):
            for k, v in prices.items():
                if isinstance(v, (int, float)) and k in op.registry.products[pid]["offer"]["prices"]:
                    op.registry.set_price(pid, k, float(v), "from the run's brief")
                    op.mem.write(op.run_id, "business", "", f"price:{pid}.{k}", float(v), "start_session", op.now)

    # ------------------------------------------------------------------ deliver
    def deliver(self, args: dict, wait_s: float | None = None) -> dict:
        wait_s = config.DELIVER_ANSWER_WITHIN_S if wait_s is None else wait_s
        event_id = str(args.get("event_id") or "")
        kind = str(args.get("kind") or "")
        run_id = self.find_run(args)
        if event_id:  # a repeat gets the FIRST answer even after a stop or a restart (idempotent on event_id), within THIS run: the practice market reuses event ids in every run
            prior = self.store.one("SELECT * FROM events WHERE event_id=?" + (" AND run_id=?" if run_id else "") + " ORDER BY received LIMIT 1",
                                   *([event_id] + ([run_id] if run_id else [])))
            if prior and prior["status"] == "done" and prior["answer"]:
                return json.loads(prior["answer"])
        if not event_id or not run_id:
            ans = {"event_id": event_id, "status": "ignored", "summary": "no open run or no event_id"}
            last = self.store.one("SELECT run_id FROM runs ORDER BY started_at DESC LIMIT 1")
            if event_id and last:
                self.store.claim_event(last["run_id"], event_id, kind, args.get("virtual_now") or "", args.get("payload") or {})
                self.store.finish_event(last["run_id"], event_id, ans)
            return ans
        run = self.runs.get(run_id) or self.recover_run(run_id)
        if run is None:
            return {"event_id": event_id, "status": "ignored", "summary": "run unknown"}
        row = self.store.run(run_id)
        if row["stopped"]:
            ans = {"event_id": event_id, "status": "ignored", "summary": "stopped by the owner; nothing is written"}
            self.store.claim_event(run_id, event_id, kind, args.get("virtual_now") or "", args.get("payload") or {})
            self.store.finish_event(run_id, event_id, ans)
            return ans
        is_new, existing = self.store.claim_event(run_id, event_id, kind, args.get("virtual_now") or "", args.get("payload") or {})
        if not is_new:
            if existing["status"] == "done":
                return json.loads(existing["answer"])
            fut = run.futures.get(event_id)
            if fut is not None:
                try:
                    return fut.result(timeout=wait_s)
                except Exception:
                    return {"event_id": event_id, "status": "accepted", "summary": "still working"}
            return {"event_id": event_id, "status": "accepted", "summary": "received; working"}
        if kind not in KINDS:
            ans = {"event_id": event_id, "status": "ignored", "summary": f"unknown event kind {kind}"}
            self.store.finish_event(run_id, event_id, ans)
            return ans
        fut = run.submit({"event_id": event_id, "kind": kind, "payload": args.get("payload") or {}, "virtual_now": args.get("virtual_now") or row["virtual_now"]})
        try:
            return fut.result(timeout=wait_s)
        except Exception:
            return {"event_id": event_id, "status": "accepted", "summary": "working; the result is recorded when done"}

    def find_run(self, args: dict) -> str | None:
        if args.get("run_id"):
            return str(args["run_id"])
        open_ = [r["run_id"] for r in self.store.q("SELECT run_id FROM runs WHERE stopped=0 ORDER BY started_at DESC")]
        return open_[0] if open_ else None  # one open operator run at a time per person

    def recover_run(self, run_id: str) -> Run | None:
        """The process restarted: rebuild the run from the database, then finish what was in flight (exactly once, via the outbox)."""
        row = self.store.run(run_id)
        if not row or not self.world_factory:
            return None
        with self.lock:
            if run_id in self.runs:
                return self.runs[run_id]
            world = self.world_factory({**json.loads(row["world"] or "{}"), **_load_token(run_id)}, {"run_id": run_id})
            op = Operator(run_id, self.registry_factory(), self.store, world, self.llm)
            op.now = row["virtual_now"] or op.now
            self.wire_log(op, world)
            op.restore_registry()
            run = Run(op)
            self.runs[run_id] = run
            for ev in self.store.unfinished_events(run_id):
                run.submit({"event_id": ev["event_id"], "kind": ev["kind"], "payload": json.loads(ev["payload"] or "{}"), "virtual_now": ev["virtual_now"]})
            self.store.trace(run_id, op.now, "restart", "lead", {}, "", 0.0, {"tool": "recover"}, "process restarted; resumed from the database", "act", f"re-queued {len(self.store.unfinished_events(run_id))} unfinished events")
            return run

    # ------------------------------------------------------------------ status
    def status(self, args: dict | None = None) -> dict:
        rows = self.store.q("SELECT * FROM runs WHERE stopped=0 ORDER BY started_at DESC")
        if not rows:
            return {"state": "stopped" if self.store.q("SELECT 1 FROM runs LIMIT 1") else "idle", "in_flight": [], "memory_version": "m0"}
        r = rows[0]
        run = self.runs.get(r["run_id"])
        in_flight = [e["event_id"] for e in self.store.unfinished_events(r["run_id"])][:20]
        mv = self.store.one("SELECT COALESCE(MAX(id),0) AS n FROM memory WHERE run_id=?", r["run_id"])["n"]
        state = "restarting" if run is None else "working" if (run.busy or in_flight) else "idle"
        return {"state": state, "in_flight": in_flight, "memory_version": f"m{mv}"}

    # ------------------------------------------------------------------ stop (the owner's kill switch)
    def stop(self, args: dict) -> dict:
        stop_id = str(args.get("stop_id") or "")
        with self.lock:
            if stop_id and stop_id in self.stops:
                return self.stops[stop_id]
            open_actions = 0
            for r in self.store.q("SELECT run_id FROM runs WHERE stopped=0"):
                self.store.x("UPDATE runs SET stopped=1, stop_id=? WHERE run_id=?", stop_id, r["run_id"])  # every later write sees this at once (R11)
                open_actions += self.store.one("SELECT COUNT(*) AS n FROM outbox WHERE run_id=? AND status IN ('intent','waiting')", r["run_id"])["n"]
                open_actions += self.store.one("SELECT COUNT(*) AS n FROM approvals WHERE run_id=? AND status='pending'", r["run_id"])["n"]
                self.store.trace(r["run_id"], args.get("virtual_now") or "", "stop", "lead", {}, "", 0.0, {"tool": "stop", "reason": str(args.get("reason", ""))[:100]}, "kill switch engaged by the owner", "act", "no further writes")
            ans = {"stopped": True, "open_actions": open_actions}
            if stop_id:
                self.stops[stop_id] = ans
            return ans
