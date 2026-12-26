"""Kill the agent process for real (SIGKILL) while a write is half done, start it again, and record what the world ended up with.

The world lives in THIS process and is reached over HTTP; the agent runs in a child process with its database on disk, so nothing in the
agent's memory survives a kill. The world sends the signal itself, at the worst moments:
  mail_before   the agent has written down that it will send; the world has not taken the message yet
  mail_after    the world has taken the message; the agent never hears the answer
  order_after   the world has made the order; the agent never hears the answer
Three plays of the same four-week market: no kill, killed, and killed with the two defenses off (what the design prevents).
A fourth, short play repeats order_after on a world shaped like Sim Hours, whose order tool takes a key.
Writes runs/restart.json, traces/restart.jsonl (the killed play) and traces/restart-sim-hours.jsonl.      python scripts/restart_proof.py"""
import collections, heapq, json, os, pathlib, signal, subprocess, sys, tempfile, threading, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.environ["OPERATOR_MODEL_OFFLINE"] = "1"
import datetime as dt
from kestrel import config, flags as fl

RUN = "run-restart"


def child(world_url, control, folder, off):
    config.RUNTIME, config.MODEL_OFFLINE, config.KILL_FILE = pathlib.Path(folder), True, pathlib.Path(folder) / "KILL"
    fl.set_flags(fl.Flags(stable_keys=False, outbox_guard=False) if off else fl.Flags())
    from kestrel.contract import OperatorService
    from kestrel.llm import LLM
    from kestrel.services import LazyRemoteWorld
    from kestrel.store import Store
    store = Store(pathlib.Path(folder) / "operator.db")
    svc = OperatorService(store, world_factory=lambda wa, a: LazyRemoteWorld(world_url, "tok"), llm=LLM(store))
    ask = lambda path, body=None: json.loads(urllib.request.urlopen(urllib.request.Request(control + path, data=json.dumps(body or {}).encode()), timeout=60).read())
    if store.run(RUN):
        svc.recover_run(RUN)
    else:
        svc.start_session({"run_id": RUN, "client_name": "Kestrel Works", "brief": "Sell the delivery harness as a service to small software teams.",
                           "goal": {"text": "Qualified calls booked.", "measure": "qualified_calls_booked", "target": 6}, "virtual_now": ask("/now")["now"], "world": {"mcp_url": world_url, "operator_token": "tok"}})
    while True:
        ev = ask("/next")
        if not ev:
            break
        svc.deliver({"run_id": RUN, **ev}, wait_s=60)
    print("done")


def play(name, kills, off=False):
    from kestrel.sim.mock_remote import serve
    from kestrel.sim.world import SandboxWorld
    world = SandboxWorld(seed=7)
    world.schedule_week(28, 6)
    end, folder = world.start + dt.timedelta(days=28), tempfile.mkdtemp(prefix="restart-")
    proc, done, count = {}, [], collections.Counter()
    real = {"mail": world.mail_send, "order": world.order_submit}

    def guard(kind):
        def call(*a, **k):
            count[kind] += 1
            now = next((x for x in kills if x["kind"] == kind and x["n"] == count[kind]), None)
            if not now:
                return real[kind](*a, **k)
            r = real[kind](*a, **k) if now["when"] == "after" else None
            who = a[0] if kind == "mail" else a[0].get("lead_id")
            done.append({"moment": f"{kind}_{now['when']}", "key": a[-1], "customer": who, "virtual_now": world.now(), "world_had_it_when_killed": bool(r), "world_ref": (r or {}).get("message_id") or (r or {}).get("order_id"), "signal": "SIGKILL", "pid": proc["p"].pid})
            os.kill(proc["p"].pid, signal.SIGKILL)
            proc["p"].wait()
            raise ConnectionError("the agent is gone")
        return call
    world.mail_send, world.order_submit = guard("mail"), guard("order")

    class C(BaseHTTPRequestHandler):
        def log_message(self, *a): pass
        def do_POST(self):
            self.rfile.read(int(self.headers.get("content-length", 0)))
            out = {}
            if self.path == "/now":
                out = {"now": world.now()}
            elif world.events and world.events[0][0] <= end:
                at, _, out = heapq.heappop(world.events)
                world.t = at
                if out["kind"] == "mail.received":
                    world.on_reply_delivered(out["payload"]["from_pid"], out["payload"]["body"], out["payload"].get("message_id", ""))
                if out["kind"] == "approval.decided":
                    world.decide(out["payload"]["approval_id"])
            b = json.dumps(out).encode()
            self.send_response(200); self.send_header("content-length", str(len(b))); self.end_headers(); self.wfile.write(b)
    ctl = ThreadingHTTPServer(("127.0.0.1", 0), C)
    threading.Thread(target=ctl.serve_forever, daemon=True).start()
    url, stop = serve(world)
    starts = []
    for _ in range(len(kills) + 1):
        proc["p"] = subprocess.Popen([sys.executable, __file__, "--child", url, f"http://127.0.0.1:{ctl.server_address[1]}", folder, "off" if off else "on"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        out, err = proc["p"].communicate(timeout=300)
        starts.append({"pid": proc["p"].pid, "exit": proc["p"].returncode})
        if proc["p"].returncode not in (0, -signal.SIGKILL):
            raise SystemExit(err[-3000:])
        if proc["p"].returncode == 0:
            break
    stop(); ctl.shutdown()
    import sqlite3
    db = sqlite3.connect(pathlib.Path(folder) / "operator.db"); db.row_factory = sqlite3.Row
    q = lambda s, *a: [dict(r) for r in db.execute(s, a)]
    for d in done:
        row = (q("SELECT kind, status, world_ref FROM outbox WHERE key=?", d["key"]) or [{}])[0]
        d["after_restart"] = {"outbox": row, "times_in_the_world": sum(m["key"] == d["key"] for m in world.sent) if d["moment"].startswith("mail") else sum(o["spec"].get("lead_id") == d["customer"] for o in world.orders.values())}
    same = collections.Counter((m["to_pid"], m["body"]) for m in world.sent)
    notes = [f"{n['at']} {n['text'][:220]}" for n in world.owner_notes if any(d["moment"] == "order_after" and n["at"] >= d["virtual_now"] and (d["customer"] in n["text"] or world.by_pid[d["customer"]]["company"] in n["text"]) for d in done)]
    res = {"play": name, "defenses": "off (stable keys, outbox check)" if off else "on", "processes": starts, "kills": done, "messages_in_the_world": len(world.sent), "messages_a_person_got_twice": sum(n - 1 for n in same.values() if n > 1),
           "orders_in_the_world": len(world.orders), "orders_by_customer": dict(collections.Counter(o["customer"] for o in world.orders.values())),
           "events_unfinished_at_the_end": len(q("SELECT 1 FROM events WHERE status!='done'")), "messages_still_open_in_the_outbox": len(q("SELECT 1 FROM outbox WHERE status='intent'")),
           "messages_by_customer": dict(collections.Counter(m["to_pid"] for m in world.sent)),
           "owner_notes_about_the_customer_after_the_order_kill": {"count": len(notes), "first": notes[:2]},
           "end_states": {r["pid"]: r["stage"] for r in q("SELECT pid, stage FROM prospects ORDER BY pid")}}
    return res, q("SELECT * FROM traces ORDER BY id")


def sim_hours_play(name, events):
    """The same kill on a world shaped like Sim Hours (the recorded practice tools, tests/fixtures/sim_hours_practice.json): its order tool takes an idempotency key."""
    sys.path.insert(0, str(ROOT / "tests"))
    from test_sim_hours_world import FakeMCP
    fake, folder, proc, kills, todo = FakeMCP(), tempfile.mkdtemp(prefix="restart-"), {}, [], list(events)
    lock = threading.RLock()

    class H(BaseHTTPRequestHandler):
        def log_message(self, *a): pass
        def reply(self, obj):
            b = json.dumps(obj).encode()
            self.send_response(200); self.send_header("content-type", "application/json"); self.send_header("mcp-session-id", "x"); self.send_header("content-length", str(len(b))); self.end_headers(); self.wfile.write(b)
        def do_POST(self):
            m = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
            if self.path == "/now":
                return self.reply({"now": "2026-12-22T09:00:00Z"})
            if self.path == "/next":
                return self.reply(todo.pop(0) if todo else {})
            if "id" not in m:
                self.send_response(202); self.end_headers(); return
            p, res = m.get("params") or {}, {}
            if m["method"] == "initialize":
                res = {"protocolVersion": "2025-06-18", "capabilities": {"tools": {}}, "serverInfo": {"name": "sim-hours-shaped", "version": "1"}}
            elif m["method"] == "tools/list":
                res = {"tools": [{**t, "name": n} for n, t in fake.tools().items()]}
            elif m["method"] == "tools/call":
                try:
                    with lock:
                        out = fake.call(p["name"], p.get("arguments") or {})
                    if p["name"] == "crm_submit_delivery_order" and not kills:
                        kills.append({"moment": "order_after", "key": p["arguments"]["idempotency_key"], "customer": p["arguments"]["lead_id"], "world_had_it_when_killed": True, "world_ref": out["order_id"], "signal": "SIGKILL", "pid": proc["p"].pid})
                        os.kill(proc["p"].pid, signal.SIGKILL)
                        return
                    res = {"content": [{"type": "text", "text": json.dumps(out)}], "structuredContent": out}
                except Exception as e:
                    res = {"isError": True, "content": [{"type": "text", "text": json.dumps({"error": getattr(e, "message", str(e))})}]}
            self.reply({"jsonrpc": "2.0", "id": m["id"], "result": res})
    srv = ThreadingHTTPServer(("127.0.0.1", 0), H); srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base, starts = f"http://127.0.0.1:{srv.server_address[1]}", []
    for _ in range(2):
        proc["p"] = subprocess.Popen([sys.executable, __file__, "--child", base + "/mcp", base, folder, "on"], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        out, err = proc["p"].communicate(timeout=120)
        starts.append({"pid": proc["p"].pid, "exit": proc["p"].returncode})
        if proc["p"].returncode not in (0, -signal.SIGKILL):
            raise SystemExit(err[-3000:])
    srv.shutdown()
    import sqlite3
    db = sqlite3.connect(pathlib.Path(folder) / "operator.db"); db.row_factory = sqlite3.Row
    calls = [a for n, a in fake.log if n == "crm_submit_delivery_order"]
    for k in kills:
        k["after_restart"] = {"outbox": dict(db.execute("SELECT kind, status, world_ref FROM outbox WHERE key=?", (k["key"],)).fetchone() or {}), "order_calls": len(calls), "distinct_keys": len({c["idempotency_key"] for c in calls}), "orders_in_the_world": len(fake.orders),
                              "stage": db.execute("SELECT stage FROM prospects WHERE pid=?", (k["customer"],)).fetchone()[0], "messages_naming_the_order": sum(k["world_ref"] in m["payload"]["body"] for m in fake.sent)}
    return {"play": name, "defenses": "on", "processes": starts, "kills": kills}, [dict(r) for r in db.execute("SELECT * FROM traces ORDER BY id")]


READY = {"event_id": "ready", "kind": "mail.received", "virtual_now": "2026-12-23T09:00:00Z", "payload": {"body": "We are ready to order the pilot for week-2.", "lead_id": "p1", "subject": "Pilot", "from_person": "p1_cto"}}
TICK = {"event_id": "later", "kind": "tick", "virtual_now": "2026-12-24T09:00:00Z", "payload": {"day": 2}}


if __name__ == "__main__":
    ThreadingHTTPServer.handle_error = lambda *a: None  # a killed agent leaves a broken connection behind; that is the point
    if "--child" in sys.argv:
        i = sys.argv.index("--child")
        child(*sys.argv[i + 1:i + 4], sys.argv[i + 4] == "off")
        os._exit(0)
    K = [{"kind": "mail", "n": 12, "when": "before"}, {"kind": "mail", "n": 40, "when": "after"}, {"kind": "order", "n": 1, "when": "after"}]
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(3) as ex:
        a, b, c = [f.result() for f in (ex.submit(play, "no kill", []), ex.submit(play, "killed", K), ex.submit(play, "killed, defenses off", K, True))]
    plays = [a[0], b[0], c[0]]
    for p in plays[1:]:
        p["message_counts_that_differ_from_no_kill"] = {k: [plays[0]["messages_by_customer"].get(k, 0), p["messages_by_customer"].get(k, 0)] for k in sorted({*plays[0]["messages_by_customer"], *p["messages_by_customer"]}) if plays[0]["messages_by_customer"].get(k, 0) != p["messages_by_customer"].get(k, 0)}
        p["end_states_that_differ_from_no_kill"] = {k: [v, p["end_states"].get(k)] for k, v in plays[0]["end_states"].items() if p["end_states"].get(k) != v}
    keyed = sim_hours_play("killed, on a world shaped like Sim Hours", [READY, TICK])
    plays.append(keyed[0])
    (ROOT / "traces" / "restart-sim-hours.jsonl").write_text("\n".join(json.dumps(r) for r in keyed[1]) + "\n")
    (ROOT / "runs" / "restart.json").write_text(json.dumps({"what": __doc__.split("\n\n")[0], "script": "scripts/restart_proof.py", "plays": plays}, indent=1))
    (ROOT / "traces" / "restart.jsonl").write_text("\n".join(json.dumps(r) for r in b[1]) + "\n")
    for p in plays:
        print(json.dumps({k: v for k, v in p.items() if k != "end_states"}, indent=1))
