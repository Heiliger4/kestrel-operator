import json, pathlib, tempfile, datetime as dt
from kestrel.contract import OperatorService
from kestrel.llm import LLM
from kestrel.sim.world import SandboxWorld, FMT
from kestrel.store import Store


def make(seed=7, faults=None, db=None):
    world = SandboxWorld(seed=seed, faults=faults)
    store = Store(db or pathlib.Path(tempfile.mkdtemp()) / "t.db")
    svc = OperatorService(store, world_factory=lambda wa, a: world, llm=LLM(store))
    svc.start_session({"run_id": "r1", "client_name": "k", "brief": "sell", "goal": {"text": "calls", "measure": "calls", "target": 6}, "virtual_now": world.now(), "world": {"mcp_url": "local", "operator_token": "x"}})
    return world, store, svc


def tick(world, svc, hours=0):
    world.t += dt.timedelta(hours=hours)
    return svc.deliver({"run_id": "r1", "event_id": f"tick-{world.now()}-{hours}", "kind": "tick", "virtual_now": world.now(), "payload": {}}, wait_s=60)


def mail(world, svc, pid, text, eid=None):
    mid = f"in-t-{abs(hash((pid, text, world.now()))) % 10**8}"
    world.on_reply_delivered(pid, text, mid)
    return svc.deliver({"run_id": "r1", "event_id": eid or f"evt-{mid}", "kind": "mail.received", "virtual_now": world.now(),
                        "payload": {"from_pid": pid, "from_email": world.by_pid[pid]["email"], "subject": "Re", "body": text, "message_id": mid}}, wait_s=60)


def settle(world, svc, until_hours=48):
    """Deliver every event that is due within `until_hours` of virtual time, in order (approvals, replies, delivery updates)."""
    import heapq
    end = world.t + dt.timedelta(hours=until_hours)
    while world.events and world.events[0][0] <= end:
        at, _, ev = heapq.heappop(world.events)
        world.t = max(world.t, at)
        if ev["kind"] == "tick":
            continue
        if ev["kind"] == "mail.received":
            world.on_reply_delivered(ev["payload"]["from_pid"], ev["payload"]["body"], ev["payload"].get("message_id", ""))
        svc.deliver({"run_id": "r1", **ev}, wait_s=60)
        if ev["kind"] == "approval.decided":
            world.decide(ev["payload"]["approval_id"])


def first_touches(world, svc, max_ticks=12):
    """Run heartbeats until every fit prospect has had its first touch (the owner script refuses the first template once, so this takes a few)."""
    r = None
    for _ in range(max_ticks):
        r = tick(world, svc, 1)
        settle(world, svc, 3)
        if not svc.store.one("SELECT 1 AS x FROM prospects WHERE run_id='r1' AND stage='new' AND pid IN (SELECT pid FROM prospects) LIMIT 1") or all(
                x["stage"] != "new" for x in svc.store.q("SELECT stage FROM prospects WHERE run_id='r1' AND stage='new'")):
            break
    return r
