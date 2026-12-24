"""The Sim Hours adapter against a mock world door with different tool and argument names: discovery, mapping, idempotent keys, error answers."""
import datetime as dt

from kestrel.contract import OperatorService
from kestrel.llm import LLM
from kestrel.services import RemoteWorld, WorldError
from kestrel.sim.mock_remote import serve
from kestrel.sim.world import SandboxWorld
from kestrel.store import Store
import pathlib, tempfile
from helpers import settle


def test_discovery_maps_operations_to_the_worlds_own_names():
    world = SandboxWorld()
    url, stop = serve(world)
    rw = RemoteWorld(url, "tok")
    try:
        assert rw.map["mail_send"] == "email_send" and rw.map["order_submit"] == "delivery_submit_order" and rw.map["calendar_book"] == "calendar_book_slot"
        assert rw.map["approval_request"] == "approvals_request" and rw.map["prospect_list"] == "directory_list_prospects" and rw.map["order_status"] == "delivery_order_status"
        assert len(rw.prospect_list()) == 32
        r1 = rw.mail_send("p01", world.market[0]["email"], "s", "b", "k-1")
        r2 = rw.mail_send("p01", world.market[0]["email"], "s", "b", "k-1")
        assert r2.get("duplicate") and len(world.sent) == 1, "the same request id is one message"
        assert rw.find_sent("k-1")
        assert rw.calendar_free_slots(3)
    finally:
        stop()


def test_error_answer_is_a_transient_world_error():
    world = SandboxWorld()
    start = world.t
    world.faults = [{"op": "mail_send", "from": start, "to": start + dt.timedelta(days=1), "committed": False}]
    url, stop = serve(world)
    try:
        rw = RemoteWorld(url, "tok")
        try:
            rw.mail_send("p01", world.market[0]["email"], "s", "b", "k-2")
            assert False, "should have failed"
        except WorldError as e:
            assert e.transient
    finally:
        stop()


def test_a_whole_week_through_the_remote_adapter_matches_the_local_one():
    from kestrel.sim import run_week as rw_mod
    local = rw_mod.run("ev-remote-local", seed=7, quiet=True, days=14)
    world = SandboxWorld(seed=7)
    url, stop = serve(world)
    try:
        store = Store(pathlib.Path(tempfile.mkdtemp()) / "t.db")
        from kestrel.services import LazyRemoteWorld
        svc = OperatorService(store, world_factory=lambda wa, a: LazyRemoteWorld(url, "tok"), llm=LLM(store))
        world.schedule_week(14)
        svc.start_session({"run_id": "rr", "brief": "sell", "goal": {"text": "calls"}, "virtual_now": world.now(), "world": {"mcp_url": url, "operator_token": "tok"}})
        import heapq
        while world.events and world.events[0][0] <= world.start + dt.timedelta(days=14):
            at, _, ev = heapq.heappop(world.events)
            world.t = at
            if ev["kind"] == "mail.received":
                world.on_reply_delivered(ev["payload"]["from_pid"], ev["payload"]["body"], ev["payload"].get("message_id", ""))
            svc.deliver({"run_id": "rr", **ev}, wait_s=60)
            if ev["kind"] == "approval.decided":
                world.decide(ev["payload"]["approval_id"])
        assert len(world.sent) == local["messages_sent"]
        assert not world.violations
    finally:
        stop()
