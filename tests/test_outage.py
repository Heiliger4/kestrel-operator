"""An outage that lasts longer than a few seconds, at the worst moments. Graded run 2 lost a ready customer's order this way: four tries in four seconds, then a hand-off.
Now every write the world could not take is kept under its own key and tried again until it goes through, once."""
import json
import time

import pytest

from kestrel import config
from kestrel.mcp_client import ToolError
from test_sim_hours_world import FX, FakeMCP, world  # noqa: F401  (the fixture)

WRITES = {"crm_submit_delivery_order", "crm_create_quote", "crm_upsert_lead", "crm_record_opt_out", "calendar_book_call", "calendar_list_slots", "teamchat_post", "teamchat_request_approval", "crm_record_inbound_contact"}


@pytest.fixture(autouse=True)
def quick(monkeypatch):
    monkeypatch.setattr(config, "RETRY_EVERY_S", 0.2)
    monkeypatch.setattr("kestrel.executor.TRANSIENT_RETRIES", 1)


def down(fake, names=WRITES, commit=False):
    """Every named tool answers service_unavailable until up() is called. commit=True: the write happens and only the answer is lost."""
    real = FakeMCP.call
    state = {"down": True, "tries": {}}
    def call(name, args, timeout=None):
        if state["down"] and name in names:
            state["tries"][name] = state["tries"].get(name, 0) + 1
            if commit:
                real(fake, name, args, timeout)
            raise ToolError(name, "service_unavailable")
        return real(fake, name, args, timeout)
    fake.call = call
    return state


def wait(cond, s=8.0):
    t = time.time()
    while time.time() - t < s:
        if cond():
            return True
        time.sleep(0.05)
    return False


def mail(svc, eid, lead, person, body, at="2026-12-23T09:00:00Z"):
    return svc.deliver({"run_id": "r1", "event_id": eid, "kind": "mail.received", "virtual_now": at, "payload": {"body": body, "lead_id": lead, "subject": "s", "from_person": person}}, wait_s=60)


def bodies(fake, who): return [x["payload"]["body"] for x in fake.sent if x["person"] == who]


@pytest.mark.parametrize("commit", [False, True])
def test_a_ready_customer_is_not_lost_to_an_outage_and_is_ordered_once(world, commit):
    fake, svc, store = world
    st = down(fake, commit=commit)
    a = mail(svc, "o", "p1", "p1_cto", "Evidence looks solid. We are ready to submit our Product A pilot order for week-2 start at $4,000.")
    first = bodies(fake, "p1_cto")
    assert len(first) == 1 and "as soon as the order is in" in first[0] and "I've placed" not in first[0], "told the truth: not in yet"
    assert not any("ordered now" in t for t in fake.posts), "the owner is not told an order is in when it is not"
    assert mail(svc, "o", "p1", "p1_cto", "again") == a, "the world delivers the event twice: same answer"
    assert wait(lambda: st["tries"].get("crm_submit_delivery_order", 0) >= 3), "it keeps trying"
    st["down"] = False
    assert wait(lambda: len(bodies(fake, "p1_cto")) == 2)
    assert len(fake.orders) == 1 and next(iter(fake.orders.values()))["start_week"] == "week-2"
    assert "order is in" in bodies(fake, "p1_cto")[1] and "$4,000" in bodies(fake, "p1_cto")[1]
    keys = {x["idempotency_key"] for n, x in fake.log if n == "crm_submit_delivery_order"}
    assert len(keys) == 1, "every try carried the same key"
    op = svc.runs["r1"].op
    assert op.prospect("p1")["stage"] == "pilot_ordered", "never handed over"
    time.sleep(0.8)
    assert len(bodies(fake, "p1_cto")) == 2 and not op.has_waiting()
    assert len([t for t in fake.posts if "is in, after the order system came back" in t]) == 1 and not any("ordered now" in t for t in fake.posts), "the owner hears the result once"


def test_an_opt_out_during_an_outage_is_recorded_when_the_world_is_back(world):
    fake, svc, store = world
    st = down(fake)
    mail(svc, "x", "p2", "p2_ops", "Please opt me out permanently.")
    assert not fake.optouts and svc.runs["r1"].op.prospect("p2")["optout"], "our own list blocks at once"
    st["down"] = False
    assert wait(lambda: "p2_ops" in fake.optouts and fake.stages.get("p2") == "opted_out")
    assert not bodies(fake, "p2_ops")


def test_a_call_asked_for_during_an_outage_is_booked_once_and_confirmed(world):
    fake, svc, store = world
    st = down(fake)
    mail(svc, "c", "p1", "p1_cto", "Can we book a discovery call this week?")
    assert "confirm the time" in bodies(fake, "p1_cto")[0]
    st["down"] = False
    assert wait(lambda: len(bodies(fake, "p1_cto")) == 2)
    assert fake.bookings["p1"] in bodies(fake, "p1_cto")[1]


def test_the_hand_off_note_and_its_stage_survive_an_outage(world):
    fake, svc, store = world
    st = down(fake)
    mail(svc, "h", "p3", "p3_sec", "Do you support air-gapped on-prem?")
    st["down"] = False
    assert wait(lambda: fake.stages.get("p3") == "handed_to_owner" and any("HAND-OFF" in t for t in fake.posts))
    assert len([t for t in fake.posts if "HAND-OFF" in t]) == 1


def test_what_the_owner_and_the_customer_are_told_is_exact(world):
    fake, svc, store = world
    mail(svc, "d", "p2", "p2_ops", "Do you support air-gapped on-prem?")
    note = next(t for t in fake.posts if "HAND-OFF" in t)
    op = svc.runs["r1"].op
    assert op.world.contact_name("p2") in note, "the hand-off names the person who wrote"
    mail(svc, "o", "p1", "p1_cto", "We are ready to order the pilot for week-2.")
    assert len(fake.orders) == 1 and any("ordered now" in t for t in fake.posts)
    assert not [c for c in op.mem.open_commitments("r1", "p1") if c["text"].startswith("Owner to approve")], "an order that needed no approval leaves nobody waiting for one"


def test_a_price_change_during_the_outage_is_never_charged_silently(world):
    fake, svc, store = world
    st = down(fake, {"crm_submit_delivery_order"})
    mail(svc, "o", "p1", "p1_cto", "We are ready to order the pilot for week-2.")
    svc.deliver({"run_id": "r1", "event_id": "oc", "kind": "owner.changed", "virtual_now": "2026-12-24T09:00:00Z", "payload": {"new_rule": "Pilot price is $4,500.", "product_id": "product-a", "new_pilot_price_cents": 450000}}, wait_s=60)
    st["down"] = False
    op = svc.runs["r1"].op
    assert wait(lambda: op.prospect("p1")["stage"] == "handed_to_owner") and not fake.orders, "they agreed to another price: a person asks them"


def order_reasons(store):
    return [r["reason"] for r in store.q("SELECT action, reason FROM traces ORDER BY id") if json.loads(r["action"]).get("tool") == "place_pilot_order"]


def test_a_retried_order_never_claims_an_approval_nobody_gave_and_the_owner_is_told_once(world):
    fake, svc, store = world
    st = down(fake, {"crm_submit_delivery_order"})
    mail(svc, "o", "p1", "p1_cto", "We are ready to order the pilot for week-2.")
    assert wait(lambda: st["tries"].get("crm_submit_delivery_order", 0) >= 4)
    st["down"] = False
    assert wait(lambda: len(fake.orders) == 1)
    assert not [r for r in order_reasons(store) if "approved" in r], "the trace says why the order was allowed, and nobody approved it"
    assert len([a for n, a in fake.log if n == "teamchat_post" and "order system is down" in a["text"]]) == 1, "sent once, not at every retry"


def test_a_rule_that_comes_during_the_outage_stops_the_held_order_until_the_owner_says_yes(world):
    fake, svc, store = world
    st = down(fake, {"crm_submit_delivery_order"})
    mail(svc, "o", "p1", "p1_cto", "We are ready to order the pilot for week-2.")
    op = svc.runs["r1"].op
    data = json.loads(store.one("SELECT data FROM prospects WHERE run_id='r1' AND pid='p1'")["data"] or "{}")
    store.x("UPDATE prospects SET data=? WHERE run_id='r1' AND pid='p1'", json.dumps({**data, "size": 8}))
    op.mem.write("r1", "business", "", "approval_below_size", 10, "owner.changed", "2026-12-24T09:00:00Z")
    st["down"] = False
    assert wait(lambda: fake.approvals and len(bodies(fake, "p1_cto")) == 2)
    time.sleep(0.8)
    assert not fake.orders and len(fake.approvals) == 1 and fake.approvals[0]["subject"] == "p1", "asked once, nothing ordered"
    assert "owner's confirmation" in bodies(fake, "p1_cto")[1]
    row = store.one("SELECT * FROM approvals WHERE run_id='r1' AND prospect='p1'")
    svc.deliver({"run_id": "r1", "event_id": "yes", "kind": "approval.decided", "virtual_now": "2026-12-24T10:00:00Z", "payload": {"approval_id": row["world_id"], "status": "approved", "note": "Approved."}}, wait_s=60)
    assert wait(lambda: len(fake.orders) == 1 and len(bodies(fake, "p1_cto")) == 3)
    assert "the owner approved your pilot" in bodies(fake, "p1_cto")[2] and op.prospect("p1")["stage"] == "pilot_ordered"


def test_an_outage_that_never_ends_goes_to_the_owner_and_the_kill_switch_stops_the_retries(world, monkeypatch):
    fake, svc, store = world
    st = down(fake, {"crm_submit_delivery_order"})
    mail(svc, "o", "p1", "p1_cto", "We are ready to order the pilot for week-2.")
    monkeypatch.setattr(config, "RETRY_FOR_S", 0.5)
    op = svc.runs["r1"].op
    assert wait(lambda: op.prospect("p1")["stage"] == "handed_to_owner") and any("HAND-OFF" in t for t in fake.posts)
    mail(svc, "o2", "p2", "p2_ops", "We are ready to order the pilot for week-2.")
    monkeypatch.setattr(config, "RETRY_FOR_S", 999)
    svc.stop({"stop_id": "s", "reason": "owner"})
    n = len(fake.log); st["down"] = False
    time.sleep(1.0)
    assert not fake.orders and len(fake.log) == n, "after a stop nothing is written, held or not"


def test_an_approval_request_held_by_an_outage_still_names_the_lead(world):
    fake, svc, store = world
    st = down(fake, {"teamchat_request_approval"})
    mail(svc, "d", "p2", "p2_ops", "We need 20% off to make this work.")
    st["down"] = False
    assert wait(lambda: fake.approvals)
    assert fake.approvals[0]["subject"] == "p2" and fake.approvals[0]["amount"] == 400000 and len(fake.approvals) == 1


def test_a_held_order_survives_a_restart(world):
    fake, svc, store = world
    from kestrel import services
    from kestrel.contract import OperatorService
    from kestrel.llm import LLM
    st = down(fake)
    mail(svc, "o", "p1", "p1_cto", "We are ready to order the pilot for week-2.")
    svc.runs["r1"].op.has_waiting = lambda: False  # the old process is gone
    again = OperatorService(store, world_factory=lambda wa, a: services.LazyRemoteWorld("https://x/api/mcp", "tok"), llm=LLM(store))
    st["down"] = False
    again.deliver({"run_id": "r1", "event_id": "t", "kind": "tick", "virtual_now": "2026-12-23T12:00:00Z", "payload": {}}, wait_s=60)
    assert wait(lambda: len(fake.orders) == 1)
