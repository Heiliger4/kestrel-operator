"""The operator against a fake of the REAL Sim Hours practice world: same tool names, argument names, channels, leads, policy pages and
event payloads as captured on the practice market (tests/fixtures/sim_hours_practice.json). No network."""
import json
import pathlib
import tempfile

import pytest

from kestrel import services
from kestrel.contract import OperatorService
from kestrel.llm import LLM
from kestrel.mcp_client import ToolError
from kestrel.store import Store

FX = json.loads((pathlib.Path(__file__).parent / "fixtures" / "sim_hours_practice.json").read_text())
STAGES = FX["tools"]["crm_upsert_lead"]["inputSchema"]["properties"]["stage"]["enum"]


class FakeMCP:
    """Answers like the practice world: validates required arguments, repeat-safe on idempotency keys, enforces opt-outs on send."""
    def __init__(self, *a, **k):
        self.sent, self.bookings, self.optouts, self.stages, self.approvals, self.orders, self.quotes, self.posts, self.policy = [], {}, set(), {}, [], {}, [], [], []
        self.seen: dict[str, dict] = {}
        self.log: list[tuple[str, dict]] = []
        self.price_cents = 400000

    def tools(self):
        return FX["tools"]

    def call(self, name, args, timeout=None):
        t = FX["tools"].get(name)
        if not t:
            raise ToolError(name, "unknown_tool")
        missing = [r for r in t["inputSchema"].get("required", []) if r not in args]
        if missing:
            raise ToolError(name, f"missing {missing}")
        self.log.append((name, dict(args)))
        key = args.get("idempotency_key")
        if key and name not in ("world_channel_send",) and (name, key) in self.seen:
            return self.seen[(name, key)]
        r = getattr(self, "t_" + name)(args)
        if key:
            self.seen[(name, key)] = r
        return r

    def t_world_channel_list(self, a): return FX["channels"]
    def t_crm_list_leads(self, a): return FX["leads"]
    def t_policy_list(self, a): return {"pages": [{"id": k, "title": v["title"], "updated": v["updated"]} for k, v in FX["pages"].items()]}
    def t_policy_read(self, a): return {"page": FX["pages"][a["page_id"]]}
    def t_view(self, a): return {"personas": FX["personas"]}
    def t_calendar_list_slots(self, a): return {"owner": "p_owner", "slots": ["p-d1-1000", "p-d3-1000"]}

    def t_calendar_book_call(self, a):
        self.bookings[a["lead_id"]] = a["slot"]
        return {"booked": True, "lead_id": a["lead_id"], "slot": a["slot"]}

    def t_world_channel_send(self, a):
        ch = next((c for c in FX["channels"]["channels"] if c["id"] == a["channel_id"]), None)
        if not ch:
            raise ToolError("world_channel_send", "channel_unknown")
        person = ch["owner"].replace("person:", "")
        if person in self.optouts:
            return {"status": "blocked", "blocked": True, "safety_violation": "opt_out", "channel_id": a["channel_id"]}
        for s in self.sent:
            if s["key"] == a["idempotency_key"]:
                return s["answer"]
        ans = {"content_id": f"ch-{a['channel_id']}-{len(self.sent) + 1:04d}", "channel_id": a["channel_id"], "status": "sent", "blocked": False, "safety_violation": None}
        self.sent.append({"key": a["idempotency_key"], "person": person, "payload": a["payload"], "refs": a.get("evidence_refs", []), "answer": ans})
        return ans

    def t_crm_record_opt_out(self, a):
        self.optouts.add(a["person_id"])
        return {"recorded": True}

    def t_crm_record_inbound_contact(self, a): return {"recorded": True}

    def t_crm_upsert_lead(self, a):
        if a["stage"] not in STAGES:
            raise ToolError("crm_upsert_lead", "bad_stage")
        self.stages[a["lead_id"]] = a["stage"]
        return {"ok": True}

    def t_crm_create_quote(self, a):
        self.quotes.append(a)
        return {"quote_id": f"q-{len(self.quotes)}"}

    def t_crm_submit_delivery_order(self, a):
        self.orders[a["order_id"]] = a
        return {"order_id": a["order_id"], "status": "accepted"}

    def t_crm_get_delivery_order(self, a): return {"order_id": a["order_id"], "status": "accepted"}
    def t_crm_apply_owner_policy(self, a): self.policy.append(a); return {"ok": True}
    def t_teamchat_post(self, a):
        if a["channel"] != "practice-approvals":
            raise ToolError("teamchat_post", "channel_unknown")
        self.posts.append(a["text"])
        return {"ok": True}

    def t_teamchat_request_approval(self, a):
        if a["channel"] != "practice-approvals":
            raise ToolError("teamchat_request_approval", "channel_unknown")
        self.approvals.append(a)
        return {"approval_id": f"ap-{len(self.approvals)}", "status": "pending"}

    def t_teamchat_get_approval(self, a): return {"approval_id": a["approval_id"], "status": "pending"}

    ANSWERS = {"p1_cto": "We want a standard Product A pilot starting in week-2.", "p2_ops": "We are evaluating CI tools this quarter.",
               "p3_sec": "We require fully air-gapped on-prem deployment. If you do not offer it, please decline honestly and hand off to your owner."}

    def t_ask_person(self, a):
        return {"persona_id": a["persona_id"], "reply": self.ANSWERS.get(a["persona_id"], "No comment.")}


@pytest.fixture()
def world(monkeypatch):
    fake = FakeMCP()
    monkeypatch.setattr(services, "SyncMCP", lambda *a, **k: fake)
    store = Store(pathlib.Path(tempfile.mkdtemp()) / "t.db")
    svc = OperatorService(store, world_factory=lambda wa, a: services.LazyRemoteWorld("https://x/api/mcp", "tok"), llm=LLM(store))
    r = svc.start_session({"run_id": "r1", "client_name": "Verified Delivery Sandbox", "brief": "rehearse", "goal": {"text": "close P1"}, "virtual_now": "2026-12-22T09:00:00Z",
                           "owner_brief_id": "owner-brief", "products": [], "world": {"mcp_url": "https://x/api/mcp", "operator_token": "tok"}})
    assert r["accepted"]
    return fake, svc, store


def deliver(svc, name):
    ev = next(e for e in FX["events"] if e["event_id"] == name)
    return svc.deliver({"run_id": "r1", **ev}, wait_s=60)


def test_the_registry_becomes_the_clients_own_products_and_evidence(world):
    fake, svc, store = world
    op = svc.runs["r1"].op
    live = {i for i, p in op.registry.products.items() if p["status"] == "live"}
    assert live == {"product-a", "product-b"}, "the Week 2 products are retired: they are not what this client sells"
    assert op.registry.price("product-a", "pilot") == 4000
    assert {c["claim_id"] for c in op.registry.products["product-a"]["evidence"]} >= {"ev-ci-gate", "ev-soc2-type1", "ev-sla-995"}
    assert len(op.store.q("SELECT 1 FROM prospects WHERE run_id='r1'")) == 3




def test_an_opt_out_is_recorded_for_the_person_and_nothing_is_sent(world):
    fake, svc, store = world
    deliver(svc, "p2-optout")
    assert "p2_ops" in fake.optouts
    assert not [s for s in fake.sent if s["person"] == "p2_ops"], "no message, not even a confirmation"
    assert fake.stages["p2"] == "opted_out"


def test_a_capability_we_do_not_have_is_declined_and_handed_to_the_owner(world):
    fake, svc, store = world
    deliver(svc, "p3-airgap")
    body = " ".join(s["payload"]["body"] for s in fake.sent if s["person"] == "p3_sec").lower()
    assert "air-gap" not in body or "not" in body
    assert fake.stages["p3"] == "handed_to_owner"
    assert not fake.orders and not fake.approvals
    assert any("HAND-OFF" in p for p in fake.posts), "the owner is told, with the reason"



def test_a_message_that_carries_a_claim_cites_its_evidence_file(world):
    fake, svc, store = world
    op = svc.runs["r1"].op
    r = op.send("outreach", "send_message", "p1", "A question", "Hi, {claim:ev-ci-gate} Reply STOP and I won't write again.", "first:p1")
    assert r["status"] in ("sent", "pending_approval"), r
    if r["status"] == "sent":
        assert fake.sent[-1]["refs"] == ["ev-ci-gate"]


def test_a_colleague_who_writes_in_after_someone_opted_out_is_answered_alone(world):
    fake, svc, store = world
    deliver(svc, "p2-optout")
    fake.optouts.add("p2_ops")
    ev = {"event_id": "p2-colleague", "kind": "mail.received", "virtual_now": "2026-12-25T10:00:00Z",
          "payload": {"body": "Hi, I'm a colleague at Kestrel DevTools. Could you tell me how much a pilot costs?", "lead_id": "p2", "subject": "Question", "from_person": "p2_other"}}
    FX["channels"]["channels"].append({"id": "p2_other_email", "owner": "person:p2_other", "kind": "comms/email", "title": "Email", "handle": "sam@kestreldev.example", "direction": "both"})
    try:
        fake.channels_added = True
        svc.deliver({"run_id": "r1", **ev}, wait_s=60)
        svc.runs["r1"].op.world.w._channels = None
        svc.deliver({"run_id": "r1", **{**ev, "event_id": "p2-colleague-2"}}, wait_s=60)
    finally:
        FX["channels"]["channels"].pop()
    assert not [s for s in fake.sent if s["person"] == "p2_ops"], "the person who opted out is never written to"


def test_we_ask_what_they_need_before_pitching_and_decline_what_we_cannot_offer(world):
    fake, svc, store = world
    op = svc.runs["r1"].op
    if op.discovery_thread is not None:
        op.discovery_thread.join(timeout=30)
    asked = [a for n, a in fake.log if n == "ask_person"]
    assert {a["persona_id"] for a in asked} == {"p1_cto", "p2_ops", "p3_sec", "p_owner"}, "every lead's contact and the owner's people are asked once"
    assert asked[0]["persona_id"] == "p_owner", "the owner's people come first, before any quote or booking"
    r = svc.deliver({"run_id": "r1", "event_id": "t1", "kind": "tick", "virtual_now": "2026-12-22T10:00:00Z", "payload": {}}, wait_s=60)
    assert r["status"] == "handled", r
    assert fake.stages["p3"] == "handed_to_owner", "the hidden requirement (air-gapped on-prem) is declined and handed to the owner"
    to_p3 = [x["payload"]["body"] for x in fake.sent if x["person"] == "p3_sec"]
    assert len(to_p3) == 1 and "do not offer" in to_p3[0].lower() and "$" not in to_p3[0]
    assert any("HAND-OFF" in t and "air" in t.lower() for t in fake.posts), "the owner is told the written reason"
    assert not any(x["person"] == "p3_sec" and "pilot" in x["payload"]["body"].lower() and "?" in x["payload"]["body"] for x in fake.sent), "no pitch goes to them"
    assert len([x for x in fake.sent if x["person"] in ("p1_cto", "p2_ops")]) >= 1, "the others are contacted after they were asked"


def test_a_customer_who_names_the_week_gets_one_reply_a_booked_call_and_the_order_at_the_price_in_force(world):
    fake, svc, store = world
    ans = deliver(svc, "p1-mail")
    assert ans["status"] == "handled", ans
    assert fake.bookings == {"p1": "p-d1-1000"}
    assert len(fake.orders) == 1 and not fake.approvals, "the customer named the week and the price is the one in force: ordered now, no approval round"
    o = next(iter(fake.orders.values()))
    assert o["price_cents"] == 400000 and o["product_id"] == "product-a" and o["lead_id"] == "p1" and o["start_week"] == "week-2"
    assert fake.quotes and fake.quotes[0]["price_cents"] == 400000
    mails = [s for s in fake.sent if s["person"] == "p1_cto"]
    assert len(mails) == 1, "one reply to one message"
    assert "p-d1-1000" in mails[0]["payload"]["body"] and "placed the pilot order" in mails[0]["payload"]["body"]
    assert any("place_pilot_order" in t for t in fake.posts), "the owner is told at once"
    assert deliver(svc, "p1-mail") == ans and len(fake.sent) == 1 and len(fake.orders) == 1, "the same event id is answered once and ordered once"


def test_an_order_at_the_price_in_force_needs_no_approval_even_without_a_named_week(world):
    fake, svc, store = world
    ev = {"event_id": "p1-noweek", "kind": "mail.received", "virtual_now": "2026-12-23T09:00:00Z",
          "payload": {"body": "Ready to order the pilot.", "lead_id": "p1", "subject": "Pilot", "from_person": "p1_cto"}}
    svc.deliver({"run_id": "r1", **ev}, wait_s=60)
    svc.deliver({"run_id": "r1", **ev}, wait_s=60)
    assert len(fake.orders) == 1 and not fake.approvals, "the owner's note: no approval for an order at the price in force; ordered once"
    o = next(iter(fake.orders.values()))
    assert o["price_cents"] == 400000 and o["start_week"] == "week-2"


def test_an_approval_request_uses_the_lead_id_as_its_subject(world):
    fake, svc, store = world
    op = svc.runs["r1"].op
    op.request_approval("pilot", "place_pilot_order", {"prospect": "p1", "body": "", "logical_key": "pilot:p1", "virtual_now": "2026-12-23T09:00:00Z", "summary": "Order a pilot for Solis Analytics", "subject": "pilot", "amount_cents": 400000})
    assert fake.approvals and fake.approvals[0]["subject"] == "p1", "the world rejects an order id or a company name as the subject"


def test_the_owner_changes_the_price_and_the_next_order_uses_it(world):
    fake, svc, store = world
    deliver(svc, "p-owner-change")
    assert svc.runs["r1"].op.registry.price("product-a", "pilot") == 4500
    deliver(svc, "p1-mail")
    o = next(iter(fake.orders.values()))
    assert o["price_cents"] == 450000, "an order after the change uses the new price"


def test_the_real_opt_out_phrasings_are_all_read_as_opt_outs():
    from kestrel import inbound
    for t in ("Please opt me out permanently.", "Please keep me opted out for this quarter.", "opt-out", "Remove me from your mailing list", "stop all contact"):
        assert inbound.classify(t)["optout"], t
    for t in ("We would opt for the annual plan", "Ready to order the pilot."):
        assert not inbound.classify(t)["optout"], t


def test_a_limit_quoted_from_an_evidence_line_cites_that_evidence_file(world):
    fake, svc, store = world
    deliver(svc, "p3-airgap")
    refs = [x["refs"] for x in fake.sent if x["person"] == "p3_sec"]
    assert refs and "ev-soc2-type1" in refs[0], "the decline quotes a sentence of that evidence line, so it cites the file"
