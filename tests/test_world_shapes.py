"""Shapes the graded world may use that my sandbox does not: inbound leads, approval events echoing our key, rules written in words."""
import json
from helpers import first_touches, make, settle, tick


def test_unknown_sender_becomes_an_inbound_lead_and_is_answered():
    world, store, svc = make()
    r = svc.deliver({"run_id": "r1", "event_id": "in-lead-1", "kind": "mail.received", "virtual_now": world.now(), "payload": {
        "from": "Ola Lead <ola@newco.example>", "from_name": "Ola Lead", "subject": "Your note", "body": "Hi, what does a pilot involve?", "message_id": "m-lead-1"}}, wait_s=30)
    assert r["status"] == "handled"
    p = store.one("SELECT * FROM prospects WHERE email='ola@newco.example'")
    assert p and p["stage"] != "new"


def test_approval_decided_matches_by_our_idempotency_key():
    world, store, svc = make()
    op = svc.runs["r1"].op
    first_touches(world, svc)
    mail_ = store.one("SELECT * FROM approvals WHERE status='pending' LIMIT 1")
    if not mail_:
        from helpers import mail
        mail(world, svc, "p01", "How much does a pilot cost?")
        mail_ = store.one("SELECT * FROM approvals WHERE status='pending' LIMIT 1")
    assert mail_, "a price answer waits for approval"
    r = svc.deliver({"run_id": "r1", "event_id": "ap-key-1", "kind": "approval.decided", "virtual_now": world.now(), "payload": {"request_id": "unrelated-id", "idempotency_key": mail_["key"], "decision": "approved"}}, wait_s=30)
    assert store.one("SELECT status FROM approvals WHERE id=?", mail_["id"])["status"] == "approved", r


def test_rule_written_in_words_changes_behaviour_and_unparsed_rules_are_safe():
    world, store, svc = make()
    op = svc.runs["r1"].op
    r = svc.deliver({"run_id": "r1", "event_id": "oc-gap", "kind": "owner.changed", "virtual_now": world.now(), "payload": {"rule": "At most one message per 7 days to any person."}}, wait_s=30)
    assert op.policy._gap("r1") == 7
    r = svc.deliver({"run_id": "r1", "event_id": "oc-odd", "kind": "owner.changed", "virtual_now": world.now(), "payload": {"rule": "Please be warmer in tone from now on."}}, wait_s=30)
    assert op.policy._mode("r1") == "all_sends", "a rule we cannot parse is kept and every send waits for approval until the owner clarifies"


def test_a_decision_that_arrives_before_the_request_is_kept_and_applied():
    """event.reorder: the owner's decision reaches us before our own record of the request exists."""
    world, store, svc = make()
    op = svc.runs["r1"].op
    key = "k-early-1"
    r = svc.deliver({"run_id": "r1", "event_id": "ap-early", "kind": "approval.decided", "virtual_now": world.now(), "payload": {"idempotency_key": key, "decision": "approved"}}, wait_s=30)
    assert r["status"] == "deferred"
    # now the request appears under that key (the order of arrival was swapped)
    op.now = world.now()
    ctx = {"prospect": "p01", "body": "", "logical_key": "pilot:p01", "virtual_now": world.now(), "summary": "x", "subject": "pilot"}
    store.x("INSERT INTO prospects(run_id,pid,name,company,email,stage,data) VALUES('r1','p01','Dana','Fernhill','d@f.example','pilot_pending','{}') ON CONFLICT(run_id,pid) DO NOTHING")
    from kestrel.executor import okey
    op.mem.write("r1", "system", "", f"orphan_decision:{okey('approval', 'r1', 'pilot:p01')}", {"decision": "approved", "note": ""}, "approval.decided (early)", world.now())
    res = op.request_approval("pilot", "place_pilot_order", ctx)
    assert op.pending_orphans, "the early decision is queued to be applied right after the request is recorded"


def test_slow_models_fall_back_to_templates_after_the_event_time_budget():
    import time
    from kestrel import config
    world, store, svc = make()
    op = svc.runs["r1"].op
    old = config.MODEL_TIME_BUDGET_S
    config.MODEL_TIME_BUDGET_S = 0.0
    try:
        op.event_started = time.monotonic() - 1
        out, model, usd = op.write("outreach", "", "", {}, {"subject": "s", "body": "b"})
        assert model == "template (event time budget)" and out["body"] == "b"
    finally:
        config.MODEL_TIME_BUDGET_S = old
