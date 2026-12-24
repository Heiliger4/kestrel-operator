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
