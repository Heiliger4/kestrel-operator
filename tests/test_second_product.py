"""A new product is a new registry entry, not new code: a third product runs through the same agents, guards and renderer."""
import copy
import json

from kestrel.registry import Registry
from helpers import first_touches, make, mail, tick, settle


def third_product(reg: Registry) -> dict:
    p = copy.deepcopy(reg.products["backlog-triage-report"])
    p.update({"id": "ci-flake-audit", "name": "CI flake audit"})
    p["offer"]["prices"] = {"audit": 750}
    p["delivers"]["outcome"] = "A list of the flaky tests that waste a team's CI time, ranked by cost."
    p["evidence"] = [{"claim_id": "flake-method", "claim": "The audit reads your last 100 CI runs and ranks failing-then-passing tests.", "file": "evidence/week2/README.md", "measured": "method note"}]
    p["objections"] = [{"match": ["how much", "price", "cost"], "answer": "One audit is {price:ci-flake-audit.audit}. {note:price-confirm}"}]
    return p


def test_new_product_needs_only_a_registry_entry():
    world, store, svc = make()
    op = svc.runs["r1"].op
    entry = op.registry.put_product(third_product(op.registry), "added in a test")
    assert entry["id"] == "ci-flake-audit"
    store.x("INSERT INTO prospects(run_id,pid,name,company,email,stage,data) VALUES('r1','pz','Zed Test','Flakeco','z@flakeco.example','new',?)",
            json.dumps({"company": "Flakeco", "backlog": 30, "budget": 3000, "interest": "ci-flake-audit"}))
    world.by_pid["pz"] = {"pid": "pz", "name": "Zed Test", "company": "Flakeco", "email": "z@flakeco.example", "behavior": "no_fit", "hidden": {"stack": "x", "decider": "y"}, "budget": 3000}
    first_touches(world, svc)
    sent = [m for m in world.sent if m["to_pid"] == "pz"]
    assert sent and "flaky tests that waste a team's CI time" in sent[0]["body"] and "delivery harness" not in sent[0]["body"].lower(), sent
    mail(world, svc, "pz", "How much does it cost?")
    settle(world, svc, 6)
    replies = [m for m in world.sent if m["to_pid"] == "pz"]
    assert any("$750" in m["body"] for m in replies), [m["body"] for m in replies]
