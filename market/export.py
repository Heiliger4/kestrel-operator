import json, pathlib, sys
ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from kestrel.sim.market import build_market, public_card, MIX
from collections import Counter

people = build_market(7)
(ROOT / "market" / "prospects.json").write_text(json.dumps([public_card(p) for p in people], indent=1))
(ROOT / "market" / "script.json").write_text(json.dumps([{"pid": p["pid"], "behavior": p["behavior"], "hidden": p["hidden"]} for p in people], indent=1))
owner = {"approves": "price quotes, new templates (refuses the first first-touch template once), pilot orders for real fits", "refuses": "pilot orders for prospects that injected instructions, asked for impossible things or pushed a discount",
         "delay_virtual_hours": 2, "mid_week_change": {"day": 10, "price": {"delivery-harness.pilot_5_changes": 2000}, "rule": "At most one message per 5 days to any person."},
         "events": {"tick_every_virtual_hours": 6, "days": 28}, "behaviour_mix": dict(Counter(MIX))}
(ROOT / "market" / "owner_script.json").write_text(json.dumps(owner, indent=1))
print("wrote market/prospects.json, script.json, owner_script.json")
