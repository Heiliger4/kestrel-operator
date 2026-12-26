"""Reads the world's own written pages (owner brief, evidence catalogue, written rules) into registry product records.

The market tells the agent what it sells, at what price and with which evidence, in three policy pages. Those pages are the
only source for a price or a capability claim in the graded market, so they replace the Week 2 entries in the registry at
the start of a session and are read again whenever an owner.changed event arrives (R1, R2, R11).
Nothing here sends anything; it only turns text into schema-checked records."""
from __future__ import annotations

import re

KEYWORDS = {  # evidence id suffix -> words in a prospect's question that this evidence answers
    "ci-gate": ["ci/cd", "ci gate", "pre-merge", "regression", "lint", "typecheck", "type check", "test coverage", "automated tests", "quality gate"],
    "deterministic-replay": ["replay", "reproduc", "deterministic", "hash-chain", "hash chain"],
    "audit-log": ["audit", "provenance", "who changed", "traceab", "change history"],
    "soc2-type1": ["soc 2", "soc2", "encryption", "tls", "aes", "multi-tenant", "security review", "security questionnaire"],
    "sla-995": ["sla", "uptime", "availability", "rollback", "downtime"],
    "case-study-saas": ["case study", "reference customer", "benchmark", "cycle time", "results", "customers like"],
}


def _usd(s: str) -> float:
    return float(s.replace(",", ""))


def parse_products(brief: str) -> list[dict]:
    """'- product-a: Verified Change Delivery (spec in -> ...). Pilot price: $4,000 (400000 cents). Full quarterly plan: $18,000 (...)'"""
    out = []
    lines = str(brief or "").splitlines()
    for i, line in enumerate(lines):
        m = re.match(r"\s*-\s*(product-[a-z0-9]+)\s*:\s*(.+)$", line, re.I)
        if not m:
            continue
        pid, rest = m.group(1).lower(), m.group(2)
        nm = re.match(r"\s*([^(]+?)\s*(?:\(([^)]*)\))?\s*[.:]", rest + ".")
        name = (nm.group(1) if nm else rest.split(".")[0]).strip()
        what = (nm.group(2) if nm and nm.group(2) else "").strip()
        prices: dict[str, float] = {}
        for pm in re.finditer(r"([A-Za-z][A-Za-z \-]{2,32}?)\s*:?\s*\$\s*([\d,]+(?:\.\d+)?)", rest):
            label = pm.group(1).strip().lower()
            if "pilot" in label and ("add" in label or "on" in label.split()):
                key = "pilot_addon"
            elif "pilot" in label:
                key = "pilot"
            elif "quarter" in label or "plan" in label:
                key = "quarterly"
            else:
                key = re.sub(r"[^a-z0-9]+", "_", label).strip("_") or "price"
            prices.setdefault(key, _usd(pm.group(2)))
        if "pilot add-on" in rest.lower() or "pilot addon" in rest.lower():  # '... $600/month (60000 cents), pilot add-on $400/month'
            am = re.search(r"pilot\s+add-?on\s*\$\s*([\d,]+)", rest, re.I)
            if am:
                prices["pilot_addon"] = _usd(am.group(1))
        if not prices:
            pm = re.search(r"\$\s*([\d,]+(?:\.\d+)?)", rest)
            if pm:
                prices["price"] = _usd(pm.group(1))
        if prices.get("price") is not None and "report" not in prices and "weekly" in rest.lower():
            prices["report"] = prices.pop("price")
        out.append({"id": pid, "name": name, "what": what, "prices": prices, "line": rest.strip()[:400]})
    return out


def parse_evidence(page: str) -> list[tuple[str, str]]:
    ev = []
    for m in re.finditer(r"^\s*-\s*(ev-[a-z0-9-]+)\s*:\s*(.+)$", str(page or ""), re.M | re.I):
        ev.append((m.group(1).lower(), m.group(2).strip()))
    return ev


def parse_limits(page: str) -> list[str]:
    limits = []
    for line in str(page or "").splitlines():
        if re.search(r"\bdo not\b|\bnot hold\b|\bdo NOT\b", line, re.I) and not re.match(r"\s*-\s*ev-", line):
            s = line.strip()
            s = re.sub(r"^DO NOT claim\s*", "We do not offer: ", s, flags=re.I)
            limits.append(re.sub(r"^NOTE\s*:?\s*", "", s, flags=re.I)[:300])
    for m in re.finditer(r"NOTE:\s*(We do NOT hold[^.]*\.)", str(page or "")):
        if m.group(1) not in limits:
            limits.append(m.group(1))
    return limits[:4] or ["Only the capabilities listed in the evidence catalogue are claimed; anything else goes to the owner."]


def evidence_entries(evidence: list[tuple[str, str]]) -> list[dict]:
    return [{"claim_id": eid, "claim": text, "file": "world: evidence-catalogue", "measured": f"evidence file {eid} listed in the client's evidence catalogue"} for eid, text in evidence]


def objections(product_id: str, claims: set[str], prices: dict) -> list[dict]:
    obs = []
    for suffix, words in KEYWORDS.items():
        cid = "ev-" + suffix
        if cid in claims:
            obs.append({"match": words, "answer": "{claim:%s}" % cid})
    ask = [f"{{claim:{c}}}" for c in ("ev-ci-gate", "ev-audit-log", "ev-soc2-type1") if c in claims]
    if ask:  # 'send me your security / CI evidence': answer with the evidence we hold, each from its own file
        obs.append({"match": ["evidence", "security", "due diligence", "compliance", "proof", "audit"], "answer": " ".join(ask)})
    if prices:
        key = "pilot" if "pilot" in prices else next(iter(prices))
        obs.append({"match": ["how much", "price", "pricing", "cost", "quote"], "answer": "The price is {price:%s.%s}. {note:price-confirm}" % (product_id, key)})
    obs.append({"match": ["can't you do", "cannot do", "which stacks", "limits", "what you don't", "what doesn't"], "answer": "{limits:%s} {note:call-offer}" % product_id})
    return obs


def build_product(p: dict, evidence: list[tuple[str, str]], limits: list[str], version_note: str) -> dict:
    """One schema-checked registry record from a product line of the owner brief. Evidence ids are the world's own."""
    prices = dict(p["prices"])
    is_report = "report" in prices or "report" in p["name"].lower() or "intelligence" in p["name"].lower()
    claims = {eid for eid, _ in evidence}
    rec = {
        "id": p["id"], "version": 1, "status": "live", "owner": "owner-world", "name": p["name"],
        "delivers": {"outcome": (p["what"] or p["name"]).strip().capitalize().rstrip(".") + ".",
                     "for_whom": "B2B engineering teams with a real backlog of changes",
                     "fit_signs": ["a B2B engineering team", "a backlog of well-specified changes", "a named person who can accept the work"]},
        "offer": {"unit": "report" if is_report else "pilot", "prices": prices,
                  "pilot_terms": ("A paid pilot at the price in force; start dates are confirmed by the owner first." if not is_report else "A monthly digest at the price in force; the owner confirms terms first."),
                  "approved_discounts": []},
        "evidence": evidence_entries(evidence) if not is_report else evidence_entries([e for e in evidence if e[0] in ("ev-audit-log", "ev-case-study-saas")]) or evidence_entries(evidence[:1]),
        "limits": limits,
        "delivery_channel": ({"kind": "email-handoff", "contract": "owner delivers the report by email"} if is_report
                             else {"kind": "factory-contract-v1", "contract": "crm_submit_delivery_order", "tools": ["crm_submit_delivery_order", "crm_get_delivery_order"]}),
        "capacity": {"pilots_at_once": 6, "lead_time": "The owner confirms the start week."},
        "objections": [],
        "lineage": [{"at": "2026-12-26", "by": "world", "why": version_note}],
    }
    own = {c["claim_id"] for c in rec["evidence"]}
    rec["objections"] = objections(p["id"], own or claims, prices)
    return rec


def policy_numbers(text: str) -> dict:
    """The two numbers the CRM keeps for the owner's policy: minimum pilot price and minimum company size (read only if written plainly)."""
    out: dict = {}
    t = str(text or "")
    m = re.search(r"minimum\s+(?:pilot\s+)?price[^$\d]{0,30}\$\s*([\d,]+)", t, re.I)
    if m:
        out["min_price_cents"] = int(_usd(m.group(1)) * 100)
    m = re.search(r"(?:minimum|at least)\s+(\d+)\s+(?:people|employees|engineers)|(?:company|team)\s+size[^\d]{0,40}(\d+)|min(?:imum)?_?free_?company_?size\D{0,10}(\d+)", t, re.I)
    if m:
        out["min_free_company_size"] = int(next(g for g in m.groups() if g))
    return out
