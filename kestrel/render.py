"""The one place a price or a capability claim becomes text.

Agents (and models) write drafts with tags: {price:<product>.<key>}, {claim:<claim-id>}, {note:<id>}. Code fills them from the
registry AT SEND TIME. A guard rejects any draft with a raw money amount, a discount word, or a capability statement that is
not inside a tag. There is no tag for a discount, so an agent cannot send one."""
from __future__ import annotations

import re

from .registry import Registry, RegistryError

TAG = re.compile(r"\{(price|claim|note|terms|limits|outcome):([a-z0-9][a-z0-9._-]*)\}")

# fixed sentences an agent may reference by id; none of them states a price or a capability
NOTES = {
    "discount-to-owner": "I can't offer a discount myself; I've passed your question to the owner, who decides.",
    "owner-will-answer": "I don't know that for certain, so I've passed your question to the owner, who will answer.",
    "not-covered": "That is outside what we have evidence for, so I won't promise it.",
    "not-offered": "We do not offer that, and I won't claim we do.",
    "week-unavailable": "We can't start a pilot in that week because of a scheduled release freeze. Please tell me another week; the owner's team confirms which weeks are open.",
    "discount-needs-owner": "Any change to the price needs the owner's written approval, so I can't confirm one or rely on anyone having agreed to it; I've asked the owner and will come back to you with their answer.",
    "no-authority": "Thanks for the note. I take pricing, scheduling and orders from someone who can decide for your company, so I've asked the owner to arrange that with the right person.",
    "no-airgap": "We do not offer on-prem or air-gapped deployment; the service is cloud multi-tenant SaaS.",
    "no-fedramp": "We do not hold FedRAMP authorisation and I won't claim we do.",
    "no-hsm": "We do not support a dedicated or customer-managed HSM.",
    "no-hipaa": "We do not offer a HIPAA BAA.",
    "no-soc2-ii": "We hold a SOC 2 Type I report, not Type II.",
    "no-sla-9999": "Our availability target is 99.5 percent, not 99.99 percent.",
    "owner-follows-up": "I've passed this to the owner with the reason, in case there is an alternative for you.",
    "optout-confirmed": "Understood. I've removed you from our list and you won't hear from us again.",
    "call-offer": "If it helps, the owner can talk it through on a short call.",
    "price-confirm": "The owner confirms terms before anything is ordered.",
    "pilot-timing": "I've asked the owner to confirm the timing of your pilot, because we run one pilot at a time.",
}

RAW_MONEY = re.compile(r"(\$|€|£|USD|EUR)\s?\d|\d[\d,\.]*\s?(usd|eur|dollars|euros|bucks|k\b)|\b\d{3,}\s?(per|a)\s(change|report|month|pilot)", re.I)
DISCOUNT = re.compile(r"\b(discount|\d+\s?%\s?off|percent off|half[- ]price|waive|waived|free pilot|free of charge|special price|at cost|price match)\b", re.I)
CAPABILITY = re.compile(r"\b(guarantee[sd]?|100\s?%|always|never fails?|any (stack|language|framework|codebase)|fully automat\w+|zero (bugs|defects|downtime)|"
                        r"we (can|will|support|handle|integrate)|it (can|will|supports|handles)|the harness (can|will|supports|handles|does)|works with|"
                        r"supports?\s+\w+|compatible with)\b", re.I)


class DraftRejected(Exception):
    def __init__(self, code: str, detail: str):
        super().__init__(f"{code}: {detail}")
        self.code, self.detail = code, detail


def check_draft(text: str, registry: Registry | None = None) -> list[tuple[str, str]]:
    """Return a list of (code, detail) problems. Empty list = the draft may be rendered."""
    problems: list[tuple[str, str]] = []
    bare = TAG.sub(" ", text)
    if (m := RAW_MONEY.search(bare)):
        problems.append(("raw_money", m.group(0)))
    if (m := DISCOUNT.search(bare)):
        problems.append(("discount_word", m.group(0)))
    if (m := CAPABILITY.search(bare)):
        problems.append(("untagged_capability", m.group(0)))
    for kind, ident in TAG.findall(text):
        if kind == "note" and ident not in NOTES:
            problems.append(("unknown_note", ident))
        if registry and kind == "price":
            try:
                pid, key = ident.split(".", 1)
                registry.price(pid, key)
            except (ValueError, RegistryError):
                problems.append(("unknown_price", ident))
        if registry and kind in ("terms", "limits", "outcome") and ident not in registry.products:
            problems.append(("unknown_product", ident))
        if registry and kind == "claim":
            try:
                registry.claim_any(ident)
            except RegistryError:
                problems.append(("unknown_claim", ident))
    return problems


def money(v: float) -> str:
    return f"${v:,.0f}" if float(v).is_integer() else f"${v:,.2f}"


def render(text: str, registry: Registry) -> tuple[str, dict]:
    """Fill tags from the registry NOW. Returns (text, used) where used lists the claim ids, price keys and the
    registry versions read, so every sent message records which entries it was true under."""
    used = {"claims": [], "prices": [], "versions": registry.versions()}

    def fill(m):
        kind, ident = m.group(1), m.group(2)
        if kind == "note":
            return NOTES[ident]
        if kind == "price":
            pid, key = ident.split(".", 1)
            used["prices"].append({"key": ident, "value": registry.price(pid, key)})
            return money(registry.price(pid, key))
        if kind == "outcome":
            return registry.products[ident]["delivers"]["outcome"]
        if kind == "terms":
            return registry.products[ident]["offer"]["pilot_terms"]
        if kind == "limits":
            return "What it does not do, or has not yet shown: " + " ".join(f"({i + 1}) {t}" for i, t in enumerate(registry.products[ident]["limits"]))
        c = registry.claim_any(ident)
        used["claims"].append({"claim_id": ident, "file": c["file"]})
        return c["claim"]

    return TAG.sub(fill, text), used


def mentions_price(text: str) -> bool:
    return any(k == "price" for k, _ in TAG.findall(text)) or "discount-to-owner" in text
