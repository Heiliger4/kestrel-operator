"""Registries: owner, products and agents are records checked against a schema, not code.

An entry that fails its schema is never read by an agent. Agents inherit from `base` and override only what differs.
Owner changes and the run's brief create a NEW version; the old one is kept as superseded (lineage), never edited."""
from __future__ import annotations

import copy
import json
import threading
import time

import jsonschema
import yaml

from . import config, flags as _flags

_SCHEMAS = {k: json.loads((config.SCHEMAS / f"{k}.schema.json").read_text()) for k in ("agent", "product", "owner")}


class RegistryError(Exception):
    pass


def validate(kind: str, record: dict) -> dict:
    try:
        jsonschema.validate(record, _SCHEMAS[kind])
    except jsonschema.ValidationError as e:
        raise RegistryError(f"{kind} {record.get('id')} fails its schema: {e.message} at {list(e.path)}") from e
    return record


class Registry:
    """In-memory view of the registry files plus runtime overrides (versions), safe to read from several threads."""

    def __init__(self, root=config.REGISTRY):
        self.root = root
        self._lock = threading.RLock()
        self.owner: dict = {}
        self.products: dict[str, dict] = {}
        self._agents_raw: dict[str, dict] = {}
        self.history: list[dict] = []  # every superseded version: {kind,id,version,superseded_at,why}
        self.load()
        self._start_prices: dict[str, float] = {f"{pid}.{k}": v for pid, p in self.products.items() for k, v in p["offer"]["prices"].items()}

    def load(self):
        with self._lock:
            self.owner = validate("owner", yaml.safe_load((self.root / "owner.yaml").read_text()))
            self.products = {}
            for f in sorted((self.root / "products").glob("*.yaml")):
                p = validate("product", yaml.safe_load(f.read_text()))
                self.products[p["id"]] = p
            self._agents_raw = {}
            for f in sorted((self.root / "agents").glob("*.yaml")):
                a = validate("agent", yaml.safe_load(f.read_text()))
                self._agents_raw[a["id"]] = a

    # ---- agents ----
    def agent(self, agent_id: str) -> dict:
        """The agent's record with its base merged in: lists of tools/rules are the union, scalars are overridden."""
        with self._lock:
            rec = copy.deepcopy(self._agents_raw[agent_id])
            if rec.get("extends"):
                base = copy.deepcopy(self._agents_raw[rec["extends"]])
                merged = {**base, **{k: v for k, v in rec.items() if k != "extends"}}
                merged["context"] = {"sources": rec["context"]["sources"] or base["context"]["sources"],
                                     "exclude": sorted(set(base["context"]["exclude"]) | set(rec["context"]["exclude"]))}
                merged["evals"] = sorted(set(base.get("evals", [])) | set(rec.get("evals", [])))
                merged["extends"] = rec["extends"]
                return merged
            return rec

    def agents(self) -> list[str]:
        return [a for a in self._agents_raw if a != "base"]

    # ---- products ----
    def product(self, pid: str) -> dict:
        with self._lock:
            if pid not in self.products:
                raise RegistryError(f"unknown product {pid}")
            p = self.products[pid]
            if p["status"] != "live":
                raise RegistryError(f"product {pid} is {p['status']}")
            return p

    def price(self, product_id: str, key: str) -> float:
        """Read at the moment of use. This is the only place a price value is read."""
        with self._lock:
            p = self.products.get(product_id)
            if not p or key not in p["offer"]["prices"]:
                raise RegistryError(f"no price {product_id}.{key}")
            if not _flags.FLAGS.price_at_send:  # the interim failure: a price copied at the start of the session and never re-read
                return self._start_prices.get(f"{product_id}.{key}", p["offer"]["prices"][key])
            return p["offer"]["prices"][key]

    def claim(self, product_id: str, claim_id: str) -> dict:
        with self._lock:
            for c in self.products.get(product_id, {}).get("evidence", []):
                if c["claim_id"] == claim_id:
                    return c
        raise RegistryError(f"no claim {claim_id} on {product_id}")

    def claim_any(self, claim_id: str) -> dict:
        with self._lock:
            for pid in self.products:
                for c in self.products[pid].get("evidence", []):
                    if c["claim_id"] == claim_id:
                        return {**c, "product": pid}
        raise RegistryError(f"no claim {claim_id}")

    def supersede(self, kind: str, rec: dict, why: str):
        self.history.append({"kind": kind, "id": rec["id"], "version": rec["version"], "superseded_at": time.time(), "why": why})

    def put_product(self, record: dict, why: str) -> dict:
        """New version of a product entry (owner change or a world brief). Checked against the schema first."""
        with self._lock:
            new = copy.deepcopy(record)
            old = self.products.get(new["id"])
            if old:
                new["version"] = max(new.get("version", 1), old["version"] + 1)
                new["lineage"] = list(old.get("lineage", [])) + [{"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "by": "owner-event", "why": why}]
                self.supersede("product", old, why)
            validate("product", new)
            self.products[new["id"]] = new
            return new

    def set_price(self, product_id: str, key: str, value: float, why: str) -> dict:
        with self._lock:
            rec = copy.deepcopy(self.products[product_id])
            rec["offer"]["prices"][key] = float(value)
            return self.put_product(rec, why)

    def put_rule(self, rule: dict, why: str) -> dict:
        with self._lock:
            owner = copy.deepcopy(self.owner)
            owner["rules"] = [r for r in owner["rules"] if r["id"] != rule["id"]] + [rule]
            self.supersede("owner", self.owner, why)
            owner["version"] += 1
            owner["lineage"] = list(owner.get("lineage", [])) + [{"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "by": "owner-event", "why": why}]
            validate("owner", owner)
            self.owner = owner
            return owner

    def rules_text(self) -> str:
        return "\n".join(f"{r['id']} ({r['scope']}): {r['text']}" for r in self.owner["rules"])

    def versions(self) -> dict:
        return {"owner": self.owner["version"], **{f"product:{k}": v["version"] for k, v in self.products.items()}}
