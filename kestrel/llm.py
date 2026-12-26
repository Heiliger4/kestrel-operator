"""Model client: any OpenAI-compatible endpoint, free-tier models tried in order, usage and cost written to the store.

Adapted from the Week 2 harness's factory/llm.py (same author): routing by model list, per-model fallback when a free tier is
rate-limited, budget check before every call. A model only ever WRITES TEXT here; every action is checked by code afterwards.
With no key, in offline mode, or at the daily cap, callers use their deterministic template path (the trace says so)."""
from __future__ import annotations

import json
import re
import time

import httpx

from . import config
from .store import Store

# USD per million tokens (in, out) at a PAID reference rate, used only to report what the free-tier tokens would cost.
REFERENCE_PRICE = (0.3, 1.2)
LOG: list[dict] = []


class ModelUnavailable(Exception):
    pass


def extract_json(text: str) -> dict:
    text = re.sub(r"<think>.*?</think>", "", text or "", flags=re.S).strip()
    m = re.search(r"\{.*\}", text, flags=re.S)
    if not m:
        raise ValueError("no JSON object in the reply")
    return json.loads(m.group(0))


class LLM:
    def __init__(self, store: Store, models=None, keys=None):
        self.store = store
        self.models = list(models if models is not None else config.MODELS)
        self.keys = list(keys if keys is not None else config.MODEL_API_KEYS)
        self.http = httpx.Client(timeout=httpx.Timeout(20.0, connect=8.0))
        self.cooldown: dict[str, float] = {}  # model -> wall time until which it is skipped (429, or three failures in a row)
        self.streak: dict[str, int] = {}      # consecutive failures per model

    @property
    def available(self) -> bool:
        return bool(self.keys and self.models and not config.MODEL_OFFLINE)

    def _fail(self, model: str):
        self.streak[model] = self.streak.get(model, 0) + 1
        if self.streak[model] >= 3 and model != "openrouter/free":  # the auto-router picks a different model each call, so it is retried, never parked
            self.cooldown[model] = time.time() + 300
            self.streak[model] = 0

    def _once(self, model: str, key: str, system: str, user: str, max_tokens: int, json_mode: bool):
        """One call. Returns (result, usage, None) or (None, None, error). Never raises."""
        try:
            r = self.http.post(config.MODEL_BASE_URL.rstrip("/") + "/chat/completions", headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                               json={"model": model, "max_tokens": max(max_tokens, 900), "temperature": 0.3, "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]})
        except httpx.HTTPError as e:
            return None, None, f"{model}: {type(e).__name__}"
        if r.status_code == 429:
            self.cooldown[model] = time.time() + 20
            return None, None, f"{model}: HTTP 429"
        if r.status_code != 200:
            return None, None, f"{model}: HTTP {r.status_code}"
        try:
            body = r.json()
            text = body["choices"][0]["message"].get("content") or ""
            u = body.get("usage") or {}
            tin, tout = int(u.get("prompt_tokens", 0)), int(u.get("completion_tokens", 0))
            used = body.get("model") or model  # the model that really answered (the auto-router chooses)
        except Exception as e:
            return None, None, f"{model}: bad body {e!r}"
        free = model.endswith(":free") or model == "openrouter/free"
        usd = 0.0 if free else (tin * REFERENCE_PRICE[0] + tout * REFERENCE_PRICE[1]) / 1e6
        usage = {"model": model if used == model else f"{model} -> {used}", "tokens_in": tin, "tokens_out": tout, "usd": usd, "reference_usd": (tin * REFERENCE_PRICE[0] + tout * REFERENCE_PRICE[1]) / 1e6}
        self._usage_hold = usage
        if not json_mode:
            return text, usage, None
        try:
            return extract_json(text), usage, None
        except Exception as e:
            return None, usage, f"{model}: unusable reply ({'empty' if not text.strip() else 'not JSON'})"

    def complete(self, run_id: str, agent: str, day: str, system: str, user: str, max_tokens: int = 500, json_mode: bool = True) -> tuple[dict | str, dict]:
        """Returns (parsed JSON or text, usage). Raises ModelUnavailable when nothing could answer (the caller falls back to its template)."""
        if not self.available:
            raise ModelUnavailable("offline or no key")
        if self.store.spent_today(run_id, day) >= config.DAILY_SPEND_CAP_USD:
            raise ModelUnavailable("daily cap reached (R9)")
        last, tried, t0 = "no model tried", 0, time.monotonic()
        order = [m for m in self.models if self.cooldown.get(m, 0) <= time.time()]
        if not order and self.models:  # everything is parked: one last attempt on the model whose pause ends first, so we are never fully dark
            order = [min(self.models, key=lambda m: self.cooldown.get(m, 0))]
        for model in order:
            for attempt in range(3 if model == "openrouter/free" else 1):
                for key in self.keys:
                    if time.monotonic() - t0 > 20:  # one draft never spends more than ~20 s on retries; the caller then uses its template
                        raise ModelUnavailable(f"time budget for one draft spent ({last})")
                    tried += 1
                    res, usage, err = self._once(model, key, system, user, max_tokens, json_mode)
                    if usage:  # tokens were spent even if the reply was unusable: the ledger records them
                        self.store.add_cost(run_id, day, agent, usage["usd"], usage["tokens_in"], usage["tokens_out"])
                    if res is not None:
                        self.streak[model] = 0
                        return res, usage
                    last = err or last
                    if err and ("HTTP 429" in err or "HTTP 401" in err):
                        continue  # the other key may work
                    break  # this key answered but badly: go to the next attempt/model
                else:
                    continue
                if last and ("unusable" in last or "bad body" in last or "Error" in last):
                    self._fail(model)
        raise ModelUnavailable(last)
