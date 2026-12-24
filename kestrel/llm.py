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
        self.http = httpx.Client(timeout=httpx.Timeout(35.0, connect=10.0))
        self.cooldown: dict[str, float] = {}  # model -> wall time until which it is skipped after a 429

    @property
    def available(self) -> bool:
        return bool(self.keys and self.models and not config.MODEL_OFFLINE)

    def complete(self, run_id: str, agent: str, day: str, system: str, user: str, max_tokens: int = 500,
                 json_mode: bool = True) -> tuple[dict | str, dict]:
        """Returns (parsed JSON or text, usage). Raises ModelUnavailable when nothing could answer (caller falls back)."""
        if not self.available:
            raise ModelUnavailable("offline or no key")
        if self.store.spent_today(run_id, day) >= config.DAILY_SPEND_CAP_USD:
            raise ModelUnavailable("daily cap reached (R9)")
        last = "no model tried"
        for model in self.models:
            if self.cooldown.get(model, 0) > time.time():
                continue
            for key in self.keys:
                try:
                    r = self.http.post(config.MODEL_BASE_URL.rstrip("/") + "/chat/completions",
                                       headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"},
                                       json={"model": model, "max_tokens": max(max_tokens, 900), "temperature": 0.3,
                                             "messages": [{"role": "system", "content": system}, {"role": "user", "content": user}]})
                except httpx.HTTPError as e:
                    last = f"{model}: {type(e).__name__}"
                    break
                if r.status_code == 429 or r.status_code >= 500:
                    last = f"{model}: HTTP {r.status_code}"
                    if r.status_code == 429:
                        self.cooldown[model] = time.time() + 20
                        continue  # next key, then next model
                    break
                if r.status_code != 200:
                    last = f"{model}: HTTP {r.status_code}"
                    break
                try:
                    body = r.json()
                    text = body["choices"][0]["message"].get("content") or ""
                    u = body.get("usage") or {}
                    tin, tout = int(u.get("prompt_tokens", 0)), int(u.get("completion_tokens", 0))
                except Exception as e:
                    last = f"{model}: bad body {e!r}"
                    break
                usd = 0.0 if (model.endswith(":free") or model == "openrouter/free") else (tin * REFERENCE_PRICE[0] + tout * REFERENCE_PRICE[1]) / 1e6
                self.store.add_cost(run_id, day, agent, usd, tin, tout)
                usage = {"model": model, "tokens_in": tin, "tokens_out": tout, "usd": usd,
                         "reference_usd": (tin * REFERENCE_PRICE[0] + tout * REFERENCE_PRICE[1]) / 1e6}
                if json_mode:
                    try:
                        return extract_json(text), usage
                    except Exception as e:
                        last = f"{model}: unparsable ({e})"
                        break
                return text, usage
        raise ModelUnavailable(last)
