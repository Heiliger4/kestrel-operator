"""Configuration, read once from the environment (and a local .env that is never committed)."""
from __future__ import annotations

import os
import pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
if (ROOT / ".env").exists():
    for _line in (ROOT / ".env").read_text().splitlines():
        if "=" in _line and not _line.lstrip().startswith("#"):
            _k, _v = _line.split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip().strip('"'))

RUNTIME = pathlib.Path(os.environ.get("OPERATOR_RUNTIME") or ROOT / "runtime")
RUNTIME.mkdir(parents=True, exist_ok=True)
KILL_FILE = pathlib.Path(os.environ.get("OPERATOR_KILL_FILE") or RUNTIME / "KILL")  # `touch` it (or python -m kestrel.kill): every write stops, with or without Sim Hours
DB_PATH = pathlib.Path(os.environ.get("OPERATOR_DB") or RUNTIME / "operator.db")
TRACE_DIR = pathlib.Path(os.environ.get("OPERATOR_TRACES") or ROOT / "traces")
TRACE_DIR.mkdir(parents=True, exist_ok=True)
REGISTRY = ROOT / "registry"
SCHEMAS = ROOT / "schemas"

NAME = "kestrel-operator"
VERSION = "0.1.0"

# Models: any OpenAI-compatible endpoint. Free tiers: OpenRouter ':free' models, each limited separately.
MODEL_BASE_URL = os.environ.get("OPERATOR_OPENAI_BASE_URL", "https://openrouter.ai/api/v1")
MODEL_API_KEY = os.environ.get("OPERATOR_MODEL_API_KEY", "")
MODEL_API_KEYS = [k for k in [MODEL_API_KEY] + [os.environ.get(f"OPERATOR_MODEL_API_KEY_{i}", "") for i in range(2, 6)] if k]
MODELS = [m.strip() for m in os.environ.get("OPERATOR_MODELS", "openrouter/free,google/gemma-4-31b-it:free,z-ai/glm-5.3:free,google/gemma-4-26b-a4b-it:free").split(",") if m.strip()]
MODEL_OFFLINE = os.environ.get("OPERATOR_MODEL_OFFLINE", "") == "1"  # deterministic templates only (tests, evals, cap reached)
DAILY_SPEND_CAP_USD = float(os.environ.get("OPERATOR_DAILY_CAP_USD", "3.0"))

# Sim Hours relay transport (no public URL)
RELAY_URL = os.environ.get("SIMHOURS_RELAY_URL", "https://simhours.10academy.org/api/mcp/relay")
RELAY_KEY = os.environ.get("SIMHOURS_RELAY_KEY", "")

# Time limits from the contract
DELIVER_ANSWER_WITHIN_S = float(os.environ.get("OPERATOR_DELIVER_WITHIN_S", "40"))
RETRY_EVERY_S = float(os.environ.get("OPERATOR_RETRY_EVERY_S", "15"))  # how often a write the world could not take is tried again
RETRY_FOR_S = float(os.environ.get("OPERATOR_RETRY_FOR_S", "1500"))  # after this long (or 5 virtual days) an order or a booking goes to the owner instead
MODEL_TIME_BUDGET_S = float(os.environ.get("OPERATOR_MODEL_TIME_BUDGET_S", "25"))  # per event: after this many seconds drafts use templates
