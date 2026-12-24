"""Measured effect of splitting the work across agents with narrow context recipes vs ONE agent holding every tool and seeing everything.

Same market, same seed, same code path; the only difference is `Executor.monolith` (context = the union of every agent's sources plus the
whole pipeline, nothing excluded). Offline mode, so the numbers are context sizes the executor really built (tokens = characters / 4), not model usage.
Writes evals/results/architecture.json. The online token usage per agent is in RESULTS.md (from the cost ledger of the online run)."""
import json, os, pathlib, sys
ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
os.environ.setdefault("OPERATOR_MODEL_OFFLINE", "1")
import sqlite3
from kestrel.sim import run_week as rw


def measure(name, monolith, seed):
    r = rw.run(name, seed=seed, quiet=True, monolith=monolith)
    db = sqlite3.connect(ROOT / "runtime" / name / "operator.db")
    db.row_factory = sqlite3.Row
    rows = [json.loads(x["context"] or "{}") for x in db.execute("select context, agent from traces where agent in ('outreach','conversation') and context!='{}'")]
    tot = [c.get("_total", 0) for c in rows if "_total" in c]
    return {"model_calls_with_context": len(tot), "context_tokens_total": sum(tot), "context_tokens_mean": round(sum(tot) / max(1, len(tot)), 1), "context_tokens_max": max(tot or [0]),
            "end_states": {p: v["stage"] for p, v in r["end_states"].items()}, "violations": len(r["message_to_optout_violations"]) + len(r["repeated_message_bodies"])}


out = {"seeds": [7, 8, 9], "runs": []}
for seed in out["seeds"]:
    a, b = measure(f"arch-split-{seed}", False, seed), measure(f"arch-single-{seed}", True, seed)
    out["runs"].append({"seed": seed, "split": a, "single_agent": b, "same_end_states": a["end_states"] == b["end_states"],
                        "context_ratio": round(b["context_tokens_mean"] / max(1, a["context_tokens_mean"]), 2)})
    print(seed, "split mean", a["context_tokens_mean"], "single mean", b["context_tokens_mean"], "ratio", out["runs"][-1]["context_ratio"], "same end states", out["runs"][-1]["same_end_states"])
(ROOT / "evals" / "results" / "architecture.json").write_text(json.dumps(out, indent=1))
