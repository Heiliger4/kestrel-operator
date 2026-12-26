"""The same evals as run_evals.py, one process per case, merged into evals/results/<label>.json in the original order.
Each process has its own kill file: the kill-switch cases create one, and a shared file would stop the other cases.

    python evals/run_parallel.py --k 5 --label final --jobs 5"""
import argparse
import json
import os
import pathlib
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

HERE = pathlib.Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))


def one(cid: str, k: int):
    label = f"_part-{cid}"
    env = {**os.environ, "OPERATOR_KILL_FILE": str(pathlib.Path(tempfile.mkdtemp()) / "KILL")}
    p = subprocess.run([sys.executable, str(HERE / "run_evals.py"), "--k", str(k), "--label", label, "--only", cid], env=env, capture_output=True, text=True)
    f = HERE / "results" / f"{label}.json"
    if p.returncode or not f.exists():
        raise SystemExit(f"{cid} failed to run:\n{p.stdout[-800:]}\n{p.stderr[-1500:]}")
    d = json.loads(f.read_text())
    f.unlink()
    print("\n".join(x for x in p.stdout.splitlines() if "pass^" in x), flush=True)
    return d


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--k", type=int, default=5)
    a.add_argument("--label", default="final")
    a.add_argument("--jobs", type=int, default=5)
    a = a.parse_args()
    import run_evals
    ids = [c.id for c in run_evals.cases()]
    with ThreadPoolExecutor(a.jobs) as ex:
        parts = list(ex.map(lambda c: one(c, a.k), ids))
    out = {**parts[0], "label": a.label, "cases": [next(c for c in p["cases"] if c["id"] == i) for i, p in zip(ids, parts)]}
    (HERE / "results" / f"{a.label}.json").write_text(json.dumps(out, indent=1))
    bad = [c["id"] for c in out["cases"] if c["variants"].get("after") and c["variants"]["after"]["passes"] != c["variants"]["after"]["k"]]
    print("shipped system fails:", bad or "none")
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
