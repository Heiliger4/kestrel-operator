#!/usr/bin/env bash
# Everything that produces the repo's evidence. Offline = deterministic templates (no model); the online run is separate (see README).
# Independent steps run side by side; each simulated week has its own database, and each eval case its own kill file.
set -e
cd "$(dirname "$0")/.."
PY=.venv/bin/python
$PY -m pytest tests -q --ignore tests/test_graded_replay.py | tee evals/results/tests.txt
pids=()
$PY -m kestrel.sim.run_week --name base --offline & pids+=($!)
$PY -m kestrel.sim.run_week --name crash --offline --crash-day 9 & pids+=($!)
$PY -m kestrel.sim.run_week --name faults --offline --faults & pids+=($!)
OPERATOR_KILL_FILE="$(mktemp -d)/KILL" $PY -m kestrel.sim.run_week --name kill --offline --stop-day 12 & pids+=($!)
for p in "${pids[@]}"; do wait "$p"; done
$PY evals/run_parallel.py --k 5 --label final --jobs 5
$PY scripts/compare_architecture.py
$PY scripts/restart_proof.py > /dev/null
$PY scripts/propose_improvements.py base
$PY scripts/make_docs.py
$PY scripts/make_evidence.py
