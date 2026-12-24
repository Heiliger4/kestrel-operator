#!/usr/bin/env bash
# Everything that produces the repo's evidence, in order. Offline = deterministic templates (no model); the online run is separate (see README).
set -e
cd "$(dirname "$0")/.."
PY=.venv/bin/python
$PY -m pytest tests -q | tee evals/results/tests.txt
$PY -m kestrel.sim.run_week --name base --offline
$PY -m kestrel.sim.run_week --name crash --offline --crash-day 9
$PY -m kestrel.sim.run_week --name faults --offline --faults
$PY -m kestrel.sim.run_week --name kill --offline --stop-day 12
$PY evals/run_evals.py --k 5 --label final
$PY scripts/compare_architecture.py
$PY scripts/propose_improvements.py base
$PY scripts/make_docs.py
