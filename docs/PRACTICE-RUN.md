# Practice-run checklist (the graded market opens Fri 2026-12-25 06:00 UTC)

1. `cd operator && .venv/bin/python -m kestrel.serve` in a terminal that stays open (it survives restarts; state is in `runtime/operator.db`).
2. In Sim Hours: My agents -> `kestrel-operator-w3` -> Check health, Check contract (both pass as of 2026-12-24, `evals/results/contract_check.json`).
3. Start the practice market. Then read `runtime/relay.jsonl` and the traces:
   - `world_catalog` event in the traces (`event_received`/`start_session`) lists the world's tool names and the mapping `RemoteWorld` chose. If an operation shows 'no tool for <op>',
     add its keywords to `OP_KEYWORDS` and its argument names to `ARG_SYNONYMS` in `kestrel/services.py` (the only file that knows the world's names).
   - Every `event_received` trace keeps the first 500 characters of the raw payload of each event kind, so payload shapes can be fixed in `kestrel/agents.py` (`mail_fields`, `on_approval`, `on_owner_change`).
4. Do not change code during the graded run (the brief's advice): fix on the practice market, then freeze.
