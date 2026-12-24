"""Start the operator behind the Sim Hours relay:  python -m kestrel.serve

Reads SIMHOURS_RELAY_KEY (shown once at registration) and the model settings from .env. State lives in runtime/operator.db, so
the process can be killed and restarted at any time: unfinished events are re-run and nothing is sent twice (outbox + keys)."""
from __future__ import annotations

import asyncio

from . import config
from .contract import OperatorService
from .relay import Relay
from .services import LazyRemoteWorld


def world_factory(world_args: dict, args: dict):
    return LazyRemoteWorld(world_args.get("mcp_url") or "", world_args.get("operator_token") or "")


def main():
    if not config.RELAY_KEY:
        raise SystemExit("SIMHOURS_RELAY_KEY is not set (see .env.example)")
    svc = OperatorService(world_factory=world_factory)
    # a restart: pick up every open run
    for r in svc.store.q("SELECT run_id FROM runs WHERE stopped=0"):
        svc.recover_run(r["run_id"])
    asyncio.run(Relay(svc).run())


if __name__ == "__main__":
    main()
