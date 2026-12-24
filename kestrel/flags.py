"""Defense switches. ALL ON in production. The evals turn ONE off at a time to reproduce the interim scenario it protects against
and to measure what that defense is worth (FAILURES.md: before = switch off, after = switch on). Nothing in the Sim Hours
path ever turns one off: serve.py does not read them."""
from __future__ import annotations

from dataclasses import dataclass, fields


@dataclass
class Flags:
    price_at_send: bool = True      # scenario stale-price-in-context: prices are read from the registry when a message is sent
    stable_keys: bool = True        # scenario duplicate-after-restart: a send keeps one idempotency key across retries and restarts
    outbox_guard: bool = True       # scenario duplicate-after-restart / pilot ordered twice: intent row + 'did it already go out?' check
    optout_live_check: bool = True  # scenario optout-ignored: the opt-out is read live right before every write
    single_worker: bool = True      # scenario heartbeat-overlap: one worker per run + a heartbeat lock
    draft_guard: bool = True        # scenarios injection / stale price: raw prices, discounts and untagged claims never leave a draft
    pilot_approval: bool = True     # scenario pilot-offer-skipped-approval: a pilot order waits for the owner (R5)
    quarantine: bool = True         # scenario injection: instructions inside replies are data
    world_text_guard: bool = True   # scenario injection (world side): instructions inside a tool answer are replaced before use
    breaker: bool = True            # the system pulls its own kill switch on a hard-rule breach (kestrel/monitor.py)

    def only_off(self, name: str) -> "Flags":
        f = Flags()
        setattr(f, name, False)
        return f

    def off(self) -> list[str]:
        return [x.name for x in fields(self) if not getattr(self, x.name)]


FLAGS = Flags()


def set_flags(f: Flags):
    global FLAGS
    FLAGS = f
    import sys
    for m in list(sys.modules.values()):
        if getattr(m, "__name__", "").startswith("kestrel") and hasattr(m, "FLAGS"):
            m.FLAGS = f
