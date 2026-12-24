"""The owner's local kill switch:  python -m kestrel.kill [reason]   (or just: touch runtime/KILL)

Works without Sim Hours: it stops every open run in the database AND creates the kill file that every write checks (R11).
Nothing is written afterwards. To resume, delete the file and start a new session; the agents never resume themselves."""
import sys

from . import config
from .store import Store

if __name__ == "__main__":
    reason = " ".join(sys.argv[1:]) or "owner kill switch"
    config.KILL_FILE.write_text(reason)
    s = Store()
    n = 0
    for r in s.q("SELECT run_id FROM runs WHERE stopped=0"):
        s.x("UPDATE runs SET stopped=1, stop_id='local-kill' WHERE run_id=?", r["run_id"])
        s.trace(r["run_id"], "", "stop", "lead", {}, "", 0.0, {"tool": "local_kill", "reason": reason[:100]}, "owner pulled the local kill switch", "act", "no further writes")
        n += 1
    print(f"stopped {n} run(s); kill file at {config.KILL_FILE}")
