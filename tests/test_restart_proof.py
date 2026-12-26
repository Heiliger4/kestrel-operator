"""The kill-and-restart record: the short play is run live here (two real processes, one SIGKILL); the four-week plays are checked in the committed file."""
import json, pathlib, sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import restart_proof as rp


def test_an_order_in_flight_when_the_process_is_killed_is_made_once_and_finished():
    play, trace = rp.sim_hours_play("live", [rp.READY, rp.TICK])
    assert [p["exit"] for p in play["processes"]] == [-9, 0], "the first process was killed, the second ended by itself"
    after = play["kills"][0]["after_restart"]
    assert after["order_calls"] == 2 and after["distinct_keys"] == 1 and after["orders_in_the_world"] == 1
    assert after["outbox"]["status"] == "done" and after["stage"] == "pilot_ordered" and after["messages_naming_the_order"] == 1
    assert any(x["trigger"] == "restart" for x in trace)


def test_the_recorded_plays_send_every_message_once():
    plays = {p["play"]: p for p in json.loads((ROOT / "runs" / "restart.json").read_text())["plays"]}
    killed, broken = plays["killed"], plays["killed, defenses off"]
    assert [k["after_restart"]["times_in_the_world"] for k in killed["kills"]] == [1, 1, 1]
    assert killed["messages_a_person_got_twice"] == 0 and killed["events_unfinished_at_the_end"] == 0
    assert broken["messages_a_person_got_twice"] > 0, "without the defenses the same kills do repeat a message"
