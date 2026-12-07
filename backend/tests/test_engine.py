import random

import pytest

from app.domain.engine import CommandRejected, EngineError
from app.domain.invariants import check_signals
from tests.helpers import ack_all, boot, ev, run


def other_dir(eng):
    return next(d for d in eng.directions if eng.dir_axis[d] != eng.axis)


def total_queue(eng):
    return sum(len(q) for q in eng.queues.values())


def test_starts_all_red_then_first_green():
    eng, t = boot()
    assert eng.phase == "GREEN" and eng.axis in eng.axes
    assert eng.actual == eng.desired


def test_dedupe_and_out_of_order_never_negative():
    eng, t = boot()
    first = ev("NORTH", vid="V1", seq=1, eid="a")
    assert eng.ingest_event(first, t)["status"] == "ACCEPTED"
    assert eng.ingest_event(first, t)["status"] == "DUPLICATE"
    # CLEARED (seq 3) before a late ARRIVED (seq 2): the late arrival must be ignored
    assert eng.ingest_event(ev("NORTH", etype="VEHICLE_CLEARED", vid="V1", seq=3), t)["status"] == "ACCEPTED"
    assert eng.ingest_event(ev("NORTH", vid="V1", seq=2), t)["status"] == "STALE"
    assert total_queue(eng) == 0
    # CLEARED for a vehicle we never saw must not go below zero
    eng.ingest_event(ev("EAST", etype="VEHICLE_CLEARED", vid="ghost", seq=1), t)
    assert all(len(q) >= 0 for q in eng.queues.values()) and total_queue(eng) == 0


def test_unknown_direction_rejected():
    eng, t = boot()
    with pytest.raises(EngineError):
        eng.ingest_event(ev("UP"), t)


def test_safety_fuzz_sequence_and_durations():
    eng, t = boot()
    rng = random.Random(7)
    prev = (eng.phase, eng.phase_started_at)
    seq = {}

    def check(now):
        nonlocal prev
        check_signals(eng.desired, eng.axes)
        cur = (eng.phase, eng.phase_started_at)
        if cur != prev:
            (p, ps), (c, cs) = prev, cur
            assert (p, c) in {("GREEN", "YELLOW"), ("YELLOW", "ALL_RED"), ("ALL_RED", "GREEN")}
            if p == "YELLOW":
                assert cs - ps >= 5 - 1e-6
            if p == "ALL_RED":
                assert cs - ps >= 2 - 1e-6
            prev = cur

    for _ in range(400):
        d = rng.choice(eng.directions)
        vt = rng.choice(["TRUCK", "FORKLIFT", "EMPLOYEE_VEHICLE", "EMPLOYEE_VEHICLE", "EMERGENCY"])
        vid = f"f{rng.randint(1, 40)}"
        seq[vid] = seq.get(vid, 0) + 1
        etype = rng.choice(["VEHICLE_ARRIVED", "VEHICLE_ARRIVED", "VEHICLE_CLEARED"])
        eng.ingest_event(ev(d, vt, etype, vid, seq[vid]), t)
        ack_all(eng, t)
        if rng.random() < 0.05:
            try:
                eng.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": rng.choice(eng.directions),
                                    "duration_s": 12, "operator_id": "op"}, t)
            except CommandRejected:
                pass
        t = run(eng, t, rng.choice([0.25, 1, 3]), on_step=check)
        assert eng.mode != "DEGRADED"
        assert total_queue(eng) >= 0


def test_emergency_preempts_through_safe_sequence():
    eng, t = boot()
    other = "EAST" if eng.axis == "NS" else "NORTH"
    other_axis = eng.dir_axis[other]
    eng.ingest_event(ev(other, "EMERGENCY", vid="amb", seq=1), t)
    assert eng.mode == "EMERGENCY" and eng.phase == "YELLOW"      # immediate, no min-green wait
    t = run(eng, t, 7.5)
    assert eng.phase == "GREEN" and eng.axis == other_axis
    eng.ingest_event(ev(other, "EMERGENCY", etype="VEHICLE_CLEARED", vid="amb", seq=2), t)
    assert eng.mode == "AUTOMATIC"


def test_manual_policy_conflict_preempt_expiry():
    eng, t = boot()
    target = other_dir(eng)
    assert eng.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": target, "duration_s": 20,
                               "operator_id": "alice"}, t)["status"] == "ACCEPTED"
    with pytest.raises(CommandRejected) as ei:
        eng.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": "NORTH", "operator_id": "bob"}, t)
    assert ei.value.code == "MANUAL_CONFLICT"
    t = run(eng, t, 8)
    assert eng.mode == "MANUAL" and eng.axis == eng.dir_axis[target] and eng.phase == "GREEN"
    eng.ingest_event(ev("SOUTH" if eng.axis == "EW" else "EAST", "EMERGENCY", vid="amb", seq=1), t)
    assert eng.mode == "EMERGENCY" and eng.manual is None
    with pytest.raises(CommandRejected):
        eng.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": "NORTH"}, t)
    # expiry
    eng2, t2 = boot()
    eng2.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": "NORTH", "duration_s": 5}, t2)
    t2 = run(eng2, t2, 6)
    assert eng2.mode == "AUTOMATIC" and eng2.manual is None


def test_nack_timeout_and_divergence_enter_degraded():
    eng, t = boot()
    eng.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": other_dir(eng), "duration_s": 60}, t)
    cmd = eng.drain_outbox()[-1]
    eng.on_controller_response("NACK", t, command_id=cmd["command_id"])
    assert eng.mode == "DEGRADED" and eng.fault == "CONTROLLER_NACK"

    eng, t = boot()
    eng.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": other_dir(eng),
                        "duration_s": 60}, t)
    eng.drain_outbox()                        # command sent but never acknowledged
    eng.tick(t + 3.1)
    assert eng.mode == "DEGRADED" and eng.fault == "COMMAND_TIMEOUT"

    eng, t = boot()
    eng.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": other_dir(eng),
                        "duration_s": 60}, t)
    cmd = eng.drain_outbox()[-1]
    wrong = {d: "RED" for d in eng.directions}
    wrong[eng.directions[0]] = "GREEN"
    eng.on_controller_response("ACK", t, command_id=cmd["command_id"], reported_signals=wrong)
    assert eng.mode == "DEGRADED" and eng.fault == "STATE_DIVERGENCE"


def test_fail_safe_walks_to_all_red_and_reset_requires_online():
    eng, t = boot()
    eng.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": other_dir(eng), "duration_s": 60}, t)
    t = run(eng, t, 9)
    assert eng.phase == "GREEN"
    eng.on_controller_response("OFFLINE", t)
    eng._degrade(t, "TEST")
    for _ in range(40):          # controller silent: no ACKs, only timers
        t += 0.25
        eng.tick(t)
    assert eng.phase == "ALL_RED" and all(v == "RED" for v in eng.desired.values())
    with pytest.raises(CommandRejected) as ei:
        eng.handle_command({"type": "RESET_FAULT"}, t)
    assert ei.value.code == "CONTROLLER_OFFLINE"
    eng.on_controller_response("ONLINE", t)
    eng.handle_command({"type": "RESET_FAULT"}, t)
    t = run(eng, t, 3)
    assert eng.mode == "AUTOMATIC"


def test_late_or_stale_ack_ignored():
    eng, t = boot()
    assert eng.on_controller_response("ACK", t, command_id="T-999") == "IGNORED"


def test_dump_restore_roundtrip_and_recovery_is_legal():
    from app.domain.engine import JunctionEngine
    import json
    eng, t = boot()
    eng.ingest_event(ev("NORTH", vid="q1", seq=1), t)
    data = json.loads(json.dumps(eng.dump()))
    eng2 = JunctionEngine.restore(data)
    eng2.recover(t + 100)
    assert eng2.phase == "YELLOW" if data["phase"] == "GREEN" else True
    assert len(eng2.queues["NORTH"]) == 1 and eng2.actual == {d: "UNKNOWN" for d in eng2.directions}
    check_signals(eng2.desired, eng2.axes)
