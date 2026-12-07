import pytest

from app.domain.engine import CommandRejected
from tests.helpers import boot, ev, run


def test_command_idempotency_key_replays_result():
    eng, t = boot()
    eng.drain_audit()  # clear boot noise
    cmd = {"type": "MANUAL_GREEN_REQUEST", "direction": "EAST", "duration_s": 20,
           "operator_id": "op", "idempotency_key": "k1"}
    r1 = eng.handle_command(dict(cmd), t)
    r2 = eng.handle_command(dict(cmd), t)
    assert r1 == r2
    types = [a["type"] for a in eng.drain_audit()]
    assert types.count("MANUAL_GREEN_REQUEST") == 1
    assert types.count("COMMAND_DUPLICATE") == 1


def test_command_idempotency_replays_rejection():
    eng, t = boot()
    eng.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": "EAST",
                        "operator_id": "a", "idempotency_key": "k1"}, t)
    bad = {"type": "MANUAL_GREEN_REQUEST", "direction": "NORTH",
           "operator_id": "b", "idempotency_key": "k2"}
    with pytest.raises(CommandRejected) as e1:
        eng.handle_command(dict(bad), t)
    with pytest.raises(CommandRejected) as e2:
        eng.handle_command(dict(bad), t)
    assert e1.value.code == "MANUAL_CONFLICT" == e2.value.code


def test_command_results_survive_dump_restore():
    from app.domain.engine import JunctionEngine
    import json
    eng, t = boot()
    eng.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": "EAST",
                        "operator_id": "op", "idempotency_key": "k1"}, t)
    data = json.loads(json.dumps(eng.dump()))
    eng2 = JunctionEngine.restore(data)
    eng2.recover(t + 1)
    r = eng2.handle_command({"type": "MANUAL_GREEN_REQUEST", "direction": "EAST",
                             "operator_id": "op", "idempotency_key": "k1"}, t + 1)
    assert r["status"] == "ACCEPTED"


def test_vehicle_tombstones_are_pruned():
    eng, t = boot(vehicle_retention_s=10)
    eng.ingest_event(ev("NORTH", vid="old", seq=1), t)
    eng.ingest_event(ev("NORTH", etype="VEHICLE_CLEARED", vid="old", seq=2), t)
    eng.ingest_event(ev("SOUTH", vid="fresh", seq=1), t)
    assert "old" in eng.vehicles and "fresh" in eng.vehicles
    eng._prune_vehicles(t + 11)
    assert "old" not in eng.vehicles        # cleared and past retention
    assert "fresh" in eng.vehicles          # still queued, kept


def test_queued_vehicle_tombstone_never_pruned():
    eng, t = boot(vehicle_retention_s=10)
    eng.ingest_event(ev("NORTH", vid="waiting", seq=1), t)
    eng._prune_vehicles(t + 1000)
    assert "waiting" in eng.vehicles
