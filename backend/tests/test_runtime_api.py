import asyncio
import uuid
from datetime import datetime, timezone

from fastapi.testclient import TestClient

from app.controller import SimulatedController
from app.db import SqliteRepo
from app.main import create_app
from app.runtime import JunctionRuntime


def payload(direction="NORTH", vtype="TRUCK", etype="VEHICLE_ARRIVED", vid=None, seq=1, eid=None, jid="A"):
    return {"junction_id": jid, "event_id": eid or str(uuid.uuid4()), "event_type": etype,
            "vehicle_id": vid or str(uuid.uuid4()), "vehicle_type": vtype, "direction": direction,
            "sequence_no": seq, "timestamp": datetime.now(timezone.utc).isoformat()}


def test_concurrent_events_do_not_corrupt_state(tmp_path):
    async def go():
        t = [1000.0]
        rt = JunctionRuntime(SqliteRepo(str(tmp_path / "c.db")), SimulatedController(), clock=lambda: t[0])
        await rt.create_junction("A", "Junction A", {})
        dirs = ["NORTH", "SOUTH", "EAST", "WEST"]
        evs = [{**payload(dirs[i % 4], vid=f"v{i}"), "timestamp": "2026-01-01T00:00:00Z"} for i in range(80)]
        evs.append(evs[0])                                    # duplicate in the same burst
        res = await asyncio.gather(*[rt.ingest("A", e) for e in evs])
        snap = await rt.snapshot("A")
        assert sum(q["count"] for q in snap["queues"].values()) == 80
        assert [r["status"] for r in res].count("DUPLICATE") == 1
        assert len(rt.history("A", types=["VEHICLE_ARRIVED"], limit=1000)) == 80
    asyncio.run(go())


def test_crash_recovery_resumes_safely(tmp_path):
    path = str(tmp_path / "r.db")

    async def first():
        t = [1000.0]
        rt = JunctionRuntime(SqliteRepo(path), SimulatedController(), clock=lambda: t[0])
        await rt.create_junction("A", "Junction A", {})
        for _ in range(20):
            t[0] += 0.5
            await rt.tick_once()
        await rt.ingest("A", payload("NORTH", vid="q1"))
        await rt.ingest("A", payload("EAST", vid="q2"))
        snap = await rt.snapshot("A")
        rt.repo.close()                                        # "kill -9": nothing flushed on purpose
        return snap

    async def second():
        t = [5000.0]
        rt = JunctionRuntime(SqliteRepo(path), SimulatedController(), clock=lambda: t[0])
        rt.start()
        snap = await rt.snapshot("A")
        types = [h["type"] for h in rt.history("A", limit=1000)]
        assert "RECOVERY_START" in types
        return snap

    before = asyncio.run(first())
    after = asyncio.run(second())
    assert after["queues"]["NORTH"]["count"] == 1 and after["queues"]["EAST"]["count"] == 1
    greens = [d for d, s in after["desired_signals"].items() if s == "GREEN"]
    assert not greens or before["phase"] != "GREEN"           # never resumes straight into GREEN
    assert after["phase"] in ("YELLOW", "ALL_RED")


def test_api_end_to_end(tmp_path):
    with TestClient(create_app(str(tmp_path / "a.db"))) as c:
        assert c.get("/api/health").json() == {"status": "ok"}
        bad = c.post("/api/telemetry/events", json={"junction_id": "A", "event_id": ""})
        assert bad.status_code == 422 and bad.json()["error"]["code"] == "VALIDATION_ERROR"
        p = payload("NORTH", vid="x1")
        assert c.post("/api/telemetry/events", json=p).json()["status"] == "ACCEPTED"
        assert c.post("/api/telemetry/events", json=p).json()["status"] == "DUPLICATE"
        assert c.post("/api/telemetry/events", json=payload("UP")).status_code == 422
        assert c.get("/api/junctions/NOPE").status_code == 404
        snap = c.get("/api/junctions/A").json()
        assert snap["queues"]["NORTH"]["count"] == 1 and "desired_signals" in snap
        r1 = c.post("/api/junctions/A/commands", json={"type": "MANUAL_GREEN_REQUEST", "direction": "WEST", "operator_id": "a"})
        r2 = c.post("/api/junctions/A/commands", json={"type": "MANUAL_GREEN_REQUEST", "direction": "NORTH", "operator_id": "b"})
        assert r1.status_code == 200 and r2.status_code == 409 and r2.json()["error"]["code"] == "MANUAL_CONFLICT"
        assert c.post("/api/junctions/A/commands", json={"type": "SET_SIGNAL", "state": "GREEN"}).status_code == 422
        assert c.post("/api/controller/ack", json={"junction_id": "A", "result": "OFFLINE"}).status_code == 200
        new = c.post("/api/junctions", json={"id": "B", "name": "Junction B"})
        assert new.status_code == 201 and c.post("/api/junctions", json={"id": "B", "name": "x"}).status_code == 409
        assert c.post("/api/junctions", json={"id": "C", "name": "x", "config": {"yellow_s": 1}}).status_code == 422
        hist = c.get("/api/junctions/A/history", params={"type": "MANUAL_GREEN_REQUEST,COMMAND_REJECTED"}).json()
        assert {h["type"] for h in hist} == {"MANUAL_GREEN_REQUEST", "COMMAND_REJECTED"}
        assert [j["id"] for j in c.get("/api/junctions").json()] == ["A", "B"]


def test_api_command_idempotency(tmp_path):
    with TestClient(create_app(str(tmp_path / "idem.db"))) as c:
        body = {"type": "MANUAL_GREEN_REQUEST", "direction": "EAST",
                "operator_id": "a", "idempotency_key": "same-key"}
        r1 = c.post("/api/junctions/A/commands", json=body)
        r2 = c.post("/api/junctions/A/commands", json=body)
        assert r1.status_code == 200 and r2.status_code == 200
        assert r1.json() == r2.json()
        hist = c.get("/api/junctions/A/history", params={"type": "MANUAL_GREEN_REQUEST"}).json()
        assert len(hist) == 1
