import asyncio
import uuid

from app.controller import SimulatedController
from app.db import SqliteRepo
from app.runtime import JunctionRuntime


def payload(direction="NORTH", vid="v1"):
    return {"junction_id": "A", "event_id": str(uuid.uuid4()), "event_type": "VEHICLE_ARRIVED",
            "vehicle_id": vid, "vehicle_type": "TRUCK", "direction": direction, "sequence_no": 1,
            "timestamp": "2026-01-01T00:00:00Z"}


def test_sse_publishes_audit_batches_on_mutation(tmp_path):
    async def go():
        rt = JunctionRuntime(SqliteRepo(str(tmp_path / "sse.db")), SimulatedController(), clock=lambda: 1000.0)
        await rt.create_junction("A", "Junction A", {})

        q = rt.sse_subscribe("A")
        await rt.ingest("A", payload())
        batch = q.get_nowait()
        assert batch["type"] == "AUDIT_BATCH"
        assert any(e["type"] == "VEHICLE_ARRIVED" for e in batch["events"])

        rt.sse_unsubscribe("A", q)
        assert not rt.sse_listeners.get("A")

    asyncio.run(go())


def test_sse_route_registered():
    from app.main import create_app
    app = create_app(db_path=":memory:")
    assert "/api/junctions/{jid}/events" in app.openapi()["paths"]
