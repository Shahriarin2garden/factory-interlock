import asyncio
import uuid

from app.controller import SimulatedController
from app.db import SqliteRepo
from app.runtime import JunctionRuntime


def payload(direction="NORTH", vid="v1", eid=None):
    return {"junction_id": "A", "event_id": eid or str(uuid.uuid4()), "event_type": "VEHICLE_ARRIVED",
            "vehicle_id": vid, "vehicle_type": "TRUCK", "direction": direction, "sequence_no": 1,
            "timestamp": "2026-01-01T00:00:00Z"}


def test_commit_retries_after_optimistic_lock_conflict(tmp_path):
    """Simulating a second writer bumping the version must not crash; the retry reloads and succeeds."""

    async def go():
        t = [1000.0]
        repo = SqliteRepo(str(tmp_path / "retry.db"))
        rt = JunctionRuntime(repo, SimulatedController(), clock=lambda: t[0])
        await rt.create_junction("A", "Junction A", {})

        # Another process bumps the row without changing state: runtime's cached version is now stale.
        with repo.conn:
            repo.conn.execute("UPDATE junctions SET version=version+1 WHERE id='A'")

        res = await rt.ingest("A", payload())
        assert res["status"] == "ACCEPTED"

        # The event was persisted despite the conflict (retry reloaded the version).
        types = [h["type"] for h in rt.history("A", limit=1000)]
        assert "VEHICLE_ARRIVED" in types
        snap = await rt.snapshot("A")
        assert snap["queues"]["NORTH"]["count"] == 1
        assert rt.versions["A"] == repo.get_version("A")
        repo.close()

    asyncio.run(go())


def test_retry_gives_up_after_max_attempts(tmp_path):
    """A repo that always conflicts must surface the error after exhausting retries."""

    class AlwaysConflict(SqliteRepo):
        def save_state(self, *a, **kw):
            from app.db import ConcurrencyError
            raise ConcurrencyError("always")

    async def go():
        repo = AlwaysConflict(str(tmp_path / "always.db"))
        rt = JunctionRuntime(repo, SimulatedController(), clock=lambda: 1000.0, concurrency_retries=3)
        from app.db import ConcurrencyError
        import pytest
        with pytest.raises(ConcurrencyError):
            await rt.create_junction("A", "Junction A", {})
        repo.close()

    asyncio.run(go())
