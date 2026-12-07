"""Application service: one asyncio.Lock per junction serialises every mutation (actor-style),
persists after each step, and drives timers from a background task (no sleep in handlers)."""
import asyncio
import json
import logging
import time

from .controller import SimulatedController
from .db import ConcurrencyError, DuplicateError, Repo
from .domain.config import JunctionConfig
from .domain.engine import EngineError, JunctionEngine

log = logging.getLogger("runtime")


class JunctionRuntime:
    def __init__(self, repo: Repo, adapter: SimulatedController, clock=time.time, tick_interval=0.25,
                 concurrency_retries=5):
        self.repo, self.adapter, self.clock, self.tick_interval = repo, adapter, clock, tick_interval
        self.concurrency_retries = concurrency_retries
        self.engines, self.locks, self.versions, self.last_state = {}, {}, {}, {}
        self._create_lock = asyncio.Lock()
        self.sse_listeners: dict[str, list[asyncio.Queue]] = {}

    # ----- SSE pub/sub for real-time frontend updates -----
    def sse_subscribe(self, jid: str):
        q: asyncio.Queue = asyncio.Queue()
        self.sse_listeners.setdefault(jid, []).append(q)
        return q

    def sse_unsubscribe(self, jid: str, q: asyncio.Queue):
        qs = self.sse_listeners.get(jid, [])
        if q in qs:
            qs.remove(q)
        if not qs:
            self.sse_listeners.pop(jid, None)

    def sse_publish(self, jid: str, event: dict):
        for q in list(self.sse_listeners.get(jid, [])):
            try:
                q.put_nowait(event)
            except asyncio.QueueFull:
                pass

    # ----- lifecycle -----
    def start(self):
        """Load every junction from the DB and run crash recovery."""
        for row in self.repo.list_junctions():
            eng = JunctionEngine.restore(json.loads(row["state"]))
            self.engines[row["id"]] = eng
            self.versions[row["id"]] = row["version"]
            self.last_state[row["id"]] = row["state"]
            self.locks[row["id"]] = asyncio.Lock()
            self.adapter.register(row["id"], eng.config.auto_ack)
            now = self.clock()
            eng.recover(now)
            self._settle(row["id"], eng, now)

    async def run(self):
        while True:
            await asyncio.sleep(self.tick_interval)
            try:
                await self.tick_once()
            except Exception:   # keep the loop alive, log for operators
                log.exception("tick failed")

    async def tick_once(self):
        for jid in list(self.engines):
            async with self.locks[jid]:
                eng, now = self.engines[jid], self.clock()
                for j, resp in self.adapter.due(now):
                    if j == jid:
                        eng.on_controller_response(resp["result"], now, command_id=resp["command_id"])
                    else:
                        self.adapter.scheduled.append((now, j, resp["command_id"]))
                eng.tick(now)
                self._settle(jid, eng, now)

    # ----- persistence + controller dispatch (write-ahead: persist, then dispatch) -----
    def _commit(self, jid, eng, event_ids=()):
        state = json.dumps(eng.dump(), sort_keys=True)
        audit = eng.drain_audit()
        if state == self.last_state.get(jid) and not audit and not event_ids:
            return
        try:
            self.versions[jid] = self.repo.save_state(jid, state, self.versions[jid], audit, event_ids)
        except ConcurrencyError:
            eng.restore_audit(audit)   # keep the audit rows so the retry can persist them
            raise
        self.last_state[jid] = state
        if audit:                      # publish only after a successful persist
            self.sse_publish(jid, {"type": "AUDIT_BATCH", "events": audit})

    def _commit_with_retry(self, jid, eng, event_ids=()):
        """Persist, retrying on optimistic-lock conflict by reloading the current version.

        This is last-writer-wins across processes. Within one process the per-junction lock
        means a conflict can only come from another process writing the same row.
        """
        for attempt in range(self.concurrency_retries):
            try:
                self._commit(jid, eng, event_ids)
                return
            except ConcurrencyError:
                if attempt == self.concurrency_retries - 1:
                    raise
                latest = self.repo.get_version(jid)
                if latest is not None:
                    self.versions[jid] = latest
                log.warning("concurrency conflict on junction %s, retrying (%d/%d)",
                            jid, attempt + 1, self.concurrency_retries)

    def _settle(self, jid, eng, now, event_ids=()):
        while True:
            self._commit_with_retry(jid, eng, event_ids)
            event_ids = ()
            cmds = eng.drain_outbox()
            if not cmds:
                break
            for c in cmds:
                resp = self.adapter.dispatch(jid, c, now)
                if resp:
                    eng.on_controller_response(resp["result"], now, command_id=resp["command_id"])

    def _get(self, jid):
        if jid not in self.engines:
            raise EngineError("JUNCTION_NOT_FOUND", f"junction {jid} not found", 404)
        return self.engines[jid]

    # ----- use cases -----
    async def create_junction(self, jid, name, config_overrides):
        async with self._create_lock:
            if jid in self.engines:
                raise EngineError("JUNCTION_EXISTS", f"junction {jid} already exists", 409)
            try:
                cfg = JunctionConfig.from_dict(config_overrides or {})
            except (ValueError, TypeError) as e:
                raise EngineError("INVALID_CONFIG", str(e), 422)
            now = self.clock()
            eng = JunctionEngine(jid, name, cfg, now)
            try:
                self.repo.insert_junction(jid, name, json.dumps(eng.dump(), sort_keys=True), now)
            except DuplicateError:
                raise EngineError("JUNCTION_EXISTS", f"junction {jid} already exists", 409)
            self.engines[jid], self.versions[jid] = eng, 1
            self.last_state[jid] = json.dumps(eng.dump(), sort_keys=True)
            self.locks[jid] = asyncio.Lock()
            self.adapter.register(jid, cfg.auto_ack)
            async with self.locks[jid]:
                self._settle(jid, eng, now)
            return eng.snapshot(now)

    async def snapshot(self, jid):
        eng = self._get(jid)
        async with self.locks[jid]:
            snap = eng.snapshot(self.clock())
            snap["version"] = self.versions[jid]
            return snap

    async def list_junctions(self):
        return [{"id": j, "name": e.name, "mode": e.mode, "phase": e.phase} for j, e in sorted(self.engines.items())]

    async def ingest(self, jid, ev):
        eng = self._get(jid)
        async with self.locks[jid]:
            now = self.clock()
            if self.repo.event_seen(jid, ev["event_id"]):   # beyond the in-memory dedupe window
                return {"status": "DUPLICATE", "event_id": ev["event_id"]}
            try:
                res = eng.ingest_event(ev, now)
            finally:
                ids = (ev["event_id"],) if eng.seen.get(ev["event_id"]) else ()
                self._settle(jid, eng, now, ids)
            return res

    async def command(self, jid, cmd):
        eng = self._get(jid)
        async with self.locks[jid]:
            now = self.clock()
            try:
                return eng.handle_command(cmd, now)
            finally:
                self._settle(jid, eng, now)

    async def controller_ack(self, jid, result, command_id=None, delay_ms=0, reported_signals=None, auto_ack=None):
        eng = self._get(jid)
        async with self.locks[jid]:
            now = self.clock()
            out = {"status": "OK"}
            try:
                if auto_ack is not None:
                    self.adapter.auto_ack[jid] = auto_ack
                if result == "DELAYED_ACK":
                    cid = command_id or (eng.pending or {}).get("command_id")
                    if not cid:
                        raise EngineError("NO_PENDING_COMMAND", "nothing to acknowledge", 409)
                    self.adapter.schedule(jid, cid, max(0, delay_ms) / 1000.0, now)
                    out = {"status": "SCHEDULED", "command_id": cid, "delay_ms": delay_ms}
                else:
                    if result == "OFFLINE":
                        self.adapter.online[jid] = False
                    elif result == "ONLINE":
                        self.adapter.online[jid] = True
                    out["status"] = eng.on_controller_response(result, now, command_id, reported_signals)
            finally:
                self._settle(jid, eng, now)
            return out

    def history(self, jid, **filters):
        self._get(jid)
        return self.repo.history(jid, **filters)
