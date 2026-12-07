"""Framework-agnostic junction state machine.

No HTTP, no DB, no threads, no sleeping. Time is always passed in as `now` (seconds),
so the engine is deterministic and testable with a fake clock.
The engine is NOT thread-safe by itself: the runtime serialises access per junction.
"""
from collections import OrderedDict

from .config import JunctionConfig, VEHICLE_TYPES
from .invariants import SafetyViolation, check_signals, check_transition
from .scoring import axis_score

SEEN_LIMIT = 5000
COMMAND_LIMIT = 1000
VEHICLE_PRUNE_THRESHOLD = 5000
LEGAL_PHASES = {("GREEN", "YELLOW"), ("YELLOW", "ALL_RED"), ("ALL_RED", "GREEN")}
STATE_FIELDS = ("id", "name", "mode", "phase", "axis", "next_axis", "phase_started_at", "desired",
                "actual", "queues", "vehicles", "pending", "cmd_seq", "controller_status",
                "manual", "fault", "command_results")


class EngineError(Exception):
    def __init__(self, code, message, http=422):
        super().__init__(message)
        self.code, self.message, self.http = code, message, http


class CommandRejected(EngineError):
    def __init__(self, code, message, http=409):
        super().__init__(code, message, http)


class JunctionEngine:
    def __init__(self, junction_id, name, config, now):
        self.id, self.name, self.config = junction_id, name, config
        self._index()
        self.mode = "AUTOMATIC"            # AUTOMATIC | MANUAL | EMERGENCY | DEGRADED
        self.phase = "ALL_RED"             # GREEN | YELLOW | ALL_RED
        self.axis = None                   # axis that is (or was last) green
        self.next_axis = None
        self.phase_started_at = now
        self.desired = {d: "RED" for d in self.directions}
        self.actual = {d: "UNKNOWN" for d in self.directions}
        self.queues = {d: {} for d in self.directions}   # direction -> {vehicle_id: info}
        self.vehicles = {}                 # vehicle_id -> highest sequence_no processed
        self.pending = None                # command sent to controller, not yet ACKed
        self.cmd_seq = 0
        self.controller_status = "ONLINE"
        self.manual = None
        self.fault = None
        self.command_results = OrderedDict()   # idempotency_key -> cached result
        self.seen = OrderedDict()
        self._audit_buf, self._outbox = [], []
        self._audit(now, "JUNCTION_CREATED", payload={"config": config.to_dict()})
        self._issue_command(now)

    # ---------- construction / persistence ----------
    def _index(self):
        self.axes = self.config.axes
        self.dir_axis = {d: a for a, ds in self.axes.items() for d in ds}
        self.directions = list(self.dir_axis)

    def dump(self):
        out = {k: getattr(self, k) for k in STATE_FIELDS}
        out["config"] = self.config.to_dict()
        out["seen"] = list(self.seen)
        return out

    @classmethod
    def restore(cls, data):
        e = cls.__new__(cls)
        e.config = JunctionConfig.from_dict(data["config"])
        e._index()
        for k in STATE_FIELDS:
            if k == "command_results":
                e.command_results = OrderedDict(data.get("command_results") or {})
            else:
                setattr(e, k, data[k])
        e.seen = OrderedDict((i, True) for i in data.get("seen", []))
        e._audit_buf, e._outbox = [], []
        return e

    def drain_audit(self):
        out, self._audit_buf = self._audit_buf, []
        return out

    def restore_audit(self, events):
        """Put drained audit rows back ahead of newer ones (used when a persist fails and is retried)."""
        if events:
            self._audit_buf[0:0] = events

    def drain_outbox(self):
        out, self._outbox = self._outbox, []
        return out

    def _audit(self, now, type_, direction=None, payload=None):
        self._audit_buf.append({"ts": now, "type": type_, "direction": direction,
                                "mode": self.mode, "payload": payload or {}})

    # ---------- crash recovery ----------
    def recover(self, now):
        """Called once after restore(). Never trusts persisted `actual`; resumes via a legal sequence."""
        self._audit(now, "RECOVERY_START", payload={"phase": self.phase, "axis": self.axis,
                                                    "desired": self.desired, "pending": self.pending})
        # Normalise legacy tombstone format (vehicle_id -> int) to the timestamped form.
        for vid, val in list(self.vehicles.items()):
            if not isinstance(val, dict):
                self.vehicles[vid] = {"seq": val, "seen_at": now}
        self.actual = {d: "UNKNOWN" for d in self.directions}
        self.pending = None
        if self.manual and self.manual["expires_at"] <= now:
            self._audit(now, "MANUAL_EXPIRED", payload={"during": "recovery"})
            self.manual = None
            if self.mode == "MANUAL":
                self.mode = "AUTOMATIC"
        if self.phase == "GREEN":
            # The controller may be showing GREEN or already YELLOW. Re-sending YELLOW is legal either way.
            self._enter("YELLOW", self.axis, now, "RECOVERY")
        else:
            # YELLOW and ALL_RED restart their full timer (conservative, never shorter than required).
            self.phase_started_at = now
            self._issue_command(now)

    # ---------- scoring helpers ----------
    def _axis_vehicles(self, axis):
        return [(v["vehicle_type"], v["arrived_at"]) for d in self.axes[axis] for v in self.queues[d].values()]

    def _score(self, axis, now):
        return axis_score(self._axis_vehicles(axis), now, self.config)

    def _best_axis(self, now):
        return max(sorted(self.axes), key=lambda a: self._score(a, now))  # ties -> first by name

    def _emergency_axis(self):
        best = None
        for d, q in self.queues.items():
            for v in q.values():
                if v["vehicle_type"] == "EMERGENCY" and (best is None or v["arrived_at"] < best[0]):
                    best = (v["arrived_at"], self.dir_axis[d])
        return best[1] if best else None

    # ---------- signals / commands to controller ----------
    def _signals_for(self, phase, axis):
        sig = {d: "RED" for d in self.directions}
        if phase in ("GREEN", "YELLOW"):
            for d in self.axes[axis]:
                sig[d] = phase
        return sig

    def _issue_command(self, now):
        self.cmd_seq += 1
        cmd = {"command_id": f"{self.id}-{self.cmd_seq}", "signals": dict(self.desired), "sent_at": now}
        self.pending = cmd
        self._outbox.append(dict(cmd))
        self._audit(now, "CONTROLLER_COMMAND_SENT", payload={"command_id": cmd["command_id"], "signals": cmd["signals"]})

    def _enter(self, phase, axis, now, reason):
        """The only place desired signals change. Enforces invariants 1 and 2."""
        if phase != self.phase:
            if (self.phase, phase) not in LEGAL_PHASES:
                raise SafetyViolation(f"illegal phase change {self.phase}->{phase}")
            held = {"GREEN": 0.0, "YELLOW": self.config.yellow_s, "ALL_RED": self.config.all_red_s}[self.phase]
            if now - self.phase_started_at < held - 1e-9:
                raise SafetyViolation(f"{self.phase} must last {held}s before {phase}")
            if phase == "YELLOW" and axis != self.axis:
                raise SafetyViolation("YELLOW must be for the axis that was green")
        new = self._signals_for(phase, axis)
        check_signals(new, self.axes)
        check_transition(self.desired, new, self.axes)
        prev = self.phase
        self.desired, self.phase, self.phase_started_at = new, phase, now
        if phase != "ALL_RED":
            self.axis = axis
        self._audit(now, "PHASE_CHANGE", payload={"from": prev, "to": phase, "axis": axis, "reason": reason})
        self._issue_command(now)

    def on_controller_response(self, result, now, command_id=None, reported_signals=None):
        if result == "OFFLINE":
            self.controller_status = "OFFLINE"
            self._audit(now, "CONTROLLER_OFFLINE")
            return "OFFLINE"
        if result == "ONLINE":
            self.controller_status = "ONLINE"
            self._audit(now, "CONTROLLER_ONLINE")
            return "ONLINE"
        if result not in ("ACK", "NACK"):
            raise EngineError("BAD_RESULT", f"unknown controller result {result}")
        if not self.pending or (command_id and command_id != self.pending["command_id"]):
            self._audit(now, "CONTROLLER_RESPONSE_IGNORED", payload={"result": result, "command_id": command_id})
            return "IGNORED"
        cmd, self.pending = self.pending, None
        if result == "NACK":
            self._audit(now, "CONTROLLER_NACK", payload={"command_id": cmd["command_id"]})
            self._degrade(now, "CONTROLLER_NACK")
            return "NACK"
        reported = reported_signals or cmd["signals"]
        if set(reported) != set(self.directions):
            raise EngineError("BAD_REPORTED_SIGNALS", "reported_signals must cover every direction")
        self.actual = dict(reported)
        self.controller_status = "ONLINE"
        self._audit(now, "CONTROLLER_ACK", payload={"command_id": cmd["command_id"], "actual": self.actual})
        if reported != cmd["signals"]:
            self._degrade(now, "STATE_DIVERGENCE")
        return "ACK"

    def _degrade(self, now, reason):
        if self.mode == "DEGRADED":
            return
        self.mode, self.fault, self.manual = "DEGRADED", reason, None
        self._audit(now, "MODE_CHANGE", payload={"to": "DEGRADED", "reason": reason})

    # ---------- telemetry ----------
    def ingest_event(self, ev, now):
        eid = ev["event_id"]
        if eid in self.seen:
            self._audit(now, "EVENT_DUPLICATE", ev.get("direction"), {"event_id": eid})
            return {"status": "DUPLICATE", "event_id": eid}
        d = ev["direction"]
        if d not in self.queues:
            raise EngineError("UNKNOWN_DIRECTION", f"direction {d} does not exist on junction {self.id}")
        if ev["vehicle_type"] not in VEHICLE_TYPES:
            raise EngineError("UNKNOWN_VEHICLE_TYPE", f"unknown vehicle_type {ev['vehicle_type']}")
        self.seen[eid] = True
        while len(self.seen) > SEEN_LIMIT:
            self.seen.popitem(last=False)
        vid, seq = ev["vehicle_id"], ev["sequence_no"]
        info = {"event_id": eid, "vehicle_id": vid, "sequence_no": seq, "vehicle_type": ev["vehicle_type"]}
        prev = self.vehicles.get(vid)
        prev_seq = prev["seq"] if isinstance(prev, dict) else (prev if prev is not None else -1)
        if seq <= prev_seq:
            self._audit(now, "EVENT_STALE", d, info)   # out-of-order or replayed: never applied
            return {"status": "STALE", "event_id": eid}
        self.vehicles[vid] = {"seq": seq, "seen_at": now}
        if ev["event_type"] == "VEHICLE_ARRIVED":
            for q in self.queues.values():
                q.pop(vid, None)
            self.queues[d][vid] = {"vehicle_type": ev["vehicle_type"], "arrived_at": now, "sequence_no": seq}
            self._audit(now, "VEHICLE_ARRIVED", d, info)
        else:
            removed = [q.pop(vid, None) for q in self.queues.values()]
            info["was_queued"] = any(r is not None for r in removed)
            self._audit(now, "VEHICLE_CLEARED", d, info)
        self._update_mode(now)
        self.tick(now)
        return {"status": "ACCEPTED", "event_id": eid, "queue_size": len(self.queues[d])}

    def _prune_vehicles(self, now):
        """Drop old sequence tombstones for vehicles that are no longer queued.

        A queued vehicle keeps its tombstone so a stale ARRIVED cannot reset its arrival time.
        Cleared vehicles older than vehicle_retention_s are forgotten to bound memory.
        """
        retention = self.config.vehicle_retention_s
        queued = {vid for q in self.queues.values() for vid in q}
        for vid in list(self.vehicles):
            entry = self.vehicles[vid]
            seen_at = entry["seen_at"] if isinstance(entry, dict) else now
            if vid not in queued and now - seen_at > retention:
                del self.vehicles[vid]

    # ---------- operator commands ----------
    def handle_command(self, cmd, now):
        t = cmd["type"]
        key = cmd.get("idempotency_key")
        if key and key in self.command_results:
            cached = self.command_results[key]
            self._audit(now, "COMMAND_DUPLICATE", cmd.get("direction"), {"idempotency_key": key})
            if cached.get("ok"):
                return cached["result"]
            raise CommandRejected(cached["code"], cached["message"], cached.get("http", 409))
        try:
            if t == "MANUAL_GREEN_REQUEST":
                res = self._manual_green(cmd, now)
            elif t == "RETURN_TO_AUTOMATIC":
                res = self._return_to_auto(now)
            elif t == "RESET_FAULT":
                res = self._reset_fault(now)
            else:
                raise CommandRejected("UNKNOWN_COMMAND", f"unknown command {t}", 400)
        except CommandRejected as e:
            if key:
                self._remember_command(key, {"ok": False, "code": e.code, "message": e.message, "http": e.http})
            self._audit(now, "COMMAND_REJECTED", cmd.get("direction"), {"command": t, "code": e.code, "message": e.message})
            raise
        except EngineError as e:
            self._audit(now, "COMMAND_REJECTED", cmd.get("direction"), {"command": t, "code": e.code, "message": e.message})
            raise
        if key:
            self._remember_command(key, {"ok": True, "result": res})
        self._update_mode(now)
        self.tick(now)
        return res

    def _remember_command(self, key, entry):
        self.command_results[key] = entry
        self.command_results.move_to_end(key)
        while len(self.command_results) > COMMAND_LIMIT:
            self.command_results.popitem(last=False)

    def _manual_green_request(self, cmd):
        target = cmd.get("direction") or cmd.get("axis")
        axis = self.dir_axis.get(target) or (target if target in self.axes else None)
        if axis is None:
            raise EngineError("UNKNOWN_DIRECTION", "MANUAL_GREEN_REQUEST needs a valid direction or axis")
        return axis

    def _manual_green(self, cmd, now):
        axis = self._manual_green_request(cmd)
        if self.mode in ("EMERGENCY", "DEGRADED"):
            raise CommandRejected("MODE_LOCKED", f"manual override is not allowed while in {self.mode}")
        op = cmd.get("operator_id") or "operator"
        if self.manual and self.manual["operator_id"] != op:
            raise CommandRejected("MANUAL_CONFLICT", f"manual override already held by {self.manual['operator_id']}")
        dur = float(cmd.get("duration_s") or self.config.default_manual_s)
        if dur <= 0:
            raise EngineError("BAD_DURATION", "duration_s must be positive")
        dur = min(dur, self.config.max_manual_s)
        self.manual = {"axis": axis, "operator_id": op, "expires_at": now + dur}
        self.mode = "MANUAL"
        self._audit(now, "MANUAL_GREEN_REQUEST", cmd.get("direction"), {"axis": axis, "operator_id": op, "duration_s": dur})
        return {"status": "ACCEPTED", "axis": axis, "expires_in_s": dur}

    def _return_to_auto(self, now):
        if self.mode in ("EMERGENCY", "DEGRADED"):
            raise CommandRejected("MODE_LOCKED", f"cannot return to automatic while in {self.mode}")
        if self.mode != "MANUAL":
            return {"status": "NOOP"}
        self.manual, self.mode = None, "AUTOMATIC"
        self._audit(now, "RETURN_TO_AUTOMATIC")
        return {"status": "ACCEPTED"}

    def _reset_fault(self, now):
        if self.mode != "DEGRADED":
            raise CommandRejected("NOT_DEGRADED", "no fault to reset")
        if self.controller_status != "ONLINE":
            raise CommandRejected("CONTROLLER_OFFLINE", "controller must be ONLINE before resetting the fault")
        if self.phase != "ALL_RED":
            raise CommandRejected("SAFE_STOP_IN_PROGRESS", "wait until the junction reaches ALL_RED")
        self.mode, self.fault, self.phase_started_at = "AUTOMATIC", None, now
        self._audit(now, "FAULT_RESET")
        self._issue_command(now)   # re-assert ALL_RED, needs a fresh ACK
        return {"status": "ACCEPTED"}

    # ---------- mode + scheduler ----------
    def _update_mode(self, now):
        if self.mode == "DEGRADED":
            return
        em = self._emergency_axis()
        if em and self.mode != "EMERGENCY":
            if self.mode == "MANUAL":
                self._audit(now, "MANUAL_PREEMPTED", payload={"by": "EMERGENCY", "operator_id": self.manual["operator_id"]})
                self.manual = None
            self.mode = "EMERGENCY"
            self._audit(now, "MODE_CHANGE", payload={"to": "EMERGENCY", "axis": em})
        elif not em and self.mode == "EMERGENCY":
            self.mode = "AUTOMATIC"
            self._audit(now, "MODE_CHANGE", payload={"to": "AUTOMATIC", "reason": "emergency cleared"})

    def _expire_manual(self, now):
        if self.manual and now >= self.manual["expires_at"]:
            self._audit(now, "MANUAL_EXPIRED", payload={"operator_id": self.manual["operator_id"]})
            self.manual = None
            if self.mode == "MANUAL":
                self.mode = "AUTOMATIC"

    def _target(self, now):
        """Which axis should be green next, and why. None means: leave things as they are."""
        if self.mode == "EMERGENCY":
            return self._emergency_axis(), "EMERGENCY_PREEMPTION"
        if self.mode == "MANUAL":
            return self.manual["axis"], "MANUAL_OVERRIDE"
        if self.phase != "GREEN":
            return None, None
        elapsed = now - self.phase_started_at
        if elapsed < self.config.min_green_s:
            return None, None
        others = [a for a in sorted(self.axes) if a != self.axis]
        cand = max(others, key=lambda a: self._score(a, now))
        if self._score(cand, now) <= 0:
            return None, None                      # nobody else is waiting, stay green
        if elapsed >= self.config.max_green_s:
            return cand, "MAX_GREEN"
        if self._score(cand, now) > self._score(self.axis, now) + self.config.switch_margin:
            return cand, "SCORE"
        return None, None

    def tick(self, now):
        """Advance timers. Called after every mutation and by the runtime's background loop."""
        if len(self.vehicles) > VEHICLE_PRUNE_THRESHOLD:
            self._prune_vehicles(now)
        if self.pending and now - self.pending["sent_at"] >= self.config.ack_timeout_s:
            self._audit(now, "COMMAND_TIMEOUT", payload={"command_id": self.pending["command_id"]})
            self.pending = None
            self._degrade(now, "COMMAND_TIMEOUT")
        if self.mode == "DEGRADED":
            return self._safe_stop(now)
        if self.pending:
            return                                   # wait for the controller before the next step
        if self.actual != self.desired:
            return self._degrade(now, "DESIRED_ACTUAL_DIVERGENCE")
        self._expire_manual(now)
        self._update_mode(now)
        target, reason = self._target(now)
        elapsed = now - self.phase_started_at
        try:
            if self.phase == "GREEN":
                if target is not None and target != self.axis:
                    self.next_axis = target
                    self._enter("YELLOW", self.axis, now, reason)
            elif self.phase == "YELLOW":
                if elapsed >= self.config.yellow_s:
                    self.next_axis = target or self.next_axis
                    self._enter("ALL_RED", self.axis, now, "CLEARANCE")
            elif elapsed >= self.config.all_red_s:
                axis = target or self.next_axis or self._best_axis(now)
                self.next_axis = None
                self._enter("GREEN", axis, now, reason or "SCHEDULED")
        except SafetyViolation as e:
            self._audit(now, "SAFETY_VIOLATION_BLOCKED", payload={"message": str(e)})
            self._degrade(now, "SAFETY_VIOLATION")

    def _safe_stop(self, now):
        """DEGRADED: walk to ALL_RED through the legal sequence and stay there."""
        elapsed = now - self.phase_started_at
        try:
            if self.phase == "GREEN":
                self._enter("YELLOW", self.axis, now, "FAIL_SAFE")
            elif self.phase == "YELLOW" and elapsed >= self.config.yellow_s:
                self._enter("ALL_RED", self.axis, now, "FAIL_SAFE")
        except SafetyViolation as e:
            self._audit(now, "SAFETY_VIOLATION_BLOCKED", payload={"message": str(e)})

    # ---------- read model ----------
    def snapshot(self, now):
        el = max(0.0, now - self.phase_started_at)
        hold = {"GREEN": None, "YELLOW": self.config.yellow_s, "ALL_RED": self.config.all_red_s}[self.phase]
        return {
            "junction_id": self.id, "name": self.name, "mode": self.mode, "phase": self.phase,
            "axis": self.axis, "next_axis": self.next_axis,
            "phase_elapsed_s": round(el, 2),
            "phase_remaining_s": None if hold is None else round(max(0.0, hold - el), 2),
            "desired_signals": self.desired, "actual_signals": self.actual,
            "controller_status": self.controller_status, "pending_command": self.pending,
            "queues": {d: {"count": len(q), "vehicles": [
                {"vehicle_id": vid, "vehicle_type": v["vehicle_type"], "waited_s": round(now - v["arrived_at"], 1)}
                for vid, v in q.items()]} for d, q in self.queues.items()},
            "scores": {a: round(self._score(a, now), 2) for a in self.axes},
            "manual": self.manual, "fault": self.fault, "config": self.config.to_dict(),
        }
