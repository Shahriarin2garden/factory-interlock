from datetime import datetime, timezone
from itertools import count

from app.domain.config import JunctionConfig
from app.domain.engine import JunctionEngine

_ids = count(1)


def make_engine(**cfg):
    return JunctionEngine("T", "Test", JunctionConfig.from_dict(cfg), 0.0)


def ack_all(eng, now):
    for c in eng.drain_outbox():
        eng.on_controller_response("ACK", now, command_id=c["command_id"])


def run(eng, t, seconds, step=0.25, on_step=None):
    """Advance fake time, auto-ACKing like a healthy controller. Returns new time."""
    end = t + seconds
    while t < end - 1e-9:
        t += step
        eng.tick(t)
        ack_all(eng, t)
        eng.tick(t)
        ack_all(eng, t)
        if on_step:
            on_step(t)
    return t


def ev(direction, vtype="TRUCK", etype="VEHICLE_ARRIVED", vid=None, seq=1, eid=None):
    n = next(_ids)
    return {"event_id": eid or f"e{n}", "event_type": etype, "vehicle_id": vid or f"v{n}",
            "vehicle_type": vtype, "direction": direction, "sequence_no": seq,
            "timestamp": datetime.now(timezone.utc).isoformat()}


def boot(**cfg):
    eng = make_engine(**cfg)
    ack_all(eng, 0.0)
    t = run(eng, 0.0, 2.5)
    return eng, t
