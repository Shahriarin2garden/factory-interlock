"""Deterministic phase scoring. See README section 2 for the formula."""
from .config import PRIORITY_WEIGHT


def axis_score(vehicles, now, cfg):
    """vehicles: iterable of (vehicle_type, arrived_at). Returns 0 when nobody waits.

    score = w_queue * queue_size
          + w_priority * sum(priority_weight(type))
          + w_wait * longest_wait_s
          + w_starvation * max(0, longest_wait_s - starvation_after_s)
    """
    vehicles = list(vehicles)
    if not vehicles:
        return 0.0
    q = len(vehicles)
    prio = sum(PRIORITY_WEIGHT[t] for t, _ in vehicles)
    longest = max(0.0, max(now - a for _, a in vehicles))
    starve = max(0.0, longest - cfg.starvation_after_s)
    return cfg.w_queue * q + cfg.w_priority * prio + cfg.w_wait * longest + cfg.w_starvation * starve
