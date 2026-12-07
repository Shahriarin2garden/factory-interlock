"""Per-junction configuration. Pure data, no framework imports."""
from dataclasses import dataclass, field, asdict, fields

VEHICLE_TYPES = ("EMERGENCY", "TRUCK", "FORKLIFT", "EMPLOYEE_VEHICLE")
# Priority order from the spec: EMERGENCY > TRUCK > FORKLIFT > EMPLOYEE_VEHICLE
PRIORITY_WEIGHT = {"EMERGENCY": 100, "TRUCK": 4, "FORKLIFT": 3, "EMPLOYEE_VEHICLE": 1}


def _default_axes():
    return {"NS": ["NORTH", "SOUTH"], "EW": ["EAST", "WEST"]}


@dataclass
class JunctionConfig:
    axes: dict = field(default_factory=_default_axes)
    yellow_s: float = 5.0          # hard invariant: >= 5
    all_red_s: float = 2.0         # hard invariant: >= 2
    min_green_s: float = 10.0
    max_green_s: float = 45.0
    ack_timeout_s: float = 3.0
    starvation_after_s: float = 30.0
    vehicle_retention_s: float = 3600.0   # keep vehicle sequence tombstones this long once cleared
    w_queue: float = 1.0
    w_priority: float = 2.0
    w_wait: float = 0.5
    w_starvation: float = 5.0
    switch_margin: float = 2.0     # hysteresis to avoid flapping
    default_manual_s: float = 30.0
    max_manual_s: float = 300.0
    auto_ack: bool = True          # simulated controller ACKs by itself

    @classmethod
    def from_dict(cls, data):
        known = {f.name for f in fields(cls)}
        unknown = set(data) - known
        if unknown:
            raise ValueError(f"unknown config keys: {sorted(unknown)}")
        cfg = cls(**data)
        cfg.validate()
        return cfg

    def to_dict(self):
        return asdict(self)

    def validate(self):
        if self.yellow_s < 5 or self.all_red_s < 2:
            raise ValueError("yellow_s must be >= 5 and all_red_s must be >= 2 (safety invariant)")
        if self.min_green_s <= 0 or self.max_green_s < self.min_green_s:
            raise ValueError("require 0 < min_green_s <= max_green_s")
        if self.ack_timeout_s <= 0 or self.max_manual_s <= 0 or self.default_manual_s <= 0:
            raise ValueError("timeouts must be positive")
        if not isinstance(self.axes, dict) or len(self.axes) < 2:
            raise ValueError("axes must define at least two conflicting axes")
        seen = set()
        for name, dirs in self.axes.items():
            if not dirs or not all(isinstance(d, str) and d for d in dirs):
                raise ValueError(f"axis {name} needs a non-empty list of direction names")
            for d in dirs:
                if d in seen:
                    raise ValueError(f"direction {d} appears in more than one axis")
                seen.add(d)
