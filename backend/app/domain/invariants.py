"""Safety invariants. Every desired-signal change passes through these checks."""


class SafetyViolation(Exception):
    pass


# Legal per-direction transitions. GREEN->RED is not here on purpose (must pass YELLOW).
LEGAL = {
    ("RED", "RED"), ("RED", "GREEN"), ("GREEN", "GREEN"),
    ("GREEN", "YELLOW"), ("YELLOW", "YELLOW"), ("YELLOW", "RED"),
}


def check_signals(signals, axes):
    """Invariant 1: never two conflicting axes green; one axis shows one colour."""
    green_axes = [a for a, ds in axes.items() if any(signals[d] == "GREEN" for d in ds)]
    if len(green_axes) > 1:
        raise SafetyViolation(f"conflicting greens: {green_axes}")
    for a, ds in axes.items():
        if len({signals[d] for d in ds}) > 1:
            raise SafetyViolation(f"signals disagree inside axis {a}")


def check_transition(prev, new, axes):
    """Invariant 2: GREEN->YELLOW->RED only, and RED->GREEN only out of a full ALL_RED."""
    for d in new:
        if (prev[d], new[d]) not in LEGAL:
            raise SafetyViolation(f"illegal transition {prev[d]}->{new[d]} on {d}")
        if prev[d] != "GREEN" and new[d] == "GREEN" and any(v != "RED" for v in prev.values()):
            raise SafetyViolation("GREEN is only allowed after ALL_RED")
