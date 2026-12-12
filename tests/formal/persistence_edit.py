"""Exhaust the crash boundaries of the Windows workbench persistence edit protocol."""

from collections import deque
from itertools import permutations, product


def verify(old, new):
    # (SQLite registration, disk config, journal present, next edit step).
    # Interrupted SQL updates before commit have no durable effect.
    initial = (old, old, False, "journal")
    seen = {initial}
    pending = deque([initial])
    while pending:
        registered, disk, journal, step = pending.popleft()
        if not journal and disk != registered:
            raise AssertionError(("unrecoverable configuration", registered, disk, step))

        # Recovery may itself stop between the atomic config replacement and unlink.
        if journal:
            recovered = (registered, registered, False, "idle")
            recovery_steps = [(registered, registered, True, "recover"), recovered]
            if registered == disk:
                recovery_steps = [recovered]
        else:
            recovery_steps = [(registered, disk, False, "idle")]

        # These successors correspond to the three publications in edit_persistence.
        transitions = {
            "journal": (old, old, True, "config"),
            "config": (old, new, True, "commit"),
            "commit": (new, new, True, "idle"),
        }
        successors = list(recovery_steps)
        if step in transitions:
            successors.append(transitions[step])
        for state in successors:
            if state not in seen:
                seen.add(state)
                pending.append(state)

    clean = {(record, config) for record, config, journal, step in seen if step == "idle" and not journal}
    if clean != {(old, old), (new, new)}:
        raise AssertionError(("clean outcomes", clean))
    return len(seen)


if __name__ == "__main__":
    modes = list(product((False, True), repeat=2))
    counts = [verify(old, new) for old, new in permutations(modes, 2)]
    print(f"{len(counts)} edits, {sum(counts)} reachable model states")
