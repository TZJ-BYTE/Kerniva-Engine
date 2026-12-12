"""Bounded model of two HSET edits on x and an independent SET on y in one stripe.

A bit marks each distinct field edit or replacement. Begin reserves space
and stages a private copy. Completion publishes or discards it atomically.
Reads are side-effect-free probes at every state. Denied reservations may retry.
Assume resident keys, no TTL or eviction, and no exclusive lifecycle waiter.
This checks a protocol, not Go locks, scheduling fairness, actual heap usage,
exclusive fallback, log order, crashes or recovery.
"""

from collections import deque
from typing import NamedTuple


# (key, reservation including scratch, resident size change on success).
# W0 + W1 fit but conflict on x. W0 + W2 exceed the budget. W1 + W2 fit exactly.
WRITES = ((0, 4, 2), (0, 3, -1), (1, 4, 1))
BASE, LIMIT = 4, 11


class State(NamedTuple):
    # Each entry is idle, failed, committed, or a private field mask (int).
    writes: tuple = ("idle",) * len(WRITES)
    values: tuple = (0, 0)
    versions: tuple = (0, 0)
    used: int = BASE


def put(items, i, value):
    return items[:i] + (value,) + items[i + 1:]


def successors(s, active, fault):
    for i, (key, reserve, delta) in enumerate(WRITES):
        if s.writes[i] == "idle":
            if fault != "skip key wait" and any(WRITES[j][0] == key for j in active):
                continue
            if fault != "skip budget" and s.used + reserve > LIMIT:
                continue
            staged = (0 if fault == "lose prior" else s.values[key]) | (1 << i)
            yield f"begin W{i}", s._replace(writes=put(s.writes, i, staged), used=s.used + reserve)
        elif i in active:
            released = s.used - reserve
            versions = put(s.versions, key, s.versions[key] + 1)
            yield f"fail W{i}", s._replace(
                writes=put(s.writes, i, "failed"),
                used=s.used if fault == "leak" else released,
                versions=versions if fault == "bump on failure" else s.versions,
            )
            yield f"commit W{i}", State(
                put(s.writes, i, "committed"), put(s.values, key, s.writes[i]),
                versions, released + delta,
            )


def verify(fault=None):
    initial = State()
    seen = {initial}
    queue = deque([(initial, ())])
    outcomes = set()
    overlap = False
    while queue:
        s, trace = queue.popleft()
        active = [i for i, w in enumerate(s.writes) if isinstance(w, int)]
        committed = [i for i, w in enumerate(s.writes) if w == "committed"]
        expected = BASE + sum(WRITES[i][2] for i in committed)
        expected += sum(WRITES[i][1] for i in active)
        if s.used != expected or not 0 <= s.used <= LIMIT:
            return trace, f"budget used={s.used}, expected={expected}, limit={LIMIT}"

        overlap |= len(active) > 1
        for key in (0, 1):
            owners = [i for i in active if WRITES[i][0] == key]
            if len(owners) > 1:
                return trace, "overlapping writes to one key"
            mask = sum(1 << i for i in committed if WRITES[i][0] == key)
            if s.versions[key] != mask.bit_count():
                return trace, "incorrect WATCH version"

            # A waiting reader releases the stripe. Probe both keys even if
            # another reader is waiting. A probe need not change the state.
            observed = s.values[key]
            if owners and fault == "expose private":
                observed = s.writes[owners[0]]
            elif owners or (active and fault == "hold stripe"):
                observed = None
            if observed != (None if owners else mask):
                reason = "unrelated read blocked" if observed is None else "incorrect read"
                return trace + (f"read {key}",), reason

        if not active and "idle" not in s.writes:
            outcomes.add(s.writes)
        for step, state in successors(s, active, fault):
            if state not in seen:
                seen.add(state)
                queue.append((state, trace + (step,)))

    if not overlap or len(outcomes) != 2 ** len(WRITES):
        raise AssertionError("missing concurrent reservations or terminal outcomes")
    print(f"{len(seen)} reachable states, {len(outcomes)} terminal outcomes")


if __name__ == "__main__":
    error = verify()
    if error:
        raise AssertionError(error)
    for fault in ("skip key wait", "skip budget", "leak", "bump on failure",
                  "hold stripe", "expose private", "lose prior"):
        example = verify(fault)
        if not example:
            raise AssertionError(f"undetected fault: {fault}")
        steps, reason = example
        print(f"{fault}: {' -> '.join(steps)} ({reason})")
