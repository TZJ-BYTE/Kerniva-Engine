"""Bounded protocol for an exclusive EXEC or a two-call Lua script.

A and B are written in separate durable operations. C is a live, unrelated
key. One arbitrary point reader may retain a reference across a writer step.
A direct DB caller is entitled to operation isolation only. A server reader
must also see no compound prefix. Future undeclared Lua keys can be read
before first use. A failed call rolls back only that call.

RW locks are modeled as admission/drain conditions. This does not model Go
memory ordering, starvation, TTL, crashes or the private-write protocol.
"""

from collections import deque
from typing import NamedTuple

A, B, C = 1, 2, 4
QUEUED, EDIT_A, SYNC_A, BETWEEN, EDIT_B, SYNC_B, DONE = range(7)


class State(NamedTuple):
    phase: int = QUEUED
    resident: int = 0
    committed: int = 0
    reader: int = 0
    external: bool = False


def admit(s, key, external, script, fault):
    if s.phase in (EDIT_A, EDIT_B):
        return False
    if external:
        if s.phase == QUEUED and fault == "wait for queued writer":
            return False
        if script and s.phase == BETWEEN:
            return False
        if s.phase not in (QUEUED, DONE):
            scope = A if script and s.phase == SYNC_A else A | B
            if fault == "forget previous" and s.phase == SYNC_B:
                scope &= ~A
            if fault == "miss future" and s.phase == SYNC_A:
                scope &= ~B
            if scope & key:
                return False
    frozen = {SYNC_A: A, SYNC_B: B}.get(s.phase, 0)
    if fault == "hold resident" and frozen:
        return False
    return fault == "ignore rollback set" or not (key & frozen)


def successors(s, fault):
    if s.reader:
        yield "finish copy", s._replace(reader=0, external=False)
    if s.phase in (QUEUED, BETWEEN):
        if s.reader and fault != "edit without draining":
            return
        key = A if s.phase == QUEUED else B
        yield f"edit {key}", s._replace(phase=s.phase + 1, resident=s.resident | key)
    elif s.phase in (EDIT_A, EDIT_B):
        yield "freeze", s._replace(phase=s.phase + 1)
    elif s.phase in (SYNC_A, SYNC_B) and not s.reader:
        yield "commit", State(s.phase + 1, s.resident, s.resident)
        old = s.resident if fault == "skip rollback" else s.committed
        yield "fail", State(s.phase + 1, old, s.committed)


def verify(script, fault=None):
    initial = State()
    seen, outcomes = {initial}, set()
    todo = deque([(initial, ())])
    while todo:
        s, steps = todo.popleft()
        if s.reader and s.phase in (EDIT_A, EDIT_B):
            return steps, "writer edits while a copy is active"
        if s.phase == DONE:
            outcomes.add(s.committed)
        choices = list(successors(s, fault))
        if not s.reader:
            for external in (False, True):
                for key in (A, B, C):
                    label = f"{'server' if external else 'direct'} read {key}"
                    if not admit(s, key, external, script, fault):
                        if key == C and s.phase in (QUEUED, SYNC_A, SYNC_B):
                            return steps + (label,), "unrelated reader blocked"
                        continue
                    if (s.resident ^ s.committed) & key:
                        return steps + (label,), "uncommitted or failed value"
                    if external and QUEUED < s.phase < DONE:
                        if s.resident & key:
                            return steps + (label,), "visible compound prefix"
                        if not script and key in (A, B):
                            return steps + (label,), "missing EXEC reservation"
                    choices.append((label, s._replace(reader=key, external=external)))
        for label, nxt in choices:
            if nxt not in seen:
                seen.add(nxt)
                todo.append((nxt, steps + (label,)))
    if outcomes != {0, A, B, A | B}:
        raise AssertionError("missing durable outcome")
    print(f"{'Lua' if script else 'EXEC'}: {len(seen)} states, {len(outcomes)} outcomes")


if __name__ == "__main__":
    for script in (False, True):
        error = verify(script)
        if error:
            raise AssertionError(error)
        for fault in ("forget previous", "miss future", "wait for queued writer", "hold resident",
                      "edit without draining", "ignore rollback set", "skip rollback"):
            if script and fault == "miss future":
                continue
            example = verify(script, fault)
            if not example:
                raise AssertionError(f"undetected fault: {fault}")
            steps, reason = example
            print(f"{fault}: {' -> '.join(steps)} ({reason})")
