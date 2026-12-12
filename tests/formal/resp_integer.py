"""Verify integer parsing, RESP frames, expiration units and checked arithmetic."""

from z3 import And, Bool, If, Implies, Ints, Not, Or, Solver, unsat


def verify(bits):
    maximum = 2 ** (bits - 1) - 1
    prefix, digit, length, remaining = Ints("prefix digit length remaining")
    negative = Bool("negative")
    limit = If(negative, maximum + 1, maximum)
    value = 10 * prefix + digit
    accept = Or(prefix < limit / 10, And(prefix == limit / 10, digit <= limit % 10))
    signed = If(negative, -value, value)
    # The induction starts at prefix=0. Every accepted step must stay representable.
    integer = Implies(And(0 <= prefix, prefix <= limit, 0 <= digit, digit <= 9),
                      And(accept == (value <= limit),
                          Implies(accept, And(0 <= value, value < 2 ** bits,
                                              -maximum - 1 <= signed, signed <= maximum))))
    frame = Implies(And(0 <= length, length <= maximum - 2,
                        0 <= remaining, remaining <= maximum),
                    And((length <= remaining - 2) == (length + 2 <= remaining),
                        remaining - 2 >= -maximum - 1, length + 2 <= maximum))
    solver = Solver()
    solver.add(Not(And(integer, frame)))
    if solver.check() != unsat:
        raise AssertionError((bits, solver.model()))
    print(f"{bits}-bit integer and payload guard: unsat")


def verify_updates():
    hi, lo = 2**63 - 1, -(2**63)
    x, d = Ints("current delta")
    subtract = Bool("subtract")
    domain = And(lo <= x, x <= hi, lo <= d, d <= hi)
    # The Go guards only evaluate a threshold for its matching delta sign.
    upper = If(subtract, d < 0, d > 0)
    lower = If(subtract, d > 0, d < 0)
    high_cut = If(subtract, hi + d, hi - d)
    low_cut = If(subtract, lo + d, lo - d)
    rejected = Or(And(upper, x > high_cut), And(lower, x < low_cut))
    result = If(subtract, x - d, x + d)
    safe = And(Implies(upper, And(lo <= high_cut, high_cut <= hi)),
               Implies(lower, And(lo <= low_cut, low_cut <= hi)),
               rejected == Or(result > hi, result < lo))
    # Go's signed division truncates toward zero, including MinInt64/1000.
    scale = And(-((-lo) // 1000) <= d, d <= hi // 1000)
    exact = And(lo <= 1000 * d, 1000 * d <= hi)
    solver = Solver()
    solver.add(domain, Not(And(safe, scale == exact)))
    if solver.check() != unsat:
        raise AssertionError(solver.model())
    print("64-bit add/subtract and seconds-to-milliseconds guards: unsat")


if __name__ == "__main__":
    for width in (32, 64):
        verify(width)
    verify_updates()
