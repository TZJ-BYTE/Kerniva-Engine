"""Check StreamID ordering and the two sort.Search cuts in streamRange."""

from z3 import And, Bool, If, Implies, Ints, Not, Or

from zrange import prove


def verify():
    ms, seq, other_ms, other_seq = Ints("ms seq other_ms other_seq")
    base = 2 ** 64
    fields = [ms, seq, other_ms, other_seq]
    # Packing into a mathematical integer is only a reference order.
    less = Or(ms < other_ms, And(ms == other_ms, seq < other_seq))
    prove("stream ID comparison is lexicographic",
          [And(0 <= value, value < base) for value in fields],
          less == (ms * base + seq < other_ms * base + other_seq))

    x, y, last, low, high = Ints("x y last low high")
    strict = Bool("strict")

    def lower(value):
        return Or(value > low, And(Not(strict), value == low))

    prove("a checked last ID preserves order on append",
          [x <= last, last < y], x < y)
    prove("both stream search predicates are monotone", [x <= y],
          And(Implies(lower(x), lower(y)), Implies(x > high, y > high)))

    # sort.Search returns the first true position or the slice length.
    # The second search operates on the suffix starting at left.
    n, left, span, i = Ints("n left span i")
    prove("the two cuts select exactly the same IDs as filtering",
          [0 <= i, i < n, 0 <= left, left <= n, 0 <= span, span <= n - left,
           (i >= left) == lower(x),
           Implies(i >= left, (i - left >= span) == (x > high))],
          And(i >= left, i < left + span) == And(If(strict, x > low, x >= low), x <= high))


if __name__ == "__main__":
    verify()
