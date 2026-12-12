"""Check the index arithmetic of ZRange and ZRemRangeByRank with Z3."""

from z3 import And, Bool, If, Implies, Ints, Not, Solver, sat, unsat


def prove(name, assumptions, claim):
    solver = Solver()
    solver.add(*assumptions, Not(claim))
    result = solver.check()
    if result != unsat:
        witness = solver.model() if result == sat else solver.reason_unknown()
        raise AssertionError(f"{name}: {result}, {witness}")
    print(f"{name}: unsat")


def verify():
    # Integers cover any slice length and all signed Go start/stop arguments.
    n, start, stop, rank, offset = Ints("n start stop rank offset")
    reverse = Bool("reverse")
    relative_start = If(start < 0, n + start, start)
    relative_stop = If(stop < 0, n + stop, stop)
    lo = If(relative_start < 0, 0, relative_start)
    hi = If(relative_stop >= n, n - 1, relative_stop)
    accepted = And(n != 0, lo <= hi, lo < n)
    valid_rank = And(rank >= 0, rank < n)
    selects_rank = And(If(start < 0, rank - n >= start, rank >= start),
                       If(stop < 0, rank - n <= stop, rank <= stop))
    prove("normalized window selects exactly the requested ranks", [n >= 0],
          And(Implies(accepted, And(lo >= 0, lo <= hi, hi < n)),
              And(accepted, lo <= rank, rank <= hi) == And(valid_rank, selects_rank)))

    # ZRange takes a forward slice, then zsetRangeValues chooses a direction.
    first = If(reverse, n - 1 - hi, lo)
    end = If(reverse, n - lo, hi + 1)
    count = hi - lo + 1
    local = If(reverse, count - 1 - offset, offset)
    index = first + local
    prove("the slice is valid and has the requested length", [accepted, n >= 0],
          And(0 <= first, first < end, end <= n, end - first == count))
    prove("every iteration visits the reference element", [accepted, n >= 0, offset >= 0, offset < count],
          And(0 <= local, local < count, first <= index, index < end,
              index == If(reverse, n - 1 - (lo + offset), lo + offset)))

    # slices.Delete shifts the suffix by count and leaves the prefix untouched.
    old = If(offset < lo, offset, offset + count)
    new = If(rank < lo, rank, rank - count)
    prove("every result position refers to an unselected original rank",
          [accepted, n >= 0, offset >= 0, offset < n - count],
          And(0 <= old, old < n, Not(And(lo <= old, old <= hi)),
              If(old < lo, old, old - count) == offset))
    prove("every survivor has exactly one result position",
          [accepted, n >= 0, valid_rank, Not(selects_rank)],
          And(0 <= new, new < n - count, If(new < lo, new, new + count) == rank))

    # Add computes a lower bound in the original index before moving an item.
    # Compare its overlapping copy with deleting old_rank and then inserting.
    old_rank, bound = Ints("old_rank bound")
    destination = If(bound > old_rank, bound - 1, bound)
    origin = If(rank == destination, old_rank,
                If(And(old_rank <= rank, rank < destination), rank + 1,
                   If(And(destination < rank, rank <= old_rank), rank - 1, rank)))
    reduced = If(rank < destination, rank, rank - 1)
    reference = If(rank == destination, old_rank,
                   If(reduced < old_rank, reduced, reduced + 1))
    prove("in-place score movement equals delete then insert",
          [0 <= old_rank, old_rank < n, 0 <= bound, bound <= n, valid_rank],
          And(0 <= destination, destination < n, 0 <= origin, origin < n,
              origin == reference, old_rank + 1 <= n, destination + 1 <= n))

    # Go's additions and subtractions must agree with integer arithmetic.
    for width in (32, 64):
        maximum = 2 ** (width - 1) - 1
        def fits(x):
            return And(x >= -maximum - 1, x <= maximum)
        prove(f"rank arithmetic fits a signed {width}-bit int",
              [n >= 0, n <= maximum, fits(start), fits(stop)],
              And(fits(relative_start), fits(relative_stop),
                  Implies(accepted, And(fits(count), fits(first), fits(end),
                                        Implies(And(offset >= 0, offset < count),
                                                And(fits(index), fits(local))),
                                        Implies(And(offset >= 0, offset < n - count),
                                                fits(old))))))


if __name__ == "__main__":
    verify()
