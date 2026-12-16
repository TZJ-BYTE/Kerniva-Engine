"""One successful state-changing input per ordinary keyed write.

The probe supplies fresh keys on a single shard. Setup tuples also include
their expected response. RESTORE gets a real binary DUMP at execution time.
"""
import time

WRONGTYPE = "-WRONGTYPE"


def write_cases(target, aux):
    cases = {}
    for setup, cmd, result, same in _cases(target, aux):
        if cmd[0] in cases:
            raise ValueError(f"duplicate write fixture for {cmd[0]}")
        cases[cmd[0]] = (setup, cmd, result, same)
    return cases


def _cases(T, U):
    """Yield setup, command, reply and expected same-key GET/HGET result."""
    old = (("OK", "SET", T, "abc"),)
    src = (("OK", "SET", U, "abc"),)
    numeric = (("OK", "SET", T, "4"),)
    for name in ("SET", "SETNX"):
        yield (), (name, T, "ok"), "OK" if name == "SET" else 1, "ok"
    for name, value in (("SETEX", 600), ("PSETEX", 600000)):
        yield (), (name, T, value, "ok"), "OK", "ok"
    yield old, ("GETEX", T, "EX", 600), "abc", "abc"
    yield old, ("GETDEL", T), "abc", None
    yield old, ("GETSET", T, "xyz"), "abc", "xyz"
    yield old, ("SETRANGE", T, 1, "z"), 3, "azc"
    for name in ("DEL", "UNLINK"):
        yield old, (name, T), 1, None
    for name, val in (("EXPIRE", 600), ("PEXPIRE", 600000),
                      ("EXPIREAT", int(time.time())+600), ("PEXPIREAT", int(time.time()*1000)+600000)):
        yield old, (name, T, val), 1, "abc"
    yield (("OK", "SET", T, "abc", "EX", 600),), ("PERSIST", T), 1, "abc"
    yield old, ("TOUCH", T), 1, "abc"
    yield src, ("RESTORE", T, 0, "<DUMP>"), "OK", "abc"
    for cmd, value in ((("INCR", T), 5), (("INCRBY", T, 2), 6),
                       (("INCRBYFLOAT", T, "0.5"), "4.5"), (("DECR", T), 3), (("DECRBY", T, 2), 2)):
        yield numeric, cmd, value, str(value)
    yield old, ("APPEND", T, "d"), 4, "abcd"
    yield (("OK", "SET", T, "A"),), ("SETBIT", T, 5, 1), 0, "E"
    yield src, ("BITOP", "OR", T, U), 3, "abc"
    for name in ("MSET", "MSETNX"):
        yield (), (name, T, "left", U, "right"), "OK" if name == "MSET" else 1, "left"
    for name in ("RENAME", "RENAMENX"):
        yield src, (name, U, T), "OK" if name == "RENAME" else 1, "abc"

    items = ((2, "RPUSH", T, "x", "y"),)
    for name in ("LPUSH", "RPUSH", "LPUSHX", "RPUSHX"):
        yield items, (name, T, "z"), 3, WRONGTYPE
    for name, item in (("LPOP", "x"), ("RPOP", "y")):
        yield items, (name, T), item, WRONGTYPE
        yield items, ("B"+name, T, 1), [T, item], WRONGTYPE
    yield items, ("LREM", T, 1, "x"), 1, WRONGTYPE
    yield items, ("LSET", T, 1, "z"), "OK", WRONGTYPE
    yield items, ("LTRIM", T, 0, 0), "OK", WRONGTYPE
    for name, args, value in (("LMOVE", (T, U, "LEFT", "RIGHT"), "x"),
                              ("RPOPLPUSH", (T, U), "y")):
        yield items, (name, *args), value, WRONGTYPE
        yield items, ("B"+name, *args, 1), value, WRONGTYPE
    yield items, ("LMPOP", 2, T, U, "LEFT"), [T, ["x"]], WRONGTYPE
    yield items, ("BLMPOP", 1, 2, T, U, "RIGHT"), [T, ["y"]], WRONGTYPE

    h = ((2, "HSET", T, "f", "2", "g", "3"),)
    for name, result in (("HSET", 1), ("HMSET", "OK"), ("HSETNX", 1)):
        yield (), (name, T, "f", "v"), result, "v"
    yield h, ("HDEL", T, "f"), 1, None
    yield h, ("HINCRBY", T, "f", 1), 3, "3"
    yield h, ("HINCRBYFLOAT", T, "f", "0.5"), "2.5", "2.5"

    members = ((2, "SADD", T, "x", "y"),)
    yield (), ("SADD", T, "x"), 1, WRONGTYPE
    yield members, ("SREM", T, "y"), 1, WRONGTYPE
    yield ((1, "SADD", T, "x"),), ("SPOP", T), "x", None
    yield members, ("SMOVE", T, U, "x"), 1, WRONGTYPE
    for name in ("SINTERSTORE", "SUNIONSTORE", "SDIFFSTORE"):
        yield ((1, "SADD", U, "x"),), (name, T, U), 1, WRONGTYPE

    scores = ((2, "ZADD", T, 1, "x", 2, "y"),)
    yield (), ("ZADD", T, 1, "x"), 1, WRONGTYPE
    yield scores, ("ZREM", T, "y"), 1, WRONGTYPE
    yield scores, ("ZINCRBY", T, "0.5", "x"), "1.5", WRONGTYPE
    for name in ("ZDIFFSTORE", "ZINTERSTORE", "ZUNIONSTORE"):
        yield ((1, "ZADD", U, 1, "x"),), (name, T, 1, U), 1, WRONGTYPE
    yield scores, ("ZREMRANGEBYRANK", T, 0, 0), 1, WRONGTYPE
    yield scores, ("ZREMRANGEBYSCORE", T, 1, 1), 1, WRONGTYPE
    yield scores, ("ZPOPMIN", T), ["x", "1"], WRONGTYPE
    yield scores, ("ZPOPMAX", T), ["y", "2"], WRONGTYPE

    entry = ("XADD", T, "1-0", "f", "v")
    first = ("1-0", *entry)
    entries = (first, ("2-0", "XADD", T, "2-0", "f", "w"))
    group = ("XGROUP", "CREATE", T, "g", "0-0")
    read = ("XREADGROUP", "GROUP", "g", "c", "STREAMS", T, ">")
    yield (), entry, "1-0", WRONGTYPE
    yield entries, ("XDEL", T, "1-0"), 1, WRONGTYPE
    yield entries, ("XTRIM", T, "MAXLEN", 1), 1, WRONGTYPE
    response = [[T, [["1-0", ["f", "v"]]]]]
    grouped = (first, ("OK", *group))
    yield (first,), group, "OK", WRONGTYPE
    yield grouped, read, response, WRONGTYPE
    yield (*grouped, (response, *read)), ("XACK", T, "g", "1-0"), 1, WRONGTYPE


def postconditions(name, T, U):
    """Check contents that a protected GET (often WRONGTYPE) cannot observe."""
    if name in ("MSET", "MSETNX"):
        yield "right", "GET", U
    elif name in ("RENAME", "RENAMENX"):
        yield None, "GET", U
    elif name in ("RESTORE", "BITOP"):
        yield "abc", "GET", U
    elif name == "PERSIST":
        yield -1, "PTTL", T
    elif name in ("LPUSH", "LPUSHX"):
        yield ["z", "x", "y"], "LRANGE", T, 0, -1
    elif name in ("RPUSH", "RPUSHX"):
        yield ["x", "y", "z"], "LRANGE", T, 0, -1
    elif name in ("LPOP", "BLPOP", "LREM", "LMPOP", "LMOVE", "BLMOVE"):
        yield ["y"], "LRANGE", T, 0, -1
        if name in ("LMOVE", "BLMOVE"):
            yield ["x"], "LRANGE", U, 0, -1
    elif name in ("RPOP", "BRPOP", "LTRIM", "BLMPOP", "RPOPLPUSH", "BRPOPLPUSH"):
        yield ["x"], "LRANGE", T, 0, -1
        if name in ("RPOPLPUSH", "BRPOPLPUSH"):
            yield ["y"], "LRANGE", U, 0, -1
    elif name == "LSET":
        yield ["x", "z"], "LRANGE", T, 0, -1
    elif name in ("HDEL", "HINCRBY", "HINCRBYFLOAT"):
        yield "3", "HGET", T, "g"
    elif name in ("SADD", "SREM", "SINTERSTORE", "SUNIONSTORE", "SDIFFSTORE"):
        yield ["x"], "SMEMBERS", T
        if name.endswith("STORE"):
            yield ["x"], "SMEMBERS", U
    elif name == "SMOVE":
        yield ["y"], "SMEMBERS", T
        yield ["x"], "SMEMBERS", U
    elif name.startswith("Z"):
        scores = ["x", "1"]
        if name in ("ZREMRANGEBYSCORE", "ZREMRANGEBYRANK", "ZPOPMIN"):
            scores = ["y", "2"]
        elif name == "ZINCRBY":
            scores = ["x", "1.5", "y", "2"]
        yield scores, "ZRANGE", T, 0, -1, "WITHSCORES"
        if name.endswith("STORE"):
            yield ["x", "1"], "ZRANGE", U, 0, -1, "WITHSCORES"
    elif name.startswith("X"):
        entry = ["2-0", ["f", "w"]] if name in ("XDEL", "XTRIM") else ["1-0", ["f", "v"]]
        yield [entry], "XRANGE", T, "-", "+"
        if name in ("XGROUP", "XREADGROUP", "XACK"):
            pending = [1, "1-0", "1-0", [["c", "1"]]] if name == "XREADGROUP" else [0, "", "", []]
            yield pending, "XPENDING", T, "g"
