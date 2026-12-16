"""Compare point reads while a synchronous Go-log write is stalled.

Build a test-only server with a Go overlay. Use isolated temporary databases
and local TCP sockets. Requires Python 3.11+, Go and KERNIVA_ENGINE_LIBRARY.
Run with --help for the paired baseline and latency gate options.
"""
from collections import defaultdict
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import csv
import hashlib
import json
import math
import os
from pathlib import Path
from queue import Queue
import socket
import subprocess
import tempfile
from threading import Thread
import time

from golog_persistence_modes_check import resp_request, resp_reply, digest, require
from golog_write_cases import WRONGTYPE, postconditions, write_cases


PAUSE = r'''
        d, probe := plannedPauses[lastSequence]
        probe = probe && filepath.Base(w.directory) == "db_0"
        clock := writetrace.Active()
        var start, finish int64
        if probe {
            if count != 1 || clock == nil { panic("expected one traced frame") }
            fmt.Fprintf(os.Stdout, "KPROBE begin %d\n", lastSequence)
            start = clock.Stamp()
            finish = start
            for finish-start < int64(d*time.Millisecond) {
                time.Sleep(d*time.Millisecond - time.Duration(finish-start))
                finish = clock.Stamp()
            }
        }
'''
PLAN = r'''
var plannedPauses = func() map[uint64]time.Duration {
    plan := make(map[uint64]time.Duration)
    for _, pair := range strings.Split(os.Getenv("KERNIVA_TEST_PAUSES"), ",") {
        if pair == "" {continue}
        var seq uint64
        var delay int64
        n, err := fmt.Sscanf(pair, "%d=%d", &seq, &delay)
        if n != 2 || err != nil || delay < 0 || delay > 1000 {panic("invalid probe delay")}
        plan[seq] = time.Duration(delay)
    }
    return plan
}()
'''
DONE = r'''
        if probe {
            fmt.Fprintf(os.Stdout, "KPROBE end %d %d %d %d\n", lastSequence, start, finish, clock.Stamp())
        }
'''


def build(source, out, *, fail_sync=False):
    source, out = source.resolve(), out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    replacements = {}

    def edit(name, *pairs):
        src = source / 'internal' / (name + '.go')
        s = src.read_text('utf8')
        for before, after in pairs:
            if s.count(before) != 1:
                raise ValueError(f'unexpected probe location in {src}: {before}')
            s = s.replace(before, after)
        dst = out / (src.name + '.txt')
        dst.write_text(s, 'utf8', newline='\n')
        replacements[str(src)] = str(dst)

    edit('server/connection', ('''if (req.Cmd == "SET" && len(req.Args) == 2) ||
				(req.Cmd == "HSET" && len(req.Args) >= 3 && len(req.Args)%2 == 1) ||
				req.Cmd == "INFO" || (req.Cmd == "SELECT" && len(req.Args) == 1) {''', 'if req.Cmd != "" {'))
    sync = '\t\tif trace != nil {\n\t\t\ttrace.Sync = trace.Stamp()\n\t\t}\n\t\terr := w.active.Sync()\n\t\tif trace != nil {\n\t\t\ttrace.Synced = trace.Stamp()\n\t\t}'
    commit = sync
    if fail_sync:
        # Never replace the real sync in rollback or segment sealing.
        commit = sync.replace('err := w.active.Sync()', '''var err error
        if probe { err = errors.New("injected test sync failure") } else { err = w.active.Sync() }''')
    edit('golog/writer', ('type Options struct {', PLAN + '\ntype Options struct {'), (sync, PAUSE + commit + DONE))
    edit('database/db_manager', ('db.StartExpireCleaner()', 'if os.Getenv("KERNIVA_TEST_NO_CLEANER") != "1" { db.StartExpireCleaner() }'))
    edit('server/blocking', ('database.LockExecution(db)', 'database.LockExecution(db)\n\t\t\tif row := ctx.traceRequest; row != nil { row.ExecutionLock = row.Stamp() }'))
    # Keep the real sync duration separate from the artificial pause.
    edit('writetrace/trace', ('\tKeyLock       int64 ', '\tPublished int64 `json:"published_ns,omitempty"`\n\tKeyLock       int64 '))
    edit('database/persistent_string', ('close(pendingDone)', 'if row != nil {row.Published=row.Stamp()}\n\t\t\tclose(pendingDone)'))
    edit('database/mutation', ('\t\tdb.notifyChange()\n\t}\n\treturn nil', '\t\tdb.notifyChange()\n\t}\n\tif tx.trace != nil {tx.trace.Published=tx.trace.Stamp()}\n\treturn nil'))
    overlay = out / 'overlay.json'
    overlay.write_text(json.dumps({'Replace': replacements}, indent=2), 'utf8')
    binary = out / ('probe.exe' if os.name == 'nt' else 'probe')
    # An archived baseline can live inside a newer checkout. The outer Git
    # revision would label both binaries identically despite distinct inputs.
    subprocess.run(['go', 'build', '-buildvcs=false', '-mod=readonly', '-trimpath', '-p', '3',
                    '-overlay=' + str(overlay), '-o', binary, './cmd/server'], check=True, cwd=source)
    checks = {Path(k).name: digest(Path(k))
              for k in [*replacements.values(), binary]}
    (out / 'hashes.json').write_text(json.dumps(checks, indent=2), 'utf8')
    print(binary, checks[binary.name], flush=True)
    return binary


clock = time.perf_counter_ns
MS = 1_000_000
HOST = "127.0.0.1"
CASES = ("existing", "new", "ttl", "tight", "mset", "del", "exec", "expire",
         "parallel", "queued", "ttl-read", "set", "incr", "script", "option", "hmset", "watch",
         "dynamic", "lazy", "deadline", "rename", "blocking", "counted", "copy", "move", "flushdb",
         "evalsha", "exec-script", "exec-copy", "exec-move", "exec-flush", "flushall")
CLEAR = ("flushdb", "exec-flush", "flushall")
LUA = "redis.call('PING'); return redis.call('SET',ARGV[1],ARGV[2])"
LUA_ID = hashlib.sha1(LUA.encode(), usedforsecurity=False).hexdigest()


def protection(case, role):
    if role == "same" or (role in ("near", "hash") and case in CLEAR) or (role == "far" and case == "flushall"):
        return "protected"
    return "independent" if role in ("near", "hash", "far") else "control"


def shard(key):
    x = 2166136261
    for c in key.encode():
        x = ((x ^ c) * 16777619) & 0xffffffff
    return x % 256


TARGET = "hot-hash"


def witness(prefix):
    return next(prefix + str(i) for i in range(10000) if shard(prefix + str(i)) == shard(TARGET))


OTHER, HASH, AUX = (witness(p) for p in ("peer-", "hash-", "aux-"))


def percentile(samples, p=99):
    return sorted(samples)[math.ceil(len(samples) * p / 100) - 1]


def wait(until):
    while (remaining := until - clock()) > 0:
        time.sleep(remaining / 1e9)


def read_reply(reader, verb, expected):
    if expected == WRONGTYPE:
        line = reader.readline()
        require(line.startswith(b"-WRONGTYPE ") and line.endswith(b"\r\n"), f"{verb} got {line!r}")
        return WRONGTYPE
    if isinstance(expected, list):
        line = reader.readline()
        require(line == b"*%d\r\n" % len(expected), f"bad array length for {verb}: {line!r}")
        return [read_reply(reader, verb, item) for item in expected]
    return resp_reply(reader, verb)


class Client:
    def __init__(self, stack, port, db, data, *, sequence=0):
        self.sock = stack.enter_context(socket.create_connection((HOST, port), timeout=8))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = stack.enter_context(self.sock.makefile("rb"))
        self.port = self.sock.getsockname()[1]
        self.ordinal = 0
        self.call("OK", "SELECT", db)
        info = self.info()
        require(Path(info["data_dir"]) == data / "go-log-v1" and info["db_id"] == str(db)
                and info["mode"] == "GoLog" and info["persistence_durability"] == "sync"
                and info["last_sequence"] == str(sequence) and not info["log_fault"],
                f"unexpected server, configuration or starting sequence for DB {db}, expected {sequence}")

    def call(self, expected, *cmd):
        self.ordinal += 1
        self.sock.sendall(resp_request(*cmd))
        result = read_reply(self.reader, cmd[0], expected)
        require(result == expected, f"{cmd[0]}: expected {expected!r}, got {result!r}")

    def dump(self, key, *, allow_missing=False):
        self.send(clock(), "dump", ("DUMP", key))
        line = self.reader.readline()
        if allow_missing and line == b"$-1\r\n":
            return None
        require(line.startswith(b"$") and line.endswith(b"\r\n") and 0 < int(line[1:]) <= 4096, "bad DUMP length")
        size = int(line[1:])
        data = self.reader.read(size + 2)
        require(len(data) == size + 2 and data.endswith(b"\r\n"), "short binary DUMP")
        return data[:-2]

    def info(self):
        self.ordinal += 1
        self.sock.sendall(resp_request("INFO"))
        return dict(line.split(":", 1) for line in resp_reply(self.reader, "INFO").splitlines() if ":" in line)

    def send(self, at, role, cmd):
        buf = resp_request(*cmd)
        wait(at)
        sent = clock()
        self.ordinal += 1
        self.sock.sendall(buf)
        end = clock()
        return dict(role=role, port=self.port, ordinal=self.ordinal, command=cmd[0],
                    plan_ns=at, send_ns=sent, send_end_ns=end)

    def replies(self, n, cmd, expected):
        values = []
        for _ in range(n):
            value = read_reply(self.reader, cmd, expected)
            values.append(clock())
            require(value == expected, f"{cmd}: expected {expected!r}, got {value!r}")
        return values


def start_server(folder, root, binary, net, limit, group, plan, stack, case):
    with socket.socket() as s:
        s.bind((HOST, 0))
        port = s.getsockname()[1]
    data = root / "data"
    cfg = dict(host=HOST, port=port, network_type=net, db_count=2, storage_backend="go-log",
               max_memory_policy="noeviction", max_memory=limit, persistence_enabled=True,
               go_log_enabled=True, snapshot_enabled=False, persistence_write_mode="strong",
               persistence_durability="sync", go_log_group_max=group, cold_start_strategy="load_all",
               data_dir=str(data), engine_segment_size=4 << 20, go_log_segment_age_seconds=300,
               log_level="warn", log_path=str(folder / "server.log"), pprof_enabled=False)
    (root / "config.json").write_text(json.dumps(cfg), "utf8")
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("KERNIVA_")}
    env.update(KERNIVA_GOLOG_BATCH_TRACE=str(folder / "trace.jsonl"),
               KERNIVA_TEST_NO_CLEANER=str(int(case == "lazy")),
               KERNIVA_ENGINE_LIBRARY=str(Path(os.environ["KERNIVA_ENGINE_LIBRARY"]).resolve(strict=True)),
               KERNIVA_TEST_PAUSES=",".join(f"{seq}={ms}" for seq, ms in plan), GOMAXPROCS="4")
    errlog = stack.enter_context((folder / "stderr.log").open("wb"))
    proc = stack.enter_context(subprocess.Popen([binary, "-config", "config.json", "-stop-file", "stop"],
                                               cwd=root, env=env, stdout=subprocess.PIPE, stderr=errlog,
                                               stdin=subprocess.DEVNULL))

    def stop():
        if proc.poll() is None:
            # A graceful exit still exports the trace after a failed assertion.
            try:
                (root / "stop").touch()
                proc.wait(timeout=15)
            except (OSError, subprocess.TimeoutExpired):
                proc.kill()
                proc.wait(timeout=10)

    stack.callback(stop)
    events = Queue()

    def watch():
        with (folder / "stdout.log").open("wb") as out:
            for line in proc.stdout:
                at = clock()
                out.write(line)
                out.flush()
                if line.startswith(b"KPROBE "):
                    _, event, *numbers = line.decode("ascii").split()
                    events.put((event, at, *map(int, numbers)))

    thread = Thread(target=watch, daemon=True)
    thread.start()
    deadline = clock() + 15 * 10**9
    while True:
        require(proc.poll() is None and clock() < deadline, f"server failed to start in {folder}")
        try:
            with socket.create_connection((HOST, port), timeout=.35):
                return port, data, proc, events, thread
        except OSError:
            time.sleep(.03)


def scenario(case, delays):
    # The per-command sweep uses a new, single-use fixture for each write.
    if case.isupper():
        delay, = delays
        setup, cmd, result, expected = write_cases(TARGET, AUX)[case]
        seed = [("OK", "SET", OTHER, "db0"), (1, "HSET", HASH, "f", "hash0"), *setup]
        seq = len(seed) + 1
        read = ("HGET", TARGET, "f") if case.startswith("H") else ("GET", TARGET)
        shot = dict(case=case, setup=[], seq=seq, delay=delay, parallel=None, write=cmd,
                    result=result, read=read, want=expected)
        return seed, [shot], seq

    # Each element of seed commits exactly one frame.
    seed = [("OK", "SET", OTHER, "db0"), (1, "HSET", HASH, "f", "hash0"), ("OK", "SET", AUX, "init")]
    if case in ("set", "mset", "exec", "watch", "option", "script", "expire", "dynamic", "rename",
                "evalsha", "exec-script", "exec-copy"):
        seed.append(("OK", "SET", TARGET, "init"))
    elif case == "incr":
        seed.append(("OK", "SET", TARGET, "0"))
    elif case not in CLEAR and case not in ("new", "del", "lazy", "deadline", "blocking", "counted", "copy", "move", "exec-move"):
        seed.append((2, "HSET", TARGET, "f", "init", "g", "x"*1000 if case == "tight" else "seed"))
    if case == "ttl":
        seed.append((1, "PEXPIRE", TARGET, 600000))
    if case == "ttl-read":
        seed.append((1, "PEXPIRE", OTHER, 600000))
    seq = len(seed)
    shots = []
    for i, ms in enumerate(delays):
        val = f"v{i:04}"
        setup = []
        if case == "new" and i:
            setup.append((1, "DEL", TARGET))
        if case == "del":
            setup.append(("OK", "MSET", TARGET, val, AUX, val))
        if case == "lazy":
            setup.append(("OK", "SET", TARGET, val, "PX", 5))
        if case == "deadline":
            setup.extend([(1, "HSET", TARGET, "f", "seed"), (1, "PEXPIRE", TARGET, 50 if ms else 600000)])
        if case in ("move", "exec-move"):
            setup.append(("OK", "SET", TARGET, val))
        if case in CLEAR and i:
            setup.extend(seed)
        if case == "rename":
            setup.append(("OK", "SET", AUX, val))
        if case == "blocking":
            setup.append((1, "RPUSH", "source", val))
        if case == "counted":
            setup.append(("OK", "SET", TARGET, val))
        seq += len(setup)
        read, want = ("GET", TARGET), val
        wr, result = ("SET", TARGET, val), "OK"
        frames, offset = 1, 1
        if case in ("exec", "watch"):
            if case == "watch":
                setup.append(("OK", "WATCH", TARGET))
            setup.extend([("OK", "MULTI"), ("QUEUED", "SET", TARGET, "partial"),
                          ("QUEUED", "SET", AUX, val), ("QUEUED", "SET", TARGET, val)])
            wr, result = ("EXEC",), ["OK"]*3
            frames, offset = 3, 2
        elif case == "exec-script":
            # The undeclared first key must remain protected during MSET.
            setup.extend([("OK", "MULTI"), ("QUEUED", "PING"), ("QUEUED", "EVAL", LUA, 0, TARGET, val),
                          ("QUEUED", "MSET", AUX, val, "last", val)])
            wr, result, frames, offset = ("EXEC",), ["PONG", "OK", "OK"], 2, 2
        elif case == "exec-copy":
            setup.extend([("OK", "MULTI"), ("QUEUED", "COPY", TARGET, TARGET, "DB", 1, "REPLACE"),
                          ("QUEUED", "PING"), ("QUEUED", "SET", AUX, val)])
            wr, result, want = ("EXEC",), [1, "PONG", "OK"], "init"
        elif case == "exec-move":
            setup.extend([("OK", "MULTI"), ("QUEUED", "PING"), ("QUEUED", "MOVE", TARGET, 1),
                          ("QUEUED", "ECHO", "done")])
            wr, result = ("EXEC",), ["PONG", 1, "done"]
        elif case == "exec-flush":
            setup.extend([("OK", "MULTI"), ("QUEUED", "PING"), ("QUEUED", "FLUSHDB"), ("QUEUED", "ECHO", "done")])
            wr, result, read, want = ("EXEC",), ["PONG", "OK", "done"], ("GET", OTHER), None
        elif case == "evalsha":
            wr = ("EVALSHA", LUA_ID, 0, TARGET, val)
        elif case == "mset":
            wr = ("MSET", TARGET, val, AUX, val)
        elif case == "del":
            wr, result, want = ("DEL", TARGET, AUX), 2, None
        elif case == "script":
            wr = ("EVAL", "return redis.call('SET',KEYS[1],ARGV[1])", 1, TARGET, val)
        elif case == "dynamic":
            wr = ("EVAL", "redis.pcall('SET',ARGV[1],ARGV[3]); return redis.call('SET',ARGV[2],ARGV[3])",
                  0, TARGET, AUX, val)
            frames, offset = 2, 2
        elif case == "lazy":
            wr, result, want = ("GET", TARGET), None, None
        elif case == "deadline":
            wr, result, read, want = ("HSET", TARGET, "f", val), 0, ("HGET", TARGET, "f"), None if ms else val
            frames = 2
        elif case == "copy":
            wr, result, want = ("COPY", TARGET, TARGET, "DB", 0, "REPLACE"), 1, "copy-value"
        elif case == "move":
            wr, result = ("MOVE", TARGET, 1), 1
        elif case in ("flushdb", "flushall"):
            wr, result, read, want = (case.upper(),), "OK", ("GET", OTHER), None
        elif case == "rename":
            wr = ("RENAME", AUX, TARGET)
        elif case == "blocking":
            wr, result = ("BRPOPLPUSH", "source", TARGET, "1"), val
            read, want = ("GET", "source"), None
        elif case == "counted":
            wr, result, want = ("ZUNIONSTORE", TARGET, 1, "no-scores"), 0, None
        elif case == "option":
            wr = ("SET", TARGET, val, "PX", 600000)
        elif case == "expire":
            wr, result, want = ("PEXPIRE", TARGET, 600000), 1, "init"
        elif case == "incr":
            wr, result, want = ("INCR", TARGET), i+1, str(i+1)
        elif case != "set":
            wr = ("HMSET" if case == "hmset" else "HSET", TARGET, "f", "tmp", "f", val)
            read = ("HGET", TARGET, "f")
            result = "OK" if case == "hmset" else int(case == "new")
        parallel = None
        if case in ("parallel", "queued"):
            parallel = ("SET", AUX, val) if case == "parallel" else ("MSET", AUX, val, "contender", val)
            frames += 1
        shots.append(dict(case=case, seq=seq+offset, delay=ms, setup=setup, write=wr, result=result, read=read,
                          want=want, parallel=parallel, val=val))
        seq += frames
    return seed, shots, seq


def write_request(tx, shot):
    write = shot["write"]
    if shot["case"] == "RESTORE":
        return (*write[:3], tx.dump(AUX))
    return write


def verify_effects(tx, case):
    if case.isupper():
        for expected, *query in postconditions(case, TARGET, AUX):
            tx.call(expected, *query)
    if case in ("ttl", "option", "expire", "ttl-read", "SETEX", "PSETEX", "GETEX",
                "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT"):
        tx.send(clock(), "expiry", ("PTTL", OTHER if case == "ttl-read" else TARGET))
        ttl = resp_reply(tx.reader, "PTTL")
        require(500000 < ttl <= 600000, f"{case}: expected 10-minute expiry, got {ttl} ms")
        return ttl


def measure(clients, events, pool, shot, records):
    tx, same, near, far, hget, second = clients
    for instruction in shot["setup"]:
        tx.call(*instruction)
    if shot["case"] == "lazy":
        time.sleep(.02)
    seq, delay = shot["seq"], shot["delay"]
    offsets = list(range(5, delay or 1000, 10))
    clear = shot["case"] in CLEAR
    series = [("near", near, ("GET", OTHER), None if clear else "db0"),
              ("far", far, ("GET", OTHER), None if shot["case"] == "flushall" else "db1"),
              ("hash", hget, ("HGET", HASH, "f"), None if clear else "hash0")]
    reads = {role: pool.submit(cl.replies, len(offsets), cmd[0], expected) for role, cl, cmd, expected in series}
    reads["same"] = pool.submit(same.replies, 1, shot["read"][0], shot["want"])
    if shot["parallel"]:
        reads["parallel"] = pool.submit(second.replies, 1, shot["parallel"][0], "OK")
    write = write_request(tx, shot)
    records["write"].append(tx.send(clock(), "write", write))
    event, notice, n = events.get(timeout=8)
    require(event == "begin" and seq == n, "missing probe start")

    def sequential():
        done = tx.replies(1, shot["write"][0], shot["result"])
        records["next"].append(tx.send(notice + 5*MS, "next", ("GET", OTHER)))
        return done, tx.replies(1, "GET", None if clear else "db1" if shot["case"] == "copy" else "db0")

    serial = pool.submit(sequential)
    records["same"].append(same.send(notice + 2*MS, "same", shot["read"]))
    if shot["parallel"]:
        records["parallel"].append(second.send(notice + 3*MS, "parallel", shot["parallel"]))
    for i, at in enumerate(offsets):
        k = (i+seq) % len(series)
        for role, cl, cmd, _ in series[k:] + series[:k]:
            records[role].append(cl.send(notice + at*MS, role, cmd))
    event, end_notice, n, begin, end, synced = events.get(timeout=8)
    require(event == "end" and seq == n and begin <= end <= synced, "missing probe end")
    replies = {k: f.result(timeout=8) for k, f in reads.items()}
    replies["write"], replies["next"] = serial.result(timeout=8)
    for role, times in replies.items():
        for rec, done in zip(records[role], times, strict=True):
            require(rec["send_ns"] <= done, "inverted client time")
            rec.update(delay=delay, seq=seq, reply_ns=done, notice_ns=notice, end_notice_ns=end_notice,
                       pause_start_ns=begin, pause_end_ns=end, synced_ns=synced)
            yield rec


def join(folder, records, case):
    rows = [json.loads(line) for line in (folder / "trace.jsonl").read_text("utf8").splitlines()]
    require(len(rows) >= 2 and rows[0]["type"] == "meta" and rows[0]["schema_version"] == 1,
            "unexpected trace format")
    require(rows[-1]["type"] == "summary" and rows[-1]["drops"] == 0, "incomplete trace or drops")
    traces = {(r["local_port"], r["conn_ordinal"]): r for r in rows[1:-1]}
    require(len(traces) == len(rows)-2 == rows[-1]["seen"] == rows[-1]["kept"], "trace identity mismatch")
    publications = {}
    for r in records:
        e = traces.pop((r["port"], r["ordinal"]), None)
        require(e is not None, "missing or duplicate client identity")
        require(e["command"] == r["command"] and e["response_ok"], "unmatched request")
        parsed, ready = e["parsed_ns"], e["response_ready_ns"]
        a, b, c = r["pause_start_ns"], r["pause_end_ns"], r["synced_ns"]
        require(r["plan_ns"] <= r["send_ns"] <= r["reply_ns"], "unordered client time")
        # The separate receive thread can see a reply before the sender is
        # rescheduled after sendall. Do not order these two completion times.
        require(r["send_ns"] <= r["send_end_ns"], "unordered client send time")
        sent = e["response_end_ns"]
        require(parsed <= e["dispatch_ns"] <= e["execution_locked_ns"] <= ready
                <= e["response_start_ns"] <= sent, "unordered trace")
        r["protection"] = protection(case, r["role"])
        if r["role"] == "write":
            require(r["seq"] not in publications and b-a >= r["delay"] * MS, "duplicate or short pause")
            if e["command"] == "HSET" or (e["command"] == "SET" and case in ("set", "SET")):
                require(e.get("batch") and e.get("published_ns"), "missing batch or publication")
            publications[r["seq"]] = (e.get("published_ns", c), r["delay"], a, b, c)
            require(e["execution_locked_ns"] <= a <= b <= c <= ready, "not a write in this gap")
            if batch := e.get("batch"):
                require(batch["sequence"] == r["seq"] and batch["size"] == 1 and batch["write_end_ns"] <= a
                        and b <= batch["sync_start_ns"] <= batch["sync_end_ns"] <= c, "wrong sync batch")
            if e.get("published_ns"):
                require(c <= e["published_ns"] <= ready, "premature publication")
        if r["delay"] == 1000 and r["role"] in ("same", "parallel"):
            require(a <= parsed <= e["dispatch_ns"] < b, "control arrived outside the pause")
        if r["protection"] == "protected" or r["role"] == "parallel":
            require(ready >= c, "protected response before sync")
        r.update(latency=(r["reply_ns"] - r["send_ns"]) / MS,
                 client_send=(r["send_end_ns"] - r["send_ns"]) / MS, parsed_to_end=(sent - parsed) / MS,
                 scheduled=(r["reply_ns"] - r["plan_ns"]) / MS, slip=(r["send_ns"] - r["plan_ns"]) / MS,
                 dispatch=(e["dispatch_ns"] - parsed) / MS, manager=(e["execution_locked_ns"] - e["dispatch_ns"]) / MS,
                 service=(ready - e["execution_locked_ns"]) / MS, hold=(b-a) / MS, sync_gap=(c-b) / MS,
                 during=int(a <= parsed < b), completed=int(a <= parsed <= ready < b),
                 sent=int(a <= parsed <= sent < b), response_end_ns=sent,
                 before_sync=int(ready < c), parsed=parsed, ready=ready, published=e.get("published_ns", 0))
    for r in records:
        require(r["seq"] in publications, "missing slow writer")
        publication, delay, start, end, synced = publications[r["seq"]]
        require((r["delay"], r["pause_start_ns"], r["pause_end_ns"], r["synced_ns"]) ==
                (delay, start, end, synced), "request and writer disagree on pause")
        if r["protection"] == "protected":
            require(r["ready"] >= publication, "protected response before publication")
    with (folder / "paired.csv").open("w", encoding="utf8", newline="") as f:
        writer = csv.DictWriter(f, list(records[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(records)
    return rows[-1]


def execute(binary, folder, net, case, delays, group):
    folder.mkdir(parents=True, exist_ok=False)
    seed, shots, last = scenario(case, delays)
    plan = [(s["seq"], s["delay"]) for s in shots]
    print("start", net, case, group, delays, flush=True)
    with tempfile.TemporaryDirectory(prefix="kerniva-sync-") as temp, ExitStack() as stack:
        root = Path(temp).resolve()
        limit = 1536 if case == "tight" else 8 << 20
        port, data, proc, events, watcher = start_server(folder, root, binary, net, limit, group, plan, stack, case)
        with ExitStack() as sockets:
            clients = [Client(sockets, port, idx, data) for idx in (0, 0, 0, 1, 0, 0)]
            tx, same, peer, far, hget, second = clients
            for instruction in seed:
                tx.call(*instruction)
            far.call("OK", "SET", OTHER, "db1")
            if case == "copy":
                far.call("OK", "SET", TARGET, "copy-value")
                tx.call("OK", "SELECT", 1)
            if case == "evalsha":
                tx.call(LUA_ID, "SCRIPT", "LOAD", LUA)
            if case in ("move", "exec-copy", "exec-move"):
                same.call("OK", "SELECT", 1)
            for _ in range(5):
                peer.call("db0", "GET", OTHER)
                hget.call("hash0", "HGET", HASH, "f")
                far.call("db1", "GET", OTHER)
            stats = peer.info()
            require(int(stats["last_sequence"]) == len(seed) and int(stats["log_group_max"]) == group,
                    "unexpected setup")
            records = []
            with ThreadPoolExecutor(8) as pool, (folder / "clients.jsonl").open("w", encoding="utf8") as dest:
                for i, shot in enumerate(shots):
                    if case == "flushall" and i:
                        far.call("OK", "SET", OTHER, "db1")
                    pending = defaultdict(list)
                    try:
                        for rec in measure(clients, events, pool, shot, pending):
                            records.append(rec)
                            print(json.dumps(rec), file=dest)
                    except Exception:
                        (folder / "incomplete.json").write_text(json.dumps(dict(shot=shot, slots=pending)), "utf8")
                        raise
                    dest.flush()
                    if case in ("move", "exec-move"):
                        peer.call(None, "GET", TARGET)
                        far.call(1, "DEL", TARGET)
                    if case == "deadline" and shot["delay"] == 0:
                        tx.call(1, "DEL", TARGET)
                    if case in ("mset", "del", "exec", "watch", "queued", "parallel", "dynamic", "exec-copy", "exec-script"):
                        second.call(None if case == "del" else shot["val"], "GET", AUX)
                    verify_effects(tx, case)
            stats = peer.info()
            other_last = 1 + int(case == "copy")
            if case == "flushall":
                other_last = 2 * len(delays)
            elif case in ("move", "exec-move", "exec-copy"):
                other_last += len(delays) * (1 if case == "exec-copy" else 2)
            require(int(stats["last_sequence"]) == last == int(stats["sync_count"])
                    and stats["log_fault"] == "" and int(far.info()["last_sequence"]) == other_last, "bad WAL counts")
        (root / "stop").touch()
        require(proc.wait(timeout=25) == 0, "server shutdown")
        watcher.join(timeout=5)
        require(not watcher.is_alive() and events.empty(), "unexpected probe events")
    total = sum(3 * len(range(5, d or 1000, 10)) + 3 + int(case in ("parallel", "queued")) for d in delays)
    require(total == len(records), "lost client requests")
    trace = join(folder, records, case)
    (folder / "verified.json").write_text(json.dumps(dict(net=net, case=case, delays=delays, count=total,
        group=group, trace=trace, seq=last, binary=digest(binary), shard=shard(TARGET), limit=limit,
        stats=stats), indent=2), "utf8")
    print("verified", net, case, total, flush=True)
    return records


def summarize(variant, rep, net, case, records):
    groups = defaultdict(list)
    for r in records:
        groups[r["delay"], r["role"]].append(r)
    for (delay, role), rows in sorted(groups.items()):
        during = [r for r in rows if r["during"]]
        yield dict(variant=variant, rep=rep, net=net, case=case, ms=delay, role=role,
                   protection=protection(case, role), count=len(rows), during=len(during),
                   completed=sum(r["completed"] for r in rows), sent=sum(r["sent"] for r in rows),
                   before_sync=sum(r["before_sync"] for r in rows),
                   during_p99=percentile([r["latency"] for r in during]) if during else None,
                   **{name+"_p99": percentile([r[name] for r in rows]) for name in
                      ("latency", "scheduled", "dispatch", "manager", "service", "slip", "hold", "sync_gap",
                       "client_send", "parsed_to_end")},
                   worst=max(r["latency"] for r in rows))


def check(summary, limit):
    groups = [r for r in summary if r["variant"] == "candidate" and r["ms"] == 1000
              and r["protection"] == "independent"]
    require({r["role"] for r in groups} == {"near", "hash", "far"},
            "the gate requires a one-second pause with same-shard GET/HGET and cross-DB GET")
    fields = ("rep", "net", "case", "role", "count", "completed", "sent", "latency_p99", "scheduled_p99",
              "during_p99", "slip_p99", "client_send_p99", "parsed_to_end_p99")
    failed = [{key: r[key] for key in fields if key in r} for r in groups
              if r["count"] != 100 or r["during_p99"] is None or r["during_p99"] >= limit
              or r["latency_p99"] >= limit or r["scheduled_p99"] >= limit
              or min(r["completed"], r["sent"]) < 99]
    if failed:
        raise RuntimeError(f"latency or pause coverage failure (P99 < {limit} ms, >=99 in pause): "
                           + json.dumps(failed, allow_nan=False))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--source", type=Path, default=Path(__file__).resolve().parents[1])
    p.add_argument("--baseline", type=Path, help="optional clean source tree for an alternating comparison")
    p.add_argument("--out", required=True, type=Path, help="fresh output directory, including private raw traces")
    p.add_argument("--nets", nargs="+", choices=["std", "gnet"], default=["std", "gnet"])
    selection = p.add_mutually_exclusive_group()
    selection.add_argument("--cases", nargs="+", choices=CASES, default=CASES)
    selection.add_argument("--writes", nargs="*", type=str.upper, metavar="CMD",
                           help="one pause per keyed write, defaults to all ordinary keyed writes at 1000 ms")
    p.add_argument("--delays", nargs="+", type=int, choices=[0, 100, 500, 1000])
    p.add_argument("--reps", type=int, default=2)
    p.add_argument("--group", type=int, choices=[1, 8], default=8)
    p.add_argument("--require-p99-ms", type=float, help="gate the candidate's send and scheduled P99 at 1000 ms")
    args = p.parse_args()
    if args.writes is not None:
        available = write_cases(TARGET, AUX)
        unknown = set(args.writes) - available.keys()
        if unknown:
            p.error(f"no write fixture for {sorted(unknown)}")
        args.cases = args.writes or list(available)
        args.delays = args.delays or [1000]
        if len(args.delays) != 1:
            p.error("--writes requires a single delay per run")
    else:
        args.delays = args.delays or [0, 100, 500, 1000]
    limit = args.require_p99_ms
    if args.reps < 1 or any(len(items) != len(set(items)) for items in (args.cases, args.nets, args.delays)):
        p.error("use positive repetitions and unique nets, cases and delays")
    if limit is not None and (not math.isfinite(limit) or limit <= 0 or 1000 not in args.delays):
        p.error("use a positive finite threshold with a 1000 ms pause")
    if limit is not None and all(case in CLEAR for case in args.cases):
        p.error("the latency gate requires a case with same-shard reads")
    root = args.out.resolve()
    library = Path(os.environ["KERNIVA_ENGINE_LIBRARY"]).resolve(strict=True)
    root.mkdir(parents=True, exist_ok=False)
    versions = {}
    if args.baseline:
        versions["baseline"] = build(args.baseline, root / "_baseline")
    versions["candidate"] = build(args.source, root / "_candidate")
    plan = []
    for rep in range(args.reps):
        for index, net in enumerate(args.nets):
            for name in (reversed(versions) if (rep+index) % 2 else versions):
                plan.append((rep, net, name, args.delays[::-1] if rep % 2 else args.delays))
    (root / "plan.json").write_text(json.dumps(dict(plan=plan, cases=args.cases, group=args.group,
        engine=digest(library), probe=digest(Path(__file__)),
        fixtures=digest(Path(__file__).with_name("golog_write_cases.py"))), indent=2), "utf8")
    summary = []
    for rep, net, variant, delays in plan:
        for case in args.cases:
            folder = root / f"{variant}-{rep}" / net / case
            records = execute(versions[variant], folder, net, case, delays, args.group)
            summary.extend(summarize(variant, rep, net, case, records))
    with (root / "summary.csv").open("w", encoding="utf8", newline="") as f:
        writer = csv.DictWriter(f, list(summary[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(summary)
    if limit is not None:
        check(summary, limit)
        print(f"latency gate passed for {len(args.cases)} selected cases on {args.nets} in {args.reps} runs")
    print("measured", root / "summary.csv")


if __name__ == "__main__":
    main()
