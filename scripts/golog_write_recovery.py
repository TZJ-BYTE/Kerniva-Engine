"""Check recovery after a confirmed write or a failed commit.

The default uses an unmodified server, per-case temporary data and local TCP.
--fail-sync builds a test-only overlay for the writer. Recovery always uses
the normal server. Set KERNIVA_ENGINE_LIBRARY to the local engine library.
A process kill does not model loss of the OS or device write caches.
"""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import signal
import tempfile
import time

from golog_persistence_modes_check import digest, require, resp_reply
from golog_slow_sync import (AUX, HASH, OTHER, TARGET, Client, build, clock, scenario, start_server,
                             verify_effects, write_request)
from golog_write_cases import write_cases


def kill_writer(proc):
    require(proc.poll() is None, "writer exited before kill")
    proc.kill()
    code = proc.wait(timeout=10)
    expected = 1 if os.name == "nt" else -signal.SIGKILL
    require(code == expected, f"unexpected killed writer exit code {code}, wanted {expected}")
    return code


def dump_times(raw):
    # V3 DataValue header: version, absolute expiry, last access (little-endian ms).
    require(len(raw) >= 18 and raw[0] == 3, "unexpected DUMP format")
    return int.from_bytes(raw[1:9], "little"), int.from_bytes(raw[9:17], "little")


def time_metadata(tx, shot, started, stopped, previous_touch):
    # Local wall clocks can have different resolution on Windows. A TTL
    # restarted from zero after recovery must fall outside the write window.
    lo, hi = started - 20, stopped + 20
    name = shot["case"]
    if name == "TOUCH":
        _, accessed = dump_times(tx.dump(TARGET))
        require(accessed > previous_touch and lo <= accessed <= hi, "TOUCH access time not restored")
        return dict(previous_ms=previous_touch, accessed_ms=accessed)
    if name in ("EXPIREAT", "PEXPIREAT"):
        expected = shot["write"][2] * (1000 if name == "EXPIREAT" else 1)
        tx.call(expected, "PEXPIRETIME", TARGET)
        return dict(deadline_ms=expected)
    if name in ("SETEX", "PSETEX", "GETEX", "EXPIRE", "PEXPIRE"):
        tx.send(clock(), "deadline", ("PEXPIRETIME", TARGET))
        expiry = resp_reply(tx.reader, "PEXPIRETIME")
        require(lo <= expiry - 600000 <= hi, "relative TTL started outside the original write window")
        return dict(deadline_ms=expiry)
    return {}


def snapshot(tx):
    info = tx.info()
    require(not info["log_fault"], "rollback did not restore a usable log")
    state = {key: info[key] for key in ("last_sequence", "memory_keys", "used_memory_bytes")}
    for key in (TARGET, AUX):
        raw = tx.dump(key, allow_missing=True)
        state[key] = raw.hex() if raw is not None else None
        deadline = (dump_times(raw)[0] or -1) if raw is not None else -2
        tx.call(deadline, "PEXPIRETIME", key)
    return state


def fail_commit(tx, watch, shot, events):
    before = snapshot(tx)
    watch.call("OK", "WATCH", TARGET, AUX)
    request = write_request(tx, shot)
    tx.send(clock(), "write", request)
    error = tx.reader.readline()
    require(error.startswith(b"-") and b"injected test sync failure" in error, f"unexpected reply {error!r}")
    for marker in ("begin", "end"):
        event, _, seq, *_ = events.get(timeout=5)
        require(event == marker and seq == shot["seq"], "unexpected fault position")
    require(snapshot(tx) == before, "failed commit changed a value, cursor or memory usage")
    watch.call("OK", "MULTI")
    watch.call("QUEUED", "GET", OTHER)
    watch.call(["db0"], "EXEC")
    return before


def watch_control(tx, watch, seq):
    # Run only after comparing the recovered state. A real overwrite must
    # invalidate the very same watches that a rolled-back change preserved.
    watch.call("OK", "WATCH", TARGET, AUX)
    tx.call("OK", "SET", TARGET, "control")
    watch.call("OK", "MULTI")
    watch.call("QUEUED", "GET", OTHER)
    watch.send(clock(), "control", ("EXEC",))
    require(watch.reader.readline() == b"*-1\r\n", "successful write failed to invalidate WATCH")
    require(int(tx.info()["last_sequence"]) == seq + 1, "expected one new control frame")


def reopen(binary, dest, network, name, fault_binary=None):
    seed, (shot,), seq = scenario(name, [0])
    expected_seq = seq - 1 if fault_binary else seq
    with tempfile.TemporaryDirectory(prefix="kerniva-recovery-") as tmp:
        root = Path(tmp).resolve()

        def start(stack, phase, fault=None):
            folder = dest / phase
            folder.mkdir(parents=True, exist_ok=False)
            return start_server(folder, root, fault or binary, network, 8 << 20, 8,
                                [(seq, 0)] if fault else [], stack, name)

        with ExitStack() as stack:
            port, data, proc, events, watcher = start(stack, "write", fault_binary)
            tx = Client(stack, port, 0, data)
            peer = Client(stack, port, 1, data)
            if fault_binary:
                watch = Client(stack, port, 0, data)
            for step in seed:
                tx.call(*step)
            peer.call("OK", "SET", OTHER, "db1")
            stats = tx.info()
            require(int(stats["last_sequence"]) == int(stats["sync_count"]) == seq - 1, "bad seed")
            if fault_binary:
                before = fail_commit(tx, watch, shot, events)
            else:
                previous_touch = None
                if name == "TOUCH":
                    _, previous_touch = dump_times(tx.dump(TARGET))
                    time.sleep(.005)  # Keep seed and touch in distinct millisecond ticks.
                # No INFO, graceful close or other request between a successful reply and kill.
                started = time.time_ns() // 1_000_000
                tx.call(shot["result"], *write_request(tx, shot))
            code = kill_writer(proc)
            stopped = time.time_ns() // 1_000_000
            watcher.join(timeout=5)
            require(not watcher.is_alive() and events.empty(), "unexpected probe or pending reader")

        with ExitStack() as stack:
            port, data, proc, events, watcher = start(stack, "restart")
            tx = Client(stack, port, 0, data, sequence=expected_seq)
            peer = Client(stack, port, 1, data, sequence=1)
            tx.call("db0", "GET", OTHER)
            tx.call("hash0", "HGET", HASH, "f")
            peer.call("db1", "GET", OTHER)
            result = dict(net=network, case=name, sequence=expected_seq, exit_code=code)
            if fault_binary:
                require(snapshot(tx) == before, "recovered state differs from the pre-fault state")
                watch_control(tx, Client(stack, port, 0, data, sequence=expected_seq), expected_seq)
                result.update(rollback=before, control_sequence=expected_seq + 1)
            else:
                tx.call(shot["want"], *shot["read"])
                result.update(reply=shot["result"], read=shot["want"], ttl_ms=verify_effects(tx, name))
                timing = time_metadata(tx, shot, started, stopped, previous_touch)
                if timing:
                    result.update(started_ms=started, stopped_ms=stopped, **timing)
            (root / "stop").touch()
            require(proc.wait(timeout=25) == 0, "failed to close recovered database")
            watcher.join(timeout=5)
            require(not watcher.is_alive() and events.empty(), "unexpected probe or pending reader")
    (dest / "verified.json").write_text(json.dumps(result, indent=2), "utf8")
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--server", required=True, type=Path, help="normal server executable")
    p.add_argument("--out", required=True, type=Path, help="fresh directory for recovery evidence")
    p.add_argument("--fail-sync", action="store_true", help="fail only the target frame's sync, then verify rollback")
    p.add_argument("--nets", nargs="+", choices=["std", "gnet"], default=["std", "gnet"])
    names = list(write_cases(TARGET, AUX))
    p.add_argument("--writes", nargs="+", type=str.upper, choices=names, default=names)
    args = p.parse_args()
    if any(len(set(values)) != len(values) for values in (args.nets, args.writes)):
        p.error("choose unique networks and commands")
    binary = args.server.resolve(strict=True)
    library = Path(os.environ["KERNIVA_ENGINE_LIBRARY"]).resolve(strict=True)
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    fault = build(Path(__file__).resolve().parents[1], out / "_fault", fail_sync=True) if args.fail_sync else None
    plan = dict(server=digest(binary), engine=digest(library), nets=args.nets, cases=args.writes,
                fault_binary=digest(fault) if fault else None,
                fixtures=digest(Path(__file__).with_name("golog_write_cases.py")))
    (out / "plan.json").write_text(json.dumps(plan, indent=2), "utf8")
    results = []
    for network in args.nets:
        for name in args.writes:
            print("checking", network, name, flush=True)
            results.append(reopen(binary, out / network / name, network, name, fault))
    (out / "summary.json").write_text(json.dumps(results, indent=2), "utf8")
    mode = "rollback" if fault else "post-acknowledgement"
    print(f"verified {len(results)} {mode} restarts")


if __name__ == "__main__":
    main()
