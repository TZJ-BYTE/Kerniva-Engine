"""Low-rate strong/sync Go-log soak. Use --crash-restart to verify recovery.

Example: python scripts/golog_soak.py --server bin/kerniva-server.exe
         --library bin/kerniva_engine.dll --out logs/soak-01 --crash-restart
The output directory must be new. The private WAL is discarded after the run.
"""
import argparse
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

from golog_persistence_modes_check import resp_request, resp_reply
import golog_soak_disk as disk


HOST = "127.0.0.1"


class Failure(Exception):
    """Only script-defined messages are safe for the exported report."""


def check(ok, message):
    if not ok:
        raise Failure(message)


def connect(stack, port, db, data, report, trace=None):
    sock = stack.enter_context(socket.create_connection((HOST, port), timeout=5))
    reader = stack.enter_context(sock.makefile("rb"))
    ordinal = 0

    def call(verb, *args):
        nonlocal ordinal
        ordinal += 1
        start = time.perf_counter_ns()
        try:
            sock.sendall(resp_request(verb, *args))
            value = resp_reply(reader, verb)
        except (OSError, RuntimeError, ValueError) as exc:
            raise Failure(f"db{db} {verb} {type(exc).__name__}") from exc
        elapsed = time.perf_counter_ns() - start
        if trace is not None and verb in ("SET", "HSET"):
            trace[sock.getsockname()[1], ordinal] = db, report["confirmed"][db] + 1, verb, start, elapsed
        ms = elapsed / 1_000_000
        calls = report["calls"]
        calls[verb] = calls.get(verb, 0) + 1
        maxima = report["max_ms"]
        maxima[verb] = max(maxima.get(verb, 0), round(ms, 3))
        if ms >= report["slow_ms"]:
            report["slow_calls"] += 1
            slow = report["slow_by_command"]
            slow[verb] = slow.get(verb, 0) + 1
        return value

    # Check the private instance on every socket before allowing writes.
    check(call("SELECT", db) == "OK", "SELECT failed")
    info = fields(call)
    check(Path(info["data_dir"]) == data / "go-log-v1" and info["db_id"] == str(db),
          "unexpected instance or database")
    check(info["mode"] == "GoLog" and info["persistence_durability"] == "sync"
          and info["go_log_enabled"] == "true" and info["snapshot_enabled"] == "false",
          "unexpected persistence configuration")
    return call


def fields(call):
    return dict(line.split(":", 1) for line in call("INFO").splitlines() if ":" in line)


@contextmanager
def server(args, root, report, crash=False, trace=None):
    port = report["port"]
    with socket.socket() as probe:
        probe.bind((HOST, port))
        port = report["port"] = probe.getsockname()[1]
    data = root / "data"
    config = {
        "host": HOST, "port": port, "network_type": args.network, "db_count": 2,
        "storage_backend": "go-log", "max_memory_policy": "noeviction",
        "persistence_enabled": True, "go_log_enabled": True, "snapshot_enabled": False,
        "persistence_write_mode": "strong", "persistence_durability": "sync",
        "cold_start_strategy": "load_all", "data_dir": str(data),
        "engine_segment_size": 4 << 20, "go_log_segment_age_seconds": 300, "go_log_group_max": 8,
        "log_path": str(root / "server.log"), "log_level": "warn", "pprof_enabled": False,
    }
    (root / "config.json").write_text(json.dumps(config), encoding="utf-8")
    env = {k: v for k, v in os.environ.items() if not k.startswith("KERNIVA_")}
    if trace is not None:
        env["KERNIVA_GOLOG_BATCH_TRACE"] = str(args.out.resolve() / "server-batches.jsonl")
    if args.library:
        env["KERNIVA_ENGINE_LIBRARY"] = str(args.library.resolve(strict=True))
    cmd = [str(args.server.resolve(strict=True)), "-config", "config.json", "-stop-file", "stop"]
    with subprocess.Popen(cmd, cwd=root, env=env, stdout=subprocess.DEVNULL,
                          stderr=subprocess.STDOUT) as proc:
        try:
            deadline = time.perf_counter() + 30
            while True:
                check(proc.poll() is None, f"server exited during startup ({proc.returncode})")
                try:
                    with socket.create_connection((HOST, port), timeout=1):
                        break
                except OSError:
                    check(time.perf_counter() < deadline, "startup timeout")
                    time.sleep(0.05)
            with ExitStack() as stack:
                yield [(connect(stack, port, db, data, report, trace),
                        connect(stack, port, db, data, report)) for db in range(2)]
            check(proc.poll() is None, "server exited unexpectedly")
            if crash:
                proc.kill()
            else:
                (root / "stop").touch()
            check((proc.wait(timeout=15) != 0) == crash, "unexpected shutdown status")
        finally:
            if proc.poll() is None:
                proc.kill()


def join_trace(out, trace, report):
    from golog_batch_report import phases, records

    # The soak has a single write in flight. Each successful write must have
    # its own sync and its own sequence in the selected database.
    check(len(trace) == sum(report["confirmed"]), "incomplete client trace")
    seen, summary, worst = 0, None, {}
    batches = set()
    with (out / "write-timings.jsonl").open("x", encoding="utf-8") as timings:
        for row in records(out / "server-batches.jsonl"):
            check(summary is None, "data after server trace summary")
            if row.get("type") == "meta":
                continue
            if row.get("type") == "summary":
                summary = row
                continue
            seen += 1
            if row["command"] in ("INFO", "SELECT"):
                continue
            identity = row["local_port"], row["conn_ordinal"]
            check(identity in trace, "unexpected or duplicate traced write")
            db, seq, verb, start, elapsed = trace.pop(identity)
            batch = row["batch"]
            check(row["command"] == verb and batch["sequence"] == seq and batch["size"] == 1,
                  "trace command or commit mismatch")
            spans = phases(row)
            check(batch["id"] not in batches, "repeated single-write batch")
            batches.add(batch["id"])
            check(sum(spans.values()) <= elapsed, "server phases exceed client exchange")
            sample = dict(db=db, sequence=seq, command=verb, client_start_ns=start, client_ns=elapsed,
                          batch=batch["id"], phases_ns=spans)
            print(json.dumps(sample), file=timings)
            if verb not in worst or elapsed > worst[verb]["client_ns"]:
                worst[verb] = sample
    check(not trace and summary and summary["drops"] == 0 and summary["seen"] == summary["kept"] == seen,
          "incomplete server trace")
    report["slowest_writes"] = worst


def publish(args, report):
    tmp = args.out / "summary.tmp"
    tmp.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    tmp.replace(args.out / "summary.json")
    print(json.dumps(report), flush=True)


def sample(args, report, clients, recovered=False):
    wal = 0
    counts = []
    for db, (writer, _) in enumerate(clients):
        info = fields(writer)
        seq = report["confirmed"][db]
        counts.append({key: int(info[key]) for key in ("last_sequence", "sync_count", "sealed_segments")})
        check(info["log_fault"] == "", f"db{db} WAL fault")
        check(int(info["last_sequence"]) == seq, f"db{db} sequence mismatch, expected {seq}")
        check(int(info["sync_count"]) == (0 if recovered else seq), f"db{db} sync count mismatch")
        wal += int(info["active_bytes"]) + int(info["sealed_bytes"])
        for name in ("heap_alloc_bytes", "heap_inuse_bytes", "heap_objects", "num_gc"):
            report["latest"][name] = int(info[name])
            report["sampled_peak"][name] = max(report["sampled_peak"].get(name, 0), int(info[name]))
    report["recovery" if recovered else "live"] = counts
    report["wal_bytes"] = wal
    report["peak_wal_bytes"] = max(wal, report.get("peak_wal_bytes", 0))
    check(wal <= args.wal_mib << 20, "WAL budget exceeded")


def write_read(clients, model, report):
    db = sum(report["confirmed"]) % 2
    write, read = clients[db]
    seq = report["confirmed"][db] + 1
    value = f"{db}/{seq}"
    # Identical names across databases, with alternating hot and rotating slots.
    slot = "hot" if (seq - 1) % 4 < 2 else str(((seq - 1) // 4) % 16)
    if seq % 2:
        query = ("GET", "s:" + slot)
        check(write("SET", query[1], value) == "OK", f"db{db} SET failed")
        updates = {query: value}
    else:
        query = ("HGET", "h", slot)
        updates = {query: value}
        fields = (slot, value)
        if slot != "hot":
            # Rotate a field and update a companion in one frame. The duplicate
            # must only count once and its last value must survive recovery.
            marker = "rotation/" + value
            fields = (slot, "temporary", "last-rotation", marker, slot, value)
            updates[("HGET", "h", "last-rotation")] = marker
        added = sum(q not in model[db] for q in updates)
        check(write("HSET", "h", *fields) == added, f"db{db} HSET count")
        if len(updates) > 1:
            report["multi_hset"] = report.get("multi_hset", 0) + 1
    report["confirmed"][db] = seq
    model[db].update(updates)
    for query, expected in updates.items():
        check(read(*query) == expected, f"db{db} {query[0]} mismatch at {seq}")


def verify(clients, model):
    for db, (_, read) in enumerate(clients):
        for query, value in model[db].items():
            check(read(*query) == value, f"db{db} {query} mismatch at {value}")


def run(args, root, report):
    model = [{}, {}]
    trace = {} if args.batch_trace else None
    with ExitStack() as stack:
        sampler = None
        if args.disk_sample_ms is not None:
            sampler = stack.enter_context(disk.capture(args, root))
        clients = stack.enter_context(server(args, root, report, args.crash_restart, trace))
        sample(args, report, clients)
        publish(args, report)
        start = time.perf_counter()
        slot = 0
        heartbeat = start + args.heartbeat
        while slot < args.duration * args.rate:
            time.sleep(max(0, start + slot / args.rate - time.perf_counter()))
            now = time.perf_counter()
            if now >= start + args.duration:
                break
            # Skip missed slots instead of sending a burst after a stall.
            slot = max(slot, int((now - start) * args.rate)) + 1
            write_read(clients, model, report)
            report["elapsed_s"] = round(time.perf_counter() - start, 3)
            report["missed_slots"] = slot - sum(report["confirmed"])
            if now >= heartbeat:
                check(sampler is None or sampler.poll() is None, "disk sampler exited early")
                sample(args, report, clients)
                publish(args, report)
                heartbeat = now + args.heartbeat
        time.sleep(max(0, start + args.duration - time.perf_counter()))
        report["elapsed_s"] = round(time.perf_counter() - start, 3)
        verify(clients, model)
        sample(args, report, clients)
        report["missed_slots"] = args.duration * args.rate - sum(report["confirmed"])
        check(sum(report["confirmed"]) >= 4, "incomplete workload")
        check(sampler is None or sampler.poll() is None, "disk sampler exited early")
    if trace is not None:
        join_trace(args.out, trace, report)
    if sampler is not None:
        report["disk"] = disk.analyze(args.out, args.slow_ms)
        check(report["disk"]["drive"] == root.drive.upper(), "wrong WAL drive")
    if args.crash_restart:
        report["status"] = "recovering"
        publish(args, report)
        with server(args, root, report) as clients:
            sample(args, report, clients, recovered=True)
            verify(clients, model)
            report["recovered_values"] = sum(map(len, model))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=Path)
    parser.add_argument("--library", type=Path, default=os.getenv("KERNIVA_ENGINE_LIBRARY"))
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--network", choices=("std", "gnet"), default="std")
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--duration", type=int, default=3600, help="workload seconds")
    parser.add_argument("--rate", type=int, choices=range(3, 11), default=5)
    parser.add_argument("--heartbeat", type=int, default=30, help="sample interval in seconds")
    parser.add_argument("--wal-mib", type=int, default=128, help="abort above sampled WAL size")
    parser.add_argument("--slow-ms", type=int, default=250, help="count calls at or above threshold")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--crash-restart", action="store_true")
    mode.add_argument("--batch-trace", action="store_true",
                      help="join client writes with server timings exported on graceful shutdown")
    parser.add_argument("--disk-sample-ms", type=int,
                        help="Windows only, sample the WAL's whole disk alongside --batch-trace")
    args = parser.parse_args()
    if not (0 <= args.port <= 65535 and args.duration >= 2 and 1 <= args.heartbeat <= 300
            and args.wal_mib > 0 and args.slow_ms > 0):
        parser.error("invalid port, duration (>=2), heartbeat (1..300), WAL or latency threshold")
    # Four SELECT/INFO pairs, two initial and two final samples, plus heartbeats.
    if args.batch_trace and args.rate * args.duration + 12 + 2 * (args.duration // args.heartbeat) > 262144:
        parser.error("run exceeds server trace capacity, reduce duration or rate")
    if args.disk_sample_ms is not None:
        if os.name != "nt" or not args.batch_trace or args.disk_sample_ms <= 0:
            parser.error("--disk-sample-ms requires Windows, --batch-trace and a positive interval")
        if sys.implementation.name != "cpython" or sys.version_info < (3, 10):
            parser.error("cross-process disk sampling requires CPython 3.10 or newer")
        if (args.duration + disk.GRACE_SECONDS) * 1000 > 262144 * args.disk_sample_ms:
            parser.error("run exceeds disk sample budget, reduce duration or increase interval")
    report = dict(status="running", network=args.network, port=args.port, duration_s=args.duration,
                  rate=args.rate, slow_ms=args.slow_ms, slow_calls=0, slow_by_command={},
                  calls={}, max_ms={}, elapsed_s=0, missed_slots=0,
                  heartbeat_s=args.heartbeat, wal_limit_mib=args.wal_mib, confirmed=[0, 0],
                  latest={}, sampled_peak={}, crash_restart=args.crash_restart)
    try:
        args.out.mkdir(parents=True)
    except OSError:
        parser.error("cannot create output directory (must be new)")
    try:
        with tempfile.TemporaryDirectory(prefix="kerniva-soak-") as folder:
            run(args, Path(folder).resolve(), report)
        report["status"] = "passed"
    except (Exception, KeyboardInterrupt) as exc:
        safe = isinstance(exc, (Failure, disk.DiskError))
        report.update(status="failed", error=str(exc) if safe else type(exc).__name__)
    publish(args, report)
    return int(report["status"] != "passed")


if __name__ == "__main__":
    raise SystemExit(main())
