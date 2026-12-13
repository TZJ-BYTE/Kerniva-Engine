"""Join native Windows soak syncs to whole-disk counters on the same QPC clock."""
from contextlib import contextmanager, suppress
import os
from pathlib import Path
import subprocess
import sys
import time

from golog_batch_report import records
from golog_stall_trace_report import read


TOTALS = ("reads", "writes", "read_bytes", "write_bytes")
GRACE_SECONDS = 90


class DiskError(ValueError):
    """A disk capture failure with a safe summary message."""


def require(condition, message):
    if not condition:
        raise DiskError(message)


@contextmanager
def capture(args, root):
    # root is the resolved private WAL directory. A nested volume mount need
    # not refer to the disk behind the drive letter.
    drive = root.drive.upper()
    require(len(drive) == 2 and drive[1] == ":" and drive[0] in "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
            and not any(os.path.ismount(p) for p in root.parents if p != p.parent),
            "expected a local drive without nested mounts")
    folder = args.out / "host"
    cmd = [sys.executable, "-B", str(Path(__file__).with_name("golog_windows_disk_sampler.py")),
           "--drive", drive, "--interval-ms", str(args.disk_sample_ms),
           "--duration-sec", str(args.duration + GRACE_SECONDS), "--output-dir", str(folder)]
    with (args.out / "sampler.log").open("xb") as log, subprocess.Popen(
            cmd, stdout=log, stderr=subprocess.STDOUT) as proc:
        try:
            deadline = time.perf_counter() + 40
            while not (folder / "ready.json").is_file():
                require(proc.poll() is None and time.perf_counter() < deadline,
                        "disk sampler startup failed, see sampler.log")
                time.sleep(0.05)
            require(proc.poll() is None, "sampler exited at startup")
            try:
                yield proc
            finally:
                # Preserve buffered samples even if the workload itself failed.
                # Never mask a client failure with a secondary cleanup error.
                with suppress(OSError, subprocess.TimeoutExpired):
                    (folder / "stop").touch()
                    proc.wait(timeout=60)
            require(proc.returncode == 0, "disk sampler failed to stop cleanly, see sampler.log")
        finally:
            if proc.poll() is None:
                proc.kill()


def samples(host):
    meta = read(host / "metadata.json")
    mapping = meta["mapping"]
    number, drive, instance = mapping["disk_number"], mapping["drive"], mapping["instance"]
    parts = instance.upper().split()
    require(parts and parts[0] == str(number) and drive in parts[1:]
            and instance in mapping["instances"], "disk mapping mismatch")
    rows = list(records(host / "samples.jsonl"))
    require(meta["exit_reason"] == "stop_file" and meta["interval_ms"] > 0
            and len(rows) == meta["sample_count"] >= 2
            and rows[-1]["host_utc_ns"] == meta["last_sample_utc_ns"], "incomplete disk capture")
    gap = 0
    for i, row in enumerate(rows):
        disk = row["disk"]
        before, after = row["host_mono_before_ns"], row["host_mono_after_ns"]
        require(row["index"] == i and disk["storage_device_number"] == number, "disk identity or index")
        require(0 < before <= after and (not i or rows[i-1]["host_mono_after_ns"] <= before),
                "disk clock order")
        if i:
            gap = max(gap, before - rows[i-1]["host_mono_before_ns"])
        for key in (*TOTALS, "splits", "read_time_100ns", "write_time_100ns", "idle_time_100ns", "queue_depth"):
            minimum = rows[i-1]["disk"][key] if i and key != "queue_depth" else 0
            limit = 2**32 if key in ("reads", "writes", "splits", "queue_depth") else 2**63
            require(type(disk.get(key)) is int and minimum <= disk[key] < limit,
                    f"invalid or wrapped disk counter {key}")
    return rows, dict(disk_number=number, drive=drive, instance=instance, samples=len(rows),
                      interval_ms=meta["interval_ms"], max_gap_ns=gap)


def interior(rows, latest_start, earliest_end):
    # Both complete IOCTL observation brackets must lie inside every possible sync.
    points = [r for r in rows if latest_start <= r["host_mono_before_ns"]
              and r["host_mono_after_ns"] <= earliest_end]
    if len(points) < 2:
        return dict(whole_buckets=0, inside=None)
    first, last = points[0], points[-1]
    totals = {k: last["disk"][k] - first["disk"][k] for k in TOTALS}
    totals["coverage_ns"] = [last["host_mono_before_ns"] - first["host_mono_after_ns"],
                             last["host_mono_after_ns"] - first["host_mono_before_ns"]]
    totals["peak_queue_depth"] = max(r["disk"]["queue_depth"] for r in points)
    return dict(whole_buckets=len(points)-1, inside=totals)


def analyze(folder: Path, slow_ms: int) -> dict:
    """Run after join_trace, which emits timings in server trace order."""
    require(slow_ms > 0, "invalid threshold")
    rows, report = samples(folder / "host")
    timings = records(folder / "write-timings.jsonl")
    seen, slowest = set(), []
    offset_lo = offset_hi = None
    count = longest = 0
    for row in records(folder / "server-batches.jsonl"):
        if row.get("command") not in ("SET", "HSET"):
            continue
        timing = next(timings, None)
        batch = row["batch"]
        start, end = batch["sync_start_ns"], batch["sync_end_ns"]
        duration = end - start
        require(timing and timing["command"] == row["command"] and batch["size"] == 1
                and timing["batch"] == batch["id"] and batch["id"] not in seen
                and timing["sequence"] == batch["sequence"]
                and timing["phases_ns"]["sync"] == duration >= 0, "disk join mismatch")
        seen.add(batch["id"])
        sent = timing["client_start_ns"]
        received = sent + timing["client_ns"]
        require(rows[0]["host_mono_after_ns"] <= sent <= received <= rows[-1]["host_mono_before_ns"],
                "incomplete disk window")
        # Both processes use QPC. Parsing follows send, and response submission
        # starts before receive. Intersect all bounds, allowing for ns rounding.
        require(row["parsed_ns"] <= start <= end <= row["response_start_ns"], "sync clock order")
        lo, hi = sent - row["parsed_ns"] - 1, received - row["response_start_ns"] + 1
        offset_lo = lo if offset_lo is None else max(offset_lo, lo)
        offset_hi = hi if offset_hi is None else min(offset_hi, hi)
        require(offset_lo <= offset_hi, "inconsistent QPC offsets")
        longest = max(longest, duration)
        if duration >= slow_ms * 1_000_000:
            count += 1
            item = {k: timing[k] for k in ("db", "sequence", "batch", "command")}
            slowest.append(dict(item, sync_ns=duration, start=start))
            slowest.sort(key=lambda t: -t["sync_ns"])
            del slowest[10:]
    require(seen and next(timings, None) is None, "disk join count mismatch")
    for item in slowest:
        start = item.pop("start")
        item.update(interior(rows, start + offset_hi, start + item["sync_ns"] + offset_lo))
    return dict(report, offset_bounds_ns=[offset_lo, offset_hi], writes_checked=len(seen),
                slow_syncs=count, max_sync_ns=longest, slowest=slowest)
