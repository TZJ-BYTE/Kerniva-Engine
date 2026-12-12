"""Generated regression cases for independently checked benchmark evidence."""

from collections import Counter
from contextlib import redirect_stdout
import gzip
import hashlib
import io
import json
from pathlib import Path
import random
import tempfile
import unittest

from golog_host_etl_flush_extract import main as extract_flushes
from golog_replica_live_compare import histogram_tails, read_window


def sparse_histogram(delays):
    bins = Counter()
    for delay in delays:
        if delay < 512:
            index = delay
        else:
            shift = delay.bit_length() - 9
            index = 256 * shift + (delay >> shift)
        bins[index] += 1
    return {
        "bins": [{"index": index, "count": count} for index, count in sorted(bins.items())],
        "count": len(delays),
        "max_ns": max(delays, default=0),
    }


def reference_tails(delays):
    if not delays:
        return {"p99_us": 0, "p99_9_us": 0}
    ranked = sorted(delays)
    tails = {}
    for field, numerator, denominator in (("p99_us", 99, 100), ("p99_9_us", 999, 1000)):
        rank = (len(ranked) * numerator - 1) // denominator
        sample = ranked[rank]
        width = 2 ** max(0, sample.bit_length() - 9)
        upper = ((sample // width) + 1) * width - 1
        tails[field] = min(upper, ranked[-1]) / 1000
    return tails


class BenchmarkEvidenceTests(unittest.TestCase):
    def test_histogram_percentiles_match_ranked_samples(self):
        rng = random.Random(12007)
        for size in (0, 1, 99, 100, 101, 999, 1000, 1001, 2000):
            for limit in (512, 1024, 100000):
                with self.subTest(size=size, limit=limit):
                    delays = rng.choices(range(limit), k=size)
                    raw = sparse_histogram(delays)
                    expected = reference_tails(delays)
                    summary = {"count": size, **expected}
                    self.assertEqual(histogram_tails(raw, summary, size, "latency"),
                                     expected if size else dict.fromkeys(expected))
                    with self.assertRaisesRegex(ValueError, "histogram count"):
                        histogram_tails(raw, summary, size + 1, "latency")
                    with self.assertRaisesRegex(ValueError, "p99_us"):
                        histogram_tails(raw, {**summary, "p99_us": expected["p99_us"] + 1},
                                        size, "latency")

    def test_window_recovers_rates_and_preserves_original_evidence_bytes(self):
        rng = random.Random(412)
        operations = ("get", "set")
        for trial in range(8):
            with self.subTest(trial=trial), tempfile.TemporaryDirectory() as work:
                root = Path(work)
                duration = rng.randint(2, 5)
                target = rng.randint(12, 48)
                elapsed = duration + rng.randint(1, 3)
                timeline = [
                    [(rng.choice(operations), rng.randrange(5)) for _ in range(target)]
                    for _ in range(duration)
                ]

                def counts(events):
                    # Codes represent unsent, in-window send that failed, in-window
                    # send with a late success, late send, and in-window success.
                    outcomes = Counter(outcome for _, outcome in events)
                    return {
                        "offered": len(events), "sent": len(events) - outcomes[0],
                        "succeeded": outcomes[2] + outcomes[3] + outcomes[4],
                        "failures": outcomes[0] + outcomes[1],
                        "sent_in_window": outcomes[1] + outcomes[2] + outcomes[4],
                        "succeeded_in_window": outcomes[4],
                    }

                all_events = [event for second in timeline for event in second]
                total = counts(all_events)
                rates = {
                    "actual_send_rate": total["sent"] / elapsed,
                    "actual_success_rate": total["succeeded"] / elapsed,
                    "window_send_rate": total["sent_in_window"] / duration,
                    "window_success_rate": total["succeeded_in_window"] / duration,
                }
                case = dict(arm="A", status="completed", client_exit_code=0, rate=target,
                            read_percent=50, seed=trial)
                client = dict(mode="mixed", durability="sync", target_rate=target,
                              duration_seconds=duration, elapsed_seconds=elapsed,
                              read_percent=50, seed=trial, network="gnet", clients=3, keys=20,
                              value_bytes=14, hot_percent=0, hot_keys=1, timeout_seconds=1,
                              queue_per_client=4, window_basis="planned_send_second",
                              latency_origin="planned_send_to_full_reply_or_failure_including_client_queue",
                              **total, **rates)
                client["windows"] = [
                    {"planned_second": index, **{
                        op: {**counts([event for event in second if event[0] == op]),
                             "client_queue_delay": {"mean_us": 1}}
                        for op in operations
                    }}
                    for index, second in enumerate(timeline)
                ]
                histogram = {}
                for op in operations:
                    subtotal = counts([event for event in all_events if event[0] == op])
                    client[op] = dict(subtotal)
                    histogram[op] = {"counts": subtotal}
                    for kind, name, count in (
                        ("success", "success_latency", subtotal["succeeded"]),
                        ("observed", "observed_latency", subtotal["offered"]),
                        ("client_queue", "client_queue_delay", subtotal["offered"]),
                    ):
                        delays = rng.choices(range(1024), k=count)
                        histogram[op][kind] = sparse_histogram(delays)
                        client[op][name] = {"count": count, **reference_tails(delays)}
                files = {"case.json": case, "client.json": client, "client-hist.json": histogram}
                results = []
                for newline in (b"\n", b"\r\n"):
                    expected_digests = {}
                    for name, evidence in files.items():
                        data = (json.dumps(evidence, indent=2) + "\n").encode().replace(b"\n", newline)
                        (root / name).write_bytes(data)
                        expected_digests[name] = hashlib.sha256(data).hexdigest()
                    result = read_window(root)
                    self.assertEqual(result["sha256"], {
                        "case": expected_digests["case.json"],
                        "client": expected_digests["client.json"],
                        "histogram": expected_digests["client-hist.json"],
                    })
                    self.assertEqual(result["counts"], total)
                    self.assertEqual(result["rates"], rates)
                    results.append(result)
                self.assertNotEqual(results[0].pop("sha256"), results[1].pop("sha256"))
                self.assertEqual(*results)

                # Internally consistent reported rates and totals cannot hide a bad second.
                client["windows"][0]["get"]["sent"] += 1
                (root / "client.json").write_text(json.dumps(client), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, "get.sent: per-second count differs"):
                    read_window(root)


class HostFlushEvidenceTests(unittest.TestCase):
    def test_reused_irp_preserves_all_in_range_candidates(self):
        rng = random.Random(87864)
        for trial in range(8):
            with self.subTest(trial=trial), tempfile.TemporaryDirectory() as work:
                root = Path(work)
                frequency = rng.randint(10, 512)
                target_disk = rng.randint(1, 4)
                irp = f"0x{rng.randrange(1 << 24):06x}"
                origin = rng.randint(5 * frequency, 100 * frequency)
                completions = [origin, origin + 2 * frequency]
                rows = [{"type": "header", "perf_frequency": frequency}]

                def disk(opcode, qpc, **fields):
                    rows.append(dict(type="event", provider="classic_disk", opcode=opcode,
                                     qpc=qpc, fields={"Irp": irp, **fields}))

                latencies = rng.sample(range(1, frequency), 2)
                for done, latency in zip(completions, latencies):
                    disk(15, done - latency)
                    disk(14, done, DiskNumber=str(target_disk), HighResResponseTime=str(latency))
                disk(14, origin + 3 * frequency, DiskNumber=str(target_disk + 1),
                     HighResResponseTime="1")

                def storport(event_id, qpc, **fields):
                    rows.append(dict(type="event", provider="storport", id=event_id,
                                     qpc=qpc, fields=fields))

                # Both completions sit exactly one second from this observation.
                storport(201, origin + frequency, Irp=irp, OriginalIrp=irp)
                storport(202, origin + 3 * frequency + 1, Irp=irp)
                storport(203, origin + 3 * frequency + 2, Command=rng.choice(["0x35", "0x91"]))
                storport(999, origin + frequency, Irp=irp, Command="0x35")
                source = root / "decode.jsonl"
                source.write_bytes(b"".join(
                    json.dumps(row, separators=(",", ":")).encode() + b"\n" for row in rows
                ))
                with redirect_stdout(io.StringIO()):
                    extract_flushes(source, root, target_disk)
                with gzip.open(root / "disk-flush.jsonl.gz", "rt", encoding="utf-8") as stream:
                    disk_events = list(map(json.loads, stream))
                with gzip.open(root / "storport-flush.jsonl.gz", "rt", encoding="utf-8") as stream:
                    storport_events = list(map(json.loads, stream))
                self.assertEqual([event["qpc"] for event in disk_events], completions)
                self.assertEqual([event["init_to_complete_qpc_ticks"] for event in disk_events], latencies)
                self.assertEqual([event["id"] for event in storport_events], [201, 203])
                field = "disk_flush_candidates_irp_qpc_within_1s"
                self.assertEqual(storport_events[0][field], [[irp, done] for done in completions])
                self.assertEqual(storport_events[1][field], [])


if __name__ == "__main__":
    unittest.main()
