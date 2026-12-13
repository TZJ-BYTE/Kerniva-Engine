import json
from pathlib import Path, PureWindowsPath
import subprocess
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from golog_soak_disk import DiskError, analyze, capture, interior


MS = 1_000_000


class CaptureTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.args = SimpleNamespace(out=Path(temp.name), disk_sample_ms=10, duration=5)
        self.root = PureWindowsPath("E:/temp/private")
        self.host = self.args.out / "host"
        self.host.mkdir()
        (self.host / "ready.json").touch()
        mount = patch("golog_soak_disk.os.path.ismount", return_value=False)
        popen = patch("golog_soak_disk.subprocess.Popen")
        self.addCleanup(mount.stop)
        self.addCleanup(popen.stop)
        self.mount, self.popen = mount.start(), popen.start()
        self.proc = self.popen.return_value.__enter__.return_value
        self.proc.returncode = None
        self.proc.poll.side_effect = lambda: self.proc.returncode
        self.proc.wait.side_effect = self.stop

    def stop(self, timeout):
        self.assertTrue((self.host / "stop").is_file())
        self.proc.returncode = 0
        return 0

    def test_capture_uses_private_drive_and_waits_for_export(self):
        with capture(self.args, self.root) as child:
            self.assertIs(child, self.proc)
            cmd = self.popen.call_args.args[0]
            self.assertEqual(cmd[cmd.index("--drive")+1], "E:")
            self.assertFalse((self.host / "stop").exists())
        self.proc.wait.assert_called_once()
        self.proc.kill.assert_not_called()

    def test_client_error_still_flushes_samples(self):
        with self.assertRaisesRegex(RuntimeError, "client error"), capture(self.args, self.root):
            raise RuntimeError("client error")
        self.proc.wait.assert_called_once()
        self.proc.kill.assert_not_called()

    def test_sampler_does_not_stop(self):
        self.proc.wait.side_effect = subprocess.TimeoutExpired("sampler", 60)
        with self.assertRaisesRegex(DiskError, "stop cleanly"), capture(self.args, self.root):
            pass
        self.proc.kill.assert_called_once()

    def test_early_exit_prevents_workload(self):
        (self.host / "ready.json").unlink()
        self.proc.returncode = 1
        with self.assertRaisesRegex(DiskError, "startup failed"), capture(self.args, self.root):
            self.fail("started workload without samples")
        self.proc.kill.assert_not_called()

    def test_nested_mount_is_not_the_drive_disk(self):
        self.mount.return_value = True
        with self.assertRaisesRegex(DiskError, "nested mounts"), capture(self.args, self.root):
            self.fail("started workload on an ambiguous mount")
        self.popen.assert_not_called()


class SoakDiskTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.folder = Path(temp.name)
        (self.folder / "host").mkdir()
        self.meta = dict(mapping=dict(disk_number=0, drive="C:", instance="0 C: E:",
                                      instances=["0 C: E:", "_Total"]),
                         interval_ms=10, sample_count=7, last_sample_utc_ns=6, exit_reason="stop_file")
        self.rows = []
        for i in range(7):
            t = (100 + 10*i) * MS
            disk = dict(storage_device_number=0, reads=i, writes=2*i, read_bytes=512*i,
                        write_bytes=1024*i, queue_depth=[0, 9, 5, 3, 1, 8, 0][i],
                        splits=0, read_time_100ns=i, write_time_100ns=i, idle_time_100ns=i)
            self.rows.append(dict(index=i, host_mono_before_ns=t, host_mono_after_ns=t+MS,
                                  host_utc_ns=i, disk=disk))
        self.server, self.timings = [], []
        self.write(1, 9, 42)

    def write(self, seq, start, end):
        batch = dict(id=seq, size=1, sequence=seq, sync_start_ns=start*MS, sync_end_ns=end*MS)
        self.server.append(dict(command="HSET", batch=batch, parsed_ns=(start-1)*MS,
                                response_start_ns=(end+1)*MS))
        self.timings.append(dict(command="HSET", db=0, sequence=seq, batch=seq,
                                 client_start_ns=(99+start)*MS, client_ns=(end-start+4)*MS,
                                 phases_ns=dict(sync=(end-start)*MS)))

    def analyze(self, threshold=1):
        (self.folder / "host/metadata.json").write_text(json.dumps(self.meta))
        for name, rows in (("host/samples", self.rows), ("server-batches", self.server),
                           ("write-timings", self.timings)):
            (self.folder / (name + ".jsonl")).write_text("".join(json.dumps(r)+"\n" for r in rows))
        return analyze(self.folder, threshold)

    def test_whole_buckets_only(self):
        report = self.analyze(33)
        self.assertEqual(report["offset_bounds_ns"], [100*MS-1, 102*MS+1])
        self.assertEqual(report["max_gap_ns"], 10*MS)
        item, = report["slowest"]
        self.assertEqual(item["whole_buckets"], 2)
        self.assertEqual(item["inside"], dict(coverage_ns=[19*MS, 21*MS], reads=2, writes=4,
                                             read_bytes=1024, write_bytes=2048, peak_queue_depth=5))
        self.assertEqual(self.analyze(34)["slowest"], [])

    def test_brackets_must_fit_down_to_the_nanosecond(self):
        self.assertEqual(interior(self.rows, 110*MS, 141*MS)["whole_buckets"], 3)
        self.assertEqual(interior(self.rows, 110*MS+1, 141*MS-1)["whole_buckets"], 1)

    def test_count_matches_intersection_of_all_possible_sync_windows(self):
        # Enumerate the offset and both endpoints independently of interior().
        for start in range(99, 134, 3):
            for length in (0, 1, 9, 10, 11, 20, 39, 60):
                for spread in (0, 1, 5, 12):
                    end = start + length
                    complete = sum(
                        all(start + offset <= left and left + 11 <= end + offset
                            for offset in range(spread + 1))
                        for left in range(100, 160, 10))
                    item = interior(self.rows, (start + spread)*MS, end*MS)
                    self.assertEqual(item["whole_buckets"], complete, (start, end, spread))
                    self.assertEqual(item["inside"] is None, complete == 0)

    def test_later_fast_exchange_tightens_bounds_for_slow_sync(self):
        self.timings[0]["client_ns"] += 10*MS
        self.assertEqual(self.analyze(30)["slowest"][0]["whole_buckets"], 1)
        self.write(2, 54, 55)
        self.assertEqual(self.analyze(30)["slowest"][0]["whole_buckets"], 2)

    def test_bounded_and_no_complete_bucket(self):
        self.server.clear()
        self.timings.clear()
        for i in range(11):
            self.write(i+1, 3+5*i, 4+5*i + int(i == 10))
        report = self.analyze()
        self.assertEqual(report["slow_syncs"], 11)
        self.assertEqual(report["slowest"][0]["batch"], 11)
        self.assertEqual(len(report["slowest"]), 10)
        self.assertTrue(all(t["whole_buckets"] == 0 and t["inside"] is None for t in report["slowest"]))

    def test_all_exchanges_must_share_a_clock_origin(self):
        self.write(2, 44, 49)
        self.timings[-1]["client_start_ns"] += 4*MS
        with self.assertRaisesRegex(ValueError, "inconsistent QPC"):
            self.analyze()

    def test_reject_invalid_capture_even_without_slow_syncs(self):
        for record, key, bad in ((self.meta, "exit_reason", "duration"), (self.meta, "sample_count", 6),
                                 (self.meta["mapping"], "drive", "F:"),
                                 (self.rows[2], "index", 0), (self.rows[2], "host_mono_before_ns", 10),
                                 (self.rows[2]["disk"], "writes", 0),
                                 (self.rows[2]["disk"], "reads", 2**32),
                                 (self.rows[2]["disk"], "queue_depth", -1),
                                 (self.rows[2]["disk"], "storage_device_number", 1),
                                 (self.server[0], "response_start_ns", 41*MS),
                                 (self.timings[0], "client_start_ns", 100*MS),
                                 (self.timings[0], "sequence", 2), (self.timings[0], "batch", 2),
                                 (self.timings[0]["phases_ns"], "sync", 1)):
            old = record[key]
            record[key] = bad
            with self.subTest(key=key), self.assertRaises(ValueError):
                self.analyze(100)
            record[key] = old


if __name__ == "__main__":
    unittest.main()
