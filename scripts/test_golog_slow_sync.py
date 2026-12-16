"""Checks for the private slow-sync experiment, without a server or a timer."""
from io import BytesIO
from pathlib import Path
from queue import Queue
import json
import tempfile
import unittest
from unittest.mock import Mock

import golog_slow_sync as probe
import golog_write_recovery as recovery


class SlowSyncTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.samples, self.traces = [], []
        for port, role, verb in ((1, "write", "SET"), (2, "near", "GET"), (3, "same", "GET")):
            self.samples.append(dict(role=role, port=port, ordinal=1, command=verb, seq=7, delay=100,
                                     plan_ns=0, send_ns=10, send_end_ns=15, reply_ns=20, pause_start_ns=100,
                                     pause_end_ns=100_000_100, synced_ns=100_000_200))
            self.traces.append(dict(local_port=port, conn_ordinal=1, command=verb, response_ok=True,
                                    parsed_ns=1 if role == "write" else 101, dispatch_ns=port*100-98,
                                    execution_locked_ns=port*100-97,
                                    response_ready_ns=400 if role == "near" else 100_000_500,
                                    response_start_ns=401 if role == "near" else 100_000_501,
                                    response_end_ns=402 if role == "near" else 100_000_502))
        self.traces[0].update(published_ns=100_000_300, batch=dict(
            sequence=7, size=1, write_end_ns=10, sync_start_ns=100_000_100, sync_end_ns=100_000_190))

    def verify(self, drops=0):
        rows = [dict(type="meta", schema_version=1), *reversed(self.traces),
                dict(type="summary", seen=3, kept=3, drops=drops)]
        (self.folder / "trace.jsonl").write_text("\n".join(map(json.dumps, rows)), "utf8")
        probe.join(self.folder, self.samples, "set")

    def test_join_by_identity_and_interval(self):
        self.verify()
        self.assertEqual([r["completed"] for r in self.samples], [0, 1, 0])
        self.assertEqual([r["protection"] for r in self.samples], ["control", "independent", "protected"])
        self.traces[1].update(response_ready_ns=100_000_100, response_start_ns=100_000_101,
                              response_end_ns=100_000_102)
        self.verify()
        self.assertEqual((self.samples[1]["completed"], self.samples[1]["before_sync"]), (0, 1))

    def test_client_and_server_intervals_use_their_own_clocks(self):
        # The sender can be resumed after another thread has read the reply.
        self.samples[1].update(plan_ns=0, send_ns=25_000_000, reply_ns=27_000_000, send_end_ns=28_000_000)
        self.verify()
        groups = list(probe.summarize("candidate", 0, "std", "set", self.samples))
        near = next(r for r in groups if r["role"] == "near")
        self.assertEqual((near["slip_p99"], near["latency_p99"], near["scheduled_p99"]), (25, 2, 27))
        self.assertEqual(near["client_send_p99"], 3)
        self.assertEqual(near["parsed_to_end_p99"], (402 - 101) / probe.MS)
        self.samples[1]["send_end_ns"] = 24_999_999
        with self.assertRaisesRegex(RuntimeError, "unordered client send"):
            self.verify()

    def test_reject_missing_or_duplicate_trace(self):
        with self.assertRaisesRegex(RuntimeError, "drops"):
            self.verify(drops=1)
        self.traces[1]["local_port"] = 3
        with self.assertRaisesRegex(RuntimeError, "identity"):
            self.verify()
        self.traces[1]["local_port"] = 4
        with self.assertRaisesRegex(RuntimeError, "identity"):
            self.verify()

    def test_reject_wrong_batch_and_short_pause(self):
        self.traces[0]["batch"]["sequence"] = 8
        with self.assertRaisesRegex(RuntimeError, "wrong sync batch"):
            self.verify()
        self.traces[0]["batch"]["sequence"] = 7
        self.traces[0]["batch"]["size"] = 2
        with self.assertRaisesRegex(RuntimeError, "wrong sync batch"):
            self.verify()
        self.traces[0]["batch"]["size"] = 1
        self.samples[0]["pause_end_ns"] -= 1
        with self.assertRaisesRegex(RuntimeError, "short pause"):
            self.verify()

    def test_reject_mismatched_reader_window(self):
        for field in ("delay", "pause_start_ns", "pause_end_ns", "synced_ns"):
            self.samples[1][field] += 1
            with self.assertRaisesRegex(RuntimeError, "disagree on pause"):
                self.verify()
            self.samples[1][field] -= 1

    def test_reject_missing_publication_and_late_control(self):
        stamp = self.traces[0].pop("published_ns")
        with self.assertRaisesRegex(RuntimeError, "missing batch or publication"):
            self.verify()
        self.traces[0]["published_ns"] = stamp
        for role in ("same", "parallel"):
            self.samples[2].update(delay=1000, role=role)
            self.traces[2].update(parsed_ns=100_000_101, dispatch_ns=100_000_102, execution_locked_ns=100_000_103)
            with self.assertRaisesRegex(RuntimeError, "control arrived"):
                self.verify()

    def test_reject_early_response_or_publication(self):
        for ready in (400, 100_000_250):
            self.traces[2]["response_ready_ns"] = ready
            with self.assertRaisesRegex(RuntimeError, "protected response"):
                self.verify()
        self.traces[2]["response_ready_ns"] = 100_000_500
        self.traces[0]["published_ns"] = 100_000_150
        with self.assertRaisesRegex(RuntimeError, "premature publication"):
            self.verify()

    def test_controls_and_per_group_gate(self):
        self.assertEqual(probe.protection("flushdb", "far"), "independent")
        self.assertEqual(probe.protection("exec-flush", "hash"), "protected")
        self.assertEqual(probe.protection("flushall", "far"), "protected")
        self.assertEqual(probe.percentile(list(range(100, 0, -1))), 99)
        sample = dict(variant="candidate", rep=0, net="std", ms=1000, case="mset", role="near", count=100,
                      protection="independent", completed=99, sent=99, during_p99=2, latency_p99=2, scheduled_p99=3,
                      slip_p99=1, client_send_p99=0.5, parsed_to_end_p99=0.2)
        groups = [sample, dict(sample, role="far"), dict(sample, role="hash")]
        probe.check([*groups, dict(sample, variant="baseline", latency_p99=990)], 10)
        for field, value in (("completed", 98), ("sent", 98), ("count", 99), ("during_p99", 20),
                             ("latency_p99", 10), ("scheduled_p99", 10)):
            with self.assertRaisesRegex(RuntimeError, "failure") as failure:
                probe.check([*groups, dict(sample, rep=1, **{field: value})], 10)
            [diagnostic] = json.loads(str(failure.exception).split(": ", 1)[1])
            self.assertEqual((diagnostic["rep"], diagnostic[field], diagnostic["parsed_to_end_p99"]), (1, value, 0.2))
        with self.assertRaisesRegex(RuntimeError, "requires"):
            probe.check([dict(sample, role="far", case="flushdb")], 10)

    def test_schedule(self):
        self.assertEqual(len({probe.shard(k) for k in (probe.TARGET, probe.OTHER, probe.HASH, probe.AUX)}), 1)
        for case in probe.CASES:
            delays = [1000, 500, 100, 0]
            seed, shots, seq = probe.scenario(case, delays)
            self.assertEqual([s["delay"] for s in shots], delays)
            indices = [s["seq"] for s in shots]
            self.assertEqual(indices, sorted(set(indices)))
            self.assertTrue(len(seed) < indices[0] <= indices[-1] <= seq, case)

    def test_one_synchronous_frame_per_write_fixture(self):
        cases = probe.write_cases(probe.TARGET, probe.AUX)
        self.assertEqual(len(cases), 75)
        for name in cases:
            with self.subTest(name=name):
                seed, shots, last = probe.scenario(name, [1000])
                shot, = shots
                self.assertEqual(shot["write"][0], name)
                self.assertEqual(last, len(seed)+1)
                self.assertEqual(shot["seq"], last)
                self.assertEqual(shot["read"][1], probe.TARGET)
                if shot["want"] == probe.WRONGTYPE:
                    self.assertTrue(list(probe.postconditions(name, probe.TARGET, probe.AUX)))

    def test_array_and_wrongtype_witnesses(self):
        nested = ["key", ["x", "y"]]
        data = BytesIO(b"*2\r\n$3\r\nkey\r\n*2\r\n$1\r\nx\r\n$1\r\ny\r\n")
        self.assertEqual(probe.read_reply(data, "LMPOP", nested), nested)
        with self.assertRaisesRegex(RuntimeError, "array length"):
            probe.read_reply(BytesIO(b"*0\r\n"), "LMPOP", nested)
        with self.assertRaisesRegex(RuntimeError, "GET got"):
            probe.read_reply(BytesIO(b"-ERR not ready\r\n"), "GET", probe.WRONGTYPE)

    def test_ttl_must_survive_as_a_deadline(self):
        tx = Mock(reader=BytesIO(b":598700\r\n"))
        self.assertEqual(probe.verify_effects(tx, "EXPIREAT"), 598700)
        self.assertEqual(tx.send.call_args.args[-1], ("PTTL", probe.TARGET))
        for ttl in (600001, 500000, 600, 0, -1, -2):
            tx.reader = BytesIO(b":%d\r\n" % ttl)
            with self.subTest(ttl=ttl), self.assertRaisesRegex(RuntimeError, "expiry"):
                probe.verify_effects(tx, "ttl-read")
            self.assertEqual(tx.send.call_args.args[-1], ("PTTL", probe.OTHER))

    def test_restore_uses_the_exact_dump_payload(self):
        raw = b"\x00\xff\r\n"
        tx = Mock()
        tx.dump.return_value = raw
        _, (shot,), _ = probe.scenario("RESTORE", [0])
        self.assertEqual(probe.write_request(tx, shot), ("RESTORE", probe.TARGET, 0, raw))
        tx.dump.assert_called_once_with(probe.AUX)

    def test_rollback_rejects_wrong_frame_state_or_error(self):
        _, (shot,), _ = probe.scenario("MSET", [0])
        state = dict(log_fault="", last_sequence="2", memory_keys="2", used_memory_bytes="104")
        for problem in ("frame", "cursor", "budget", "value", "log", "reply", None):
            with self.subTest(problem=problem):
                events = Queue()
                events.put(("begin", 0, 3))
                events.put(("end", 1, 4 if problem == "frame" else 3))
                tx, watch = Mock(), Mock()
                tx.reader = BytesIO(b"-ERR syntax error\r\n" if problem == "reply"
                                    else b"-sync Go-log commit: injected test sync failure\r\n")
                changes = {"cursor": dict(last_sequence="3"), "budget": dict(used_memory_bytes="105"),
                           "log": dict(log_fault="cannot truncate")}
                tx.info.side_effect = [state, dict(state, **changes.get(problem, {}))]
                tx.dump.side_effect = [None, None, None, b"\x03" + bytes(17) if problem == "value" else None]
                if problem:
                    with self.assertRaises(RuntimeError):
                        recovery.fail_commit(tx, watch, shot, events)
                else:
                    recovery.fail_commit(tx, watch, shot, events)
                    watch.call.assert_called_with(["db0"], "EXEC")

    def test_recovery_rejects_preexisting_exit_and_wrong_signal(self):
        proc = Mock()
        proc.poll.return_value = 2
        with self.assertRaisesRegex(RuntimeError, "before kill"):
            recovery.kill_writer(proc)
        proc.kill.assert_not_called()
        proc.poll.return_value = None
        proc.wait.return_value = 2
        with self.assertRaisesRegex(RuntimeError, "exit code"):
            recovery.kill_writer(proc)

    def test_recovery_checks_deadlines_and_touch_time(self):
        tx = Mock(reader=BytesIO(b":601004\r\n:601500\r\n"))
        shot = dict(case="EXPIRE")
        self.assertEqual(recovery.time_metadata(tx, shot, 1000, 1007, None), dict(deadline_ms=601004))
        with self.assertRaisesRegex(RuntimeError, "original write window"):
            recovery.time_metadata(tx, shot, 1000, 1007, None)
        shot = dict(case="EXPIREAT", write=("EXPIREAT", probe.TARGET, 602))
        recovery.time_metadata(tx, shot, 1000, 1007, None)
        tx.call.assert_called_with(602000, "PEXPIRETIME", probe.TARGET)
        raw = b"\x03" + bytes(8) + (1003).to_bytes(8, "little") + b"\x02"
        tx.dump.return_value = raw
        shot = dict(case="TOUCH")
        self.assertEqual(recovery.time_metadata(tx, shot, 1000, 1007, 990)["accessed_ms"], 1003)
        with self.assertRaisesRegex(RuntimeError, "access time"):
            recovery.time_metadata(tx, shot, 1000, 1007, 1003)
        with self.assertRaisesRegex(RuntimeError, "DUMP format"):
            recovery.dump_times(raw[:10])

    def test_rollback_watch_control_requires_a_conflict_and_one_new_frame(self):
        tx, watch = Mock(), Mock(reader=BytesIO(b"*1\r\n*-1\r\n*-1\r\n"))
        tx.info.side_effect = [{"last_sequence": "3"}, {"last_sequence": "4"}]
        with self.assertRaisesRegex(RuntimeError, "invalidate WATCH"):
            recovery.watch_control(tx, watch, 3)
        with self.assertRaisesRegex(RuntimeError, "control frame"):
            recovery.watch_control(tx, watch, 3)
        recovery.watch_control(tx, watch, 3)


if __name__ == "__main__":
    unittest.main()
