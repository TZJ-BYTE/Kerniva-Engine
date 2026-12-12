"""Negative checks for the Go-log soak, without starting a server."""

from contextlib import ExitStack, nullcontext, redirect_stderr
from io import BytesIO, StringIO
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

import golog_soak as soak


class SoakTests(unittest.TestCase):
    def test_wrong_database_or_instance_rejected_before_writes(self):
        for db, folder in [(0, "data"), (1, "other")]:
            info = (f"db_id:{db}\ndata_dir:{folder}/go-log-v1\nmode:GoLog\n"
                    "persistence_durability:sync\ngo_log_enabled:true\nsnapshot_enabled:false\n").encode()
            replies = BytesIO(b"+OK\r\n$%d\r\n%s\r\n" % (len(info), info))
            with self.subTest(db=db, folder=folder), ExitStack() as stack:
                dial = stack.enter_context(patch.object(soak.socket, "create_connection"))
                sock = dial.return_value.__enter__.return_value
                sock.makefile.return_value = replies
                with self.assertRaisesRegex(soak.Failure, "unexpected instance or database"):
                    soak.connect(stack, 12345, 1, Path("data"), dict(calls={}, max_ms={}, slow_ms=5000))
                self.assertEqual(sock.sendall.call_args_list, [
                    call(soak.resp_request("SELECT", 1)), call(soak.resp_request("INFO")),
                ])

    def test_bad_ack_does_not_advance_model(self):
        for seq, reply, verb in [(0, None, "SET"), (1, 0, "HSET"), (3, 1, "HSET"), (3, 3, "HSET")]:
            with self.subTest(verb=verb):
                model, report = [{}, {}], dict(confirmed=[seq, seq])
                read = Mock()
                with self.assertRaisesRegex(soak.Failure, verb):
                    soak.write_read([(Mock(return_value=reply), read)], model, report)
                self.assertEqual(report["confirmed"], [seq, seq])
                self.assertEqual(model, [{}, {}])
                read.assert_not_called()

    def test_multi_hset_advances_once_and_checks_both_fields(self):
        model, report = [{}, {}], dict(confirmed=[3, 3])
        write = Mock(return_value=2)
        read = Mock(side_effect=["0/4", "rotation/0/4"])
        soak.write_read([(write, read)], model, report)
        write.assert_called_once_with("HSET", "h", "0", "temporary", "last-rotation", "rotation/0/4", "0", "0/4")
        self.assertEqual(report["confirmed"], [4, 3])
        self.assertEqual(report["multi_hset"], 1)
        self.assertEqual(model[0], {("HGET", "h", "0"): "0/4", ("HGET", "h", "last-rotation"): "rotation/0/4"})
        read.side_effect = ["0/4", None]
        with self.assertRaisesRegex(soak.Failure, "db0 .*mismatch"):
            soak.verify([(None, read)], model)

    def test_recovery_rejects_stale_or_missing_field_in_second_db(self):
        query = ("HGET", "h", "hot")
        model = [{query: "0/2"}, {query: "1/6"}]
        for wrong in ("1/2", "0/2", None):
            clients = [(None, Mock(return_value="0/2")), (None, Mock(return_value=wrong))]
            with self.subTest(wrong=wrong), self.assertRaisesRegex(soak.Failure, "db1 .*mismatch"):
                soak.verify(clients, model)

    def test_wal_checks_distinguish_live_and_restarted_writer(self):
        for recovered, seq, sync, error in [
            (False, 4, 5, "sequence mismatch"), (False, 5, 4, "sync count mismatch"),
            (True, 4, 0, "sequence mismatch"), (True, 5, 5, "sync count mismatch"),
            (True, 5, 0, None),
        ]:
            info = (f"last_sequence:{seq}\nsync_count:{sync}\nsealed_segments:0\nlog_fault:\n"
                    "active_bytes:1\nsealed_bytes:0\nheap_alloc_bytes:1\nheap_inuse_bytes:1\n"
                    "heap_objects:1\nnum_gc:0\n")
            report = dict(confirmed=[5], latest={}, sampled_peak={})
            expected = self.assertRaisesRegex(soak.Failure, error) if error else nullcontext()
            with self.subTest(recovered=recovered, seq=seq, sync=sync), expected:
                soak.sample(SimpleNamespace(wal_mib=1), report, [(Mock(return_value=info), None)], recovered)

    def test_existing_run_is_never_overwritten(self):
        with tempfile.TemporaryDirectory() as folder:
            summary = Path(folder) / "summary.json"
            summary.write_bytes(b"previous")
            argv = ["soak", "--server", "unused", "--out", folder]
            with patch.object(sys, "argv", argv), patch.object(soak, "run") as run, redirect_stderr(StringIO()):
                with self.assertRaises(SystemExit) as stopped:
                    soak.main()
                self.assertEqual(stopped.exception.code, 2)
                run.assert_not_called()
            self.assertEqual(summary.read_bytes(), b"previous")


if __name__ == "__main__":
    unittest.main()
