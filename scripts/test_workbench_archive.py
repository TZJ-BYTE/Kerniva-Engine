import hashlib
from http.client import HTTPMessage
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch

import workbench_instances
import workbench_redis


HERE = Path(__file__).resolve().parent
UI = HERE / "workbench-ui"
ARCHIVE_SHA256 = "12df98d5b5a44e5bec7739c477b848583969cf195bee445f4870debc39381702"


def load_module(filename):
    spec = spec_from_file_location(filename, HERE / filename)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def get(handler_type, path):
    # Exercise the actual GET dispatch without starting a listener or demo.
    handler = handler_type.__new__(handler_type)
    handler.path = path
    handler.server = SimpleNamespace(server_port=18780)
    handler.headers = HTTPMessage()
    handler.headers["Host"] = "127.0.0.1:18780"
    handler.reply = MagicMock()
    handler.do_GET()
    handler.reply.assert_called_once()
    status, kind, data = handler.reply.call_args.args
    return status, kind, data


class ReplicationArchiveTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.legacy = load_module("kerniva-replica-demo.py").PanelHandler
        cls.workbench = load_module("kerniva-workbench.py").Handler

    def test_old_entrypoints_embed_the_exact_archive_served_by_workbench(self):
        source = (UI / "replication-experiments.json").read_bytes()
        self.assertEqual(hashlib.sha256(source.replace(b"\r\n", b"\n")).hexdigest(), ARCHIVE_SHA256)
        status, kind, body = get(self.workbench, "/api/replication/experiments")
        self.assertEqual((status, kind), (200, "application/json; charset=utf-8"))
        self.assertEqual(json.loads(body), json.loads(source))
        for path in ("/", "/index.html"):
            with self.subTest(path=path):
                status, kind, page = get(self.legacy, path)
                self.assertEqual((status, kind), (200, "text/html; charset=utf-8"))
                inline = re.search(rb'<script id="experiment-data" type="application/json">(.*?)</script>', page, re.S)
                self.assertIsNotNone(inline)
                self.assertEqual(inline[1], source)

    def test_both_entrypoints_serve_the_shared_module(self):
        source = (UI / "experiments.js").read_bytes()
        for handler in (self.legacy, self.workbench):
            self.assertEqual(get(handler, "/experiments.js"), (200, "text/javascript; charset=utf-8", source))
        self.assertIn(b'from "./experiments.js"', get(self.legacy, "/app.js")[2])
        self.assertIn(b'from "./experiments.js"', get(self.workbench, "/ops.js")[2])


class InstanceProbeTests(unittest.TestCase):
    def test_info_reads_exactly_one_endpoint(self):
        with patch.object(workbench_redis, "_Client") as client_type:
            client = client_type.return_value.__enter__.return_value
            client.seed = ("127.0.0.1", 18780)
            client.at.return_value = b"# Server\r\nstorage_backend:go-log\r\ndata_dir:D:/example\r\n"
            result = workbench_redis.read_node_info(*client.seed, timeout=1)
            client_type.assert_called_once_with({"host": "127.0.0.1", "port": 18780, "timeout": 1})
            client.at.assert_called_once_with(client.seed, "INFO")
            client.discover.assert_not_called()
            self.assertEqual(result, {"storage_backend": "go-log", "data_dir": "D:/example"})

    def test_probe_rechecks_ownership_after_read(self):
        with (patch.object(workbench_instances, "owns_listener", side_effect=[True, False]) as owns,
              patch.object(workbench_redis, "read_node_info", return_value={"storage_backend": "go-log"}) as info):
            self.assertFalse(workbench_instances.healthy({"port": 18780}, 321, False))
            info.assert_called_once_with("127.0.0.1", 18780, timeout=1)
            self.assertEqual(owns.call_count, 2)
