"""Managed replication without Linux binaries or a live WSL distribution."""

from io import BytesIO
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from managed_replication import Demo, Service, managed_demo
from workbench_operations import embedded
from workbench_wsl import _serve


class ManagedReplicationTests(unittest.TestCase):
    def test_worker_uses_shared_session_and_releases_it_on_eof(self):
        with TemporaryDirectory() as work:
            root = Path(work).resolve()
            for name in ("kerniva-server", "kerniva-replica", "libkerniva_engine.so"):
                (root / name).touch()
            with (patch("sys.platform", "linux"), patch("tempfile.mkdtemp", return_value=work),
                  patch.object(Demo, "start"), patch.object(Demo, "write_marker") as write,
                  embedded(root) as manager):
                demo = manager.demo
                self.assertEqual(manager.label, str(Path(work)))
                self.assertEqual(demo.primary.command, [root / "kerniva-server", "-config", Path(work) / "primary.json"])
                self.assertEqual(demo.source.command[:2], [root / "kerniva-replica", "serve"])
                self.assertEqual(demo.primary.environment["KERNIVA_ENGINE_LIBRARY"], str(root / "libkerniva_engine.so"))
                request = {"op": "change", "path": "marker", "body": {"db": 1, "value": "标记"}}
                output = BytesIO()
                _serve(manager, BytesIO(json.dumps(request).encode() + b"\n"), output)
                self.assertEqual(json.loads(output.getvalue()), {"result": {"ok": True}})
                write.assert_called_once_with(1, "标记")
            self.assertTrue(demo.closed)
            for service in (demo.primary, demo.source, *demo.replicas.values()):
                self.assertEqual(service.reservation.fileno(), -1)

    def test_start_failure_stops_all_services_in_dependency_order(self):
        with (TemporaryDirectory() as work, patch.object(Service, "start"),
              patch.object(Service, "wait_for_listener", side_effect=RuntimeError("not ready")),
              patch.object(Service, "stop", autospec=True) as stop,
              self.assertRaisesRegex(RuntimeError, "not ready"),
              managed_demo(Path(work), "server", "replica", "library")):
            self.fail("startup should have failed")
        self.assertEqual([call.args[0].log.name for call in stop.call_args_list],
                         [f"{name}.console.log" for name in ("replica-a", "replica-b", "source", "primary")])
