import itertools
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import unittest

import workbench_instances as instances


class PersistenceSwitchProperties(unittest.TestCase):
    def test_partial_update_preserves_each_omitted_switch(self):
        for old in itertools.product((False, True), repeat=2):
            previous = dict(zip(instances.PERSISTENCE, old))
            for change in itertools.product((None, False, True), repeat=2):
                patch = {k: v for k, v in zip(previous, change) if v is not None}
                with self.subTest(previous=previous, patch=patch):
                    result = instances.persistence_settings(patch, previous)
                    self.assertEqual(result, previous | patch)
                    self.assertEqual(instances.persistence_settings(patch, result), result)

    @unittest.skipUnless(os.name == "nt", "uses the Windows atomic config writer")
    def test_interrupted_config_edit_converges_to_registered_mode(self):
        modes = [dict(zip(instances.PERSISTENCE, bits))
                 for bits in itertools.product((False, True), repeat=2)]
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            config = root / "config.json"
            journal = root / "persistence-edit.json"
            record = {"id": "test-instance", "dataDir": work, "port": 12345,
                      "logPath": str(root / "server.log"), "configPath": str(config)}
            (root / ".kerniva-instance").write_text(record["id"], encoding="ascii")
            for old, new in itertools.permutations(modes, 2):
                before, after = [instances.disk_settings(record | mode) for mode in (old, new)]
                # After publishing the journal, after replacing the config, and after SQLite commit.
                for registered, disk in ((old, before), (old, after), (new, after)):
                    with self.subTest(old=old, new=new, registered=registered, disk=disk):
                        instances.write_json(config, disk)
                        instances.write_json(journal, [before, after])
                        expected = record | registered
                        instances.recover_config_edit(expected)
                        instances.recover_config_edit(expected)
                        self.assertEqual(instances.read_settings(config), instances.disk_settings(expected))
                        self.assertFalse(journal.exists())


@unittest.skipUnless(os.name == "nt", "exercises the Windows launcher")
class ShellEncodingProperties(unittest.TestCase):
    def test_piped_utf8_profile_names_round_trip(self):
        launcher = Path(__file__).resolve().parents[1] / "kerniva.ps1"
        # Exercise one-, two-, three- and four-byte UTF-8, including a combining character.
        names = ["profile-" + "".join(pair) for pair in itertools.product("aé库🙂", ("字", "e\u0301"))]
        with tempfile.TemporaryDirectory() as work, socket.socket() as unused_port:
            unused_port.bind(("127.0.0.1", 0))
            port = str(unused_port.getsockname()[1])
            config = Path(work) / "workbench.json"
            commands = [f'/add "{name}" localhost' for name in names] + ["/profiles", "/exit"]
            env = os.environ.copy()
            env.pop("PYTHONIOENCODING", None)
            env["PYTHONUTF8"] = "0"
            result = subprocess.run(["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass",
                                     "-File", str(launcher), "shell", "--config", str(config), "--port", port],
                                    input=("\n".join(commands) + "\n").encode("utf-8"), capture_output=True,
                                    timeout=30, env=env)
            self.assertEqual(result.returncode, 0, result.stderr)
            output = result.stdout.decode("utf-8-sig")
            profiles = json.loads(config.read_bytes())["profiles"]
            for name in names:
                with self.subTest(name=name):
                    self.assertIn(name, [profile["name"] for profile in profiles])
                    self.assertIn(json.dumps(name, ensure_ascii=False), output)
