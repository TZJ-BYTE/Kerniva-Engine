"""Exercise the local Workbench API, interactive shell, and optional Chromium UI."""

import argparse
from contextlib import contextmanager, nullcontext
import json
import os
from pathlib import Path
import queue
import re
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4


WORKBENCH = Path(__file__).with_name("kerniva-workbench.py").resolve()
OPENING_LINE = re.compile(r"Open (http://127\.0\.0\.1:\d+)/")
READINESS_TIMEOUT = 75
STOP_TIMEOUT = 35

def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def wait_for(probe, description, seconds=15):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        result = probe()
        if result:
            return result
        time.sleep(0.1)
    raise RuntimeError(f"Timed out waiting for {description}")


def workbench(args, root, panel):
    command = [sys.executable, "-u", "-B", str(WORKBENCH), "--parent-stdin",
               "--config", str(root / "workbench.json"), "--port", "0"]
    if panel:
        command += ["--demo-url", panel]
    else:
        command.append("--with-demo")
        for option in ("bin_dir", "wsl_distro", "wsl_user"):
            if value := getattr(args, option):
                command.append(f"--{option.replace('_', '-')}={value}")
    return local_service(command, root)


def controller(args, root):
    if not args.attach:
        return nullcontext()
    binaries = Path(args.bin_dir) if args.bin_dir else WORKBENCH.parents[1] / "bin"
    command = [sys.executable, "-u", "-B", str(WORKBENCH.with_name("kerniva-replica-demo.py")),
               "--port", "0", "--server-bin", binaries / "kerniva-server",
               "--replica-bin", binaries / "kerniva-replica", "--library", binaries / "libkerniva_engine.so"]
    return local_service(command, root, panel=True)


@contextmanager
def local_service(command, root, panel=False):
    name = "Panel" if panel else "Workbench"
    env = {**os.environ, "PYTHONUTF8": "1", "TMPDIR": str(root)}
    lines = queue.Queue()

    def read_opening_line(pipe):
        try:
            for line in pipe:
                if match := OPENING_LINE.fullmatch(line.strip()):
                    lines.put(match.group(1))
                    return
        finally:
            lines.put(None)

    with (root / f"{name}.stderr").open("w+", encoding="utf-8") as stderr:
        with subprocess.Popen(command, env=env, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=stderr,
                              text=True, encoding="utf-8") as process:
            reader = threading.Thread(target=read_opening_line, args=(process.stdout,), daemon=True)
            reader.start()
            try:
                try:
                    origin = lines.get(timeout=READINESS_TIMEOUT)
                except queue.Empty:
                    raise RuntimeError(f"{name} startup timed out") from None
                require(origin, f"{name} failed to start (exit status {process.poll()})")
                yield origin
            finally:
                process.stdin.close()
                if panel and process.poll() is None:
                    process.terminate()
                try:
                    process.wait(timeout=STOP_TIMEOUT)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                    raise RuntimeError(f"{name} did not stop gracefully") from None
                finally:
                    reader.join(timeout=2)
                if process.returncode:
                    stderr.seek(0)
                    # The summary stays free of session and marker data.
                    hint = " A startup diagnostic was emitted." if stderr.read(1) else ""
                    raise RuntimeError(f"{name} exited with status {process.returncode}.{hint}")


class API:
    def __init__(self, origin):
        self.origin = origin
        self.opener = build_opener(ProxyHandler({}))

    def __call__(self, path, body=None, *, status=200):
        data = None if body is None else json.dumps(body).encode("utf-8")
        request = Request(f"{self.origin}/api/{path}", data=data,
                          headers={"Content-Type": "application/json", "Origin": self.origin})
        try:
            with self.opener.open(request, timeout=30) as response:
                code, payload = response.status, json.load(response)
        except HTTPError as error:
            with error:
                code, payload = error.code, json.load(error)
        require(code == status, f"Unexpected HTTP {code} for {path} (expected {status})")
        return payload

    def topology(self):
        return self("replication/status")


def shell(origin, *commands):
    launcher = ["cmd.exe", "/d", "/c", "kerniva.cmd"] if os.name == "nt" else ["bash", "kerniva"]
    result = subprocess.run(
        [*launcher, "shell", "--url", origin], cwd=WORKBENCH.parents[1],
        input="\n".join((*commands, "/exit", "")),
        capture_output=True, text=True, encoding="utf-8", timeout=60,
    )
    require(result.returncode == 0, f"Interactive shell exited with status {result.returncode}")
    require(not any(line.startswith("错误 ") for line in result.stdout.splitlines()),
            "Interactive shell reported a command error")
    return result.stdout


def reading(topology, node, db):
    return (topology[node] if node in ("primary", "source") else topology["replicas"][node])["dbs"][db]


def node_ports(topology):
    return [topology["primary"]["port"], topology["source"]["port"],
            *(node["port"] for node in topology["replicas"].values())]


def ports_closed(ports, args=None):
    if os.name == "nt" and args is not None:
        command = ["wsl.exe"]
        for option, value in (("--distribution", args.wsl_distro), ("--user", args.wsl_user)):
            if value:
                command += [option, value]
        probe = (
            "import socket, sys\n"
            "for port in map(int, sys.argv[1:]):\n"
            "    with socket.socket() as sock:\n"
            "        sock.settimeout(1)\n"
            "        if sock.connect_ex(('127.0.0.1', port)) == 0:\n"
            "            raise SystemExit(1)\n"
        )
        result = subprocess.run([*command, "--exec", "python3", "-c", probe, *map(str, ports)],
                                capture_output=True, timeout=25)
        return result.returncode == 0
    for port in ports:
        with socket.socket() as sock:
            sock.settimeout(1)
            if sock.connect_ex(("127.0.0.1", port)) == 0:
                return False
    return True


def browser_smoke(browser, origin, profile_id, marker, source):
    helper = WORKBENCH.with_name("test_workbench_browser.mjs")
    with tempfile.TemporaryDirectory(prefix="kerniva-browser-input-") as root:
        config = Path(root) / "test.json"
        config.write_text(json.dumps({"origin": origin, "profileId": profile_id, "marker": marker,
                                      "source": source}), encoding="utf-8")
        result = subprocess.run(
            ["node", str(helper), str(Path(browser).expanduser().resolve()), str(config)],
            stdin=subprocess.DEVNULL, capture_output=True, text=True, encoding="utf-8", timeout=120,
        )
    if result.returncode:
        # The browser helper reports failed stages without endpoints or values.
        raise RuntimeError(result.stderr.strip() or "Browser smoke check failed")
    return json.loads(result.stdout)


def exercise(origin, browser=None):
    api = API(origin)
    state = api("state")
    require(state["apiVersion"] == 2 and state["replicationAvailable"], "Managed API unavailable")
    def initially_caught_up():
        current = api.topology()
        return current if all(
            reading(current, name, db).get("caught_up")
            for name in ("a", "b") for db in ("0", "1")
        ) else None

    initial = wait_for(initially_caught_up, "initial replica synchronization")
    source = reading(initial, "source", "1")["source"]
    require(source and reading(initial, "source", "0")["source"] == source, "Expected a single log source")
    default_db0 = reading(initial, "primary", "0")
    profile_name = "工作台集成 DB1"
    profile = api("profile/save", {"profile": {
        "name": profile_name, "host": "127.0.0.1", "port": initial["primary"]["port"],
        "db": 1, "mode": "standalone", "timeout": 5,
    }})["profile"]
    token = api("connect", {"id": profile["id"], "password": ""})["session"]
    status = api("status", {"session": token})
    require(status["db"] == 1 and status["nodes"][0]["storageBackend"] == "go-log",
            "Connected status did not report the Go-log DB1 primary")

    first = f"integration-api-{uuid4().hex}"
    second = f"integration-cli-{uuid4().hex}"

    def caught_up(value):
        current = api.topology()
        require(reading(current, "source", "1")["source"] == source, "Log source changed")
        return current if all(
            reading(current, replica, "1")["caught_up"]
            and reading(current, replica, "1")["value"] == value
            and reading(current, replica, "1")["source"] == source
            for replica in ("a", "b")
        ) else None

    require(api("replication/marker", {"db": 1, "value": first})["ok"], "API marker rejected")
    wait_for(lambda: caught_up(first), "API marker on both replicas")
    output = shell(origin, "/profiles", f"/connect {profile_name}", "/status",
                   "/get demo:marker", "/replica status", "/replica activity", "/disconnect")
    require(profile_name in output and first in output.splitlines() and source in output
            and "go-log" in output, "Shell did not read the API profile, marker and topology")

    shell(origin, "/replica pause b", f"/replica mark 1 {second}", "/settings pageSize 7")

    def paused_and_advanced():
        current = api.topology()
        return (current["replicas"]["b"]["paused"] and not current["replicas"]["b"]["running"]
                and reading(current, "a", "1")["value"] == second)

    wait_for(paused_and_advanced, "CLI marker on A while B is paused")
    key = api("key", {"session": token, "key_b64": "ZGVtbzptYXJrZXI="})
    require(key["value"]["text"] == second, "API did not read the CLI marker")
    require(api("replication/replicas/b/resume", {})["ok"], "API did not resume B")
    wait_for(lambda: caught_up(second), "B catch-up after API resume")
    require(api("replication/replicas/a/pause", {})["ok"], "API did not pause A")
    output = shell(origin, "/replica resume a", "/replica activity", "/replica activity 2")
    require(first in output and second in output and source in output, "Shell history missing API or CLI writes")
    final = wait_for(lambda: caught_up(second), "A catch-up after CLI resume")
    require(reading(final, "primary", "0") == default_db0, "DB0 changed during DB1 operations")
    require(api("state")["settings"]["pageSize"] == 7, "API did not read CLI setting")
    require(api("settings", {"settings": {"previewBytes": 2048}})["settings"]["previewBytes"] == 2048,
            "API did not save setting")
    require('"previewBytes": 2048' in shell(origin, "/settings"), "Shell did not read API setting")
    require(api("disconnect", {"session": token})["ok"], "API did not disconnect")
    api("status", {"session": token}, status=401)
    api("replication/marker", {"db": 2, "value": second}, status=400)
    first_page, second_page = (api(f"replication/activity?page={page}") for page in (1, 2))
    history = first_page["items"] + second_page["items"]
    require(first_page["total"] == 6 and first_page["pages"] == 2
            and len(first_page["items"]) == 5 and len(second_page["items"]) == 1
            and len({item["id"] for item in history}) == 6 and all(item["source"] == source for item in history)
            and first in second_page["items"][0]["message"]
            and any(second in item["message"] for item in first_page["items"]),
            "Shared operation history was not paginated or source-scoped")
    records = api("replication/experiments")["records"]
    require(len(records) == 16 and len({record["series"] for record in records}) == 2
            and all(re.fullmatch(r"[0-9a-f]{64}", record["source_sha256"]) for record in records),
            "Incorrect experiment archive")

    if browser:
        browser_result = browser_smoke(browser, origin, profile["id"], second, source)
        require(api.topology()["replicas"]["b"]["paused"], "UI pause was not visible to the API")
        output = shell(origin, "/replica status", "/replica resume b", "/replica activity")
        require('"paused": true' in output and "恢复副本 B" in output and source in output,
                "CLI failed to observe and resume the UI pause")
        wait_for(lambda: caught_up(second), "B catch-up after browser smoke")
        browser_result["cliResume"] = True
    else:
        browser_result = {}
    return node_ports(final), {"databases": 2, "replicas": 2, "activityRecords": len(history),
                               "activityPages": first_page["pages"], "experimentRecords": len(records),
                               **browser_result}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bin-dir", help="Build directory (Linux path in WSL on Windows)")
    parser.add_argument("--wsl-distro", help="Optional WSL distribution (Windows)")
    parser.add_argument("--wsl-user", help="Optional WSL user (Windows)")
    parser.add_argument("--browser", help="Optional Chromium or Edge executable (requires Node.js 22+)")
    parser.add_argument("--attach", action="store_true", help="Exercise a separate temporary Linux demo panel")
    args = parser.parse_args()
    if args.attach and not sys.platform.startswith("linux"):
        parser.error("--attach creates a temporary panel on Linux")
    if os.name != "nt" and (args.wsl_distro or args.wsl_user):
        parser.error("WSL options apply on Windows")
    try:
        with tempfile.TemporaryDirectory(prefix="kerniva-workbench-test-") as tmp:
            root = Path(tmp)
            with controller(args, root) as panel:
                with workbench(args, root, panel) as origin:
                    ports, result = exercise(origin, args.browser)
                require(ports_closed([int(origin.rsplit(":", 1)[1])]), "Workbench HTTP listener remained open")
                if panel:
                    # Detaching must leave the existing services alive and usable.
                    require(node_ports(API(panel)("status")) == ports, "Attached topology changed on exit")
                    require(all(not ports_closed([port]) for port in ports), "Detached service stopped")
                    ports.append(int(panel.rsplit(":", 1)[1]))
                    result["attachmentPreserved"] = True
            wait_for(lambda: ports_closed(ports, args), "all replication listeners to close", seconds=12)
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError, KeyError) as error:
        reason = str(error) if isinstance(error, RuntimeError) else type(error).__name__
        print(json.dumps({"ok": False, "error": reason}, ensure_ascii=True))
        return 1
    print(json.dumps({"ok": True, **result, "cleanShutdown": True}, ensure_ascii=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
