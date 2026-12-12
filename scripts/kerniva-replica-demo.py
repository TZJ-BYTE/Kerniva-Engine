#!/usr/bin/env python3
"""Manage a small, real Go-log replication demo on Linux loopback."""

import argparse
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import select
import signal
import sys
import tempfile
from urllib.parse import urlsplit

from managed_replication import (DATABASES, LOOPBACK, MAX_MARKER_BYTES, PROBE_ERRORS,
                                 listener_inodes, managed_demo, owns_socket)


HERE = Path(__file__).resolve().parent
STATIC = {
    "/": ("replica-demo-ui/index.html", "text/html; charset=utf-8"),
    "/index.html": ("replica-demo-ui/index.html", "text/html; charset=utf-8"),
    "/app.js": ("replica-demo-ui/app.js", "text/javascript; charset=utf-8"),
    "/experiments.js": ("workbench-ui/experiments.js", "text/javascript; charset=utf-8"),
    "/styles.css": ("replica-demo-ui/styles.css", "text/css; charset=utf-8"),
}
REPLICA_ACTIONS = {f"/api/replicas/{name}/{action}": (name, action == "pause")
                   for name in ("a", "b") for action in ("pause", "resume")}


class PanelHandler(BaseHTTPRequestHandler):
    def setup(self):
        super().setup()
        self.connection.settimeout(4)

    def reply(self, status, content_type, data):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'")
        self.end_headers()
        self.wfile.write(data)

    def reply_json(self, status, data):
        self.reply(status, "application/json", json.dumps(data, ensure_ascii=True).encode())

    def valid_host(self):
        port = self.server.server_port
        host = self.headers.get("Host")
        return self.headers.get_all("Host") == [host] and host in (f"{LOOPBACK}:{port}", f"localhost:{port}")

    def do_GET(self):
        if not self.valid_host():
            self.reply_json(403, {"error": "Use the dashboard's loopback URL"})
            return
        if self.path == "/api/status":
            with self.server.demo.lock:
                state = self.server.demo.status()
            self.reply_json(200, state)
            return
        asset = STATIC.get(self.path)
        if asset is not None:
            name, content_type = asset
            try:
                data = (HERE / name).read_bytes()
                if name == "replica-demo-ui/index.html":
                    archive = (HERE / "workbench-ui/replication-experiments.json").read_bytes()
                    data = data.replace(b"<!-- replication-experiments.json -->", archive.replace(b"<", b"\\u003c"), 1)
            except FileNotFoundError:
                self.reply_json(404, {"error": "Dashboard asset is missing"})
                return
            self.reply(200, content_type, data)
            return
        self.reply_json(404, {"error": "Unknown route"})

    def do_POST(self):
        origin = f"http://{self.headers.get('Host')}"
        if (not self.valid_host() or self.headers.get("Origin", origin) != origin
                or self.headers.get("Sec-Fetch-Site", "same-origin") != "same-origin"):
            self.reply_json(403, {"error": "Cross-origin requests are denied"})
            return
        action = REPLICA_ACTIONS.get(self.path)
        if self.path != "/api/marker" and action is None:
            self.reply_json(404, {"error": "Unknown action"})
            return
        if self.headers.get_content_type() != "application/json":
            self.reply_json(415, {"error": "Expected application/json"})
            return

        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 1 <= length <= 4096 or self.headers.get("Transfer-Encoding"):
                raise ValueError("Invalid request size")
            request = json.loads(self.rfile.read(length))
            if not isinstance(request, dict):
                raise ValueError("Expected a JSON object")
            if action is None:
                db, value = request.get("db"), request.get("value")
                if (request.keys() != {"db", "value"} or type(db) is not int or db not in DATABASES
                        or not isinstance(value, str) or not 1 <= len(value.encode()) <= MAX_MARKER_BYTES):
                    raise ValueError(f"Expected DB0 or DB1 and a marker of 1-{MAX_MARKER_BYTES} UTF-8 bytes")
            elif request:
                raise ValueError("Expected an empty JSON object")
        except (OSError, ValueError) as error:
            self.reply_json(400, {"error": str(error)})
            return

        demo = self.server.demo
        result = {"ok": True}
        try:
            with demo.lock:
                if demo.closed:
                    raise RuntimeError("Demo is shutting down")
                if action is None:
                    demo.write_marker(db, value)
                    result.update({"db": db, "value": value})
                else:
                    demo.set_paused(*action)
        except PROBE_ERRORS as error:
            self.reply_json(503, {"error": str(error)})
            return
        self.reply_json(200, result)

    def log_message(self, *_args):
        pass


def is_demo_process(proc):
    if proc.stat().st_uid != os.geteuid() or not (proc / "exe").samefile(sys.executable):
        return False
    argv = (proc / "cmdline").read_bytes().rstrip(b"\0").split(b"\0")
    script_index = 1
    while script_index < len(argv) and argv[script_index] in (b"-u", b"-B"):
        script_index += 1
    if script_index < len(argv) and argv[script_index] == b"--":
        script_index += 1
    if script_index >= len(argv):
        return False
    script = Path(os.fsdecode(argv[script_index]))
    if not script.is_absolute():
        script = (proc / "cwd") / script
    return script.resolve() == Path(__file__).resolve()


def stop_panel(port):
    if not hasattr(os, "pidfd_open") or not hasattr(signal, "pidfd_send_signal"):
        raise RuntimeError("Stopping by port requires Linux pidfd support and Python 3.9 or newer")
    inodes = listener_inodes(port)
    matches = []
    with ExitStack() as targets:
        if inodes:
            for proc in Path("/proc").iterdir():
                if not proc.name.isdecimal():
                    continue
                with ExitStack() as candidate:
                    try:
                        if proc.stat().st_uid != os.geteuid():
                            continue
                        pidfd = os.pidfd_open(int(proc.name))
                        candidate.callback(os.close, pidfd)
                        if not owns_socket(proc, inodes) or not is_demo_process(proc):
                            continue
                    except (FileNotFoundError, PermissionError, ProcessLookupError):
                        continue
                    targets.enter_context(candidate.pop_all())
                    matches.append(pidfd)

        if len(matches) != 1:
            raise RuntimeError(f"No unique demo panel from this checkout is listening on {LOOPBACK}:{port}")
        pidfd, = matches
        signal.pidfd_send_signal(pidfd, signal.SIGTERM)
        exited = select.poll()
        exited.register(pidfd, select.POLLIN)
        if not exited.poll(40000):
            raise RuntimeError(f"Demo panel on {LOOPBACK}:{port} did not exit after SIGTERM")
    print(f"Stopped demo panel on {LOOPBACK}:{port}")


def stop_on_term(_signal, _frame):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    binaries = HERE.parent / "bin"
    parser.add_argument("--server-bin", type=Path, default=binaries / "kerniva-server")
    parser.add_argument("--replica-bin", type=Path, default=binaries / "kerniva-replica")
    parser.add_argument("--library", type=Path, default=binaries / "libkerniva_engine.so")
    parser.add_argument("--port", type=int, default=0, help="loopback dashboard port, 0 selects a free port")
    parser.add_argument("--workbench-url", default="http://127.0.0.1:18782/",
                        help="URL of the separate database client offered in the sidebar")
    parser.add_argument("--stop", action="store_true", help="stop the demo panel from this checkout on --port")
    args = parser.parse_args()
    client_url = urlsplit(args.workbench_url)
    if client_url.scheme not in ("http", "https") or not client_url.hostname or client_url.username or client_url.password:
        parser.error("--workbench-url requires an HTTP(S) address without credentials")
    if not sys.platform.startswith("linux"):
        parser.error("Run the demo inside Linux or WSL")
    if not 0 <= args.port <= 65535:
        parser.error("--port must be between 0 and 65535")
    if args.stop:
        if args.port == 0:
            parser.error("--stop requires the running panel's nonzero --port")
        stop_panel(args.port)
        return
    for name in ("server_bin", "replica_bin", "library"):
        path = getattr(args, name).resolve()
        if not path.is_file() or (name != "library" and not os.access(path, os.X_OK)):
            parser.error(f"Missing Linux build artifact: {path}")
        setattr(args, name, path)

    signal.signal(signal.SIGTERM, stop_on_term)
    with ThreadingHTTPServer((LOOPBACK, args.port), PanelHandler) as http:
        root = Path(tempfile.mkdtemp(prefix="kerniva-replica-demo-"))
        print(f"Demo data and logs: {root}", flush=True)
        try:
            with managed_demo(root, args.server_bin, args.replica_bin, args.library, args.workbench_url) as demo:
                http.demo = demo
                print(f"Open http://{LOOPBACK}:{http.server_port}/", flush=True)
                http.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    try:
        main()
    except PROBE_ERRORS as error:
        raise SystemExit(f"Kerniva demo: {error}")
