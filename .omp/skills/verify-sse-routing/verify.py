#!/usr/bin/env python3
"""Check the TLA+ model and replay its counterexample on the Rust HTTP binary."""

import argparse
import contextlib
import http.client
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from uuid import UUID

SKILL = Path(__file__).resolve().parent
TLC = (
    "http:tla2tools[url=https://github.com/tlaplus/tlaplus/releases/download/"
    "v1.7.4/tla2tools.jar,checksum=sha256:"
    "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88]@1.7.4"
)
JAVA = "java@temurin-25.0.5.1+2.0.LTS"
INVARIANT = "LatestSseSenderRemainsRegistered"
CHECK_ERRORS = (OSError, ValueError, KeyError, RuntimeError, http.client.HTTPException,
                subprocess.SubprocessError)


def check_model(workspace):
    model = workspace / "model"
    model.mkdir()
    for name in ("SseRouting.tla", "SseRouting.cfg"):
        shutil.copyfile(SKILL / name, model / name)

    def locate(tool):
        command = ["mise", "where", tool]
        result = subprocess.run(command, cwd=model, text=True, capture_output=True, timeout=15)
        if result.returncode != 0:
            subprocess.run(["mise", "install", tool], cwd=model, check=True, timeout=300)
            return Path(subprocess.check_output(command, cwd=model, text=True, timeout=15).strip())
        return Path(result.stdout.strip())

    tlc, java = locate(TLC), locate(JAVA)
    result = subprocess.run(
        [java / "bin/java", "-Xmx256m", "-XX:+UseParallelGC", "-cp", tlc / "tla2tools.jar",
         "tlc2.TLC", "-workers", "1", "SseRouting.tla"],
        cwd=model, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        timeout=30,
    )
    print(result.stdout, end="", flush=True)
    if result.returncode == 0:
        return True
    if result.returncode == 12 and f"Invariant {INVARIANT} is violated" in result.stdout:
        return False
    raise RuntimeError(f"TLC did not finish checking the invariant (exit {result.returncode})")


def check_http(binary, workspace):
    if not binary.is_file() or not os.access(binary, os.X_OK):
        raise RuntimeError(f"not an executable: {binary}; use a current Rust agentx binary")
    runtime = workspace / "server"
    runtime.mkdir()
    (runtime / ".env").touch()
    with socket.socket() as reserve:
        reserve.bind(("127.0.0.1", 0))
        port = reserve.getsockname()[1]
    env = {
        "PATH": os.defpath, "HOME": str(runtime), "WORKSPACE_DIR": str(runtime),
        "STORAGE_BACKEND": "filesystem", "BIND_ADDR": f"127.0.0.1:{port}",
        "LITELLM_BASE_URL": f"http://127.0.0.1:{port}", "LITELLM_API_KEY": "witness-only",
        "MCP_CONFIG": str(runtime / "no-mcp.json"),
    }
    with (runtime / "server.log").open("w+") as log:
        server = subprocess.Popen([binary, "--serve"], cwd=runtime, env=env,
                                  stdout=log, stderr=subprocess.STDOUT)
        try:
            return replay(server, port)
        except CHECK_ERRORS:
            log.seek(0)
            print(log.read(), end="", file=sys.stderr)
            raise
        finally:
            if server.poll() is None:
                server.terminate()
                try:
                    server.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    server.kill()
                    server.wait()


def replay(server, port):
    def connect(stack):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
        stack.callback(conn.close)
        return conn

    def request(method, path, body=None):
        with contextlib.ExitStack() as stack:
            conn = connect(stack)
            headers = {} if body is None else {"Content-Type": "application/json"}
            conn.request(method, path, body, headers)
            response = conn.getresponse()
            return response.status, response.read()

    deadline = time.monotonic() + 3
    while True:
        if server.poll() is not None:
            raise RuntimeError(f"AgentX exited before startup (exit {server.returncode})")
        try:
            status, _ = request("GET", "/health")
        except ConnectionRefusedError:
            if time.monotonic() >= deadline:
                raise RuntimeError("AgentX did not start within 3 seconds") from None
            time.sleep(0.02)
            continue
        if status != 200:
            raise RuntimeError(f"unexpected health response: HTTP {status}")
        break

    status, body = request("POST", "/api/sessions", b"{}")
    if status != 201:
        raise RuntimeError(f"create session: expected HTTP 201, got {status}: {body!r}")
    session = "/api/sessions/" + str(UUID(json.loads(body)["id"]))

    with contextlib.ExitStack() as stack:
        def open_stream():
            conn = connect(stack)
            conn.request("GET", session + "/sse", headers={"Accept": "text/event-stream"})
            response = conn.getresponse()
            stack.callback(response.close)
            if response.status != 200 or not response.getheader("Content-Type", "").startswith("text/event-stream"):
                raise RuntimeError(f"expected SSE stream, got HTTP {response.status}")
            return response

        first = open_stream()
        print("HTTP 1: opened first SSE stream", flush=True)
        latest = open_stream()
        print("HTTP 2: opened replacement SSE stream for the same session", flush=True)
        # The task owns tx_events until after Agent::run returns and cleanup runs.
        # Wait for server-side EOF instead of guessing when cleanup has run.
        first.read()
        print("HTTP 3–4: first stream reached server-side EOF", flush=True)
        status, body = request("POST", session + "/message", b'{"text":"SSE routing witness"}')
        if status == 404 and json.loads(body).get("error", "").startswith("no active SSE session"):
            print(f"HTTP FAIL: valid POST to the replacement route returned 404: {body.decode()}")
            return False
        if status != 200 or json.loads(body) != {"ok": True}:
            raise RuntimeError(f"unexpected message response: HTTP {status}: {body!r}")
        for line in latest:
            if line.startswith(b"data:") and json.loads(line[5:]).get("type") == "thinking":
                print("HTTP PASS: valid POST returned 200 and the replacement agent emitted thinking")
                return True
        print("HTTP FAIL: POST returned 200 but the replacement stream closed before thinking")
        return False


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=SKILL.parents[2] / "target/debug/agentx")
    parser.add_argument("--http-only", action="store_true", help="replay on a scratch binary without rerunning TLC")
    args = parser.parse_args()
    try:
        with tempfile.TemporaryDirectory(prefix="agentx-sse-routing-") as root:
            workspace = Path(root)
            model_ok = args.http_only or check_model(workspace)
            http_ok = check_http(args.binary.resolve(), workspace)
        return 0 if model_ok and http_ok else 1
    except CHECK_ERRORS as exc:
        print(f"Verification could not run to completion: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
