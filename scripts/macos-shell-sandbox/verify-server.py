#!/usr/bin/env python3
"""Run a real Bamboo HTTP session against a deterministic loopback provider."""
import argparse
import http.server
import json
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path


def tool_call(name, args):
    return {"role": "assistant", "tool_calls": [{"index": 0, "id": "sandbox-fixture",
            "type": "function", "function": {"name": name, "arguments": json.dumps(args)}}]}


class Provider(http.server.BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b'{"object":"list","data":[{"id":"fixture","object":"model"}]}')

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        has_tool = any(row.get("role") == "tool" and row.get("tool_call_id") == "sandbox-fixture"
                       for row in body.get("messages", []))
        names = {tool.get("function", {}).get("name") for tool in body.get("tools", [])}
        if not has_tool and "exec_command" in names:
            cmd = """set -eu
test "$(/bin/cat input)" = project-input
printf from-shell > output
printf from-scratch > "$TMPDIR/check"
test "$(/bin/cat "$TMPDIR/check")" = from-scratch
test -z "${BAMBOO_TEST_HOST_ONLY_MARKER+x}"
if /bin/cat ../private >/dev/null 2>&1; then exit 41; fi
if (echo changed > ../private) 2>/dev/null; then exit 42; fi
printf project-boundary-verified
exit 7"""
            delta, reason = tool_call("exec_command", {"cmd": cmd}), "tool_calls"
        else:
            delta, reason = {"role": "assistant", "content": "Fixture finished."}, "stop"
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        chunk = {"id": "fixture", "object": "chat.completion.chunk",
                 "choices": [{"index": 0, "delta": delta, "finish_reason": reason}]}
        self.wfile.write(("data: " + json.dumps(chunk) + "\n\ndata: [DONE]\n\n").encode())


def run(binary, helper):
    with tempfile.TemporaryDirectory() as temp, http.server.ThreadingHTTPServer(("127.0.0.1", 0), Provider) as provider:
        threading.Thread(target=provider.serve_forever, daemon=True).start()
        root = Path(temp).resolve()
        project, data, home, static = (root / name for name in ("project", "data", "home", "static"))
        for directory in (project, data, home, static):
            directory.mkdir()
        # Exercise the HTTP API with an explicit static root. A fresh Host would
        # otherwise spend its readiness deadline extracting the embedded frontend.
        (static / "index.html").write_text("<!doctype html><title>Fixture</title>")
        (root / "private").write_text("host-only")
        (project / "input").write_text("project-input")
        config = {"provider": "openai", "features": {"provider_model_ref": True},
                  "providers": {"openai": {"api_key": "local-fixture", "model": "fixture",
                  "runtime_models": ["fixture"], "base_url": f"http://127.0.0.1:{provider.server_port}/v1"}},
                  "defaults": {"chat": {"provider": "openai", "model": "fixture"}}}
        (data / "config.json").write_text(json.dumps(config))
        with socket.socket() as reserved:
            reserved.bind(("127.0.0.1", 0))
            port = reserved.getsockname()[1]
        env = {"PATH": "/usr/bin:/bin:/usr/sbin:/sbin", "TMPDIR": str(root),
               "LANG": "C", "RUST_LOG": "warn", "NO_PROXY": "127.0.0.1,localhost",
               "HOME": str(home), "BAMBOO_JIANDU_DATA_DIR": str(root / "jiandu"),
               "BAMBOO_SHELL_SANDBOX": "project", "BAMBOO_SHELL_PROJECT_ROOT": str(project),
               "BAMBOO_SHELL_POLICY_HELPER": str(helper), "BAMBOO_TEST_HOST_ONLY_MARKER": "fixture"}
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        def api(path, body=None):
            request = urllib.request.Request(f"http://127.0.0.1:{port}/api/v1/{path}",
                      data=json.dumps(body).encode() if body is not None else None,
                      headers={"Content-Type": "application/json"})
            with opener.open(request, timeout=6) as response:
                return response.read() if path == "health" else json.load(response)

        foreign = root / "other-project"
        foreign.mkdir()
        (foreign / "input").write_text("project-input")
        with (root / "host.log").open("w") as log:
            host = subprocess.Popen([str(binary), "serve", "--bind", "127.0.0.1", "--port", str(port),
                                     "--data-dir", str(data), "--static-dir", str(static)],
                                    cwd=data, env=env, stdout=log, stderr=log)
            try:
                start = time.monotonic()
                while True:
                    try:
                        api("health")
                        break
                    except (urllib.error.URLError, OSError):
                        if host.poll() is not None or time.monotonic() - start > 30:
                            raise RuntimeError("Fixture Host did not become ready")
                        time.sleep(.1)
                receipts = {}
                for session, workspace in (("sandbox-allowed", project), ("sandbox-denied", foreign)):
                    api("chat", {"session_id": session, "message": "Run the local shell boundary fixture.",
                            "model_ref": {"provider": "openai", "model": "fixture"}, "provider": "openai",
                            "model": "fixture", "permission_mode": "bypass", "workspace_path": str(workspace)})
                    api("execute/" + session, {})
                    deadline = time.monotonic() + 60
                    while time.monotonic() < deadline:
                        messages = api("sessions/" + session + "/history")["messages"]
                        tool = next((m for m in messages if m.get("role") == "tool" and
                                     m.get("tool_call_id") == "sandbox-fixture"), None)
                        final = any(m.get("role") == "assistant" and m.get("content") == "Fixture finished."
                                    for m in messages)
                        if tool and final and not api("sessions/" + session)["session"]["is_running"]:
                            break
                        time.sleep(.12)
                    else:
                        raise RuntimeError(f"No completed fixture conversation for {session}")
                    if workspace == project:
                        try:
                            receipt = json.loads(tool["content"])
                        except json.JSONDecodeError as error:
                            raise AssertionError(f'Unexpected native tool response: {tool["content"][:1000]}') from error
                        assert receipt["exit_code"] == 7 and receipt["output"] == "project-boundary-verified", receipt
                        assert (project / "output").read_text() == "from-shell"
                        receipts[session] = receipt
                    else:
                        assert "outside the canonical BAMBOO_SHELL_PROJECT_ROOT grant" in tool["content"], tool
                        assert not (foreign / "output").exists()
                        receipts[session] = tool["content"]
                    assert (root / "private").read_text() == "host-only"
                print(json.dumps(receipts))
            except Exception:
                log.flush()
                print((root / "host.log").read_text(errors="replace")[-3500:])
                raise
            finally:
                host.terminate()
                try:
                    host.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    host.kill()
                    host.wait()
                provider.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bamboo", type=Path)
    parser.add_argument("policy_helper", type=Path)
    arguments = parser.parse_args()
    run(arguments.bamboo.resolve(strict=True), arguments.policy_helper.resolve(strict=True))
