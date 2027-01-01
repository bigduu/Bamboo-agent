#!/usr/bin/env python3
"""Qualify the two published macOS arm64 writers on disposable profiles (#3070).

Run published.py DIR where DIR/release42 and DIR/release45 each contain
bamboo-executables-provenance-v3.json and the executable bamboo-aarch64-apple-darwin
from the corresponding v2026.11.N release. No download or existing profile input.
The lease and preflight belong to this test alone.
"""

import argparse
import base64
import contextlib
import fcntl
import hashlib
import http.server
import json
import platform
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from unittest.mock import patch

from reproduce import BACKUP, FLOOR, FORENSIC, ID, PRIMARY, migration_files


class Refused(ValueError):
    """The requested input does not match this release or fixture."""


BIN = "bamboo-aarch64-apple-darwin"
RELEASE = {
    42: (
        "fde9fed7e7c3dbc9eb48a40ffce56c06df52f47f",
        "834cb55aeab3f68d7189743ce5d1813f27956c30c0c866688c678c955af8616a",
    ),
    45: (
        "bce07558dedd904cf5c4ba5e881d51d393e5af05",
        "a0e716d59403c39231d2ef8904f1c863825eeecd4c5d8c445c7dc967e2e4416f",
    ),
}


def artifact(root, v, path=None):
    src, digest = RELEASE[v]
    d = root / f"release{v}"
    receipt = json.loads((d / "bamboo-executables-provenance-v3.json").read_bytes())
    raw = base64.b64decode(receipt["manifestBytesBase64"])
    assert hashlib.sha256(raw).hexdigest() == digest == receipt["manifestSha256"]
    manifest = json.loads(raw)
    assert manifest["sourceRevision"] == src == receipt["sourceRevision"]
    assert manifest["version"] == f"2026.11.{v}" == receipt["version"]
    (item,) = [
        a for a in manifest["artifacts"] if a["target"] == "aarch64-apple-darwin"
    ]
    assert (
        item["assetName"] == BIN
        and item["format"] == "raw"
        and item["embeddedFrontend"]
    )
    p = path or d / BIN
    with p.open("rb") as fd:
        executable = hashlib.sha256()
        for block in iter(lambda: fd.read(1048576), b""):
            executable.update(block)
    if (
        item["sha256"] != executable.hexdigest()
        or p.stat().st_size != item["sizeBytes"]
    ):
        raise Refused("wrong release")
    return p


def check_projects(data):
    # Only the schema-3 states produced in this matrix and the completed
    # #1972 fixture are eligible. Never infer compatibility for live profiles.
    for project in (data / "projects").glob("*"):
        if not project.is_dir():
            continue
        primary = json.loads((project / PRIMARY).read_bytes())
        revision = primary["revision"]
        if (
            primary["id"] != project.name
            or primary["schema_version"] != 3
            or revision not in (1, 2)
            or int((project / FLOOR).read_text()) != revision
        ):
            raise Refused("unrecognized migration")
        if (project / FORENSIC).exists():
            complete = migration_files("published")
            if any(
                (project / name).read_bytes() != content.encode()
                for name, content in complete.items()
            ):
                raise Refused("unrecognized migration")
            continue
        backup = project / BACKUP
        if backup.exists() != (revision == 2):
            raise Refused("unexpected backup")
        if backup.exists():
            previous = json.loads(backup.read_bytes())
            if (
                previous["schema_version"] != 3
                or previous["id"] != project.name
                or previous["revision"] != 1
            ):
                raise Refused("unrecognized backup")


@contextlib.contextmanager
def lease(d):
    with (d / "writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def port_closed(port):
    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) != 0


def call(url, method="GET", data=None, headers=None):
    req = urllib.request.Request(
        url,
        method=method,
        data=None if data is None else json.dumps(data).encode(),
        headers={"Content-Type": "application/json", **(headers or {})},
    )
    with urllib.request.urlopen(req, timeout=8) as resp:
        b = resp.read()
        return json.loads(b) if b else None


class ChatFixture(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        self.rfile.read(int(self.headers["Content-Length"]))
        self.server.paths.append(self.path)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()

        def send(obj):
            self.wfile.write(("data: " + json.dumps(obj) + "\n\n").encode())

        for delta, reason in [
            ({"role": "assistant", "content": "saved marker lilac"}, None),
            ({}, "stop"),
        ]:
            send(
                {
                    "id": "chatcmpl-1",
                    "object": "chat.completion.chunk",
                    "model": "fixture-model",
                    "created": 1,
                    "choices": [{"index": 0, "delta": delta, "finish_reason": reason}],
                }
            )
        self.wfile.write(b"data: [DONE]\n\n")


@contextlib.contextmanager
def local_model():
    m = http.server.ThreadingHTTPServer(("127.0.0.1", 0), ChatFixture)
    m.paths = []
    threading.Thread(target=m.serve_forever, daemon=True).start()
    try:
        yield m
    finally:
        m.shutdown()
        m.server_close()


@contextlib.contextmanager
def host(root, v, d, m, path=None):
    with lease(d):
        p = artifact(root, v, path)
        check_projects(d / "data")
        with serve(p, v, d, m) as api:
            try:
                with lease(d):
                    raise AssertionError("second writer acquired the profile")
            except BlockingIOError:
                pass
            yield api
    with lease(d):
        print(f"2026.11.{v} exited cleanly, port and test lease released", flush=True)


@contextlib.contextmanager
def serve(p, v, d, m):
    data = d / "data"
    home = d / "home"
    for x in [data, home, d / "workspace", d / "tmp"]:
        x.mkdir(exist_ok=True)
    u = f"http://127.0.0.1:{m.server_port}/v1"
    cfg = data / "config.json"
    if not cfg.exists():
        cfg.write_text(
            json.dumps(
                {
                    "provider": "openai",
                    "providers": {
                        "openai": {
                            "base_url": u,
                            "api_key": "local-fixture",
                            "model": "fixture-model",
                        }
                    },
                    "memory": {"auto_dream_enabled": False},
                }
            )
        )
    port = free_port()
    base = f"http://127.0.0.1:{port}"
    env = {
        "HOME": str(home),
        "USERPROFILE": str(home),
        "TMPDIR": str(d / "tmp"),
        "PATH": "/usr/bin:/bin",
        "BAMBOO_DATA_DIR": str(data),
        "BAMBOO_JIANDU_DATA_DIR": str(home / "jiandu"),
        "BAMBOO_PLUGIN_OFFLINE": "1",
        "npm_config_offline": "true",
        "BAMBOO_OPENAI_BASE_URL": u,
        "BAMBOO_OPENAI_API_KEY": "local-fixture",
        "BAMBOO_OPENAI_MODEL": "fixture-model",
        "RUST_LOG": "warn",
    }
    with tempfile.TemporaryFile() as log:
        proc = subprocess.Popen(
            [
                p,
                "serve",
                "--data-dir",
                data,
                "--bind",
                "127.0.0.1",
                "--port",
                str(port),
            ],
            cwd=d,
            env=env,
            stdout=log,
            stderr=log,
        )
        try:
            for _ in range(260):
                if proc.poll() is not None:
                    raise RuntimeError("server stopped")
                try:
                    health = call(base + "/healthz")
                    break
                except (urllib.error.URLError, TimeoutError):
                    time.sleep(0.1)
            else:
                raise RuntimeError("start timeout")
            assert health["version"] == f"2026.11.{v}"
            yield lambda path, *args, **kw: call(base + "/api/v1/" + path, *args, **kw)
        finally:
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT)
            try:
                code = proc.wait(45)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
                raise
            assert code == 0 and port_closed(port)


def seed(api, d):
    api(
        "bamboo/config",
        "POST",
        {"memory": {"auto_dream_enabled": False, "auto_dream_interval_secs": 5400}},
    )
    p = api(
        "projects",
        "POST",
        {"name": "release probe", "project_path": str(d / "workspace")},
    )
    s = api(
        "sessions",
        "POST",
        {
            "title": "fixture",
            "title_generated": True,
            "project_id": p["id"],
            "model": "fixture-model",
        },
    )["session"]
    sid = s["id"]
    chat = api(
        "chat",
        "POST",
        {"session_id": sid, "message": "say the marker", "model": "fixture-model"},
    )
    assert chat["session_id"] == sid
    result = api(f"execute/{sid}", "POST", {"model": "fixture-model"})
    assert result["status"] == "started"
    for _ in range(200):
        if not api("runs/active")["sessions"]:
            history = api(f"history/{sid}")
            if len(history["messages"]) == 3:
                break
        time.sleep(0.1)
    else:
        raise AssertionError("fixture did not finish")
    messages = history["messages"]
    assert [a["role"] for a in messages] == ["system", "user", "assistant"]
    assert messages[1]["content"] == "say the marker"
    assert messages[2]["content"] == "saved marker lilac"
    assert len({a["id"] for a in messages if a["id"]}) == 3
    return p["id"], sid, messages


def verify(api, d, pid, sid, messages, edited):
    assert not api("runs/active")["sessions"]
    p = api(f"projects/{pid}")
    assert p["id"] == pid and p["name"] == "release probe"
    assert p["project_path"] == str(d / "workspace")
    assert p["revision"] == (2 if edited else 1)
    assert p.get("description") == ("old writer" if edited else None)
    s = api(f"sessions/{sid}")["session"]
    assert s["id"] == sid and s["project_id"] == pid
    assert s["title"] == ("old title" if edited else "fixture")
    h = api(f"history/{sid}")
    assert h["session_id"] == sid and h["messages"] == messages
    assert api("bamboo/config")["memory"]["auto_dream_interval_secs"] == (
        7200 if edited else 5400
    )


def roundtrip(root, versions):
    print("Sequence", versions, flush=True)
    with tempfile.TemporaryDirectory() as tmp, local_model() as m:
        d = Path(tmp).resolve()
        edited = False
        for index, v in enumerate(versions):
            with host(root, v, d, m) as api:
                if index == 0:
                    record = seed(api, d)
                verify(api, d, *record, edited)
                if index > 0 and v == 42:
                    pid, sid, _ = record
                    api(
                        f"projects/{pid}",
                        "PATCH",
                        {"description": "old writer"},
                        {"If-Match": '"1"'},
                    )
                    api(f"sessions/{sid}", "PATCH", {"title": "old title"})
                    api(
                        "bamboo/config",
                        "POST",
                        {
                            "memory": {
                                "auto_dream_enabled": False,
                                "auto_dream_interval_secs": 7200,
                            }
                        },
                    )
                    edited = True
                    verify(api, d, *record, edited)
        assert edited and m.paths == ["/v1/chat/completions"]


def boundary(root):
    for stage in (
        "after_backup",
        "after_floor",
        "unknown",
        "wrong_binary",
        "published",
    ):
        with tempfile.TemporaryDirectory() as tmp, local_model() as m:
            d = Path(tmp).resolve()
            data = d / "data"
            project = data / "projects" / ID
            files = migration_files(
                stage if stage in ("after_backup", "after_floor") else "published"
            )
            if stage == "unknown":
                files[PRIMARY] = json.dumps(
                    dict(json.loads(files[PRIMARY]), schema_version=99)
                )
            for name, value in files.items():
                f = project / name
                f.parent.mkdir(parents=True, exist_ok=True)
                f.write_text(value)
            if stage == "published":
                with host(root, 42, d, m) as api:
                    p = api(f"projects/{ID}")
                    assert (
                        p["id"] == ID
                        and p["sidebar"] == json.loads(files[PRIMARY])["sidebar"]
                    )
            else:
                wrong = artifact(root, 45) if stage == "wrong_binary" else None
                with patch.object(
                    subprocess, "Popen", side_effect=AssertionError("unexpected writer")
                ) as start:
                    try:
                        with host(root, 42, d, m, wrong):
                            raise AssertionError("unexpected admission")
                    except Refused as e:
                        assert str(e) == (
                            "wrong release" if wrong else "unrecognized migration"
                        )
                    start.assert_not_called()
            for name, value in files.items():
                assert (project / name).read_bytes() == value.encode(), (stage, name)
            print(
                stage,
                "read" if stage == "published" else "refused before launch",
                "files unchanged",
                flush=True,
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifacts", type=Path)
    root = parser.parse_args().artifacts.resolve()
    if not __debug__ or platform.system() != "Darwin" or platform.machine() != "arm64":
        parser.error("requires macOS arm64 and Python assertions")
    for v in RELEASE:
        artifact(root, v)
    boundary(root)
    roundtrip(root, (42, 45, 42, 45))
    roundtrip(root, (45, 42, 45))


if __name__ == "__main__":
    main()
