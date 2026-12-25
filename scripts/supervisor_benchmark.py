#!/usr/bin/env python3
"""Disposable two-project native Work benchmark."""

import argparse
import hashlib
import json
import os
import re
import secrets
import socket
import subprocess
import tempfile
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


class Direct(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def http(url, body=None, headers=None):
    client = build_opener(ProxyHandler({}), Direct())
    req = Request(
        url,
        None if body is None else json.dumps(body).encode(),
        {"Content-Type": "application/json", **(headers or {})},
    )
    with client.open(req, timeout=90) as response:
        return json.load(response)


@contextmanager
def host(binary, root, gate):
    provider = f"http://127.0.0.1:{gate.server_port}/v1"
    data = root / "data"
    data.mkdir(exist_ok=True)
    model = "synthetic"
    config = {
        "provider": "openai",
        "features": {"ticket_mutation": True, "ticket_dispatch": True},
        "providers": {
            "openai": {
                "base_url": provider,
                "api_key": gate.token,
                "model": model,
                "runtime_models": [model],
            }
        },
        "defaults": {"chat": {"provider": "openai", "model": model}},
        "memory": {"auto_dream_enabled": False},
        "run_budget": {"max_rounds": 5},
        "subagents": {"max_concurrent": 1},
    }
    (data / "config.json").write_text(json.dumps(config))
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = {
        "HOME": str(root),
        "PATH": os.defpath,
        "BAMBOO_DATA_DIR": str(data),
        "BAMBOO_PLUGIN_OFFLINE": "1",
        "BAMBOO_JIANDU_DATA_DIR": str(root / "memory"),
        "GIT_CONFIG_NOSYSTEM": "1",
    }
    cmd = [
        binary,
        "serve",
        "-p",
        str(port),
        "-b",
        "127.0.0.1",
        "-d",
        str(data),
        "-w",
        "2",
        "--log-level",
        "warn",
    ]

    def api(path, body=None):
        return http(f"http://127.0.0.1:{port}/api/v1/" + path, body)

    process = subprocess.Popen(
        cmd, cwd=root, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    )
    try:
        for _ in range(600):
            if process.poll() is not None:
                raise RuntimeError("Host exited during startup")
            try:
                scope = api("tickets/scope")
                require(
                    scope["binding"]["supervisor_session_id"]
                    == "bamboo-default-supervisor"
                    and scope["mutation_enabled"]
                    and scope["dispatch_enabled"],
                    "scope_not_ready",
                )
                break
            except HTTPError:
                raise
            except URLError:
                time.sleep(0.1)
        else:
            raise RuntimeError("Host did not start")
        yield api
    finally:
        process.terminate()
        try:
            process.wait(4)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def workspace(root, label, content):
    repo = root / f"repo-{label}"
    repo.mkdir()

    def git(*args):
        return subprocess.check_output(
            ["git", "-c", "core.hooksPath=/dev/null", *args],
            cwd=repo,
            env={"HOME": str(root), "PATH": os.defpath, "GIT_CONFIG_NOSYSTEM": "1"},
            text=True,
        ).strip()

    git("init", "-b", "fixture")
    (repo / "fixture.txt").write_text(content)
    git("add", "fixture.txt")
    git(
        "-c",
        "user.name=Fixture",
        "-c",
        "user.email=fixture@example.invalid",
        "commit",
        "-m",
        "fixture",
    )
    base = git("rev-parse", "HEAD")
    tree = str(root / f"worker-{label}")
    git("worktree", "add", "-q", "-b", "worker", tree, base)
    return {
        "repo": str(repo),
        "base_commit": base,
        "branch": "worker",
        "worktree": tree,
        "write_roots": [tree],
        "claims": ["worktree:" + tree],
    }


def command(api, name, *operations):
    scope = api("tickets/scope")
    snapshot = scope["overview"]["snapshot"]
    return {
        "binding": scope["binding"],
        "operation_id": name,
        "expected_seq": snapshot["seq"],
        "expected_epoch": snapshot["authority_epoch"],
        "operations": list(operations),
    }


def prepare(api, label, w, depends, project=None):
    p = project or api("projects", {"name": label, "project_path": w["repo"]})
    contract = {
        "title": f"Reconcile {label}",
        "objective": "Read fixture.txt. " + TASK[label] + " Reply RESULT=<integer>.",
        "constraints": ["Stay within your assigned worktree and never self-accept."],
        "acceptance": ["Owner must verify the exact stopped submission."],
        "user_acceptance_required": True,
        "allowed_tools": ["Task", "Read"],
    }
    create = command(
        api,
        "create-" + label,
        {
            "op": "create",
            "temp_id": "work",
            "kind": "work",
            "parent": None,
            "contract": contract,
            "depends_on": depends,
        },
        {"op": "associate_project", "ticket_id": "work", "project_id": p["id"]},
    )
    work = api("tickets/update", create)["ids"]["work"]
    context = {
        "project_id": p["id"],
        "project_revision": p["revision"],
        "resource_revision": p["resource_revision"],
        "workspace_binding": {"path": w["repo"]},
        "contract_revision": 1,
        "contract": contract,
        "sources": {},
    }
    api(
        "tickets/update",
        command(
            api,
            "ready-" + label,
            {"op": "set_project_context", "work_id": work, "context": context},
            {"op": "ready", "work_id": work},
        ),
    )
    return work, p


def inspect(api, work):
    return api(
        "tickets/inspect",
        {
            "ids": [work],
            "depth": 0,
            "budget_bytes": 64000,
            "sections": ["controls", "assignments", "submissions"],
        },
    )


def require(condition, code):
    if not condition:
        raise RuntimeError(code)


def score(view, assignment, answer):
    """Only saved, stopped handoffs bound to this assignment are reviewable."""
    ticket = view["ticket"]
    sub_id = ticket["current_submission"]
    submissions = [s for s in view["submissions"] if s["id"] == sub_id]
    require(sub_id and len(submissions) == 1, "submission_missing")
    sub = submissions[0]
    require(
        sub["work_id"] == ticket["id"]
        and not sub["stale"]
        and sub["contract_revision"] == ticket["contract_revision"],
        "stale_submission",
    )
    control = view["controls"]
    require(
        control["process_stopped"] is True
        and control["submission_id"] == sub_id
        and control["assignment_id"] == sub["assignment_id"] == assignment,
        "submission_mismatch",
    )
    expected = hashlib.sha256(answer.encode()).hexdigest()
    return sub_id, len(sub["artifacts"]) == 1 and sub["artifacts"][0][
        "sha256"
    ] == expected


class Decisions:
    def __init__(self, url, model):
        if url is not None:
            require(
                re.fullmatch(r"http://127\.0\.0\.1:[0-9]{1,5}/v1", url)
                and model
                and "deepseek" in model.lower(),
                "explicit_loopback_deepseek_required",
            )
        self.url = url
        self.model = model
        self.calls = []

    def ask(self, role, prompt, scripted):
        if not self.url:
            return scripted
        require(len(self.calls) < 7, "request_cap")
        self.calls.append({"role": role})
        response = http(
            self.url + "/chat/completions",
            {
                "model": self.model,
                "stream": False,
                "max_tokens": 768,
                "messages": [{"role": "user", "content": prompt}],
            },
            {
                "Authorization": "Bearer "
                + os.getenv("BAMBOO_BENCH_API_KEY", "synthetic")
            },
        )
        require(response["model"] == self.model, "model_mismatch")
        usage = response["usage"]
        p, c, t = [
            usage[k] for k in ("prompt_tokens", "completion_tokens", "total_tokens")
        ]
        require(
            all(type(n) is int and n >= 0 for n in (p, c, t))
            and p + c == t
            and p
            and c,
            "usage_invalid",
        )
        self.calls[-1].update(
            served_model=response["model"],
            prompt_tokens=p,
            completion_tokens=c,
            total_tokens=t,
        )
        choice = response["choices"][0]
        require(choice["finish_reason"] == "stop", "incomplete_response")
        return choice["message"]["content"].strip()

    def schedule(self, board, expected):
        prompt = (
            "You supervise two projects. Choose exactly one action A1, A2, B1 or WAIT. "
            "Dispatch only ready work with every dependency accepted. Prioritize A1, "
            "then A2, then B1. Retry rejected ready work. Never repeat an accepted item. "
            "Output only the action. Board: " + json.dumps(board)
        )
        choice = self.ask("supervisor", prompt, expected)
        require(choice == expected, "incorrect_dispatch_decision")


TASK = {
    "A1": "Sum all paid amounts, ignoring pending amounts.",
    "A2": "Find the highest single paid amount, ignoring pending amounts.",
    "B1": "Sum all paid amounts, ignoring refunded amounts.",
}
ROWS = {"A": "paid=13 paid=12 pending=91", "B": "paid=37 refunded=3 paid=4"}
GOLD = {"A1": "RESULT=25", "A2": "RESULT=13", "B1": "RESULT=41"}


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(b'{"data":[{"id":"synthetic"}]}')

    def response(self, req):
        gate = self.server
        label = gate.label
        tools = [m for m in req["messages"] if m["role"] == "tool"]
        require(
            any("Reconcile " + label in str(m.get("content")) for m in req["messages"]),
            "assignment_mismatch",
        )
        if not tools:
            require(gate.phase == 0, "unexpected_worker_request")
            gate.phase = 1
            return {
                "tool_calls": [
                    {
                        "index": 0,
                        "id": "read_fixture",
                        "type": "function",
                        "function": {
                            "name": "Read",
                            "arguments": json.dumps({"file_path": gate.file}),
                        },
                    }
                ]
            }, "tool_calls"
        require(gate.phase == 1 and len(tools) == 1, "unexpected_read_count")
        prior = req["messages"][: req["messages"].index(tools[0])]
        reads = [
            call
            for m in prior
            if m["role"] == "assistant"
            for call in (m.get("tool_calls") or [])
        ]
        require(
            len(reads) == 1
            and reads[0].get("id") == tools[0].get("tool_call_id") == "read_fixture"
            and reads[0]["function"]["name"] == "Read"
            and json.loads(reads[0]["function"]["arguments"])
            == {"file_path": gate.file},
            "unmatched_read",
        )
        gate.phase = 2
        observed = json.loads(tools[0]["content"])
        rows = ROWS[label[0]]
        require(
            observed["content"] == rows
            and observed["sha256"] == hashlib.sha256(rows.encode()).hexdigest(),
            "fixture_mismatch",
        )
        prompt = f"{TASK[label]} Ledger: {rows}. Output only RESULT=<integer>."
        value = (
            "RESULT=0" if gate.fault else gate.model.ask("worker", prompt, GOLD[label])
        )
        require(re.fullmatch(r"RESULT=[0-9]{1,9}", value), "worker_format")
        return {"content": value}, "stop"

    def do_POST(self):
        if (
            self.path != "/v1/chat/completions"
            or self.headers.get("Authorization") != "Bearer " + self.server.token
        ):
            return self.send_error(403)
        try:
            req = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            delta, reason = self.response(req)
        except (
            OSError,
            RuntimeError,
            LookupError,
            ValueError,
            TypeError,
            AttributeError,
            StopIteration,
        ) as error:
            self.server.error = error
            return self.send_error(400)
        data = {
            "id": "chatcmpl-fixture",
            "object": "chat.completion.chunk",
            "created": int(time.time()),
            "model": req["model"],
            "choices": [
                {
                    "index": 0,
                    "delta": dict(role="assistant", **delta),
                    "finish_reason": reason,
                }
            ],
        }
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.wfile.write(f"data: {json.dumps(data)}\n\ndata: [DONE]\n\n".encode())


def dispatch(api, work, w, name):
    return command(
        api,
        name,
        {"op": "start", "work_id": work, "temp_id": "assignment", "workspace": w},
    )


def view(api, work):
    page = inspect(api, work)
    require(
        not page["truncated"] and page["coverage"] == "authoritative_scope",
        "incomplete_inspect",
    )
    return page["data"][0]


def attempt(api, gate, works, spaces, label, report, fault=False):
    states = {name: view(api, work)["ticket"] for name, work in works.items()}
    require(states["A2"]["depends_on"] == [works["A1"]], "dependency_missing")
    board = {
        name: {
            "state": t["state"],
            "attempts": t["generation"],
            "requires": ["A1"] if name == "A2" else [],
        }
        for name, t in states.items()
    }
    require(states[label]["state"] == "ready", "work_not_ready")
    gate.model.schedule(board, label)
    w = spaces[label[0]]
    gate.file = w["worktree"] + "/fixture.txt"
    gate.label, gate.fault, gate.phase = label, fault, 0
    work = works[label]
    index = str(len(report["attempts"]))
    cmd = dispatch(api, work, w, "start-" + index)
    response = api("tickets/dispatch", cmd)
    receipt = response["receipt"]
    assignment = receipt["ids"]["assignment"]
    require(
        not response["errors"] and api("tickets/dispatch", cmd)["receipt"] == receipt,
        "replay_failed",
    )
    deadline = time.monotonic() + 150
    while time.monotonic() < deadline:
        if gate.error:
            raise gate.error
        data = view(api, work)
        if data["ticket"]["current_submission"] and data["controls"]["process_stopped"]:
            break
        time.sleep(0.3)
    else:
        raise RuntimeError("worker_timeout")
    require(gate.phase == 2, "read_not_observed")
    sub_id, correct = score(data, assignment, GOLD[label])
    attempt = next(a for a in data["assignments"] if a["id"] == assignment)
    require(
        attempt["workspace"] == w and attempt["process_stopped"], "workspace_mismatch"
    )
    if label == "A2":
        (dep,) = attempt["dependency_inputs"]
        require(
            dep["submission_id"] == states["A1"]["accepted_submission"]
            and dep["artifact_hashes"]
            == [hashlib.sha256(GOLD["A1"].encode()).hexdigest()],
            "incorrect_dependency_input",
        )
    action = {"work_id": work, "submission_id": sub_id}
    if correct:
        action.update(
            op="accept",
            evidence=["Verified stopped assignment, Read content and artifact SHA-256"],
        )
    else:
        action.update(
            op="reject", reason="Incorrect value. Recompute from paid rows only."
        )
    decision = api("tickets/update", command(api, "review-" + index, action))
    require(decision["principal"] == "user:host-owner", "owner_required")
    current = view(api, work)["ticket"]
    require(
        current["state"] == ("accepted" if correct else "ready")
        and (not correct or current["accepted_submission"] == sub_id),
        "review_not_persisted",
    )
    sub = next(s for s in data["submissions"] if s["id"] == sub_id)
    report["attempts"].append(
        {
            "work": label,
            "assignment_id": assignment,
            "submission_id": sub_id,
            "sha256": [item["sha256"] for item in sub["artifacts"]],
            "worker_session": attempt["runtime"]["session_id"],
            "decision": action["op"],
            "injected_fault": fault,
        }
    )
    require(correct != fault, "unexpected_worker_score")
    return cmd, receipt


def run(binary, root, gate, report):
    spaces = {k: workspace(root, k, rows) for k, rows in ROWS.items()}
    with host(binary, root, gate) as api:
        a, p = prepare(api, "A1", spaces["A"], [])
        a2, _ = prepare(api, "A2", spaces["A"], [a], p)
        b, q = prepare(api, "B1", spaces["B"], [])
        require(p["id"] != q["id"], "project_overlap")
        works = {"A1": a, "A2": a2, "B1": b}
        try:
            api("tickets/dispatch", dispatch(api, a2, spaces["A"], "early"))
        except HTTPError as e:
            require(e.code == 423 and b"dependency" in e.read(), "unexpected_refusal")
        else:
            raise RuntimeError("dependency_not_enforced")
        report["dependency_blocked"] = True
        cmd, receipt = attempt(api, gate, works, spaces, "A1", report, True)
    with host(binary, root, gate) as api:
        require(
            api("tickets/dispatch", cmd)["receipt"] == receipt, "restart_replay_failed"
        )
        require(len(view(api, a)["assignments"]) == 1, "duplicate_dispatch")
        report["restart_replay"] = True
        for label in works:
            attempt(api, gate, works, spaces, label, report)
        for name, work in works.items():
            data = view(api, work)
            require(
                data["ticket"]["state"] == "accepted"
                and len(data["assignments"]) == (2 if name == "A1" else 1),
                "final_state_invalid",
            )
        require(
            len({r["worker_session"] for r in report["attempts"]}) == 4, "worker_reused"
        )


def trial(binary, model, report):
    directory = tempfile.TemporaryDirectory(prefix="supervisor-", dir=Path.home())
    with directory as temp, ThreadingHTTPServer(("127.0.0.1", 0), Provider) as gate:
        gate.model = model
        gate.token = secrets.token_hex(24)
        gate.error = None
        Thread(target=gate.serve_forever, daemon=True).start()
        try:
            run(binary, Path(temp).resolve(), gate, report)
        finally:
            gate.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--live", action="store_true")
    args = parser.parse_args()
    url = os.environ["BAMBOO_BENCH_BASE_URL"] if args.live else None
    model = Decisions(url, os.environ["BAMBOO_BENCH_MODEL"] if args.live else None)
    binary = args.binary.resolve(strict=True)
    digest = hashlib.sha256()
    with binary.open("rb") as exe:
        for block in iter(lambda: exe.read(1024 * 1024), b""):
            digest.update(block)
    report = {
        "schema": "supervisor-work-v1",
        "binary_sha256": digest.hexdigest(),
        "passed": False,
        "attempts": [],
        "calls": model.calls,
        "live": args.live,
        "requested_model": model.model,
    }
    start = time.monotonic()
    try:
        trial(binary, model, report)
        require(not args.live or len(model.calls) == 7, "usage_missing")
        report["passed"] = True
    except (
        OSError,
        RuntimeError,
        LookupError,
        ValueError,
        TypeError,
        AttributeError,
        StopIteration,
    ) as error:
        report["failure"] = (
            str(error) if type(error) is RuntimeError else type(error).__name__
        )
        if isinstance(error, HTTPError):
            report["http_status"] = error.code
    finally:
        report["wall_seconds"] = round(time.monotonic() - start, 3)
        if model.calls and all("total_tokens" in row for row in model.calls):
            report["total_tokens"] = sum(row["total_tokens"] for row in model.calls)
        print(json.dumps(report))
    raise SystemExit(0 if report["passed"] else 1)
