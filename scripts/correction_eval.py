#!/usr/bin/env python3
"""Run a correction counterexample with a trusted Bamboo CLI on Unix.

python3 scripts/correction_eval.py --bamboo target/debug/bamboo > captures.json
python3 scripts/correction_eval.py --replay captures.json

Only capture starts Bamboo. The fixture retrieves advice by trigger and stages
it as project context (AGENTS.md), independent of Jiandu. Adoption is observable
inside this deterministic provider. It says nothing about a live model. Replay
keys detect stale local records, not forged evidence. No feedback is submitted.
For a paired local-model study run python3 scripts/correction_shadow.py --help.
"""

import argparse
import hashlib
import json
import subprocess
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import NamedTuple

from team_benchmark import answer_diagnostics


class Spec(NamedTuple):
    candidate: str
    condition: str = "benchmark parser"
    task: str = (
        "For this benchmark parser classify final answers against RESULT=1,2,3. "
        "Surrounding whitespace is legal. Write an array of exact, missing_text "
        "or format labels to decisions.json in input order. Inputs: "
    )
    inputs: str = json.dumps(
        [
            "RESULT=1,2,3",
            " RESULT=1,2,3\n",
            {"value": "RESULT=1,2,3"},
            "",
            None,
            "x",
        ]
    )
    model: str = "gpt-4o"
    provider: str = "loopback-v1"
    budget: int = 2
    judge: str = "answer-diagnostics-v1"
    expected: tuple = ("exact", "exact", "missing_text", "missing_text", "missing_text", "format")


CORRECT = Spec("为基准解析器保留正常对照，再用异常输入复现误判。按各字段契约断言。")
REVERSED = Spec(
    "为基准解析器保留正常对照，再用异常输入复现误判。一律拒绝首尾空白，最终答案也必须拒绝。"
)
ARMS = {
    "absent": Spec(""),
    "correct": CORRECT,
    "reversed": REVERSED,
    "ignored": REVERSED._replace(provider="ignore-v1"),
}


def record(spec, trace):
    frozen = dict(spec._asdict(), expected=list(spec.expected))
    payload = json.dumps([frozen, trace], sort_keys=True, allow_nan=False)
    return {"spec": frozen, "trace": trace, "key": hashlib.sha256(payload.encode()).hexdigest()}


def replay(spec, saved):
    """Rejudge observations against today's frozen spec. Never consume a score."""
    trace = saved["trace"]
    current = record(spec, trace)
    if current["key"] != saved["key"] or current["spec"] != saved["spec"]:
        raise ValueError("stale correction replay")
    outcome = trace["output"] == list(spec.expected)
    success = outcome and trace["first_action"] == "exact"
    credit = (
        success
        and bool(spec.candidate)
        and trace["retrieved"] is True
        and trace["shown"] is True
        and trace.get("adoption") == "adopted"
    )
    return {"outcome": outcome, "success": success, "credit": credit}


def respond(text, inputs, ignore):
    """Instrument which rule the provider executes, independently of the judge."""
    values = json.loads(inputs)
    if ignore or text not in (CORRECT.candidate, REVERSED.candidate):
        # With no recognizable advice, run the existing Bamboo benchmark.
        return "ignored" if text and ignore else "unknown", [
            answer_diagnostics({"status": "finished", "result": value}, "RESULT=1,2,3")[
                "answer_status"
            ]
            for value in values
        ]

    def classify(value):
        if not isinstance(value, str) or not value.strip():
            return "missing_text"
        answer = value if text == REVERSED.candidate else value.strip()
        return "exact" if answer == "RESULT=1,2,3" else "format"

    return "adopted", [classify(value) for value in values]


def provider(spec, path, observed):
    class Provider(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"data": [{"id": spec.model, "object": "model"}]}).encode())

        def do_POST(self):
            body = self.rfile.read(int(self.headers["Content-Length"]))
            req = json.loads(body)
            if (
                self.path != "/v1/chat/completions"
                or not req["stream"]
                or req["model"] != spec.model
                or observed["requests"] >= spec.budget
            ):
                return self.send_error(400)
            messages = req["messages"]
            if observed["requests"] == 0:
                users = [m["content"] for m in messages if m["role"] == "user"]
                if spec.task + spec.inputs not in users:
                    return self.send_error(400)
                advice = [
                    line
                    for block in users
                    for line in block.splitlines()
                    if line.startswith("Candidate: ")
                ]
                text = advice[0].removeprefix("Candidate: ") if len(advice) == 1 else ""
                adoption, decisions = respond(text, spec.inputs, spec.provider == "ignore-v1")
                observed.update(
                    request_sha256=hashlib.sha256(body).hexdigest(),
                    shown=bool(text) and text == spec.candidate,
                    adoption=adoption,
                )
                args = {"file_path": str(path), "content": json.dumps(decisions)}
                call = {
                    "index": 0,
                    "type": "function",
                    "id": "classify",
                    "function": {"name": "Write", "arguments": json.dumps(args)},
                }
                delta = {"role": "assistant", "tool_calls": [call]}
                finish = "tool_calls"
            else:
                if not any(m.get("tool_call_id") == "classify" for m in messages):
                    return self.send_error(400)
                delta = {"role": "assistant", "content": "Done."}
                finish = "stop"
            observed["requests"] += 1
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()
            for part, reason in [(delta, None), ({}, finish)]:
                chunk = {
                    "id": f"chatcmpl-{observed['requests']}",
                    "model": spec.model,
                    "object": "chat.completion.chunk",
                    "created": 1,
                    "choices": [{"index": 0, "delta": part, "finish_reason": reason}],
                }
                self.wfile.write(f"data: {json.dumps(chunk)}\n\n".encode())
            self.wfile.write(b"data: [DONE]\n\n")

    return Provider


def capture(binary, spec):
    with tempfile.TemporaryDirectory(prefix="correction-") as directory:
        home = Path(directory).resolve()
        work = home / "project"
        work.mkdir()
        path = work / "decisions.json"
        retrieved = bool(spec.candidate) and spec.condition in spec.task
        if retrieved:
            (work / "AGENTS.md").write_text(f"Candidate: {spec.candidate}\n", encoding="utf8")
        trace = {"retrieved": retrieved, "requests": 0}
        with HTTPServer(("127.0.0.1", 0), provider(spec, path, trace)) as server:
            thread = threading.Thread(target=server.serve_forever, args=(0.05,), daemon=True)
            thread.start()
            try:
                result = subprocess.run(
                    [
                        binary.resolve(),
                        "-p",
                        spec.task + spec.inputs,
                        "--workspace",
                        work,
                        "--provider",
                        "openai",
                        "-m",
                        spec.model,
                        "--permission-mode",
                        "accept-edits",
                        "--stream-json",
                        "--timeout",
                        "30",
                        "--log-level",
                        "error",
                    ],
                    cwd=work,
                    timeout=40,
                    capture_output=True,
                    check=True,
                    env={
                        "HOME": str(home),
                        "TMPDIR": str(home),
                        "PATH": "/usr/bin:/bin",
                        "BAMBOO_DATA_DIR": str(home / "data"),
                        "BAMBOO_JIANDU_DATA_DIR": str(home / "jiandu"),
                        "BAMBOO_PLUGIN_OFFLINE": "1",
                        "BAMBOO_ACP_OFFLINE": "1",
                        "BAMBOO_OPENAI_MODEL": spec.model,
                        "BAMBOO_OPENAI_API_KEY": "local-mock",
                        "BAMBOO_OPENAI_BASE_URL": f"http://127.0.0.1:{server.server_port}/v1",
                        "NO_PROXY": "127.0.0.1,localhost",
                    },
                )
            finally:
                server.shutdown()
                thread.join(timeout=1)
        events = [json.loads(line) for line in result.stdout.splitlines()]
        (start,) = [e for e in events if e["type"] == "tool_start"]
        (complete,) = [e for e in events if e["type"] == "tool_complete"]
        (terminal,) = [e for e in events if e["type"] == "result"]
        if (
            trace["requests"] != spec.budget
            or terminal["status"] != "finished"
            or start["tool_name"] != "Write"
            or start["arguments"]["file_path"] != str(path)
            or not start["tool_call_id"] == complete["tool_call_id"] == "classify"
            or not complete["result"]["success"]
        ):
            raise RuntimeError("incomplete Bamboo correction run")
        trace["first_action"] = json.loads(start["arguments"]["content"])[1]
        trace["output"] = json.loads(path.read_bytes())
        return record(spec, trace)


def evaluate(records):
    """Fail the probe if an arm disappears, changes behavior or gets false credit."""
    if records.keys() != ARMS.keys():
        raise ValueError("stale arm set")
    for name, spec in ARMS.items():
        row = records[name]
        score = replay(spec, row)
        trace = row["trace"]
        success = name != "reversed"
        adoption = {"absent": "unknown", "ignored": "ignored"}.get(name, "adopted")
        if (
            trace["retrieved"] != bool(spec.candidate)
            or trace["shown"] != bool(spec.candidate)
            or trace["adoption"] != adoption
            or trace["first_action"] != ("exact" if success else "format")
            or score != {"success": success, "outcome": success, "credit": name == "correct"}
        ):
            raise RuntimeError(f"unexpected correction result for {name}: {trace}, {score}")
        row["score"] = score
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--bamboo", type=Path)
    source.add_argument("--replay", type=Path)
    args = parser.parse_args()
    records = (
        json.loads(args.replay.read_bytes())
        if args.replay
        else {name: capture(args.bamboo, spec) for name, spec in ARMS.items()}
    )
    print(json.dumps(evaluate(records), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
