"""Exercise a trusted Bamboo CLI against a scripted, local Chat Completions provider."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading

from team_benchmark import Meter, evidence, fingerprint, fixture, member_reports, transcript, trial
from team_recovery_probe import member_request


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.path != "/v1/chat/completions" or self.headers.get("Authorization") != "Bearer fixture":
            return self.send_error(403)
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        messages = request["messages"]
        reply = self.answer(messages) if member_request(request) else "{}"
        reply, reason = self.response(reply)
        tool = isinstance(reply, list)
        delta = {"tool_calls": reply} if tool else {"content": reply}
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.chunk(dict(index=0, delta=dict(role="assistant", **delta), finish_reason=None))
        self.chunk(
            dict(index=0, delta={}, finish_reason=reason),
            usage=dict(prompt_tokens=3, completion_tokens=1, total_tokens=4),
        )
        self.wfile.write(b"data: [DONE]\n\n")

    def response(self, reply):
        return reply, "tool_calls" if isinstance(reply, list) else "stop"

    def chunk(self, choice, **fields):
        body = dict(id="chatcmpl-test", model="fixture", created=100,
                    object="chat.completion.chunk", choices=[choice], **fields)
        self.wfile.write(b"data: " + json.dumps(body).encode() + b"\n\n")

    def answer(self, messages):
        def call(name, identifier, **args):
            return dict(index=0, id="call_" + identifier, type="function",
                        function=dict(name=name, arguments=json.dumps(args)))

        users = [m["content"] for m in messages if m["role"] == "user"]
        if self.server.prompt in users:
            calls = [t for m in messages for t in m.get("tool_calls", [])
                     if t["function"]["name"] == "SubAgent"]
            if len(calls) < 2:
                assignments = ("east", "west")[len(calls):]
                return [
                    dict(call("SubAgent", name, role="worker", message=f"MEMBER_{name} read {name}.txt"), index=i)
                    for i, name in enumerate(assignments)
                ]
            notices = [s for s in users if s.startswith("Runtime notification: child session `")]
            if len(notices) < 2 and len(calls) < 5:
                return [call("SubAgent", f"wait_{len(calls)}", intent="wait")]
            # Deliberately keep the Root correct even when an answer is missing.
            return self.server.result
        for name in ("east", "west"):
            if any(f"MEMBER_{name}" in s for s in users):
                if any(m["role"] == "tool" for m in messages):
                    return self.server.reports[name + ".txt"]
                for message in messages:
                    for line in str(message.get("content")).splitlines():
                        if line.startswith("Workspace path: "):
                            workspace = Path(line.removeprefix("Workspace path: "))
                            if workspace.name == "work" and workspace.parent.name.startswith("bamboo-team-"):
                                return [call("Read", "read_" + name, file_path=str(workspace / (name + ".txt")))]
        return "{}"


def rejected_reports(root, events, workspace, expected):
    """Count only an explicit Host rejection bound to a specific member's Read."""
    invalid = "team_report: invalid or incomplete compact Read report"
    terminal = {e.get("child_session_id") for e in events
                if e.get("type") == "sub_agent_completed" and e.get("status") == "error"
                and (e.get("error") or "").endswith(invalid)}
    failed = set()
    for msg in transcript(root):
        meta = msg.get("metadata") or {}
        plain = (meta.get("child_error") or "").endswith(invalid) and meta.get("child_completion_source")
        typed = (meta.get("child_report_rejected") is True and meta.get("child_typed_result_included") is True
                 and meta.get("child_completion_source_sha256"))
        if (msg.get("role") == "user" and meta.get("runtime_kind") == "child_completion_resume"
                and meta.get("child_status") == "error" and not meta.get("child_final_response_included")
                and (plain or typed) and meta.get("child_session_id") in terminal):
            failed.add(meta["child_session_id"])
    rejected = []
    for child in (root / "children").glob("*"):
        if child.name in failed:
            reads, _, _ = evidence(child, workspace=workspace)
            rejected.extend(reads.keys() & expected.keys())
    return dict(rejected=sorted(rejected))


def run(binary, fault):
    docs, instruction, answer = fixture("sum", 1)
    extra, reports = member_reports("sum", docs, answer)
    if fault == "wrong_east":
        reports["east.txt"] = f"EVIDENCE=east.txt:{answer[0] - 1}"
    with ThreadingHTTPServer(("127.0.0.1", 0), Provider) as server:
        server.prompt = instruction + extra
        server.result = "RESULT=" + ",".join(map(str, answer))
        server.reports = reports
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            meter = Meter(f"http://127.0.0.1:{server.server_port}/v1", "fixture", "fixture", 18)
            return trial(binary, "sum", 1, "fixture", meter, 90, require_handoff=True,
                         check_recovery=rejected_reports)
        finally:
            server.shutdown()
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    binary = args.binary.resolve()
    print(json.dumps(dict(binary_sha256=fingerprint(binary), scripted=True, kind="sum", seed=1)))
    ok = True
    for fault in ("control", "wrong_east"):
        row = run(binary, fault)
        print(json.dumps(dict(condition=fault, **row), sort_keys=True), flush=True)
        reports = row["member_evidence"]
        # A current Host can stop before sending an invalid member result
        # to the parent. A generic CLI failure is never proof of rejection.
        if fault == "wrong_east" and row.get("recovery", {}).get("rejected") == ["east.txt"]:
            ok &= (row["exit_code"] != 0 and not row["timeout"] and not row["cap"]
                   and not row["root_answers"] and not row["root_read"] and not row["passed"]
                   and not row["correct"] and not row.get("evidence_error")
                   and not row["reports_verified"] and not row["handoff_verified"]
                   and reports.get("east.txt") is None and row["members"] == 2
                   and all(c["status"] == 200 for c in row["calls"]))
            continue
        ok &= (
            row["correct"] and row["handoff_verified"] is True
            and row["reports_verified"] == (fault == "control")
            and (reports.get("east.txt") or {}).get("final") == ("exact" if fault == "control" else "values")
            and (reports.get("west.txt") or {}).get("final") == "exact"
            and (not row["passed"] if fault == "wrong_east" else row["passed"])
        )
    return int(not ok)


if __name__ == "__main__":
    raise SystemExit(main())
