"""Exercise a trusted Bamboo CLI against a scripted, local Chat Completions provider."""

import argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import threading

from team_benchmark import Meter, fingerprint, fixture, member_reports, trial


class Provider(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.path != "/v1/chat/completions" or self.headers.get("Authorization") != "Bearer fixture":
            return self.send_error(403)
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        messages = request["messages"]
        reply = self.answer(messages) if request.get("tools") else "{}"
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
            return trial(binary, "sum", 1, "fixture", meter, 90, require_handoff=True)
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
