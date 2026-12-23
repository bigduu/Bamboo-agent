"""Offline tests. Never use the developer's provider or Bamboo home."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
import team_benchmark as bench
from team_gateway import Meter, usage
from team_tasks import fixture, schedule

sys.path.pop(0)


class LocalProvider(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        args = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if (
            self.path != "/v1/chat/completions"
            or self.headers["Authorization"] != "Bearer upstream-only"
        ):
            return self.send_error(403)
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.end_headers()
        self.wfile.write(
            b'data: {"model":"provider","usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}\n\n'
        )
        if args.get("test") == "truncated":
            return
        if args.get("test") == "invalid":
            return self.wfile.write(b'data: {"usage":{"total_tokens":4}}\n\ndata: [DONE]\n\n')
        self.wfile.write(
            b'data: {"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}\n\ndata: [DONE]\n\n'
        )


# Test the CLI boundary, including the loopback token and the persisted Read evidence.
FAKE = r"""
import json, os, sys
from pathlib import Path
from urllib.request import Request, urlopen

def emit(**e):
    print(json.dumps(e))
def store(p,**v):
    p.write_text(json.dumps(v))
def call():
    req=Request(cfg["base_url"]+"/chat/completions",b'{"model":"test","stream":true}',
                {"Authorization":"Bearer "+cfg["api_key"]})
    urlopen(req,timeout=5).read()
data=Path(sys.argv[sys.argv.index("--data-dir")+1])
cfg=json.loads((data/"config.json").read_text())["providers"]["openai"]
assert not os.getenv("BAMBOO_OPENAI_API_KEY") and cfg["api_key"]!="upstream-only"
assert Path.cwd().joinpath("east.txt").is_file()
root=data/"sessions"/"root"
root.mkdir(parents=True)
store(root/"actor-authority.json")
store(root/"session.json",messages=[])
call()
for name in ("east","west"):
    emit(type="sub_agent_started",child_session_id=name)
emit(type="tool_start",tool_name="SubAgent",arguments={"intent":"wait"})
for name in ("east","west"):
    call()
    child=root/"children"/name
    child.mkdir(parents=True)
    store(child/("child-model-call-usage-"+name+".json"), call_id=name,
          child_session_id=name, root_session_id="root",status="success",
          usage=dict(kind="confirmed",input_tokens=3,output_tokens=1,total_tokens=4))
    fn=dict(name="Read",arguments=json.dumps(dict(file_path=name+".txt")))
    store(child/"session.json",messages=[
        dict(role="assistant",tool_calls=[dict(id="c",function=fn)]),
        dict(role="tool",tool_success=True,tool_call_id="c",created_at="2026-01-01T00:00:00Z")])
    emit(type="sub_agent_completed",status="completed",child_session_id=name)
emit(type="result",status="finished",result="RESULT=271,237,508",usage={"total_tokens":999999})
"""


class TeamBenchmark(unittest.TestCase):
    def test_receive_is_a_read_even_when_no_note_arrives(self):
        messages = []
        for i, (action, ok) in enumerate(
            [("post", True), ("receive", True), ("receive", True), ("receive", False)]
        ):
            fn = dict(name="team_board", arguments=dict(action=action, key="topic"))
            messages.append(dict(role="assistant", tool_calls=[dict(id=str(i), function=fn)]))
            messages.append(
                dict(
                    role="tool",
                    tool_call_id=str(i),
                    tool_success=ok,
                    content=json.dumps({"received": i == 1, "timed_out": i == 2}),
                )
            )
        with tempfile.TemporaryDirectory() as temp:
            folder = Path(temp)
            (folder / "session.json").write_text(json.dumps(dict(messages=messages)))
            self.assertEqual(bench.evidence(folder)[1], {"reads": 2, "writes": 1})

    def test_terminal_answer_evidence_is_strict_and_redacted(self):
        answer = [244, 237, 481]
        exact = "RESULT=244,237,481"
        private = "PRIVATE-MODEL-BODY"
        meter = Meter("http://localhost", "test", "key", 2).snapshot()
        for value, status, wrong in [
            ("  " + exact + "\n", "exact", None),
            (None, "missing_text", None),
            (123, "missing_text", None),
            (exact + private, "format", None),
            ("RESULT=244,237,0481", "format", None),
            ("RESULT=244,237", "arity", None),
            ("RESULT=244,237,482", "values", [3]),
            ("RESULT=-1,999,481", "values", [1, 2]),
        ]:
            with self.subTest(status=status):
                events = [dict(type="result", status="finished", result=value)]
                row = bench.score(None, events, "sum", [], answer, True, meter)
                self.assertEqual(row["answer_status"], status)
                self.assertEqual(row.get("wrong_fields"), wrong)
                self.assertEqual(row["correct"], status == "exact")
                self.assertFalse(row["passed"])
                self.assertNotIn(private, json.dumps(row))
                self.assertNotIn("244", json.dumps(row))
        self.assertEqual(bench.answer_diagnostics(None, exact)["answer_status"], "missing_event")
        event = dict(type="result", status="error", result=exact)
        self.assertEqual(bench.answer_diagnostics(event, exact)["answer_status"], "unfinished")
        event["status"] = "finished"
        self.assertFalse(bench.score(None, [event], "sum", [], answer, False, meter)["correct"])
        meter.exhausted = True
        self.assertFalse(bench.score(None, [event], "sum", [], answer, True, meter)["correct"])

    def test_later_reply_replaces_earlier_exact_answer_without_changing_score(self):
        exact = "RESULT=244,237,481"
        other = "RESULT=244,237,482"
        messages = [
            dict(role="assistant", content=exact, tool_calls=[dict(function=dict(name="SubAgent"))]),
            dict(role="user", content=exact),
            dict(role="assistant", content=other),
        ]
        final = dict(type="result", status="finished", result=other)
        messages.insert(0, dict(role="assistant", content={"invalid": "value"}))
        self.assertFalse(bench.reply_diagnostics(messages, final, exact)["earlier_exact"])
        for event in [None, {}, {"result": None}, {"result": []}]:
            self.assertIsNone(bench.reply_diagnostics(messages, event, exact)["last_reply_matches_cli"])
        messages.pop(0)
        messages.insert(0, dict(role="assistant", content=exact))
        messages.insert(1, dict(role="user", content="late notification"))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "session.json").write_text(json.dumps({"messages": messages}))
            events = [dict(final, result=exact), final]
            meter = Meter("http://localhost", "test", "key", 2).snapshot()
            row = bench.score(root, events, "sum", ["east", "west"], [244, 237, 481], True, meter)
            self.assertFalse(row["correct"])
            self.assertEqual(row["wrong_fields"], [3])
            self.assertTrue(row["earlier_exact"])
            self.assertTrue(row["last_reply_matches_cli"])
            self.assertEqual(row["root_answers"], 2)
            self.assertNotIn("482", json.dumps(row))
        self.assertFalse(bench.reply_diagnostics(messages, events[0], exact)["last_reply_matches_cli"])

    def test_fixtures_and_balance(self):
        self.assertEqual(fixture("sum", 1)[2], [271, 237, 508])
        self.assertEqual(fixture("join", 1)[2], [31, 280, 90])
        self.assertEqual(fixture("reuse", 1)[2], [285, 189, 195])
        self.assertEqual(fixture("limit", 5), fixture("sum", 5))
        orders = [order for _, _, order in schedule(["join"], 2)]
        self.assertEqual(orders, [("new", "old"), ("old", "new")])

    def test_truncated_or_invalid_final_counts_are_unknown(self):
        with ThreadingHTTPServer(("127.0.0.1", 0), LocalProvider) as server:
            t = threading.Thread(target=server.serve_forever, daemon=True)
            t.start()
            try:
                meter = Meter(
                    f"http://127.0.0.1:{server.server_port}/v1", "test", "upstream-only", 2
                )
                with meter.listen() as base:
                    for kind in ("truncated", "invalid"):
                        body = json.dumps(dict(stream=True, model="test", test=kind)).encode()
                        req = Request(
                            base + "/chat/completions",
                            body,
                            {"Authorization": "Bearer " + meter.token},
                        )
                        with urlopen(req, timeout=5) as r:
                            r.read()
                self.assertEqual(meter.snapshot().calls, (None, None))
            finally:
                server.shutdown()
                t.join()

    def test_counts_require_valid_components(self):
        for line in [
            b"data: [DONE]",
            b"{}",
            b'{"usage":{"total_tokens":5}}',
            b'{"usage":{"prompt_tokens":true,"completion_tokens":1,"total_tokens":2}}',
            b'{"usage":{"prompt_tokens":0,"completion_tokens":1,"total_tokens":7}}',
        ]:
            self.assertIsNone(usage(line, set()))

    def test_incomplete_usage_and_failure_preserve_pairs(self):
        meter = Meter("https://example.invalid", "test", "dummy", 2)
        meter.calls = [(3, 1, 4), None]
        self.assertTrue(meter.reserve() is None)
        row = bench.score(None, [], "sum", [], [], False, meter)
        self.assertIsNone(row["tokens"])
        self.assertTrue(row["cap"])
        self.assertEqual((row["reported"], row["requests"]), (1, 2))
        ok = dict(passed=True, tokens=4, seconds=10)
        bad = dict(row, seconds=1)
        report = bench.compare([dict(old=ok, new=bad), dict(old=ok, new=ok)])
        self.assertEqual(report["complete_usage_pairs"], 1)
        self.assertEqual(
            report["arms"]["new"],
            dict(passed=1, mean_seconds=5.5, both_passed_seconds=10, mean_tokens=4),
        )

    def test_follow_up_must_read_again_after_both_complete(self):
        with tempfile.TemporaryDirectory() as tmp:
            child = Path(tmp)
            (child / "actor-authority.json").write_text(
                json.dumps(
                    dict(
                        activation=dict(
                            attempt=2, status="succeeded", started_at="2026-01-01T00:02:00Z"
                        )
                    )
                )
            )
            done = [
                dict(type="sub_agent_completed", status="completed", child_session_id=i)
                for i in "ab"
            ]
            follow = [
                dict(
                    type="tool_start",
                    tool_name="SubAgent",
                    tool_call_id="c",
                    arguments={"target": "a"},
                ),
                dict(type="tool_complete", tool_call_id="c", result={"success": True}),
            ]

            def check(events, minute):
                reads = {
                    "delta.txt": bench.datetime.fromisoformat(f"2026-01-01T00:0{minute}:00+00:00")
                }
                return bench.follows(events, "a", "b", reads, child)

            self.assertFalse(check(follow + done, 3))
            self.assertFalse(check(done + follow, 1))
            self.assertTrue(check(done + follow, 3))

    def test_meter_rejects_insecure_remote_and_untrusted_requests(self):
        with self.assertRaises(ValueError):
            Meter("http://example.invalid", "test", "key", 1)
        meter = Meter("https://example.invalid", "test", "key", 1)
        with meter.listen() as url:
            for key, code in [("wrong", 403), (meter.token, 400)]:
                req = Request(
                    url + "/chat/completions",
                    b'{"model":"wrong"}',
                    {"Authorization": "Bearer " + key},
                )
                with self.assertRaises(HTTPError) as error:
                    urlopen(req, timeout=5)
                self.assertEqual(error.exception.code, code)
        self.assertFalse(meter.calls)

    @unittest.skipUnless(os.name == "posix", "POSIX CLI")
    def test_offline_pair_counts_gateway_once_and_checks_actual_reads(self):
        with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(
            ("127.0.0.1", 0), LocalProvider
        ) as provider:
            path = Path(tmp)
            forward = threading.Thread(target=provider.serve_forever, daemon=True)
            forward.start()
            try:
                old = path / "old"
                new = path / "new"
                for cli in [old, new]:
                    src = (
                        FAKE
                        if cli == old
                        else FAKE.replace("tool_success=True", "tool_success=False")
                    )
                    cli.write_text("#!" + sys.executable + "\n" + src)
                    cli.chmod(0o700)
                output = path / "metrics"
                args = [
                    sys.executable,
                    "-B",
                    str(SCRIPTS / "team_benchmark.py"),
                    "--old",
                    old,
                    "--new",
                    new,
                    "--cases",
                    "sum",
                    "--output",
                    output,
                ]
                env = dict(
                    BAMBOO_OPENAI_BASE_URL=f"http://127.0.0.1:{provider.server_port}/v1",
                    BAMBOO_OPENAI_MODEL="test",
                    BAMBOO_OPENAI_API_KEY="upstream-only",
                )

                def invoke(flags):
                    return subprocess.run(
                        args + flags, env=env, capture_output=True, text=True, timeout=20
                    )

                self.assertEqual(invoke([]).returncode, 2)
                self.assertFalse(output.exists())
                run = invoke(["--live"])
                self.assertEqual(run.returncode, 1, run.stderr)
                raw = output.read_text()
                self.assertNotIn("upstream-only", raw + run.stderr + run.stdout)
                header, left, right, summary = map(json.loads, raw.splitlines())
                self.assertNotEqual(header["binaries"]["old"], header["binaries"]["new"])
                self.assertEqual((left["tokens"], left["matched"], left["members"]), (12, 2, 2))
                self.assertEqual(left["routes"], ["provider"])
                self.assertTrue(left["passed"])
                self.assertTrue(right["correct"])
                self.assertFalse(right["passed"])
                self.assertTrue(left["delivered"])
                self.assertFalse(right["delivered"])
                self.assertEqual(right["answer_status"], "exact")
                self.assertEqual(summary["summary"]["sum"]["both_passed"], 0)

                # Losing the persisted evidence must not hide the CLI answer status.
                damaged = FAKE.replace('store(root/"session.json",messages=[])', 'pass')
                old.write_text("#!" + sys.executable + "\n" + damaged)
                meter = Meter(env["BAMBOO_OPENAI_BASE_URL"], "test", "upstream-only", 4)
                row = bench.trial(old, "sum", 1, "test", meter, 10)
                self.assertTrue(row["evidence_error"])
                self.assertEqual(row["answer_status"], "exact")
                self.assertFalse(row["correct"])
                self.assertFalse(row["passed"])
            finally:
                provider.shutdown()
                forward.join()
