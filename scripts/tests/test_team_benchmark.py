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
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
import team_benchmark as bench
from team_evidence import all_observed, digest, handoff, report_status, root_notices
from team_gateway import Meter, usage
from team_tasks import fixture, schedule
from team_history_benchmark import series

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
        media_type = "application/json" if args.get("test") == "json" else "text/event-stream"
        self.send_header("Content-Type", media_type)
        self.end_headers()
        if args.get("test") in ("framing", "json"):
            return self.wfile.write(self.server.upstream_body)
        self.wfile.write(
            b'data: {"model":"test","usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}\n\n'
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
from urllib.request import Request, ProxyHandler, build_opener
urlopen = build_opener(ProxyHandler({})).open
serial = False

def emit(**e):
    print(json.dumps(e))
def store(p,**v):
    p.write_text(json.dumps(v))
def call():
    req=Request(cfg["base_url"]+"/chat/completions",b'{"model":"test","stream":true,"reasoning_effort":"low"}',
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
if not serial:
    for name in ("east","west"):
        emit(type="sub_agent_started",child_session_id=name)
    emit(type="tool_start",tool_name="SubAgent",arguments={"intent":"wait"})
for name in ("east","west"):
    if serial:
        emit(type="sub_agent_started",child_session_id=name)
    call()
    child=root/"children"/name
    child.mkdir(parents=True)
    store(child/("child-model-call-usage-"+name+".json"), call_id=name,
          child_session_id=name, root_session_id="root",status="success",
          usage=dict(kind="confirmed",input_tokens=3,output_tokens=1,total_tokens=4))
    fn=dict(name="Read",arguments=json.dumps(dict(file_path=name+".txt")))
    store(child/"session.json",messages=[
        dict(role="assistant",tool_calls=[dict(id="c",function=fn)]),
        dict(role="tool",tool_success=True,tool_call_id="c",created_at="2026-01-01T00:00:00Z"),
        dict(role="assistant",content="EVIDENCE="+name+".txt:"+("271" if name=="east" else "237"))])
    emit(type="sub_agent_completed",status="completed",child_session_id=name)
emit(type="result",status="finished",result="RESULT=271,237,508",usage={"total_tokens":999999})
"""


class TeamBenchmark(unittest.TestCase):
    def test_history_positions_rotate_each_kind_without_reusing_inputs(self):
        groups = [series(30 + i * 3, i) for i in range(3)]
        self.assertEqual(len({s for group in groups for s, _ in group}), 9)
        for step in zip(*groups):
            self.assertEqual({case for _, case in step}, {"clean_sum", "clean_join", "clean_reuse"})

    def test_history_is_disposable_and_only_reopens_inside_one_series(self):
        history = bench.TrialHistory()
        with history:
            with history.reopen() as first:
                data = Path(first) / "data"
                data.mkdir()
            with history.reopen() as second:
                self.assertTrue((Path(second) / "data").exists())
        self.assertFalse(data.exists())
        with self.assertRaises(RuntimeError):
            history.reopen()

    def test_history_survives_failure_before_session_creation(self):
        def start(history, kind="sum", model="test"):
            meter = Meter("https://provider.invalid", model, "upstream-only", 1)
            return bench.trial(Path("unused"), kind, 1, model, meter, 10, history=history)

        with bench.TrialHistory() as history, patch.object(bench.subprocess, "Popen") as cli:
            cli.return_value.wait.return_value = 1
            cli.return_value.poll.return_value = 1
            for index in range(2):
                row = start(history)
                self.assertEqual((row["exit_code"], row["created_roots"]), (1, 0))
                work = cli.call_args.kwargs["cwd"]
                self.assertEqual(work.name, f"work-{index}")
                self.assertFalse((work / "stale").exists())
                (work / "stale").touch()
            for kind, model in (("sum", "changed"), ("limit", "test")):
                with self.subTest(kind=kind), self.assertRaisesRegex(ValueError, "configuration"):
                    start(history, kind, model)
            self.assertEqual(cli.call_count, 2)

    def test_history_restores_one_local_provider_but_starts_fresh_accounting(self):
        def meter():
            return Meter("https://provider.invalid", "test", "upstream-only", 1)

        with bench.TrialHistory() as history:
            first, second = meter(), meter()
            with history.listen(first) as endpoint:
                index = first.reserve()
                first.finish(index)
                self.assertEqual(len(first.calls), 1)
            with history.listen(second) as restarted:
                self.assertEqual(endpoint, restarted)
                self.assertEqual(first.token, second.token)
                self.assertNotEqual(second.token, second.key)
                self.assertFalse(second.calls)
                other = second.reserve()
                self.assertIsNotNone(other)
                second.finish(other)
            self.assertEqual(len(first.calls), 1)
        self.assertIsNone(history.token)
        with self.assertRaises(RuntimeError), history.listen(meter()):
            pass
        with history:
            third = meter()
            with history.listen(third):
                self.assertNotEqual(first.token, third.token)

    def test_shared_archives_do_not_change_installation_timing(self):
        with patch.dict(os.environ, {
            "BAMBOO_PLUGIN_NPM_MIRROR": "npmmirror",
            "BAMBOO_PLUGIN_CACHE_DIR": "/shared",
            "BAMBOO_PLUGIN_STARTUP": "eager",
            "BAMBOO_PLUGIN_OFFLINE": "1",
        }, clear=True):
            transport = {"BAMBOO_PLUGIN_CACHE_DIR": "/shared",
                         "BAMBOO_PLUGIN_NPM_MIRROR": "npmmirror"}
            self.assertEqual(bench.plugin_environment(), {"BAMBOO_PLUGIN_OFFLINE": "1"})
            self.assertEqual(bench.plugin_environment(plugins=True), transport)
            self.assertEqual(bench.plugin_environment(plugins=True, cache_dir="/explicit"),
                             {**transport, "BAMBOO_PLUGIN_CACHE_DIR": "/explicit"})
            self.assertEqual(bench.plugin_environment(plugins=True, background=True),
                             {**transport, "BAMBOO_PLUGIN_STARTUP": "background"})
            self.assertEqual(bench.plugin_environment(plugins=True, eager=True),
                             {**transport, "BAMBOO_PLUGIN_STARTUP": "eager"})
            self.assertEqual(bench.plugin_metadata(False),
                             {"shared_plugin_cache": False, "plugin_mirror": None})

    def test_cache_uses_runner_home_and_preserves_automatic_sources(self):
        for platform, xdg, expected in (
            ("darwin", "/other", "/parent/Library/Caches"),
            ("linux", "/other", "/other"),
            ("linux", "relative", "/parent/.cache"),
        ):
            with (
                self.subTest(platform=platform, xdg=xdg),
                patch.object(sys, "platform", platform),
                patch.dict(os.environ, {"HOME": "/parent", "XDG_CACHE_HOME": xdg}, clear=True),
            ):
                self.assertEqual(bench.plugin_environment(plugins=True),
                                 {"BAMBOO_PLUGIN_CACHE_DIR": expected + "/bamboo/benchmarks"})
                self.assertEqual(bench.plugin_metadata(True),
                                 {"shared_plugin_cache": True, "plugin_mirror": None})

    def test_missing_absolute_cache_root_disables_reuse(self):
        for platform in ("darwin", "linux"):
            for home in ("", "relative"):
                with (
                    self.subTest(platform=platform, home=home),
                    patch.object(sys, "platform", platform),
                    patch.dict(os.environ, {"HOME": home}, clear=True),
                ):
                    self.assertEqual(bench.plugin_cache_dir(), "")
                    self.assertEqual(bench.plugin_cache_dir("/explicit"), "/explicit")

    def test_cache_opt_out_and_mirror_allowlist(self):
        for root in ("", "relative"):
            with patch.dict(os.environ, {"BAMBOO_PLUGIN_CACHE_DIR": root,
                                         "BAMBOO_PLUGIN_NPM_MIRROR": "https://example.invalid"}):
                self.assertEqual(bench.plugin_environment(plugins=True), {"BAMBOO_PLUGIN_CACHE_DIR": ""})
                self.assertFalse(bench.plugin_metadata(True)["shared_plugin_cache"])
        with patch.dict(os.environ, BAMBOO_PLUGIN_NPM_MIRROR="tencent"):
            self.assertEqual(bench.plugin_metadata(True)["plugin_mirror"], "tencent")

    @unittest.skipUnless(os.name == "posix", "POSIX CLI")
    def test_team_reuses_archives_between_runners_but_never_trial_homes(self):
        with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(
            ("127.0.0.1", 0), LocalProvider
        ) as provider:
            parent = Path(tmp).resolve()
            cache = parent / ("Library/Caches" if sys.platform == "darwin" else ".cache")
            marker = cache / "bamboo/benchmarks/observer"
            cli = parent / "bamboo"
            cli.write_text("#!" + sys.executable + "\n" + FAKE + f"""
assert os.environ["BAMBOO_PLUGIN_STARTUP"] == "eager"
assert "BAMBOO_PLUGIN_NPM_MIRROR" not in os.environ
assert os.getenv("BAMBOO_PLUGIN_OFFLINE") == ("1" if os.getenv("npm_config_offline") == "true" else None)
marker = Path(os.environ["BAMBOO_PLUGIN_CACHE_DIR"]) / "observer"
assert marker == Path({str(marker)!r})
marker.parent.mkdir(parents=True, exist_ok=True)
with marker.open("a") as stream:
    print(Path.home(), file=stream)
""")
            cli.chmod(0o700)
            thread = threading.Thread(target=provider.serve_forever, daemon=True)
            thread.start()
            try:
                for run in ("first", "second"):
                    result = subprocess.run(
                        [sys.executable, "-B", SCRIPTS / "team_benchmark.py", "--live",
                         "--with-plugins", "--old", cli, "--new", cli, "--cases", "sum",
                         "--output", parent / run],
                        env=dict(HOME=str(parent), BAMBOO_OPENAI_MODEL="test",
                                 BAMBOO_OPENAI_API_KEY="upstream-only",
                                 BAMBOO_OPENAI_BASE_URL=f"http://127.0.0.1:{provider.server_port}/v1"),
                        capture_output=True, text=True, timeout=30,
                    )
                    self.assertEqual(result.returncode, 0, result.stderr)
                homes = set(marker.read_text().splitlines())
                self.assertEqual(len(homes), 4)
                self.assertFalse(any(Path(home).exists() for home in homes))
            finally:
                provider.shutdown()
                thread.join()

    def test_launch_order_and_overlap_are_distinct(self):
        a, b = [dict(type="sub_agent_started", child_session_id=c) for c in "ab"]
        x, y = [dict(type="sub_agent_completed", child_session_id=c, status="completed") for c in "ab"]
        wait = dict(type="tool_start", tool_name="SubAgent", arguments={"intent": "wait"})
        self.assertEqual(bench.dispatch([a, b, wait, y, x], {"a", "b"}), (True, True))
        self.assertEqual(bench.dispatch([a, x, b, y], {"a", "b"}), (True, False))
        self.assertEqual(bench.dispatch([a, wait, b, y, x], {"a", "b"}), (False, True))
        self.assertEqual(bench.dispatch([a, x, b, a, y, x], {"a", "b"}), (True, False))
        self.assertEqual(bench.dispatch([x, y, a, b], {"a", "b"}), (False, False))

    def test_machine_checkable_member_reports(self):
        for kind, keys in [
            ("sum", {"east.txt", "west.txt"}),
            ("join", {"items.txt", "rates.txt"}),
            ("reuse", {"base.txt", "audit.txt", "delta.txt"}),
            ("limit", {"east.txt", "west.txt"}),
        ]:
            docs, _, answer = fixture(kind, 1)
            _, targets = bench.member_reports(kind, docs, answer)
            self.assertEqual(set(targets), keys)
            self.assertTrue(all(v.startswith("EVIDENCE=" + k + ":") for k, v in targets.items()))
            if kind == "sum":
                self.assertEqual(targets["west.txt"], "EVIDENCE=west.txt:237")
            elif kind == "join":
                self.assertEqual(len(targets["items.txt"].split(",")), 5)
                self.assertEqual(len(targets["rates.txt"].split(",")), 8)
            elif kind == "reuse":
                self.assertEqual(len(targets["audit.txt"].split(",")), 2)
                self.assertNotEqual(targets["base.txt"].split(":")[1], targets["delta.txt"].split(":")[1])

    def test_each_call_needs_its_own_model_and_effort_observation(self):
        with ThreadingHTTPServer(("127.0.0.1", 0), LocalProvider) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                meter = Meter(
                    f"http://127.0.0.1:{server.server_port}/v1", "test", "upstream-only", 4
                )
                with meter.listen() as url:
                    for model, effort, cache in (
                        ("test", "low", {"prompt_tokens_details": {"cached_tokens": 2}}),
                        (None, "low", {"prompt_cache_hit_tokens": 1}),
                        ("other", "high", {"prompt_cache_hit_tokens": 5}),
                        ("test", "PRIVATE", {}),
                    ):
                        payload = dict(
                            model=model,
                            usage=dict(prompt_tokens=3, completion_tokens=1, total_tokens=4, **cache),
                        )
                        server.upstream_body = json.dumps(payload, indent=2).encode()
                        body = dict(model="test", reasoning_effort=effort, test="json")
                        req = Request(
                            url + "/chat/completions",
                            json.dumps(body).encode(),
                            {"Authorization": "Bearer " + meter.token},
                        )
                        with urlopen(req, timeout=5) as reply:
                            self.assertEqual(reply.read(), server.upstream_body)
                        r = bench.score(None, [], "sum", [], [], False, meter.snapshot())
                        if model == "test" and effort == "low":
                            self.assertTrue(r["model_match"] and r["effort_match"])
                            self.assertEqual((r["tokens"], r["cached_tokens"]), (4, 2))
                        elif not model:
                            self.assertFalse(r["model_match"])
                            self.assertTrue(r["effort_match"])
                self.assertFalse(r["model_match"] or r["effort_match"])
                self.assertNotIn("PRIVATE", json.dumps(r))
                self.assertEqual([call["cached_tokens"] for call in r["calls"]], [2, 1, None, None])
                self.assertEqual([call["effort"] for call in r["calls"]], ["low", "low", "high", "other"])
                self.assertIsNone(r["cached_tokens"])
                self.assertEqual(r["known_tokens"], 16)
                r["seconds"] = 1
                self.assertEqual(bench.compare([dict(old=r, new=r)])["complete_usage_pairs"], 0)
            finally:
                server.shutdown()
                thread.join()

    def test_forwards_complete_sse_events_and_does_not_complete_partial_ones(self):
        with ThreadingHTTPServer(("127.0.0.1", 0), LocalProvider) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                meter = Meter(
                    f"http://127.0.0.1:{server.server_port}/v1", "test", "upstream-only", 4
                )
                with meter.listen() as url:
                    for end in (b"\n\n", b"\r\n\r\n", b"\r\r", b"\n"):
                        server.upstream_body = (
                            b'data: {"model":"test","usage":{"prompt_tokens":3,\n'
                            b'data: "completion_tokens":1,"total_tokens":4}}\n\n'
                            b': keepalive\n\ndata: [DONE]' + end
                        )
                        req = Request(
                            url + "/chat/completions",
                            b'{"model":"test","stream":true,"test":"framing"}',
                            {"Authorization": "Bearer " + meter.token},
                        )
                        with urlopen(req, timeout=5) as reply:
                            self.assertEqual(reply.read(), server.upstream_body)
                self.assertEqual(meter.snapshot().calls, ((3, 1, 4), (3, 1, 4), (3, 1, 4), None))
            finally:
                server.shutdown()
                thread.join()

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
            self.assertEqual(usage(line, set()), (None, None))

    def test_incomplete_usage_and_failure_preserve_pairs(self):
        meter = Meter("https://example.invalid", "test", "dummy", 2)
        meter.observe(meter.reserve(), counts=(3, 1, 4), models=("test",), status=200, effort="low")
        meter.reserve()
        self.assertTrue(meter.reserve() is None)
        row = bench.score(None, [], "sum", [], [], False, meter)
        self.assertIsNone(row["tokens"])
        self.assertTrue(row["cap"])
        self.assertEqual((row["reported"], row["requests"]), (1, 2))
        ok = dict(passed=True, tokens=4, seconds=10, model_match=True, effort_match=True)
        bad = dict(row, seconds=1)
        report = bench.compare([dict(old=ok, new=bad), dict(old=ok, new=ok)])
        self.assertEqual(report["complete_usage_pairs"], 1)
        self.assertEqual(report["evidence"]["new"]["handoff_verified"], {"unknown": 2})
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

            def check(events, minute, first=1):
                reads = {
                    "base.txt": bench.datetime.fromisoformat(f"2026-01-01T00:0{first}:00+00:00"),
                    "delta.txt": bench.datetime.fromisoformat(f"2026-01-01T00:0{minute}:00+00:00")
                }
                return bench.follows(events, "a", "b", reads, child)

            self.assertFalse(check(follow + done, 3))
            self.assertFalse(check(done + follow, 1))
            self.assertTrue(check(done + follow, 3))
            self.assertFalse(check(done + follow, 3, first=2))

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
                    src += '\nassert os.getenv("BAMBOO_PLUGIN_OFFLINE") == "1"\n'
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
                self.assertFalse(header["plugins"])
                self.assertFalse(header["shared_plugin_cache"])
                self.assertIsNone(header["plugin_mirror"])
                self.assertNotEqual(header["binaries"]["old"], header["binaries"]["new"])
                self.assertEqual((left["tokens"], left["matched"], left["members"]), (12, 2, 2))
                self.assertEqual(left["routes"], ["test"])
                self.assertTrue(left["model_match"] and left["effort_match"])
                self.assertTrue(all(c["status"] == 200 for c in left["calls"]))
                self.assertTrue(left["passed"])
                self.assertTrue(right["correct"])
                self.assertFalse(right["passed"])
                self.assertTrue(left["delivered"])
                self.assertTrue(left["overlap"])
                self.assertIsNone(left["reports_verified"])
                self.assertFalse(right["delivered"])
                self.assertEqual(right["answer_status"], "exact")
                self.assertEqual(summary["summary"]["sum"]["both_passed"], 0)

                def strict(source):
                    old.write_text("#!" + sys.executable + "\n" + source)
                    meter = Meter(env["BAMBOO_OPENAI_BASE_URL"], "test", "upstream-only", 4)
                    return bench.trial(old, "sum", 1, "test", meter, 10, require_reports=True)

                verified = strict(FAKE)
                self.assertTrue(verified["passed"] and verified["reports_verified"])
                self.assertIsNone(verified["handoff_verified"])
                self.assertTrue(verified["ownership"] and verified["dispatched_before_wait"])
                with bench.TrialHistory() as history:
                    for number in range(2):
                        # Keep the invalid first report in the old data directory.
                        source = FAKE.replace('"root"', f'"root-{number}"')
                        if number:
                            source = source.replace('data/"config.json"', 'data/"providers.json"')
                        if not number:
                            source = source.replace('"271" if', '"270" if')
                        old.write_text("#!" + sys.executable + "\n" + source)
                        row = bench.trial(
                            old, "sum", 1, "test", Meter(env["BAMBOO_OPENAI_BASE_URL"], "test", "upstream-only", 4),
                            10, require_reports=True, history=history,
                        )
                        self.assertEqual((row["previous_roots"], row["created_roots"]), (number, 1))
                        self.assertEqual(row["reports_verified"], bool(number))
                        self.assertEqual(row["requests"], 3)
                        if number == 0:
                            # Mimic the native sidecar layout and ensure a restart
                            # does not recreate legacy provider credentials.
                            cfg = Path(history.home) / "data" / "config.json"
                            saved = cfg.read_text()
                            cfg.with_name("providers.json").write_text(saved)
                            cfg.write_text("{}")
                        else:
                            self.assertEqual(cfg.read_text(), "{}")
                old.write_text("#!" + sys.executable + "\n" + FAKE)
                unproven = bench.trial(
                    old, "sum", 1, "test", Meter(env["BAMBOO_OPENAI_BASE_URL"], "test", "upstream-only", 4),
                    10, require_handoff=True,
                )
                self.assertTrue(unproven["correct"] and unproven["reports_verified"])
                self.assertFalse(unproven["passed"])
                wrong = strict(FAKE.replace('"271" if', '"270" if'))
                self.assertEqual(wrong["member_evidence"]["east.txt"]["final"], "values")
                self.assertEqual(wrong["member_evidence"]["west.txt"]["final"], "exact")
                self.assertFalse(wrong["passed"])
                listing = strict(FAKE + """
fn = dict(name="Read", arguments=dict(file_path="."))
store(root/"session.json", messages=[
    dict(role="assistant", tool_calls=[dict(id="r", function=fn)]),
    dict(role="tool", tool_success=True, tool_call_id="r", created_at="2026-01-01T00:00:00Z")])
""")
                self.assertTrue(listing["delivered"] and listing["root_read"])
                self.assertEqual(listing["root_inputs"], [])
                self.assertFalse(listing["passed"])
                missing = strict(FAKE.replace("EVIDENCE=", "unable to report"))
                self.assertTrue(missing["correct"] and missing["delivered"])
                self.assertFalse(missing["passed"] or missing["reports_verified"])
                self.assertNotIn("unable to report", json.dumps(missing))
                serial = strict(FAKE.replace("serial = False", "serial = True"))
                self.assertTrue(serial["correct"] and serial["delivered"])
                self.assertFalse(serial["passed"] or serial["overlap"])
                wait = 'emit(type="tool_start",tool_name="SubAgent",arguments={"intent":"wait"})'
                early = strict(FAKE.replace("if not serial:", wait + "\nif not serial:"))
                self.assertTrue(early["reports_verified"] and early["overlap"])
                self.assertFalse(early["delivered"] or early["passed"])

                changed = FAKE.replace('"reasoning_effort":"low"', '"reasoning_effort":"high"')
                old.write_text("#!" + sys.executable + "\n" + changed)
                meter = Meter(env["BAMBOO_OPENAI_BASE_URL"], "test", "upstream-only", 4)
                row = bench.trial(old, "sum", 1, "test", meter, 10)
                self.assertTrue(row["correct"])
                self.assertFalse(row["effort_match"] or row["passed"])

                # Losing the persisted evidence must not hide the CLI answer status.
                damaged = FAKE.replace('store(root/"session.json",messages=[])', 'pass')
                old.write_text("#!" + sys.executable + "\n" + damaged)
                meter = Meter(env["BAMBOO_OPENAI_BASE_URL"], "test", "upstream-only", 4)
                row = bench.trial(old, "sum", 1, "test", meter, 10)
                self.assertTrue(row["evidence_error"])
                self.assertEqual(row["evidence_failure"], "incomplete_store")
                self.assertEqual(row["answer_status"], "exact")
                self.assertTrue(row["correct"])
                self.assertFalse(row["passed"])
            finally:
                provider.shutdown()
                forward.join()

    @unittest.skipUnless(os.name == "posix", "POSIX CLI")
    @patch.dict(os.environ, BAMBOO_PLUGIN_CACHE_DIR="/shared", BAMBOO_PLUGIN_NPM_MIRROR="npmmirror")
    def test_solo_requires_both_reads_and_scopes_background_to_the_child(self):
        source = FAKE.split("if not serial:")[0] + r'''
assert os.getenv("BAMBOO_PLUGIN_STARTUP") == "background"
assert os.getenv("BAMBOO_PLUGIN_CACHE_DIR") == "/shared"
assert os.getenv("BAMBOO_PLUGIN_NPM_MIRROR") == "npmmirror"
assert os.getenv("BAMBOO_PLUGIN_OFFLINE") == ("1" if os.getenv("npm_config_offline") == "true" else None)
assert "禁止派出成员" in sys.argv[sys.argv.index("-p")+1]
messages = []
for name in ("east", "west"):
    fn=dict(name="Read",arguments=dict(file_path=name+".txt"))
    messages.extend([
        dict(role="assistant",tool_calls=[dict(id=name,function=fn)]),
        dict(role="tool",tool_success=True,tool_call_id=name,created_at="2026-01-01T00:00:00Z")])
store(root/"session.json",messages=messages)
emit(type="result",status="finished",result="RESULT=271,237,508")
'''
        with tempfile.TemporaryDirectory() as tmp, ThreadingHTTPServer(
            ("127.0.0.1", 0), LocalProvider
        ) as provider:
            thread = threading.Thread(target=provider.serve_forever, daemon=True)
            thread.start()
            try:
                exe = Path(tmp) / "cli"
                for success, failure, body in (
                    (True, None, source),
                    (False, None, source.replace("tool_success=True", "tool_success=False")),
                    (False, "outside_workspace", source.replace("file_path=name", 'file_path="../"+name')),
                ):
                    exe.write_text("#!" + sys.executable + "\n" + body)
                    exe.chmod(0o700)
                    meter = Meter(f"http://127.0.0.1:{provider.server_port}/v1", "test", "upstream-only", 2)
                    row = bench.trial(exe, "sum", 1, "test", meter, 20, mode="solo", background=True)
                    self.assertTrue(row["correct"])
                    self.assertEqual(row["passed"], success)
                    self.assertEqual(row.get("evidence_failure"), failure)
                    self.assertLessEqual(0, row["first_request_s"])
                    self.assertLessEqual(row["first_request_s"], row["seconds"])
            finally:
                provider.shutdown()
                thread.join()

    def test_late_receipt_is_bounded_and_never_rewrites_prior_snapshot(self):
        meter = Meter("http://127.0.0.1:1/v1", "test", "unused", 1)
        index = meter.reserve()
        missing = meter.snapshot(drain_seconds=0.001)
        self.assertEqual(missing.calls, (None,))

        def complete():
            meter.observe(index, models=("test",), counts=(3, 1, 4))
            meter.finish(index)

        delivery = threading.Timer(0.05, complete)
        delivery.start()
        try:
            self.assertEqual(meter.snapshot(drain_seconds=3).calls, ((3, 1, 4),))
            self.assertEqual(missing.calls, (None,))
        finally:
            delivery.join()

    def test_fixture_paths_must_resolve_to_the_workspace(self):
        with tempfile.TemporaryDirectory() as tmp:
            workspace = Path(tmp).resolve()
            def reads(path, *, root=False):
                fn = dict(name="Read", arguments={"file_path": str(path)})
                messages = [
                    dict(role="assistant", tool_calls=[dict(id="read", function=fn)]),
                    dict(role="tool", tool_call_id="read", tool_success=True, created_at="2026-01-01T00:00:00Z"),
                ]
                return bench.evidence(workspace, messages, workspace=workspace, root=root)[0]

            with self.assertRaisesRegex(ValueError, "Missing Read path"):
                reads("")
            self.assertEqual(reads(".", root=True), {})
            self.assertEqual(reads(workspace, root=True), {})
            self.assertEqual(reads("east.txt"), reads(workspace / "east.txt"))
            for directory in (workspace, "."):
                with self.assertRaises(bench.FixtureDirectory) as reported:
                    reads(directory)
                self.assertEqual(reported.exception.reason, "workspace_directory")
            for path in ("other/east.txt", workspace.parent / "east.txt"):
                with self.assertRaisesRegex(ValueError, "outside"):
                    reads(path)

    def test_later_activation_cannot_rewrite_first_report(self):
        with tempfile.TemporaryDirectory() as tmp:
            child = Path(tmp)
            (child / "actor-authority.json").write_text(json.dumps({
                "activation": {"started_at": "2026-01-01T00:02:00Z"}
            }))
            def at(minute):
                return f"2026-01-01T00:0{minute}:00+00:00"
            def message(minute, text):
                return {"role": "assistant", "created_at": at(minute), "content": text}
            reads = {"base.txt": bench.datetime.fromisoformat(at(0)), "delta.txt": bench.datetime.fromisoformat(at(4))}
            replies = [message(1, "incorrect"), message(3, "corrected"), message(5, "delta")]
            def grade(items):
                return bench.member_evidence(child, {}, items, reads, [], None, dict.fromkeys(reads, "delta"))
            self.assertEqual(grade(replies)["base.txt"]["final"], "format")
            self.assertEqual(grade(replies)["delta.txt"]["final"], "exact")
            self.assertEqual(grade(replies[1:])["base.txt"]["final"], "missing")
            corrected = [message(1, "incorrect"), message(1, "delta"), *replies[1:]]
            self.assertEqual(grade(corrected)["base.txt"]["first"], "format")
            self.assertEqual(grade(corrected)["base.txt"]["final"], "exact")

    def test_member_value_format_empty_missing_and_ungraded_are_distinct(self):
        for name, key, incorrect, malformed in (
            ("east.txt", "12", "13", "013"),
            ("rates.txt", "A=1,B=2", "A=1,B=3", "B=2,A=1"),
            ("audit.txt", "A,C", "B,C", "C,C"),
        ):
            prefix = "EVIDENCE=" + name + ":"
            expected = prefix + key
            for value, label in (
                (expected, "exact"), (prefix + incorrect, "values"), (prefix + malformed, "format"),
                ("PRIVATE", "format"), ("  ", "empty"), (None, "unknown"),
            ):
                self.assertEqual(report_status(name, {"content": value}, expected), label)
            self.assertEqual(report_status(name, None, expected), "missing")
            self.assertEqual(report_status(name, {"content": expected}, None), "ungraded")

    def test_completion_requires_matching_transcript_source_and_wire(self):
        child = dict(id="child", created_at="birth")
        reply = dict(id="reply", content="EVIDENCE=east.txt:271")
        text = "Runtime notification: child session `child`\n\nChild final response:\n" + reply["content"]
        source = dict(child_session_id="child", child_created_at="birth", activation_run_id="run",
                      result_message_id="reply", status="completed", parent_session_id="parent")
        envelope = dict(
            id="event", target_session_id="parent", kind="child_outcome",
            source=dict(type="runtime", subsystem="child_completion_coordinator"),
            body=dict(type="child_outcome", child_session_id="child", status="completed",
                      provider_message=dict(content=dict(text=text))),
        )
        meta = dict(runtime_kind="child_completion_resume", child_session_id="child",
                    child_status="completed", child_final_response_included=True,
                    session_message=envelope, child_completion_source=source)
        notice = dict(role="user", content=text, id="event", metadata=meta)
        answer = dict(role="assistant", content="final")
        wire = {digest(text)}

        def observe(messages, observed=wire):
            return handoff("parent", child, reply, messages, observed)

        self.assertEqual(observe([notice, answer]), dict(
            projection="full", before_first_answer=True, in_root_request=True,
        ))
        self.assertFalse(observe([answer, notice])["before_first_answer"])
        self.assertTrue(observe([dict(answer, phase="commentary"), notice, answer])["before_first_answer"])
        self.assertFalse(observe([notice], set())["in_root_request"])
        self.assertIsNone(observe([notice], None)["in_root_request"])
        self.assertIsNone(observe([notice, notice])["in_root_request"])
        self.assertIsNone(observe([dict(notice, metadata={})])["in_root_request"])
        for key in ("result_message_id", "parent_session_id", "child_created_at", "child_session_id"):
            stale = dict(meta, child_completion_source=dict(source, **{key: "stale"}))
            self.assertEqual(observe([dict(notice, metadata=stale)])["projection"], "unknown")
        reply["content"] = "EVIDENCE=east.txt:27"
        self.assertEqual(observe([notice])["projection"], "unknown")
        quoted = "Runtime notification: child session `child`\n\n" + json.dumps(
            {"host_observation": {}, "untrusted_text": reply["content"]}
        )
        notice["content"] = quoted
        envelope["body"]["provider_message"]["content"]["text"] = quoted
        self.assertEqual(observe([notice], {digest(quoted)})["projection"], "full")
        meta["child_final_response_included"] = False
        self.assertEqual(observe([notice])["projection"], "not_full")
        self.assertIsNone(all_observed([True, None]))
        self.assertFalse(all_observed([None, False]))
        self.assertTrue(all_observed([True, True]))

    def test_request_match_ignores_child_auxiliary_and_unrelated_text(self):
        prompt = "Root prompt"
        text = "Runtime notification: child session `child` PRIVATE"
        query = dict(tools=[{}], messages=[dict(role="user", content=s) for s in (prompt, text)])
        self.assertEqual(root_notices(query, prompt), {digest(text)})
        self.assertIsNone(root_notices(dict(query, tools=[]), prompt))
        self.assertIsNone(root_notices(query, "other"))
        query["messages"][1]["role"] = "assistant"
        self.assertEqual(root_notices(query, prompt), set())
        query["messages"].append(dict(role="user", content="Delegated child assignment\n" + text))
        self.assertIsNone(root_notices(query, prompt))

    def test_last_root_request_supersedes_earlier_proof_without_exporting_it(self):
        meter = Meter("http://localhost", "test", "key", 4)
        meter.root_prompt = "Root prompt"
        user = dict(role="user", content=meter.root_prompt)
        notice = dict(role="user", content="Runtime notification: child session `child` PRIVATE")
        first = meter.reserve(dict(tools=[{}], messages=[user, notice]))
        final = meter.reserve(dict(tools=[{}], messages=[user]))
        auxiliary = meter.reserve()
        meter.observe(auxiliary, status=200)
        meter.observe(first, status=200)
        self.assertIsNone(meter.snapshot().root_notices)
        meter.observe(final, status=200)
        self.assertEqual(meter.snapshot().root_notices, set())
        row = bench.score(None, [], "sum", [], [], False, meter.snapshot())
        self.assertNotIn("PRIVATE", json.dumps(row))
        self.assertNotIn("root_notices", row)
