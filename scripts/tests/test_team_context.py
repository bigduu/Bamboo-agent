"""Request breakdown and isolated dispatch variations for Team diagnostics."""
from io import BytesIO
import json
from pathlib import Path
import sys
from threading import Lock
import time
from types import SimpleNamespace
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from team_context import DREAM_PROMPTS, context_outcomes, dispatch_context, read_context, request_context
from team_context_probe import EventBuffer, perturb, tool_fragments
from team_read_failure_benchmark import MISSING, miss
from team_stream_check import SilentMember
from team_interruption_benchmark import PrivatePause, assignment, matches_prefix
sys.path.pop(0)


def stream(name, args):
    content = json.dumps(args)
    parts = []
    for i, s in enumerate([content[:7], content[7:]]):
        tool = dict(index=0, function=dict(name=name if not i else "", arguments=s))
        parts.append(dict(choices=[dict(delta=dict(tool_calls=[tool]))]))
    return parts


class TeamContext(unittest.TestCase):
    def test_path_failure_only_changes_one_real_read_in_its_temporary_workspace(self):
        workspace = Path.cwd() / "synthetic"
        target = workspace / "a.txt"
        remaining = {"a.txt": 1}

        def request(name, path):
            parts = stream(name, {"file_path": str(path)})
            parts[0]["choices"][0]["delta"]["tool_calls"][0]["id"] = "read"
            return parts

        parts = request("Read", target)
        self.assertEqual(miss(parts, workspace, remaining), "a.txt")
        tool, args, _ = next(tool_fragments(parts))
        self.assertEqual(tool, "Read")
        self.assertEqual(args, {"file_path": str(workspace / MISSING / "a.txt")})
        self.assertEqual(remaining, {"a.txt": 0})
        self.assertIsNone(miss(request("Read", target), workspace, remaining))
        for tool, path in [("Write", target), ("Read", target.parent.parent / "a.txt"),
                           ("Read", "a.txt"), ("Read", workspace / "b.txt")]:
            sample = request(tool, path)
            copy = json.dumps(sample)
            self.assertIsNone(miss(sample, workspace, {"a.txt": 1}))
            self.assertEqual(json.dumps(sample), copy)

    def test_repeated_read_errors_do_not_create_a_new_tool_request(self):
        workspace = Path.cwd()
        remaining = {"a.txt": 2}
        for expected in ["a.txt", "a.txt", None]:
            parts = stream("Read", {"file_path": str(workspace / "a.txt")})
            parts[0]["choices"][0]["delta"]["tool_calls"][0]["id"] = "read"
            self.assertEqual(miss(parts, workspace, remaining), expected)
            self.assertEqual(len(list(tool_fragments(parts))), 1)
            self.assertIsNone(miss(parts, workspace, remaining))
        self.assertEqual(remaining["a.txt"], 0)

    def test_path_failure_rejects_unidentified_and_batched_calls(self):
        workspace = Path.cwd()
        parts = stream("Read", {"file_path": str(workspace / "a.txt")})
        allowance = {"a.txt": 2}
        self.assertIsNone(miss(parts, workspace, allowance))
        calls = parts[0]["choices"][0]["delta"]["tool_calls"]
        calls[0]["id"] = "one"
        calls.append(dict(index=1, id="two", function=dict(name="Read", arguments="{}")))
        self.assertIsNone(miss(parts, workspace, allowance))
        self.assertEqual(allowance, {"a.txt": 2})

    def test_pause_only_forwards_one_unfinished_private_delta(self):
        def frame(delta, stop=None):
            return b"data: " + json.dumps(dict(choices=[dict(delta=delta,finish_reason=stop)])).encode() + b"\n"

        first = frame(dict(reasoning_content="synthetic"))
        tool = dict(index=0, type="function", function=dict(name="Read", arguments=""))
        prefix = frame(dict(tool_calls=[tool]))
        self.assertTrue(matches_prefix(prefix, "arguments"))
        self.assertFalse(matches_prefix(prefix, "private"))
        self.assertTrue(matches_prefix(first, "private"))
        self.assertFalse(matches_prefix(first, "range"))
        for data in (b": ping\n", b"data: null", b"data: [DONE]", first[:8], frame(dict(content="answer")),
                     frame(dict(reasoning="text",content="also text")), frame(dict(reasoning="test"),"stop"),
                     frame(dict(tool_calls=[dict(tool,function=dict(name="Read",arguments="{}"))])),
                     frame(dict(tool_calls=[tool,tool]))):
            for stage in ("private", "arguments"):
                self.assertFalse(matches_prefix(data,stage))
        handler = PrivatePause.__new__(PrivatePause)
        handler.server = SimpleNamespace(meter=SimpleNamespace(lock=Lock(), first_request_at=time.monotonic(),stage="private"))
        handler.lost, handler.progress, handler.sent_prefix, handler.wfile = True, {}, False, BytesIO()
        for data in (first, first, prefix, frame(dict(content="result")), b"data: [DONE]"):
            handler.relay(data)
        self.assertEqual(handler.wfile.getvalue(), first + b"\n")
        self.assertNotIn("synthetic", str(handler.progress))
        self.assertEqual(assignment([dict(role="user", content="read a.txt")], ("a.txt","b.txt")), "a.txt")
        self.assertIsNone(assignment([dict(role="user",content="read a.txt/b.txt")], ("a.txt","b.txt")))

    def test_withheld_heartbeat_is_not_a_delta_or_a_delivered_report(self):
        handler = SilentMember.__new__(SilentMember)
        handler.server = SimpleNamespace(meter=SimpleNamespace(lock=Lock(), first_request_at=time.monotonic()))
        handler.lost, handler.progress = True, {}
        for frame in (b": ping\n", b"data: \xff", b"data: null", b'data: {"choices":[{"delta":{"role":"assistant"}}]}'):
            handler.relay(frame)
        self.assertEqual(set(handler.progress), {"withheld", "first_wire_ms"})
        for key in ("content", "reasoning_content", "reasoning", "tool_calls"):
            handler.progress.pop("first_delta_ms", None)
            data = dict(choices=[dict(delta={key: "NEVER-EXPORT"})])
            handler.relay(b"data: " + json.dumps(data).encode())
            self.assertGreaterEqual(handler.progress["first_delta_ms"], handler.progress["first_wire_ms"])
            self.assertNotIn("NEVER-EXPORT", json.dumps(handler.progress))

    def test_editing_events_cannot_hold_headers_back_or_duplicate_them(self):
        header = b"HTTP/1.0 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
        for split in (0, 6, len(header)-1, len(header)):
            out = BytesIO()
            buf = EventBuffer(out)
            buf.write(header[:split])
            buf.write(header[split:] + b"data: draft\n")
            self.assertTrue(buf.started)
            self.assertEqual(out.getvalue(), header)
            buf.write(b"\n")
            self.assertEqual(buf.getvalue(), b"data: draft\n\n")
            self.assertTrue(buf.deliver(b"data: altered\n\n"))
            self.assertEqual(out.getvalue(), header + b"data: altered\n\n")
        out = BytesIO()
        partial = EventBuffer(out)
        partial.write(header[:-1])
        self.assertFalse(partial.started)
        self.assertTrue(partial.deliver(b"ignored"))
        self.assertEqual(out.getvalue(), header[:-1])

    def test_request_counts_serialize_without_content(self):
        message = dict(tools=[dict(function=dict(name="Read", description="DO-NOT-EXPORT"))],
                       messages=[dict(role="system", content="DO-NOT-EXPORT"),
                                 dict(role="user", content="sensitive file; Host transport protocol")])
        measured = request_context(message)
        self.assertGreater(measured["message_bytes"], measured["system_bytes"])
        self.assertEqual(measured["tool_count"], 1)
        self.assertTrue(measured["read_only"])
        self.assertFalse(measured["receipt_hint"])
        self.assertFalse(measured["dispatch_only"])
        self.assertNotIn("DO-NOT-EXPORT", json.dumps(measured))
        self.assertNotIn("sensitive", json.dumps(measured))
        data = dispatch_context(dict(role="hidden", message="[tag] private file"))
        self.assertTrue(data["tagged"])
        self.assertEqual(data["role"], "other")
        self.assertNotIn("private", json.dumps(data))

    def test_dream_classification_requires_exact_prompt_and_route(self):
        for prompt, label in DREAM_PROMPTS.items():
            m = dict(messages=[dict(role="system", content=prompt), dict(role="user", content="PRIVATE")])
            self.assertEqual(request_context(m)["auxiliary_kind"], label)
            self.assertNotIn("PRIVATE", json.dumps(request_context(m)))
            with_tools = dict(m, tools=[dict(function=dict(name="SubAgent"))])
            self.assertIsNone(request_context(with_tools)["auxiliary_kind"])
            m["messages"][0]["content"] += "!"
            self.assertIsNone(request_context(m)["auxiliary_kind"])
            m["messages"].reverse()
            self.assertIsNone(request_context(m)["auxiliary_kind"])

    def test_dream_sources_only_report_before_or_after_launch(self):
        prompt = next(iter(DREAM_PROMPTS))
        template = "### Session 1\n- id: source-session-0001\n- title: PRIVATE\n- kind: Root\n- updated_at: "
        text = template + "1970-01-01T00:00:01Z\n" + template + "1970-01-01T00:00:02+00:00\n"
        packet = dict(messages=[dict(role="system", content=prompt), dict(role="user", content=text)])
        measured = request_context(packet, 2.0)
        self.assertEqual(measured["dream_sources"], {"current": 1, "previous": 1})
        self.assertNotIn("1970", json.dumps(measured))
        self.assertNotIn("PRIVATE", json.dumps(measured))
        packet["messages"][1]["content"] = template + "invalid"
        self.assertIsNone(request_context(packet, 2.0)["dream_sources"])

    def test_notice_and_dispatch_telemetry_does_not_emit_contents_or_mask_rule_changes(self):
        note = "Runtime notification: child session `PRIVATE` finished."
        messages = [dict(role="user", content=s) for s in
                    [note, note + "\n\nChild typed result:\n{}", "Host redelivery from the admitted result. " + note]]
        field = dict(type="string", description="PRIVATE")
        fn = dict(name="SubAgent", description="default", parameters=dict(properties=dict(role=field)))
        packet = dict(messages=messages, tools=[dict(function=fn)])
        initial = request_context(packet)
        self.assertNotIn("PRIVATE", json.dumps(initial))
        self.assertEqual(set(initial["prompt_sizes"]), {"notice", "typed_notice", "redelivery"})
        fn["description"] = field["description"] = "changed"
        self.assertEqual(initial["dispatch_rules"], request_context(packet)["dispatch_rules"])
        self.assertEqual(field["description"], "changed")
        field["maxLength"] = 1
        self.assertNotEqual(initial["dispatch_rules"], request_context(packet)["dispatch_rules"])
        fn["name"] = "custom"
        self.assertIsNone(request_context(packet)["dispatch_rules"])

    def test_request_size_keys_are_fixed_even_for_malformed_metadata(self):
        m = dict(messages=[dict(role="user", content="context_type: sensitive_header"),
                           dict(role="private_role", content="x"),
                           dict(role="user", content="Host\ncontext_type: workspace\nprivate")])
        stats = request_context(m)
        self.assertEqual(set(stats["prompt_sizes"]), {"user", "other", "workspace"})
        self.assertNotIn("private", json.dumps(stats))
        self.assertNotIn("sensitive", json.dumps(stats))

    def test_report_marker_is_independent_of_accuracy_and_reuse(self):
        def read(name, reply):
            request = dict(id="read", function=dict(name="Read", arguments=json.dumps(dict(file_path=name))))
            return [dict(role="assistant", tool_calls=[request]),
                    dict(role="tool", tool_call_id="read", tool_success=True),
                    dict(role="assistant", content=reply, metadata={"team_report": {"retried": True}})]
        history = read("base.txt", "other") + read("delta.txt", "EVIDENCE=delta.txt:A=12")
        base = read_context(history, "base.txt", "EVIDENCE=base.txt:A=11")
        self.assertTrue(base["marked"])
        self.assertEqual(base["status"], "format")
        self.assertFalse(base["sum_checked"] or base["copy_checked"])
        history[2]["metadata"]["team_report"]["copy_checked"] = True
        self.assertTrue(read_context(history, "base.txt", "x")["copy_checked"])
        self.assertFalse(read_context(history, "delta.txt", "x")["copy_checked"])
        self.assertEqual(read_context(history, "delta.txt", "EVIDENCE=delta.txt:A=12")["status"], "exact")
        history[1]["tool_success"] = False
        self.assertIsNone(read_context(history, "base.txt", "x"))

    def test_host_origin_requires_a_matching_executed_read(self):
        request = dict(id="call_host", function=dict(name="Read", arguments='{"file_path":"/work/x.log"}'))
        call = dict(role="assistant", tool_calls=[request])
        result = dict(role="tool", tool_call_id="call_host", tool_success=True,
                      metadata=dict(tool_name="Read", success=True, direct_read_activation="live"))
        def selected():
            return read_context([call, result], "x.log", "")["host_first_read"]
        self.assertFalse(selected())
        call["metadata"] = dict(tool_origin="host_first_read")
        self.assertTrue(selected())
        request["function"]["arguments"] = '{"file_path":"/work/x.log","limit":1}'
        self.assertFalse(selected())
        request["function"]["arguments"] = '{"file_path":"/work/x.log"}'
        result["metadata"].clear()
        self.assertFalse(selected())

    def test_incomplete_review_is_not_hidden_by_the_other_worker(self):
        context = request_context({"tools": [dict(function=dict(name="Read"))]})
        trial = dict(case="skip_review", kind="reuse", row=dict(
            calls=[dict(route="child", counts=(101, 2, 103), context=context),
                   dict(route="child", counts=None, context=context)],
            recovery=dict(confirmed=True, receipt_count=2,
                          formats={"base.txt": {}, "delta.txt": {}},
                          activation={"audit.txt": {"read": {"marked": True, "ranged": 1}}})))
        rows = context_outcomes({(1, "skip_review"): trial},
                                {"reuse": ["base.txt", "audit.txt", "delta.txt"]})
        review = rows["review"]
        self.assertEqual((review["expected"], review["exact_validated"], review["confirmed"]), (3, 2, 0))
        self.assertEqual((review["review_marked"], review["review_exact"], review["review_confirmed"]), (1, 0, 0))
        self.assertEqual((review["child"]["measured"], review["child"]["requests"]), (1, 2))
        self.assertEqual(review["child"]["known_input"], 101)
        self.assertEqual(review["complete_notices"], 0)
        trial["row"]["recovery"].update(validated_notices=3, receipt_count=3)
        complete = context_outcomes({(1, "skip_review"): trial},
                                    {"reuse": ["base.txt", "audit.txt", "delta.txt"]})["review"]
        self.assertEqual((complete["validated_notices"], complete["complete_notices"]), (3, 1))
        self.assertEqual(complete["review_confirmed"], 0)

    def test_role_change_preserves_the_task_and_never_replaces_a_target(self):
        task = "[review] Check audit.txt"
        parts = stream("SubAgent", dict(message=task, role="explorer"))
        self.assertEqual(perturb(parts, "default", True, False, False), 1)
        _, args, _ = next(tool_fragments(parts))
        self.assertEqual(args, {"message": task})
        parts = stream("SubAgent", dict(message=task, target="person"))
        self.assertEqual(perturb(parts, "explorer", True, False, False), 0)
        self.assertEqual(perturb(parts, "period", True, False, False), 0)

    def test_only_selected_initial_review_read_gets_bounded(self):
        parts = stream("Read", {"file_path": "audit.txt"})
        self.assertEqual(perturb(parts, "partial", False, False, False), 0)
        self.assertEqual(perturb(parts, "partial", False, True, False), 1)
        self.assertEqual(next(tool_fragments(parts))[1], dict(file_path="audit.txt", limit=1))
        self.assertEqual(perturb(stream("Read", {"file_path": "other.txt"}), "limit", False, True, False), 0)

    def test_reviewer_role_only_applies_to_independent_launch(self):
        for case in ("direct_reviewer", "reviewer", "reviewer_bad"):
            task = "[review] Inspect audit.txt"
            parts = stream("SubAgent", dict(message=task, role="explorer"))
            self.assertEqual(perturb(parts, case, True, False, False), 1)
            self.assertEqual(next(tool_fragments(parts))[1], dict(message=task, role="reviewer"))
            for args in [dict(message=task, target="person"), dict(message="[owner] Inspect audit.txt"),
                         dict(message="[review] Inspect base.txt"), dict(message=task, intent="inspect")]:
                self.assertFalse(perturb(stream("SubAgent", args), case, True, False, False))

    def test_single_default_owner_does_not_modify_review_or_followup(self):
        task = "[owner] Read base.txt"
        parts = stream("SubAgent", dict(message=task, role="explorer"))
        self.assertEqual(perturb(parts, "default_owner", True, False, False), 1)
        self.assertEqual(next(tool_fragments(parts))[1], dict(message=task))
        for args in (dict(message="[review] Check audit.txt"), dict(message=task, target="a"),
                     dict(message=task, intent="inspect"), dict(message="[owner] Check other.txt")):
            self.assertEqual(perturb(stream("SubAgent", args), "default_owner", True, False, False), 0)

    def test_followup_range_separates_first_read_and_full_retry(self):
        parts = stream("Read", {"file_path": "delta.txt"})
        self.assertEqual(perturb(parts, "followup_range", True, True, False), 0)
        self.assertEqual(perturb(parts, "followup_range", False, True, False), 1)
        self.assertEqual(next(tool_fragments(parts))[1], dict(file_path="delta.txt", limit=1))
        retry = stream("Read", {"file_path": "delta.txt"})
        self.assertEqual(perturb(retry, "followup_range", False, False, False), 0)
        self.assertEqual(next(tool_fragments(retry))[1], dict(file_path="delta.txt"))

    def test_bad_label_edits_one_selected_child_draft(self):
        parts = [dict(choices=[dict(index=0, delta=dict(content=s))])
                 for s in ("EVIDENCE=audit", ".txt:A,B")]
        self.assertEqual(perturb(parts, "reviewer_bad", True, False, True), 0)
        self.assertEqual(perturb(parts, "reviewer_bad", False, False, False), 0)
        self.assertEqual(perturb(parts, "reviewer_bad", False, False, True), 1)
        self.assertEqual("".join(x["choices"][0]["delta"]["content"] for x in parts),
                         "EVIDENCE=wrong.txt:A,B")

    def test_combined_fault_slices_only_the_non_target_sibling(self):
        for case in ("sibling_clean", "sibling_budget", "sibling_truncate", "sibling_drop"):
            other = stream("Read", dict(file_path="/test/west.txt"))
            target = stream("Read", dict(file_path="/test/east.txt"))
            self.assertEqual(perturb(target, case, False, True, False, "west.txt"), 0)
            self.assertEqual(perturb(other, case, False, True, False, "west.txt"), 1)
            self.assertEqual(next(tool_fragments(other))[1], dict(file_path="/test/west.txt", limit=1))
            self.assertEqual(perturb(other, case, False, False, False, "west.txt"), 0)

    def test_separate_repeated_range_refusal_is_scoped_to_audit_only(self):
        for name in ("base.txt", "delta.txt", "unknown.txt"):
            self.assertEqual(perturb(stream("Read", dict(file_path=name)), "range_twice", False, False, True), 0)
        again = stream("Read", dict(file_path="audit.txt"))
        self.assertEqual(perturb(again, "range_twice", False, False, True), 1)

    def test_numeric_probes_keep_the_shape_and_do_not_synthesize_a_value(self):
        def draft(s):
            return [dict(choices=[dict(index=0, delta=dict(content=s))])]
        for case in ("wrong_value", "wrong_value_twice"):
            parts = draft("EVIDENCE=delta.txt:R=-2,V=17")
            self.assertEqual(perturb(parts, case, True, False, True), 0)
            self.assertEqual(perturb(parts, case, False, False, False), 0)
            self.assertEqual(perturb(parts, case, False, False, True), 1)
            self.assertEqual(parts[0]["choices"][0]["delta"]["content"], "EVIDENCE=delta.txt:R=998,V=17")
            for s in ("EVIDENCE=delta.txt:", "EVIDENCE=base.txt:R=10", "R=1", ""):
                self.assertEqual(perturb(draft(s), case, False, False, True), 0)

    def test_duplicate_read_probe_only_alters_a_real_single_followup(self):
        for case in ("repeated_read", "peer_read", "repeated_read_twice"):
            parts = stream("Read", {"file_path": "/fixture/delta.txt"})
            self.assertFalse(perturb(parts, case, False, True, False))
            parts[0]["choices"][0]["delta"]["tool_calls"][0]["id"]="call_first"
            self.assertFalse(perturb(parts, case, True, True, False))
            self.assertFalse(perturb(parts, case, False, False, True))
            self.assertEqual(perturb(parts, case, False, True, False),1)
            self.assertFalse(perturb(parts, case, False, True, False))
            calls = list(tool_fragments(parts))
            self.assertEqual([v[0] for v in calls], ["Read","Read"])
            self.assertEqual(calls[0][1]["file_path"],"/fixture/delta.txt")
            target = "audit.txt" if case=="peer_read" else "delta.txt"
            self.assertEqual(calls[1][1]["file_path"],"/fixture/"+target)

    def test_parent_arithmetic_probe_keeps_the_complete_receipts_and_all_other_fields(self):
        ack = "ACK 012300 025031 712342\n"
        def frames(prefix):
            return [dict(choices=[dict(index=0, delta=dict(content=s))]) for s in (prefix, "RESULT=15,12,-6")]
        for case in ("wrong_total", "wrong_total_twice"):
            parts = frames(ack)
            self.assertFalse(perturb(parts, case, False, False, True))
            self.assertFalse(perturb(frames("ACK 012300 025031\n"), case, True, True, False))
            self.assertTrue(perturb(parts, case, True, True, False))
            self.assertEqual(parts[0]["choices"][0]["delta"]["content"], ack+"RESULT=15,12,994")
            self.assertEqual(parts[1]["choices"][0]["delta"]["content"], "")

    def test_integer_layout_injections_require_two_receipts_and_three_existing_fields(self):
        ack = "ACK 123409 003102\r\n"
        def frame(s):
            return [dict(choices=[dict(index=0, delta=dict(content=s))])]
        draft = ack + "RESULT=-4,7,-3"
        for name, expected in (("short_budget", "-4,7"), ("long_answer", "-4,7,-3,-3"),
                               ("fractional_answer", "-4,7,-3.5")):
            for suffix in ("", "_twice"):
                case = name + suffix
                for invalid in (draft.replace(" 003102", ""), draft+",1", draft[:-3], draft+".0"):
                    self.assertFalse(perturb(frame(invalid), case, True, False, False))
                parts = frame(draft)
                self.assertFalse(perturb(parts, case, False, False, False))
                self.assertTrue(perturb(parts, case, True, False, False))
                self.assertEqual(parts[0]["choices"][0]["delta"]["content"], ack+"RESULT="+expected)

    def test_copy_and_sum_probes_only_touch_the_assigned_member_after_its_read(self):
        def draft(s):
            return [dict(choices=[dict(index=0, delta=dict(content=s))])]
        for scenario, name, value in (("wrong_sum", "east", "-3"), ("wrong_copy", "rates", "B=-3,A=2"),
                                      ("wrong_initial", "base", "M=-3"), ("wrong_selected", "items", "C=-3")):
            for suffix in ("", "_twice"):
                case = scenario + suffix
                text = f"EVIDENCE={name}.txt:{value}"
                parts = draft(text)
                self.assertFalse(perturb(parts, case, True, False, True))
                self.assertFalse(perturb(parts, case, False, True, False))
                self.assertFalse(perturb(draft(text.replace(name+".txt", "other.txt")), case, False, False, True))
                self.assertFalse(perturb(draft(text.replace("-3", "n/a").replace("A=2","")), case, False, False, True))
                self.assertEqual(perturb(parts, case, False, False, True), 1)
                self.assertEqual(parts[0]["choices"][0]["delta"]["content"], text.replace("-3", "997"))

    def test_missing_key_drops_one_existing_label_without_changing_the_format(self):
        def draft(s):
            return [dict(choices=[dict(index=0, delta=dict(content=s))])]
        for case in ("missing_key", "missing_key_twice"):
            for original in ("EVIDENCE=audit.txt:A,D,Y", "EVIDENCE=audit.txt:A,D"):
                parts = draft(original)
                self.assertEqual(perturb(parts, case, False, False, True), 1)
                self.assertEqual(parts[0]["choices"][0]["delta"]["content"], original[:-2])
            for s in ("EVIDENCE=delta.txt:A,D", "EVIDENCE=audit.txt:B", "EVIDENCE=audit.txt:R=3,Z=2"):
                self.assertEqual(perturb(draft(s), case, False, False, True), 0)
