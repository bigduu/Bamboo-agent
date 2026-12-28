"""Tests for the diagnostics and accounting, without a CLI or external provider."""

import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import team_fault_benchmark as bench
from team_evidence import diagnose, digest, root_notices
from team_gateway import OutputLimit, usage

sys.path.pop(0)


def member(state="full", **fields):
    return dict(dict(first="exact", final="exact", projection="full",
                     in_root_request=state == "full", wire_state=state), **fields)


def team(**members):
    return dict(member_evidence={k + ".txt": v for k, v in members.items()},
                members=len(members), root_answers=1, new_assignments=len(members),
                correct=True, evidence_error=False, exit_code=0, cap=False,
                timeout=False, model_match=True, effort_match=True, tokens=40,
                reuse_verified=None)


class TeamFaultTests(unittest.TestCase):
    def test_limit_is_bound_to_the_receipt_and_complete_streamed_answer(self):
        probe = OutputLimit(dict(messages=[
            dict(role="tool", tool_call_id="previous"),
            dict(role="tool", tool_call_id="fresh"), dict(role="user", content="guide")
        ]))
        for chunk in [
            dict(choices=[dict(delta=dict(content="sub"))]),
            dict(choices=[dict(delta=dict(content="total"), finish_reason="length")]),
            dict(choices=[], usage=dict(prompt_tokens=3, completion_tokens=1, total_tokens=4)),
        ]:
            usage(json.dumps(chunk).encode(), set(), probe)
        self.assertEqual(probe.key(), (digest("fresh"), digest("subtotal")))
        self.assertNotEqual(probe.key(), (digest("previous"), digest("subtotal")))
        usage(b"broken", set(), probe)
        self.assertIsNone(probe.key())

    def test_normal_finish_and_tool_output_do_not_prove_token_exhaustion(self):
        for choice in [
            dict(message=dict(content="short"), finish_reason="stop"),
            dict(delta=dict(tool_calls=[{}]), finish_reason="length"),
        ]:
            probe = OutputLimit(dict(messages=[dict(role="tool", tool_call_id="tool")]))
            probe.observe(dict(choices=[choice]))
            self.assertIsNone(probe.key())
        row = team(east=member(final="values"), west=member())
        self.assertEqual(diagnose("sum", row), [])
        row["member_evidence"]["east.txt"]["output_limited"] = True
        self.assertEqual(diagnose("sum", row), [("output_limit", "east.txt")])
        for flag in ("timeout", "cap", "evidence_error"):
            self.assertEqual(diagnose("sum", dict(row, **{flag: True})), [])

    def test_wire_matches_distinguish_clipping_from_rewriting(self):
        head = "Runtime notification: child session `a` finished.\n"
        answer = "EVIDENCE=east.txt:1234"
        original = head + answer + "\n\nInstruction"
        for text, label in (
            (original, "full"), (original + "\n", "whitespace"),
            (" " + original, "whitespace"), (head + answer, "changed"),
            (head + answer[:-1], "truncated"), (original[:-5], "changed"),
            (head + "another result", "changed"), (head.replace("`a`", "`b`") + answer, "absent"),
        ):
            request = dict(tools=[{}], messages=[dict(role="user", content=s) for s in ["prompt", text]])
            proof = root_notices(request, "prompt")
            self.assertEqual(proof.compare(original, answer), label)

    def test_missing_telemetry_and_content_changes_are_not_delivery_failures(self):
        for state in (None, "changed", "whitespace"):
            self.assertEqual(diagnose("sum", team(east=member(state), west=member())), [])
        self.assertEqual(diagnose("sum", team(east=member("absent"), west=None)), [])
        self.assertEqual(diagnose("sum", team(east=member(), west=member("absent"))),
                         [("handoff_missing", "west.txt")])
        self.assertEqual(diagnose("sum", team(east=member("truncated"), west=member())),
                         [("result_truncated", "east.txt")])

    def test_protocol_must_require_review_and_reuse(self):
        row = team(base=member(), audit=None, delta=member())
        row.update(members=1, new_assignments=1, delta_same_worker=True)
        self.assertEqual(diagnose("reuse", row), [("review_omitted", "audit.txt")])
        self.assertEqual(diagnose("sum", row), [])
        self.assertEqual(diagnose("reuse", dict(row, new_assignments=2)), [])
        self.assertEqual(diagnose("reuse", dict(row, delta_same_worker=None)), [])
        self.assertEqual(diagnose("reuse", dict(row, delta_same_worker=False)),
                         [("reuse_mismatch", "delta.txt")])

    def test_denominators_wrong_member_abstention_and_duplicate_alerts(self):
        def record(kind, condition, target, predictions):
            return dict(kind=kind, condition=condition, target=target, row=predictions)
        alert = ("output_limit", "east.txt")
        rows = [
            record("sum", "budget", "east.txt", [alert, alert]),
            record("sum", "budget", "west.txt", [alert]),
            record("sum", "budget", "east.txt", []),
            record("sum", "clean", "east.txt", [alert]),
            record("reuse", "clean", "base.txt", []),
        ]
        report = bench.measure(rows, lambda kind, row: row)
        stats = report["by_fault"]["output_limit"]
        self.assertEqual((stats["correct"], stats["exposed"], stats["abstained"]), (1, 3, 1))
        self.assertEqual((stats["false_positives"], stats["unexposed"]), (1, 1))
        self.assertEqual((report["off_target"], report["control_alerts"]), (1, 1))
        self.assertIsNone(report["by_fault"]["review_omitted"]["accuracy"])

    def test_complete_matched_design_is_required_for_replay(self):
        cases = list(bench.schedule([11, 12]))
        self.assertEqual(len(set(cases)), 18)
        for condition in ("budget", "drop", "truncate"):
            self.assertEqual({name for _, _, c, name in cases if c == condition}, {"east.txt", "west.txt"})
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            bench.summary([], [11])

    def test_tool_free_answer_requires_task_notice_and_live_protocol(self):
        prompt = dict(role="user", content="task")
        note = dict(role="user", content="Runtime notification: child session `x`\nbody")
        guide = dict(role="user", content="Host transport protocol (first line removed before display): ACK")
        replay = dict(role="user", content="Host redelivery from the admitted result.\nbody")
        self.assertEqual(root_notices(dict(messages=[prompt, note, guide]), "task"),
                         {digest(note["content"])})
        self.assertEqual(root_notices(dict(messages=[prompt, replay, guide]), "task"), set())
        for messages in ([prompt, note], [guide, note], [prompt, guide], [prompt, note, guide,
                         dict(role="user", content="Delegated child assignment\ntext")]):
            self.assertIsNone(root_notices(dict(messages=messages), "task"))

    def test_incomplete_or_structured_messages_do_not_prove_absence(self):
        request = dict(tools=[{}], messages=[dict(role="user", content="prompt"),
                                           dict(role="user", content=[dict(text="child")])])
        self.assertIsNone(root_notices(request, "prompt"))

    def test_host_warning_requires_correlated_delivery_and_checks_siblings(self):
        def observation(limited):
            return member(host_limited=limited, provider_limited=limited, limit_warning=limited,
                          before_first_answer=True)
        row = team(east=observation(True), west=observation(False))
        records = [dict(kind="sum", condition="budget", target="east.txt", row=row)]
        self.assertEqual(bench.host_check(records),
                         dict(exposed=1, warned=1, unexposed=1, false_positives=0, missing=0))
        row["member_evidence"]["east.txt"]["in_root_request"] = False
        row["member_evidence"]["west.txt"]["limit_warning"] = True
        result = bench.host_check(records)
        self.assertEqual((result["warned"], result["false_positives"]), (0, 1))
        del row["member_evidence"]["west.txt"]["host_limited"]
        self.assertEqual(bench.host_check(records)["missing"], 1)

    def test_invalid_trial_cannot_inflate_sample_size(self):
        records = []
        for kind, seed, condition, target in bench.schedule([11]):
            row = team(east=member(), west=member()) if kind == "sum" else team(
                base=member(), audit=member(), delta=member())
            records.append(dict(kind=kind, seed=seed, condition=condition, target=target,
                                injected=condition != "clean", row=row))
        records[1]["row"]["tokens"] = None
        result = bench.summary(records, [11])
        self.assertEqual((result["invalid"], result["valid"], result["control_gaps"]), (1, 8, 0))
        self.assertIsNone(result["optimized"]["by_fault"]["output_limit"]["accuracy"])
        records[0]["row"]["member_evidence"]["east.txt"] = None
        self.assertEqual(bench.summary(records, [11])["control_gaps"], 1)
