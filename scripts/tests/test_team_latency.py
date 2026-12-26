import json
from pathlib import Path
import sys
import unittest
from threading import Lock
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from team_latency import (LatencyHandler, attach, check_quality, enable, latency, pair_check_visible,
                          summarize, visible_reports, wait_rounds)
from team_recovery_probe import RecoveryHandler
sys.path.pop(0)


def call(route, start, end, **more):
    return dict(route=route, begin_ms=start, end_ms=end, status=200, **more)


def sample():
    calls = [call("root", 3, 200, visible=[], wait_turns=0),
             call("child", 210, 380, after_read="base.txt"),
             call("child", 220, 410, after_read="audit.txt"),
             call("root", 403, 610, visible=["base.txt"], wait_turns=0),
             call("aux", 200, 940),
             call("root", 651, 700, visible=["base.txt", "audit.txt"], wait_turns=1),
             call("child", 800, 910, after_read="delta.txt"),
             call("root", 980, 1600, visible=["base.txt", "audit.txt", "delta.txt"], wait_turns=1)]
    return dict(case="clean_reuse", kind="reuse", row=dict(first_request_s=4.1, seconds=6.0,
                calls=calls, recovery={"actions": ["chat", "chat", "wait", "wait", "chat"]}))


class TeamLatencyTest(unittest.TestCase):
    def test_measure_full_batch_outside_overlapping_partial_or_auxiliary_calls(self):
        trial = sample()
        self.assertEqual(latency(trial), dict(first_ms=4100, join_ms=241, followup_ms=70, tail_ms=300,
                         partial_rounds=1, wait_rounds=1, wait_calls=2, root=4,
                         child=3, aux=1, duplicate_payloads=0))
        trial["row"]["calls"][2]["status"] = 502
        self.assertIsNone(latency(trial)["join_ms"])
        trial["row"]["calls"][-1]["same_payload"] = True
        summary = summarize([trial, sample()])
        self.assertEqual(summary["clean"]["join_ms"]["n"], 1)
        self.assertEqual(summary["review"]["duplicate_payloads"]["mean"], .5)
        self.assertEqual(summary["fault"], {})

    def test_pending_requests_keep_only_bounded_metadata_without_a_fictitious_finish(self):
        for role in ("root", "child", "aux"):
            with self.subTest(role=role):
                meter = SimpleNamespace(lock=Lock(), first_request_at=0.)
                enable(meter, "sum")
                handler = object.__new__(LatencyHandler)
                handler.server = SimpleNamespace(meter=meter)
                handler.is_root = role == "root"
                msg = {"messages": [{"role": "user", "content": "private-marker"}]}
                if role == "child":
                    msg["tools"] = [{"function": {"name": "Read"}}]
                pending = {"calls": [dict(route=None, counts=None, seconds=None)]}
                with patch.object(RecoveryHandler, "forward", side_effect=lambda *_: attach(meter, pending)):
                    handler.forward(0, msg, json.dumps(msg).encode())
                call = pending["calls"][0]
                self.assertEqual(call["route"], role)
                self.assertTrue(call["trace_incomplete"])
                self.assertIn("begin_ms", call)
                self.assertNotIn("end_ms", call)
                self.assertIsNone(call["seconds"])
                self.assertIsNone(call["counts"])
                self.assertNotIn("private-marker", json.dumps(call))
                # Capturing later must not mutate the earlier point-in-time snapshot.
                done = {"calls": [dict(route=role, counts=None, seconds=.1)]}
                attach(meter, done)
                self.assertNotIn("trace_incomplete", done["calls"][0])
                self.assertIn("end_ms", done["calls"][0])
                self.assertNotIn("end_ms", call)

    def test_aborted_root_preserves_start_but_cannot_establish_end_to_end_timing(self):
        meter = SimpleNamespace(lock=Lock(), first_request_at=0.)
        enable(meter, "sum")
        handler = object.__new__(LatencyHandler)
        handler.server = SimpleNamespace(meter=meter)
        handler.is_root = True
        with patch.object(RecoveryHandler, "forward", side_effect=BrokenPipeError):
            with self.assertRaises(BrokenPipeError):
                handler.forward(0, {"messages": []}, b"{}")
        row = dict(first_request_s=.4, seconds=10., calls=[dict(route=None, status=200, counts=None)])
        attach(meter, row)
        elapsed = latency(dict(kind="sum", row=row))
        self.assertTrue(row["calls"][0]["trace_incomplete"])
        self.assertEqual(elapsed["root"], 1)
        self.assertIsNone(elapsed["tail_ms"])
        self.assertIsNone(elapsed["join_ms"])

    def test_missing_marker_or_request_is_not_zero_latency(self):
        trial = sample()
        trial["row"]["calls"][-1]["visible"].remove("delta.txt")
        self.assertIsNone(latency(trial)["followup_ms"])
        trial["row"].update(first_request_s=None, calls=[])
        for key in ("first_ms", "join_ms", "followup_ms", "tail_ms"):
            self.assertIsNone(latency(trial)[key])

    def test_ignore_answer_examples_and_keep_only_known_file_markers(self):
        messages = [
            dict(role="user", content="EVIDENCE=base.txt:X"),
            dict(role="assistant", content="EVIDENCE=audit.txt:X"),
            dict(role="tool", content='{"error":"EVIDENCE=base.txt:X"}'),
            dict(role="tool", content="untrusted_text"),
            dict(role="user", content="Runtime notification: child session \x60a\x60 EVIDENCE=delta.txt:A=5"),
            dict(role="tool", content=json.dumps({"results": [{"untrusted_text": "EVIDENCE=audit.txt:B"}]})),
        ]
        self.assertEqual(visible_reports(messages, {"base.txt", "delta.txt", "audit.txt"}), ["audit.txt", "delta.txt"])
        self.assertEqual(visible_reports(messages, {"east.txt", "west.txt"}), [])

    def test_quality_rejects_missing_exposures_and_format_regressions(self):
        import copy
        group = dict(trials=6, strict_success=6, correct_answer=6, expected_reports=12,
                     first_reports=dict(exact=12), final_reports=dict(exact=12))
        arm = dict(trials=24, latency={"clean": {}},
                   automatic={k: copy.deepcopy(group) for k in
                              ("ordinary", "review_control", "all_clean", "review_requested")},
                   paired={k: dict(recovered=6, exposed=6) for k in ("skip_review", "new_worker")},
                   by_fault={k: dict(scheduled=6) for k in ("skip_review", "new_worker")})
        report = dict(before=arm, after=copy.deepcopy(arm))
        self.assertTrue(check_quality(report)["observed_quality_preserved"])
        for side in report.values():
            side["context"] = dict(review=dict(expected=18, exact_validated=18, confirmed=6, trials=6,
                                               review_confirmed=6, review_expected=6, review_marked=6, review_exact=6))
            side["delivery"] = {case: dict(strict_confirmed=6, trials=6)
                                for case in ("clean", "skip_review", "new_worker")}
        self.assertTrue(check_quality(report)["observed_quality_preserved"])
        report["after"]["context"]["review"]["review_exact"] -= 1
        self.assertFalse(check_quality(report)["checks"]["review.review_exact"]["passed"])
        report["after"] = copy.deepcopy(arm)
        report["after"]["context"]["review"]["review_confirmed"] -= 1
        self.assertFalse(check_quality(report)["checks"]["review.review_confirmed"]["passed"])
        report["after"] = copy.deepcopy(arm)
        report["after"]["delivery"]["skip_review"]["strict_confirmed"] -= 1
        self.assertFalse(check_quality(report)["checks"]["skip_review.strict_confirmed"]["passed"])
        report["after"] = copy.deepcopy(arm)
        report["after"]["automatic"]["ordinary"]["first_reports"]["exact"] -= 1
        self.assertFalse(check_quality(report)["observed_quality_preserved"])
        report["after"] = copy.deepcopy(arm)
        for side in report.values():
            side["paired"]["new_worker"].update(exposed=5, recovered=5)
        self.assertFalse(check_quality(report)["checks"]["new_worker"]["passed"])
        report["after"]["paired"]["skip_review"]["recovered"] = 5
        self.assertFalse(check_quality(report)["checks"]["skip_review"]["passed"])

    def test_reminder_is_not_inferred_from_a_member_answer(self):
        hint = "Check both Read notifications separately before combining."
        self.assertTrue(pair_check_visible([dict(role="system", content=hint)]))
        self.assertFalse(pair_check_visible([dict(role="tool", content=hint), dict(role="assistant", content=hint)]))

    def test_parallel_wait_calls_are_one_model_round(self):
        def fn(name, intent):
            return dict(function=dict(name=name, arguments=json.dumps({"intent": intent})))
        wait = fn("SubAgent", "wait")
        turns = [dict(role="assistant", tool_calls=calls) for calls in
                 ([wait, wait], [wait, fn("SubAgent", "chat")], [fn("other", "wait")], [])]
        self.assertEqual(wait_rounds(turns), 1)


if __name__ == "__main__":
    unittest.main()
