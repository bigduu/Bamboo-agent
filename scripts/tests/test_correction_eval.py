"""Offline regression checks. For a CLI run see scripts/correction_eval.py."""

import json
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import correction_eval as ev
from team_benchmark import answer_diagnostics

sys.path.pop(0)


class CorrectionEval(unittest.TestCase):
    def setUp(self):
        self.spec = ev.CORRECT
        self.observation = {
            "retrieved": True,
            "shown": True,
            "adoption": "adopted",
            "first_action": "exact",
            "output": list(self.spec.expected),
        }
        self.saved = json.loads(json.dumps(ev.record(self.spec, self.observation)))

    def test_replay_invalidates_each_input_independently(self):
        for key, value in {
            "task": "different task",
            "inputs": "[]",
            "candidate": ev.REVERSED.candidate,
            "condition": "other field",
            "model": "another model",
            "judge": "different judge",
            "expected": ("format",),
            "provider": "ignore-v1",
            "budget": 4,
        }.items():
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "stale"):
                ev.replay(self.spec._replace(**{key: value}), self.saved)
        self.saved["spec"]["candidate"] = ev.REVERSED.candidate
        with self.assertRaisesRegex(ValueError, "stale"):
            ev.replay(ev.REVERSED, self.saved)

    def test_changed_trace_cannot_inherit_a_score(self):
        self.saved["trace"]["first_action"] = "format"
        with self.assertRaisesRegex(ValueError, "stale"):
            ev.replay(self.spec, self.saved)

    def test_no_score_for_unknown_ignored_missing_or_unshown_advice(self):
        for changes in [
            {"adoption": "unknown"},
            {"adoption": "ignored"},
            {"adoption": None},
            {"retrieved": False},
            {"shown": False},
        ]:
            with self.subTest(changes=changes):
                saved = ev.record(self.spec, {**self.observation, **changes})
                score = ev.replay(self.spec, saved)
                self.assertTrue(score["success"])
                self.assertFalse(score["credit"])

    def test_first_rejection_fails_even_if_final_file_was_repaired(self):
        saved = ev.record(self.spec, dict(self.observation, first_action="format"))
        score = ev.replay(self.spec, saved)
        self.assertTrue(score["outcome"])
        self.assertFalse(score["success"])
        self.assertFalse(score["credit"])

    def test_contract_matches_dev_answer_diagnostics(self):
        actual = tuple(
            answer_diagnostics({"status": "finished", "result": value}, "RESULT=1,2,3")[
                "answer_status"
            ]
            for value in json.loads(self.spec.inputs)
        )
        self.assertEqual(actual, self.spec.expected)

    def test_judge_does_not_trust_a_cached_score_or_candidate_label(self):
        bad = dict(self.observation, output=["format"] * 6)
        saved = ev.record(self.spec, bad)
        saved["score"] = {"success": True, "credit": True}
        self.assertFalse(ev.replay(self.spec, saved)["outcome"])

    def test_provider_uses_text_in_the_request_only(self):
        for text, ignore, adoption, decision in [
            ("", False, "unknown", "exact"),
            (ev.CORRECT.candidate, False, "adopted", "exact"),
            (ev.REVERSED.candidate, False, "adopted", "format"),
            (ev.REVERSED.candidate, True, "ignored", "exact"),
            ("只测正常输入即可。", False, "unknown", "exact"),
        ]:
            with self.subTest(text=text, ignore=ignore):
                action, output = ev.respond(text, self.spec.inputs, ignore)
                self.assertEqual((action, output[1]), (adoption, decision))

    def test_offline_batch_never_starts_a_provider_or_cli(self):
        with (
            patch("socket.socket", side_effect=AssertionError),
            patch("subprocess.Popen", side_effect=AssertionError),
        ):
            records = {}
            for name, spec in ev.ARMS.items():
                adoption, output = ev.respond(spec.candidate, spec.inputs, name == "ignored")
                records[name] = ev.record(
                    spec,
                    {
                        "retrieved": bool(spec.candidate),
                        "shown": bool(spec.candidate),
                        "adoption": adoption,
                        "first_action": output[1],
                        "output": output,
                    },
                )
            scores = [row["score"] for _ in range(8) for row in ev.evaluate(records).values()]
        self.assertEqual(sum(s["credit"] for s in scores), 8)
        self.assertEqual(sum(s["success"] for s in scores), 24)
        records["reversed"] = ev.record(ev.REVERSED, self.observation)
        with self.assertRaisesRegex(RuntimeError, "reversed"):
            ev.evaluate(records)


if __name__ == "__main__":
    unittest.main()
