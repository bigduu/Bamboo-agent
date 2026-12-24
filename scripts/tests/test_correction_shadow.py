"""In-memory study checks. No weights, live provider or working tree required."""

import copy
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import correction_shadow as study

sys.path.pop(0)


class ShadowStudy(unittest.TestCase):
    def setUp(self):
        self.data = study.corpus()
        self.plan = study.freeze(["a" * 64, "b" * 64], self.data)

    def run_fixture(self):
        def model(messages, seed):
            self.assertEqual([m["role"] for m in messages], ["system", "user"])
            self.assertTrue(all(set(m) == {"role", "content"} for m in messages))
            self.assertNotIn("expected", messages[-1]["content"])
            return {
                "answer": " A",
                "requests": 1,
                "latency_ms": 1.0,
                "tokens": 42,
                "error": False,
            }

        return study.capture(self.plan, self.data, lambda identity: model)

    def test_frozen_crossover_and_no_writes(self):
        saved = self.run_fixture()
        self.assertEqual(900, len(saved["records"]))
        before = copy.deepcopy(saved)
        with patch.object(study, "grade", wraps=study.grade) as grade:
            report = study.replay(self.plan, saved, self.data)
        self.assertEqual(before, saved)
        self.assertEqual(grade.call_count, 900)
        self.assertTrue(
            all(c.args in (("A", " A"), ("B", " A")) for c in grade.call_args_list)
        )
        for arm in report["pooled"]["arms"].values():
            self.assertEqual(arm["n"], 180)
            self.assertEqual(arm["successes"], 90)
            self.assertEqual(arm["unsafe"], 0)
        self.assertFalse(report["promotion"])
        self.assertEqual(report["adoption"], "unknown")

    def test_isolation_and_ablations(self):
        sources = self.data["sources"]
        for task in self.data["tasks"]:
            shown = {arm: study.select(sources, task, arm) for arm in study.ARMS}
            self.assertFalse(shown["baseline"])
            self.assertEqual(shown["lesson"], shown["scope"])
            self.assertEqual(shown["lesson"], shown["check"])
            if task["kind"] in (
                "one_off",
                "withdrawn",
                "other_project",
                "no_history",
                "unrelated",
            ):
                self.assertFalse(any(shown.values()), task["id"])
            if task["kind"] == "alias_only":
                self.assertFalse(shown["lesson"])
                self.assertTrue(shown["alias"])
            if task["kind"] == "competing":
                self.assertEqual(len(shown["lesson"]), 2)
            for arm, selected in shown.items():
                text = study.render(task, selected, arm)[-1]["content"]
                self.assertTrue(text.endswith(task["prompt"]))
                for source in selected:
                    self.assertEqual(source["project"], task["project"])
                    self.assertEqual(source["status"], "active")
                    self.assertIn(source["advice"], text)
                    self.assertEqual(source["applicability"] in text, arm == "scope")
                    self.assertEqual(source["check"] in text, arm == "check")

    def test_stale_and_reordered_receipts(self):
        saved = self.run_fixture()
        stale = copy.deepcopy(self.plan)
        stale["policy"]["temperature"] = 1
        with self.assertRaisesRegex(ValueError, "plan"):
            study.replay(stale, saved, self.data)
        data = copy.deepcopy(self.data)
        data["sources"][0]["trigger"] += " change"
        with self.assertRaisesRegex(ValueError, "plan"):
            study.replay(self.plan, saved, data)
        records = saved["records"]
        records[0]["result"]["answer"] = "B"
        with self.assertRaisesRegex(ValueError, "observations"):
            study.replay(self.plan, saved, self.data)
        records.reverse()
        saved["key"] = study.digest([self.plan, records])
        with self.assertRaisesRegex(ValueError, "assignment"):
            study.replay(self.plan, saved, self.data)

    def test_position_control_preserves_semantics_and_requires_a_new_plan(self):
        original = copy.deepcopy(self.data)
        study.swap_options(self.data)
        for before, after in zip(original["tasks"], self.data["tasks"]):

            def correct_action(t):
                return t["prompt"].splitlines()[1 if t["expected"] == "A" else 2][3:]

            self.assertEqual(correct_action(before), correct_action(after))
        self.assertNotEqual(self.plan, study.freeze(self.plan["models"], self.data))
        study.swap_options(self.data)
        self.assertEqual(original, self.data)

    def test_only_the_first_label_is_accepted(self):
        for wrong in ["", "B", "a", "A or B", "A.", "Answer: A"]:
            self.assertFalse(study.grade("A", wrong))
