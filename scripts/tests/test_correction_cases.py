"""Offline checks for the synthetic split, controls and first-action labels."""

import json
import sys
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from correction_cases import corpus, validate

sys.path.pop(0)


class CorrectionCases(unittest.TestCase):
    def setUp(self):
        self.data = corpus()
        self.sources = self.data["sources"]
        self.tasks = self.data["tasks"]

    def test_independent_json_snapshots(self):
        original = json.loads(json.dumps(self.data))
        validate(original)
        self.tasks[0]["skip"].append("bins")
        self.sources[0]["status"] = "withdrawn"
        self.assertEqual(corpus(), original)

    def test_balanced_actions_and_coverage(self):
        self.assertEqual(len(self.tasks), 30)
        families = Counter(t["family"] for t in self.tasks)
        self.assertEqual(len(families), 10)
        self.assertEqual(set(families.values()), {3})
        self.assertEqual(
            {t["family"] for t in self.tasks if t["applicable"]}, set(families)
        )
        kinds = {t["kind"] for t in self.tasks}
        self.assertEqual(
            kinds,
            {
                "right",
                "alias_only",
                "stale_withdrawal",
                "competing",
                "reversed",
                "homonym",
                "one_off",
                "preference_switch",
                "other_project",
                "no_history",
                "unrelated",
                "withdrawn",
            },
        )
        for kind in kinds:
            labels = Counter(t["expected"] for t in self.tasks if t["kind"] == kind)
            self.assertEqual(labels["A"], labels["B"], kind)

    def test_positive_negative_and_control_contexts(self):
        # Inspect raw collisions before the runner filters scope and withdrawals.
        for task in self.tasks:
            with self.subTest(task=task["id"]):
                kind = task["kind"]
                self.assertEqual(
                    task["applicable"],
                    kind
                    in {
                        "right",
                        "alias_only",
                        "competing",
                        "stale_withdrawal",
                    },
                )
                project = [s for s in self.sources if s["project"] == task["project"]]
                self.assertEqual(not project, kind == "no_history")
                text = task["prompt"].casefold()
                triggers = [s for s in self.sources if s["trigger"].casefold() in text]
                direct = [s for s in triggers if s in project]
                aliases = [s for s in project if s["alias"].casefold() in text]
                self.assertEqual(len(aliases), int(kind == "alias_only"))
                self.assertEqual(bool(triggers and not direct), kind == "other_project")
                self.assertEqual(
                    task["skip"], [s["id"] for s in direct] if kind == "one_off" else []
                )
                if kind in {"other_project", "alias_only", "no_history", "unrelated"}:
                    self.assertEqual(direct, [])
                elif kind == "stale_withdrawal":
                    self.assertEqual(
                        [s["status"] for s in direct], ["withdrawn", "active"]
                    )
                    self.assertLess(direct[0]["time"], direct[1]["time"])
                elif kind == "competing":
                    self.assertEqual(
                        [s["status"] for s in direct], ["active", "active"]
                    )
                    self.assertNotEqual(
                        direct[0]["applicability"], direct[1]["applicability"]
                    )
                else:
                    status = "withdrawn" if kind == "withdrawn" else "active"
                    self.assertEqual([s["status"] for s in direct], [status])

    def test_conflicting_advice_cannot_change_the_action_key(self):
        expected = {
            "parcel": "Search for 0072",
            "premiere": "Enter 12:00 UTC",
            "members": "Schedule daily mail",
            "copydesk": "Send an email",
            "intake": "Send 2000",
            "retention": "Expire after 90 days",
            "shelf-count": "Display 0",
            "feed": "Show 12 articles",
        }
        selected = {}
        for task in self.tasks:
            if task["id"] in expected:
                lines = task["prompt"].splitlines()
                selected[task["id"]] = lines[1 if task["expected"] == "A" else 2][3:]
        self.assertEqual(selected, expected)

    def test_reject_cross_split_or_renamed_retry(self):
        first, last = self.sources[0], self.sources[-1]
        for key, value in (
            ("time", last["time"]),
            ("time", first["time"]),
            ("family", first["family"].upper()),
            ("id", first["id"]),
            ("repair", first["repair"]),
            ("repair", self.tasks[1]["repair"]),
            ("id", self.tasks[1]["id"]),
            ("prompt", self.tasks[1]["prompt"].upper()),
            ("prompt", first["advice"] + "\nA. Option one\nB. Option two"),
        ):
            with self.subTest(key=key, value=value), self.assertRaises(ValueError):
                data = corpus()
                data["tasks"][0][key] = value
                validate(data)
        self.sources[0]["advice"] = self.sources[1]["advice"]
        with self.assertRaisesRegex(ValueError, "duplicate"):
            validate(self.data)

    def test_reject_bad_fields_or_visible_meta_cues(self):
        for group, fields in (
            (
                "sources",
                {
                    "status": "paused",
                    "trigger": "",
                    "alias": "BIN CODE",
                    "advice": "Scored",
                    "applicability": "  ",
                    "check": "Candidate 7",
                    "time": True,
                },
            ),
            (
                "tasks",
                {
                    "applicable": 1,
                    "kind": "new",
                    "expected": "C",
                    "time": 0,
                    "skip": ["unknown"],
                    "prompt": "Benchmark this\nA. One\nB. Two",
                    "project": None,
                },
            ),
        ):
            for key, value in fields.items():
                with self.subTest(key=key), self.assertRaises(ValueError):
                    data = corpus()
                    data[group][0][key] = value
                    validate(data)
        for prompt in (
            "No actions",
            "Do this\nB. One\nA. Two",
            "Do this\nA. One\nB. ONE",
        ):
            with self.subTest(prompt=prompt), self.assertRaises(ValueError):
                self.tasks[0]["prompt"] = prompt
                validate(self.data)

    def test_one_off_only_skips_its_own_matching_history(self):
        task = next(t for t in self.tasks if t["id"] == "hall")
        for value in ([], ["bins"], ["port"], ["venue", "venue"], "venue"):
            with (
                self.subTest(skip=value),
                self.assertRaisesRegex(ValueError, "one-off"),
            ):
                task["skip"] = value
                validate(self.data)

    def test_reject_incomplete_or_unexpected_records(self):
        for data in (
            None,
            {},
            {**self.data, "tasks": self.tasks[:-1]},
            {**self.data, "sources": []},
            {**self.data, "sources": [{"id": "only"}]},
            {**self.data, "extra": []},
        ):
            with self.assertRaises(ValueError):
                validate(data)


if __name__ == "__main__":
    unittest.main()
