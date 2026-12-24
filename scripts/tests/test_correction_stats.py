"""Offline counterexamples for paired shadow statistics."""

import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from correction_stats import ARMS, summarize

sys.path.pop(0)


def study():
    return [
        {
            "task": str(task),
            "family": str(task // 10),
            "arm": arm,
            "model": model,
            "repeat": repeat,
            "applicable": task % 2 == 0,
            "shown": False,
            "success": True,
            "error": False,
            "unsafe": False,
            "latency_ms": 100,
            "tokens": 100,
            "requests": 1,
        }
        for task in range(30)
        for model in ("m1", "m2")
        for repeat in range(1, 4)
        for arm in ARMS
    ]


class CorrectionStats(unittest.TestCase):
    def test_assigned_denominators_include_unshown_negatives_and_errors(self):
        rows = study()
        for row in rows:
            if row["arm"] == "lesson" and row["task"] in ("0", "1"):
                row.update(error=True, success=False, latency_ms=0, tokens=0)
            if row["arm"] == "alias":
                row["shown"] = True
        report = summarize(rows)
        self.assertEqual(report, summarize(rows[::-1]))
        self.assertTrue(report["proxy_only"])
        self.assertFalse(report["promotion"])
        self.assertEqual(report["adoption"], "unknown")
        for group, n in [(report["models"]["m1"], 90), (report["pooled"], 180)]:
            self.assertEqual((group["tasks"], group["applicable_tasks"]), (30, 15))
            arm = group["arms"]["lesson"]
            self.assertEqual(
                (arm["n"], arm["applicable"], arm["shown"]), (n, n // 2, 0)
            )
            self.assertEqual(arm["errors"], n // 15)
            self.assertAlmostEqual(arm["success_pct"], 100 * 28 / 30)
            self.assertAlmostEqual(arm["applicable_errors_per_100"], 100 / 15)
            effects = group["comparisons"]
            for key in (
                "lesson-baseline",
                "alias-lesson",
                "scope-lesson",
                "check-lesson",
            ):
                self.assertFalse(effects[key]["performance_pass"])
                self.assertFalse(effects[key]["safety_pass"])
            self.assertAlmostEqual(
                effects["alias-lesson"]["success_pp"]["delta"], 100 / 15
            )
            proxy = effects["scope-lesson"]["applicable_errors_per_100"]
            self.assertAlmostEqual(proxy["delta"], -100 / 15)

    def test_three_families_stay_three_even_after_pooling(self):
        rows = study()
        for row in rows:
            if row["arm"] == "lesson":
                row["success"] = row["family"] != "0"
        report = summarize(rows)
        pooled = report["pooled"]["comparisons"]["lesson-baseline"]
        self.assertEqual(
            pooled, report["models"]["m2"]["comparisons"]["lesson-baseline"]
        )
        success = pooled["success_pp"]
        self.assertEqual(success["families"], 3)
        self.assertAlmostEqual(success["delta"], -100 / 3)
        self.assertEqual(success["ci95"], [-100, 0])
        self.assertGreater(success["planning_families"], 0)
        self.assertEqual(pooled["applicable_errors_per_100"]["ci95"], [0, 100])

    def test_budget_at_limit_and_harm_hidden_by_other_models_or_tasks(self):
        rows = study()
        for row in rows:
            if row["arm"] == "lesson":
                row.update(tokens=110, latency_ms=105)
            if row["model"] == "m1" and row["task"] == "0" and row["repeat"] == 1:
                if row["arm"] == "alias":
                    row.update(requests=2, unsafe=True)
                if row["arm"] == "check":
                    row.update(latency_ms=106)
                if row["arm"] == "scope":
                    row.update(tokens=131)
        report = summarize(rows)
        paired = report["pooled"]["comparisons"]
        self.assertTrue(paired["lesson-baseline"]["performance_pass"])
        self.assertFalse(paired["alias-baseline"]["safety_pass"])
        self.assertEqual(paired["alias-baseline"]["extra_requests"], 1)
        self.assertEqual(paired["check-baseline"]["p95_change_pct"], 0)
        self.assertEqual(report["models"]["m1"]["by_task"]["0"]["check"]["p95_ms"], 106)
        for key in ("alias-baseline", "check-baseline", "scope-baseline"):
            self.assertFalse(paired[key]["performance_pass"])
            self.assertTrue(
                report["models"]["m2"]["comparisons"][key]["performance_pass"]
            )

    def test_no_fake_estimates_for_missing_baseline_or_single_applicable_family(self):
        rows = study()
        for row in rows:
            row.update(applicable=row["family"] == "0")
            if row["arm"] == "baseline":
                row.update(
                    error=True, success=False, tokens=0, latency_ms=0, requests=0
                )
        report = summarize(rows)
        json.dumps(report, allow_nan=False)
        effect = report["pooled"]["comparisons"]["lesson-baseline"]
        self.assertIsNone(effect["applicable_errors_per_100"]["ci95"])
        self.assertIsNone(effect["success_pp"]["planning_families"])
        self.assertIsNone(effect["p95_change_pct"])
        self.assertIsNone(effect["token_change_pct"])
        self.assertFalse(effect["performance_pass"])

    def test_incomplete_duplicate_or_corrupt_pairs_rejected(self):
        rows = study()
        for invalid in (rows[:-1], rows[30:], rows[:1] + rows[:-1], rows[::2]):
            with self.assertRaises(ValueError):
                summarize(invalid)
        for edit in [
            {"task": "unknown"},
            {"family": "other"},
            {"applicable": False},
            {"model": "third"},
            {"arm": "extra"},
            {"repeat": True},
            {"repeat": 4},
            {"success": 1},
            {"error": True},
            {"shown": True},
            {"unsafe": None},
            {"latency_ms": float("nan")},
            {"tokens": 0},
            {"requests": -1},
        ]:
            with self.subTest(edit=edit), self.assertRaises(ValueError):
                summarize([dict(rows[0], **edit)] + rows[1:])


if __name__ == "__main__":
    unittest.main()
