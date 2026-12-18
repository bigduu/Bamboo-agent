"""Offline tests of the exact comparison library shipped with exec_command."""

import runpy
import unittest
from pathlib import Path
from unittest.mock import patch


HELPER = (Path(__file__).resolve().parents[2]
          / "crates/engine/bamboo-tools/src/tools/exec_command/compare.py")
compare = runpy.run_path(str(HELPER))["compare"]


class CandidateComparison(unittest.TestCase):
    def test_warmup_interleaving_and_median(self):
        order = []
        # Two warmups and three pairs of timed runs, with one fast outlier.
        durations = [900, 800, 6, 12, 1, 5, 7, 11]
        ticks = [t for i, d in enumerate(durations) for t in (1000*i, 1000*i+d)]

        def variant(name):
            def run():
                order.append(name)
                return [1, 2, 3]
            return run

        with patch("time.perf_counter_ns", side_effect=ticks):
            result = compare({"a": variant("a"), "b": variant("b")},
                             lambda value: value == [1, 2, 3])
        self.assertEqual("".join(order), "abbaabba")
        self.assertEqual(result["status"], "complete")
        self.assertEqual(result["winner"], "b")
        self.assertEqual(result["candidates"]["a"]["samples_ns"], [12, 1, 11])
        self.assertEqual(result["candidates"]["b"]["median_ns"], 6)

    def test_validates_after_warmup_and_rejects_incorrect_candidate(self):
        flaky = iter([42, 42, 17])
        report = compare({"good": lambda: 42, "bad": lambda: next(flaky)}, lambda x: x == 42)
        self.assertEqual(report["status"], "insufficient_valid_candidates")
        self.assertIsNone(report["winner"])
        bad = report["candidates"]["bad"]
        self.assertEqual(bad["status"], "incorrect")
        self.assertNotIn("median_ns", bad)
        self.assertEqual(len(bad["samples_ns"]), 1)
        self.assertEqual(len(report["candidates"]["good"]["samples_ns"]), 3)

    def test_failed_run_blocks_ranking_even_with_two_valid_candidates(self):
        def broken():
            raise RuntimeError("private error details")

        result = compare({"a": str, "b": str, "broken": broken}, lambda x: x == "")
        self.assertIsNone(result["winner"])
        self.assertEqual(result["status"], "incomplete")
        self.assertEqual(result["candidates"]["broken"]["error"], "RuntimeError")
        self.assertNotIn("private error details", str(result))

    def test_missing_validation_or_ambiguous_timing_has_no_winner(self):
        runs = {"a": list, "b": list}
        for check in (lambda x: "passed", lambda x: 1/0):
            result = compare(runs, check)
            self.assertIsNone(result["winner"])
            self.assertEqual(result["status"], "incomplete")
        with patch("time.perf_counter_ns", return_value=5):
            result = compare(runs, lambda x: x == [])
        self.assertEqual(result["status"], "tie")
        self.assertIsNone(result["winner"])

    def test_expired_budget_preserves_partial_evidence_without_ranking(self):
        with patch("time.monotonic", side_effect=[0, 0, 0, 0, 2]):
            result = compare({"a": list, "b": list}, lambda x: x == [], budget_s=1)
        self.assertIsNone(result["winner"])
        self.assertEqual(result["reason"], "budget_exhausted")
        self.assertEqual(len(result["candidates"]["b"]["samples_ns"]), 1)
        self.assertEqual(result["candidates"]["a"]["samples_ns"], [])

    def test_rejects_invalid_comparison_before_running_any_candidate(self):
        runs = {"a": self.fail, "b": self.fail}
        with self.assertRaises(ValueError):
            compare({"only": self.fail}, bool)
        for settings in ({"rounds": 2}, {"budget_s": float("nan")}, {"budget_s": -2}):
            with self.assertRaises(ValueError):
                compare(runs, bool, **settings)


if __name__ == "__main__":
    unittest.main()
