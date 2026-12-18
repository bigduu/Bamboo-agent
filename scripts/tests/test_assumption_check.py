"""Exercise the exact library exposed to the root shell, without a live model."""

import json
from pathlib import Path
import runpy
import unittest
from unittest.mock import Mock


HELPER = (Path(__file__).resolve().parents[2]
          / "crates/engine/bamboo-tools/src/tools/exec_command/compare.py")
check = runpy.run_path(str(HELPER))["check_assumption"]


class AssumptionCheck(unittest.TestCase):
    def test_support_requires_unique_match_and_preserves_prior_predictions(self):
        predictions = {"metric": 1000, "binary": 1024}

        def probe():
            predictions["binary"] = 1000
            return 1000

        observe = Mock(side_effect=probe)
        report = check("metric", predictions, observe, source="measured bytes")
        observe.assert_called_once_with()
        self.assertEqual(json.loads(json.dumps(report, allow_nan=False)), {
            "claim": "metric", "source": "measured bytes",
            "predictions": {"metric": 1000, "binary": 1024}, "observed": 1000,
            "matches": ["metric"], "status": "supported",
        })

    def test_counterexample_and_unexplained_observation_both_refute_claim(self):
        for value, matches in [(3, ["exclusive"]), (1, [])]:
            predictions = {"inclusive": 4, "exclusive": 3}
            report = check("inclusive", predictions, lambda: value, source="boundary")
            self.assertEqual(report["status"], "contradicted")
            self.assertEqual(report["matches"], matches)
            self.assertEqual(report["observed"], value)

    def test_false_and_zero_are_valid_distinct_observations(self):
        for value, other in [(False, True), (0, 1), (0.0, 1.0)]:
            report = check("a", {"a": value, "b": other}, lambda: value, source="control")
            self.assertEqual(report["status"], "supported")
            self.assertEqual(report["observed"], value)

    def test_nondiscriminating_probe_cannot_support_claim(self):
        report = check("a", {"a": "x", "b": "x", "c": "y"}, lambda: "x", source="control")
        self.assertEqual(report["status"], "ambiguous")
        self.assertEqual(report["matches"], ["a", "b"])

    def test_malformed_setup_rejected_without_observation(self):
        probe = Mock()
        for predictions in [
            {}, {"a": 1}, {"b": 1, "c": 0}, {"a": 1, " ": 2},
            {"a": 1, "b": True}, {"a": 1, "b": None},
            {"a": 1.0, "b": float("inf")}, {"a": [], "b": []},
            {"a": 1, "b": 1 << 5000}, {"a": "x", "b": " "},
            {"a": 1, **{str(i): i for i in range(8)}},
        ]:
            with self.assertRaises(ValueError):
                check("a", predictions, probe, source="control")
        for source in (None, "", " ", "s" * 1000):
            with self.assertRaises(ValueError):
                check("a", {"a": 1, "b": 2}, probe, source=source)
        with self.assertRaises(ValueError):
            check("a", {"a": 1, "b": 2}, 1, source="control")
        probe.assert_not_called()

    def test_invalid_observation_never_supports_or_refutes(self):
        for value in [None, [], {}, True, float("nan"), float("inf"), " ", 1 << 5000]:
            report = check("a", {"a": 1, "b": 2}, lambda: value, source="probe")
            self.assertEqual(report["status"], "incomplete")
            self.assertEqual(report["matches"], [])
            self.assertIsNone(report["observed"])
            json.dumps(report, allow_nan=False)
        for invalid in [float("inf"), float("nan")]:
            report = check("a", {"a": 1.0, "b": 2.0}, lambda: invalid, source="probe")
            self.assertEqual(report["status"], "incomplete")

    def test_observation_failure_does_not_expose_exception_details(self):
        probe = Mock(side_effect=RuntimeError("private path"))
        report = check("a", {"a": 1, "b": 2}, probe, source="probe")
        self.assertEqual(report["status"], "incomplete")
        self.assertEqual(report["reason"], "observation_failed")
        self.assertNotIn("private path", str(report))


if __name__ == "__main__":
    unittest.main()
