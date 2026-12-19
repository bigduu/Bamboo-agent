"""Assumption coverage operates on independent IDs, without inspecting user code."""

import json
from pathlib import Path
import runpy
import unittest


HELPER = (Path(__file__).resolve().parents[2]
          / "crates/engine/bamboo-tools/src/tools/exec_command/compare.py")
helpers = runpy.run_path(str(HELPER))
check = helpers["check_assumption"]
audit = helpers["audit_assumptions"]


def receipt(rule, observed=1):
    return check(rule, {rule: 1, "other": 2}, lambda: observed, source="boundary control")


class AssumptionCoverage(unittest.TestCase):
    def test_discovers_effects_without_declared_rules_or_shrinking_population(self):
        report = audit({1: 0, 2: 1, 3: 1, 4: None, 5: ""},
                       {1: False, 2: 1.0, 4: "default", 5: "", 6: 5}, {},
                       source="original population")
        self.assertEqual(report["population"], 5)
        self.assertEqual(report["missing"], 1)
        self.assertEqual(report["changed"], 3)
        self.assertEqual(report["added"], 1)
        self.assertEqual(report["unexplained"], 5)
        self.assertEqual(report["status"], "review")

    def test_rank_open_risks_and_count_each_affected_id_only_once(self):
        report = audit({i: "raw" for i in range(6)}, {4: "new", 5: "raw"},
                       {"supported": [0, 1, 2], "small": [4], "wide": [1, 2, 3]},
                       evidence={"supported": receipt("supported")}, source="original")
        wide, small, supported = report["rules"]
        self.assertEqual([row["rule"] for row in report["rules"]],
                         ["wide", "small", "supported"])
        self.assertEqual(wide["missing"], 3)
        self.assertEqual(wide["overlap"], 2)
        self.assertEqual(small["changed"], 1)
        self.assertEqual(supported["evidence"], "supported")
        self.assertEqual(report["overlap"], 2)
        self.assertEqual(report["unexplained"], 0)
        self.assertEqual(report["status"], "review")

    def test_missing_impact_and_wrong_population_remain_open(self):
        for reference, actual, ids, proxy in [
            ({1: 5, 2: 7}, {}, [1], False),  # unexplained omission
            ({1: 5}, {}, [1, 9], False),     # out of scope
            ({1: 5}, {1: 5}, [], False),    # rule never exercised
            ({}, {1: 5}, [1], False),       # no baseline
            ({1: 5}, {}, [1], True),        # proxy
        ]:
            report = audit(reference, actual, {"rule": ids}, source="fixture",
                           evidence={"rule": receipt("rule")}, proxy=proxy)
            self.assertEqual(report["status"], "review")

    def test_rejects_unsupported_and_inconsistent_claims(self):
        for proof in [None, True, {"status": "supported"}, receipt("another"),
                      receipt("trim", 2), receipt("trim", None),
                      check("trim", {"trim": 1, "other": 1}, lambda: 1, source="same"),
                      dict(receipt("trim"), observed=True),
                      dict(receipt("trim"), observed=2),
                      dict(receipt("trim"), source=""),
                      dict(receipt("trim"), reason="observation_failed"),
                      dict(receipt("trim"), predictions={"trim": 1, "other": 1}),
                      dict(receipt("trim"), matches=["other"])]:
            report = audit({1: 3}, {}, {"trim": [1]}, source="original",
                           evidence={"trim": proof})
            self.assertEqual(report["status"], "review", proof)
            self.assertNotEqual(report["rules"][0]["evidence"], "supported")

    def test_coverage_only_reports_counts_with_no_input_data(self):
        report = audit({"private-id": "private-value"}, {"new": 0},
                       {"rename": ["private-id", "new"]}, source="original",
                       evidence={"rename": receipt("rename")})
        self.assertEqual(report["status"], "accounted")
        self.assertEqual(report["rules"][0]["added"], 1)
        self.assertNotIn("private-", json.dumps(report, allow_nan=False))

    def test_invalid_inputs_cannot_produce_receipts(self):
        for ref, actual, rules in [
            ({True: 1}, {}, {}), ({1: float("nan")}, {}, {}),
            ({1: 1}, {1: []}, {}), ([], {}, {}),
            ({}, {}, {"": [1]}), ({}, {}, {"a": [True]}),
            ({}, {}, {"a": "ids"}), ({}, {}, {str(i): [] for i in range(33)}),
        ]:
            with self.assertRaises(ValueError):
                audit(ref, actual, rules, source="original")
        with self.assertRaises(ValueError):
            audit({1: 1}, {}, {}, source=" ")
        with self.assertRaises(ValueError):
            audit({1: 1}, {}, {}, source="original", proxy="no")


if __name__ == "__main__":
    unittest.main()
