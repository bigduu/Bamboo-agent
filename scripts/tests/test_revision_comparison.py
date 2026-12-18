"""A proposed edit must improve the same independent checks without losses."""

import itertools
import json
from pathlib import Path
import runpy
import unittest


HELPER = (Path(__file__).resolve().parents[2]
          / "crates/engine/bamboo-tools/src/tools/exec_command/compare.py")
helpers = runpy.run_path(str(HELPER))


def compare(reference, current, proposed, **kwargs):
    return helpers["compare_revision"](reference, current, proposed,
                                       source="independent requirements", **kwargs)


class RevisionComparison(unittest.TestCase):
    def test_fix_and_recovery_on_a_fixed_population(self):
        report = compare({"x": 0, "y": True, "z": None, "w": ""},
                         {"x": 0, "y": 1}, {"x": 0, "y": True, "z": None})
        self.assertEqual(report["status"], "prefer_proposed")
        self.assertEqual(report["population"], 4)
        self.assertEqual(report["current"], dict(correct=1, missing=2, conflicts=1, outside=0))
        self.assertEqual(report["proposed"], dict(correct=3, missing=1, conflicts=0, outside=0))
        self.assertEqual(report["gained_correct"], 2)
        self.assertEqual(report["lost_correct"], 0)

    def test_score_increase_cannot_hide_lost_correct_items(self):
        report = compare({1: 0, 2: 0, 3: 0}, {1: 0}, {2: 0, 3: 0})
        self.assertEqual(report["status"], "keep")
        self.assertEqual(report["lost_correct"], 1)
        self.assertEqual(report["new_missing"], 1)
        self.assertEqual(report["gained_correct"], 2)

    def test_conflicts_are_compared_per_id_even_if_total_errors_fall(self):
        report = compare({1: 0, 2: 0, 3: 0}, {1: 1, 2: 1}, {1: 0, 2: 0, 3: False})
        self.assertEqual(report["status"], "keep")
        self.assertEqual(report["new_conflicts"], 1)
        self.assertEqual(report["proposed"]["conflicts"], 1)

    def test_neither_removing_nor_replacing_one_wrong_guess_proves_a_fix(self):
        for proposed in [{1: 0}, {1: 0, 2: 2.0}]:
            with self.subTest(proposed=proposed):
                report = compare({1: 0, 2: 0}, {1: 2, 2: 2}, proposed)
                self.assertEqual(report["status"], "keep")

    def test_evidence_gaps_and_ties_keep_the_existing_candidate(self):
        rows = {1: 4}
        for reference, current, proposed, proxy in [
            ({}, {}, {}, False),
            (rows, {}, {1: 4}, True),
            (rows, rows, {}, False),
            (rows, {}, rows, False),
            (rows, {1: 4}, {1: 4}, False),
            (rows, {1: 4}, {1: 4.0}, False),
            (rows, {2: 1}, {1: 4}, False),
            (rows, {}, {1: 4, "1": 4}, False),
        ]:
            with self.subTest(current=current, proposed=proposed, proxy=proxy):
                report = compare(reference, current, proposed, proxy=proxy)
                self.assertEqual(report["status"], "keep")
                if proxy or not reference or reference is current or reference is proposed:
                    self.assertEqual(report["reason"], "insufficient_reference")

    def test_invalid_data_cannot_recommend_replacement(self):
        for bad in [{True: 1}, {1: float("inf")}, {1: []}, {" ": 1}, []]:
            for position in range(3):
                args = [{1: 1}, {}, {1: 1}]
                args[position] = bad
                with self.assertRaises(ValueError):
                    compare(*args)
        with self.assertRaises(ValueError):
            compare({1: 1}, {}, {1: 1}, proxy=0)
        with self.assertRaises(ValueError):
            helpers["compare_revision"]({1: 1}, {}, {1: 1}, source=" ")

    def test_does_not_mutate_or_report_user_records(self):
        args = [{"private-id": "private-value"}, {}, {"private-id": "private-value"}]
        before = [d.copy() for d in args]
        report = compare(*args)
        self.assertEqual(args, before)
        self.assertNotIn("private-", json.dumps(report, allow_nan=False))

    def test_every_difference_must_be_a_demonstrated_correction(self):
        # Each ID can be absent, correct, or one of two distinct wrong values.
        reference = {0: 0, 1: 0, 2: 0}
        variants = [{i: value for i, value in enumerate(values) if value is not None}
                    for values in itertools.product((None, 0, 1, 2), repeat=3)]
        for current, proposed in itertools.product(variants, repeat=2):
            changes = [i for i in reference if current.get(i) != proposed.get(i)]
            better = bool(changes) and all(proposed.get(i) == reference[i] for i in changes)
            report = compare(reference, current, proposed)
            self.assertEqual(report["status"], "prefer_proposed" if better else "keep",
                             (current, proposed))


if __name__ == "__main__":
    unittest.main()
