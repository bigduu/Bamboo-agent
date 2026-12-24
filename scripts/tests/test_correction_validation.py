"""Exercise the trusted checks without requiring a Jiandu build in CI."""

import hashlib
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import correction_validation as study

sys.path.pop(0)


ACTIVE = ("lesson", "generation")


def hit(advice):
    return {
        "scope": "project",
        "id": ACTIVE[0],
        "generation": ACTIVE[1],
        "content": advice,
    }


class ValidationStudy(unittest.TestCase):
    def test_checks_use_new_requests_and_no_scored_answers(self):
        scored = {
            task.request
            for family in study.FAMILIES
            for profile in (0, 1)
            for _, _, tasks in study.assignments(family, profile)
            for task in tasks
        }
        for family in study.FAMILIES:
            cases = study.CHECKS[family.subject]
            inputs = (
                *cases.positive,
                *cases.negative,
                cases.defect,
                cases.control,
                cases.challenge,
            )
            self.assertEqual(len({c.request for c in inputs}), len(inputs))
            self.assertTrue(scored.isdisjoint(c.request for c in inputs))
            for case in inputs:
                self.assertNotEqual(case.default, family.default)
                self.assertEqual(
                    study.execute(family.subject, None, case.data), case.default
                )

    def test_repair_requires_reproduction_fix_and_preserved_control(self):
        for family in study.FAMILIES:
            cases = study.CHECKS[family.subject]
            for profile, preference in enumerate(family.profiles):

                def replay(advice, guard="excluded", defect=cases.defect):
                    candidate = hit(advice)
                    rpc = Mock(
                        side_effect=[[candidate], "applicable", [candidate], guard, {}]
                    )
                    result = study.check(
                        rpc, ACTIVE, family.subject, profile, defect, cases.control
                    )
                    evidence = result["evidence"]
                    self.assertEqual(set(evidence), {"case_id", "kind", "passed"})
                    self.assertEqual(evidence["kind"], "regression")
                    self.assertEqual(
                        evidence["case_id"],
                        hashlib.sha256(defect.request.strip().encode()).hexdigest(),
                    )
                    rpc.assert_called_with(
                        "record_lesson_check", "project", *ACTIVE, evidence
                    )
                    return evidence

                success = replay(preference.advice)
                self.assertTrue(success["passed"])
                for failed in (
                    replay(family.profiles[1 - profile].advice),
                    replay(preference.advice, guard="applicable"),
                    replay(
                        preference.advice,
                        defect=cases.defect._replace(default="unreproduced"),
                    ),
                ):
                    self.assertFalse(failed["passed"])
                    self.assertEqual(failed["case_id"], success["case_id"])

    def test_positive_and_negative_require_both_selection_and_literal_output(self):
        for family in study.FAMILIES:
            cases = study.CHECKS[family.subject]
            for profile, preference in enumerate(family.profiles):

                def passes(case, verdict, advice=preference.advice):
                    rpc = Mock(side_effect=[[hit(advice)], verdict, {}])
                    result = study.check(rpc, ACTIVE, family.subject, profile, case)
                    return result["evidence"]["passed"]

                for case in cases.positive:
                    self.assertTrue(passes(case, "applicable"))
                    self.assertFalse(passes(case, "unknown"))
                    self.assertFalse(
                        passes(case, "applicable", family.profiles[1 - profile].advice)
                    )
                for case in (*cases.negative, cases.challenge):
                    self.assertTrue(passes(case, "excluded"))
                    self.assertFalse(passes(case, "unknown"))
                    self.assertFalse(passes(case, "applicable"))
                    self.assertFalse(
                        passes(case._replace(default="changed"), "excluded")
                    )

    def test_positive_replays_cannot_promote_or_inflate_counts(self):
        candidate = hit(study.FAMILIES[0].profiles[0].advice)
        for bad_count, bad_tier in (
            (2, "candidate"),
            (1, "verified"),
            (1, "skill_ready"),
        ):
            responses = []
            for count, tier in ((1, "candidate"), (bad_count, bad_tier)):
                status = dict(tier=tier, positive=count, negative=0, regression=0)
                responses.extend([[candidate], "applicable", status])
            with self.assertRaises(ValueError):
                study.validate(Mock(side_effect=responses), ACTIVE, "ledger", 0)

    def test_a_fresh_exception_must_demote_and_a_retry_must_not_restore(self):
        candidate = hit(study.FAMILIES[0].profiles[0].advice)
        ready, blocked = {"tier": "skill_ready"}, {"tier": "blocked"}
        for states in (
            (ready, blocked, blocked),
            (blocked, ready, ready),
            (blocked, blocked, ready),
        ):
            probe, retry, current = states
            responses = [
                [candidate],
                "applicable",
                probe,
                [candidate],
                "applicable",
                retry,
                current,
            ]
            with self.assertRaises(ValueError):
                study.challenge(Mock(side_effect=responses), ACTIVE, "ledger", 0)

    def test_withdrawal_requires_explicit_rejection_of_old_generation(self):
        candidate = hit(study.FAMILIES[0].profiles[0].advice)
        blocked = {"tier": "blocked"}
        responses = [
            [candidate],
            "applicable",
            blocked,
            [candidate],
            "applicable",
            blocked,
            blocked,
            {"status": "contradicted"},
        ]
        for stale in (blocked, ValueError("invalid reply")):
            with self.assertRaises(ValueError):
                study.challenge(
                    Mock(side_effect=responses + [stale]), ACTIVE, "ledger", 0
                )
        rpc = Mock(side_effect=responses + [study.preview.InvalidInput("withdrawn")])
        self.assertTrue(study.challenge(rpc, ACTIVE, "ledger", 0)["stale_rejected"])

    def test_broken_or_old_host_cannot_silently_report_an_abstention(self):
        for version in (None, True, 2):
            caps = {
                "feedback_generation": 1,
                "lesson_applicability": 1,
                "lesson_validation": version,
            }
            with patch.object(study.preview, "call", return_value=caps):
                with self.assertRaises(ValueError):
                    study.run(Path("local"))
