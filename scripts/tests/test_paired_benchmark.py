import sys
import unittest
from itertools import permutations
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from paired_benchmark import schedule
from team_tasks import paired_prompt

sys.path.pop(0)


class PairedTests(unittest.TestCase):
    def test_delegation_alternates_and_preserves_goals(self):
        self.assertEqual(
            list(schedule("delegation", 2)),
            [
                ("sum", 1, ("solo", "team")),
                ("join", 1, ("team", "solo")),
                ("sum", 2, ("team", "solo")),
                ("join", 2, ("solo", "team")),
            ],
        )
        for kind in ("sum", "join"):
            solo, team = (paired_prompt(kind, arm) for arm in ("solo", "team"))
            self.assertNotIn("SubAgent", solo)
            self.assertIn("SubAgent", team)
            self.assertEqual(solo.split("禁止联网")[1], team.split("禁止联网")[1])

    def test_first_request_isolates_seeds_and_reverses_order(self):
        self.assertEqual(
            list(schedule("startup", 2)),
            [
                ("sum", 11, ("default", "background")),
                ("sum", 12, ("background", "default")),
            ],
        )

    def test_startup_baseline_balances_every_position(self):
        arms = ("previous", "default", "background")
        rows = list(schedule("startup", 6, baseline=True))
        self.assertEqual([seed for _, seed, _ in rows], list(range(11, 17)))
        self.assertCountEqual([order for _, _, order in rows], permutations(arms))
