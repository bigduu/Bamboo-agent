"""Check paired verifier and exit accounting against real and synthetic results."""

import csv
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/compare_benchmark.py"
ARCHIVE = ROOT / "docs/benchmarks/terminal-bench-2.1-2026-11-15/results.csv"
HEADER = ["task"] + [
    f"{side}_{field}"
    for side in ("old", "new")
    for field in ("outcome", "reward", "normal_exit", "agent_exception", "agent_seconds")
] + ["new_infrastructure_retry"]
PASS = ["pass", "1", "true", "", "1.5"]
FAIL = ["fail", "0", "true", "", "2"]
TIMEOUT = ["pass", "1", "false", "AgentTimeoutError", "3"]
INFRA = ["infra", "", "true", "RuntimeError", ""]


class Comparison(unittest.TestCase):
    def run_cli(self, path, *args):
        return subprocess.run(
            [sys.executable, "-B", SCRIPT, path, *args],
            text=True, capture_output=True, check=False,
        )

    def compare(self, rows, header=HEADER, *, expect_error=False):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "measurements.csv"
            with path.open("w", newline="", encoding="utf-8") as out:
                csv.writer(out).writerows([header, *rows])
            run = self.run_cli(path, "--baseline", "old", "--candidate", "new")
        if expect_error:
            self.assertEqual(run.returncode, 2, run.stderr)
            self.assertNotIn("Traceback", run.stderr)
            self.assertEqual(run.stdout, "")
            return
        self.assertEqual(run.returncode, 0, run.stderr)
        return json.loads(run.stdout)

    def test_archived_cohort_keeps_both_denominators(self):
        run = self.run_cli(ARCHIVE)
        self.assertEqual(run.returncode, 0, run.stderr)
        report = json.loads(run.stdout)
        self.assertEqual(report["tasks"], 78)
        self.assertEqual(report["full"]["baseline"]["graded"], 76)
        dev = report["full"]["candidate"]
        self.assertEqual((dev["graded"], dev["passes"], dev["normal_passes"]), (78, 60, 51))
        self.assertEqual((dev["timeouts"], dev["passing_timeouts"]), (16, 9))
        self.assertEqual(dev["retried_tasks"], ["filter-js-from-html"])
        self.assertIsNone(report["full"]["baseline"]["retried_tasks"])
        pairs = report["paired"]
        self.assertEqual(pairs["tasks"], 76)
        for side, passed, normal in (("baseline", 55, 51), ("candidate", 58, 49)):
            self.assertEqual(pairs[side]["passes"], passed)
            self.assertEqual(pairs[side]["normal_passes"], normal)
        self.assertEqual(pairs["passes"]["delta"], 3)
        self.assertEqual(pairs["normal_passes"]["delta"], -2)
        self.assertEqual(pairs["baseline"]["other_abnormal_passes"], 1)
        self.assertEqual(pairs["candidate"]["other_abnormal_passes"], 0)
        self.assertEqual(len(pairs["passes"]["gains"]), 10)
        self.assertEqual(len(pairs["passes"]["losses"]), 7)
        self.assertEqual(pairs["normal_pass_to_passing_timeout"], [
            "headless-terminal", "largest-eigenval", "query-optimize",
            "sqlite-with-gcov", "torch-tensor-parallelism",
        ])

    def test_deltas_ignore_ungraded_and_distinguish_non_timeout_exits(self):
        other = ["pass", "1", "false", "NonZeroAgentExitCodeError", "2.25"]
        rows = [
            ["z", *FAIL, *TIMEOUT, "true"],
            ["a", *PASS, *other, "false"],
            ["b", *INFRA, *PASS, "false"],
            ["c", *PASS, *INFRA, "false"],
        ]
        report = self.compare(rows)
        self.assertEqual(report, self.compare(reversed(rows)))
        self.assertEqual(report["full"]["baseline"]["infra_tasks"], ["b"])
        self.assertEqual(report["full"]["candidate"]["infra_tasks"], ["c"])
        pairs = report["paired"]
        self.assertEqual(pairs["passes"]["gains"], ["z"])
        self.assertEqual(pairs["normal_passes"]["losses"], ["a"])
        self.assertEqual(pairs["normal_pass_to_passing_timeout"], [])
        self.assertEqual(pairs["candidate"]["other_abnormal_exits"], 1)
        self.assertEqual(pairs["candidate"]["retried_tasks"], ["z"])

    def test_no_valid_pairs_is_not_a_tie(self):
        report = self.compare([["task", *INFRA, *FAIL, "false"]])
        self.assertIsNone(report["paired"])
        self.assertIsNone(report["full"]["baseline"]["pass_rate"])
        self.assertEqual(report["full"]["candidate"]["pass_rate"], 0)

    def test_invalid_reward_with_a_numeric_score_never_counts(self):
        header = [*HEADER, "old_reward_valid", "new_reward_valid"]
        rows = [
            ["a", *FAIL, *PASS, "false", "true", "false"],
            ["b", *FAIL, *PASS, "false", "false", "true"],
        ]
        report = self.compare(rows, header)
        self.assertIsNone(report["paired"])
        self.assertEqual(report["full"]["baseline"]["invalid_reward_tasks"], ["b"])
        self.assertEqual(report["full"]["candidate"]["invalid_reward_tasks"], ["a"])
        self.assertEqual(report["full"]["candidate"]["infra_tasks"], [])
        self.assertEqual(report["full"]["candidate"]["graded"], 1)
        self.assertEqual(report["full"]["baseline"]["graded"], 1)
        for invalid in ("", "yes", "1"):
            self.compare([[*rows[0][:-1], invalid]], header, expect_error=True)
        self.compare([["a", *INFRA, *PASS, "false", "true", "true"]], header, expect_error=True)

    def test_repeat_distinguishes_trials_of_one_task(self):
        header = [*HEADER, "repeat", "new_reward_valid"]
        rows = [
            ["a", *FAIL, *PASS, "true", "1", "true"],
            ["a", *PASS, *FAIL, "false", "2", "true"],
            ["a", *FAIL, *PASS, "false", "3", "false"],
        ]
        report = self.compare(rows, header)
        self.assertEqual(report, self.compare(reversed(rows), header))
        self.assertEqual(report["schema_version"], 2)
        self.assertEqual((report["tasks"], report["trials"]), (1, 3))
        paired = report["paired"]
        self.assertEqual((paired["tasks"], paired["trials"]), (1, 2))
        self.assertEqual(paired["candidate"]["pass_rate"], 0.5)
        self.assertEqual(paired["passes"]["gains"], [{"task": "a", "repeat": "1"}])
        self.assertEqual(paired["passes"]["losses"], [{"task": "a", "repeat": "2"}])
        self.assertEqual(paired["candidate"]["retried_tasks"], paired["passes"]["gains"])
        for repeat in ("1", " 1 ", "", " "):
            self.compare([*rows, [*rows[0][:-2], repeat, "true"]], header, expect_error=True)

    def test_reversing_runs_reverses_the_two_deltas(self):
        run = self.run_cli(ARCHIVE, "--baseline", "dev", "--candidate", "bash")
        self.assertEqual(run.returncode, 0, run.stderr)
        pairs = json.loads(run.stdout)["paired"]
        self.assertEqual(pairs["passes"]["delta"], -3)
        self.assertEqual(pairs["normal_passes"]["delta"], 2)
        self.assertEqual(pairs["normal_pass_to_passing_timeout"], ["fix-ocaml-gc"])

    def test_rejects_same_run_and_unknown_prefix(self):
        for name in ("bash", "", "nonexistent"):
            with self.subTest(name=name):
                run = self.run_cli(ARCHIVE, "--candidate", name)
                self.assertEqual(run.returncode, 2)
                self.assertIn("error:", run.stderr)
                self.assertEqual(run.stdout, "")

    def test_duplicate_or_incomplete_measurements_are_rejected(self):
        row = ["a", *PASS, *FAIL, "false"]
        for rows in ([], [row, row], [row[:-1]], [[*row, ""]], [["", *row[1:]]]):
            with self.subTest(rows=rows):
                self.compare(rows, expect_error=True)
        self.compare([row], header=["task", "task", *HEADER[2:]], expect_error=True)
        self.compare([row], header=["task", "other", *HEADER[2:]], expect_error=True)

    def test_conflicting_or_invalid_values_are_rejected(self):
        for key, invalid in (
            ("old_outcome", "infra"), ("new_outcome", "pending"),
            ("new_reward", ""), ("old_reward", "0"), ("new_normal_exit", "yes"),
            ("old_agent_exception", "AgentTimeoutError"), ("new_infrastructure_retry", "1"),
            ("old_agent_seconds", "NaN"), ("new_agent_seconds", "-1"),
            ("new_agent_seconds", "inf"),
        ):
            with self.subTest(key=key, value=invalid):
                row = ["x", *PASS, *FAIL, "false"]
                row[HEADER.index(key)] = invalid
                self.compare([row], expect_error=True)

    def test_malformed_exception_name_cannot_hide_a_passing_timeout(self):
        for invalid in ("AgentTimeoutError ", " AgentTimeoutError", "AgentTimeout\nError", " "):
            with self.subTest(exception=invalid):
                row = ["x", *PASS, *TIMEOUT, "false"]
                row[HEADER.index("new_agent_exception")] = invalid
                self.compare([row], expect_error=True)
