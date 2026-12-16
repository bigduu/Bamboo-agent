"""Offline Harbor fixtures with independent predictions and grades."""

import json
import math
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts import outcome_eval as oe


def write(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


def trial(job, task, answer="A", reward=1, status="finished", direct=False):
    uid = f"{job.name}-{task}"
    root = job / uid
    native = root / "agent"
    if not direct:
        write(native / "trajectory.json", {"steps": [{"message": "ignore ACP projection"}]})
        native /= "bamboo/session/prompt"
    write(
        root / "result.json",
        {
            "schema_version": 1,
            "id": uid,
            "task_name": task,
            "task_checksum": task + "-v1",
            "reward_valid": True,
            "verifier_result": {"rewards": {"reward": reward}},
        },
    )
    write(
        native / "run.json",
        {
            "schema_version": 1,
            "invocation_id": uid,
            "bamboo_version": "1",
            "status": status,
            "usage": {"total_tokens": 11},
            "settings": {"provider": "local", "model": "fixture", "workspace": uid},
        },
    )
    write(
        native / "trajectory.json",
        {
            "schema_version": "ATIF-v1.8",
            "trajectory_id": uid,
            "extra": {"status": status},
            "steps": [
                {"source": "user", "message": task},
                {"source": "agent", "message": uid, "tool_calls": [{"tool_call_id": uid}]},
                {"source": "agent", "message": answer, "reasoning_content": "PRIVATE"},
            ],
        },
    )
    write(
        job / "result.json",
        {
            "finished_at": "2026-12-05T16:01:51",
            "n_total_trials": len(list(job.glob("*/result.json"))),
            "stats": {"n_running_trials": 0, "n_pending_trials": 0},
        },
    )
    return root, native


class OutcomeEvaluation(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.jobs = [Path(folder.name).resolve() / job for job in ("main", "repeat")]
        self.root, self.native = trial(self.jobs[0], "demo", " A\r\n", direct=True)
        self.other, self.acp = trial(self.jobs[1], "demo")

    def evaluate(self, adapter="answer"):
        return oe.evaluate(self.jobs, adapter)

    def cli(self):
        return subprocess.run(
            [sys.executable, "-B", oe.__file__, "--adapter", "answer", *self.jobs],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_cli_uses_native_answer_and_ignores_intermediate_differences(self):
        run = self.cli()
        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertNotIn("PRIVATE", run.stdout)
        report = json.loads(run.stdout)
        row = report["tasks"][0]
        self.assertEqual(row["entropy_nats"], 0)
        self.assertEqual([r["root_tokens"] for r in row["runs"]], [11, 11])
        self.assertEqual(row["buckets"], {row["main_bucket"]: 2})
        self.assertIsNone(report["metrics"]["failure_average_precision"])

    def test_labels_never_affect_distribution_and_only_main_is_graded(self):
        before = self.evaluate()
        trial(self.jobs[1], "demo", reward=0)
        self.assertEqual(self.evaluate(), before)
        trial(self.jobs[0], "demo", reward=0, direct=True)
        after = self.evaluate()
        before["tasks"][0]["main_reward"] = 0
        self.assertEqual(before["tasks"], after["tasks"])
        self.assertEqual(after["metrics"]["failures"], 1)
        self.assertEqual(after["metrics"]["risk_coverage"][0]["risk"], 1)

    def test_ties_and_noninterpolated_average_precision(self):
        # Two tied high scores (one failure), two tied low scores (one failure).
        for i, job in enumerate(self.jobs):
            trial(job, "b", "fixed", 0)
            trial(job, "c", str(i), 1)
            trial(job, "d", str(i), 0)
        report = self.evaluate()
        self.assertAlmostEqual(report["tasks"][1]["entropy_nats"], math.log(2))
        summary = report["metrics"]
        self.assertEqual(summary["failure_average_precision"], 0.5)
        self.assertEqual(summary["pass_rate"], 0.5)
        self.assertEqual([p["coverage"] for p in summary["risk_coverage"]], [0.5, 1])
        self.assertEqual([p["risk"] for p in summary["risk_coverage"]], [0.5, 0.5])

    def test_risk_and_precision_have_opposite_orderings(self):
        trial(self.jobs[0], "bad", "one", 0)
        trial(self.jobs[1], "bad", "two")
        summary = self.evaluate()["metrics"]
        self.assertEqual(summary["failure_average_precision"], 1)
        self.assertEqual([p["risk"] for p in summary["risk_coverage"]], [0, 0.5])

    def test_invalid_reward_stays_unlabeled(self):
        path = self.root / "result.json"
        result = oe.read_object(path)
        for reward in (None, True, 0.5, "1", -1):
            result["verifier_result"]["rewards"]["reward"] = reward
            self.assertIsNone(oe.main_reward(result))
        result.update(reward_valid=False, verifier_result={"rewards": {"reward": 0}})
        write(path, result)
        report = self.evaluate()
        self.assertIsNone(report["tasks"][0]["main_reward"])
        self.assertEqual(report["metrics"]["unlabeled"], 1)
        self.assertIsNone(report["metrics"]["pass_rate"])
        self.assertEqual(report["metrics"]["risk_coverage"], [])

    def test_state_adapter_preserves_array_order_but_ignores_object_order(self):
        trial(self.jobs[1], "demo", "different answer")
        snapshot = Path("artifacts/logs/artifacts/outcome.json")
        write(self.root / snapshot, {"state": {"x": [1, 2], "y": False}})
        write(self.other / snapshot, {"state": {"y": False, "x": [1, 2]}})
        self.assertEqual(self.evaluate("state")["tasks"][0]["entropy_nats"], 0)
        write(self.other / snapshot, {"state": {"y": False, "x": [2, 1]}})
        self.assertAlmostEqual(self.evaluate("state")["tasks"][0]["entropy_nats"], math.log(2))

    def test_state_refuses_missing_or_ambiguous_snapshot(self):
        with self.assertRaisesRegex(ValueError, "outcome.json"):
            self.evaluate("state")
        path = self.root / "artifacts/logs/artifacts/outcome.json"
        write(path, {"state": "ok", "reward": 1})
        with self.assertRaisesRegex(ValueError, "only snapshot"):
            self.evaluate("state")
        path.write_text('{"state": 0, "state": 1}', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "duplicate JSON"):
            self.evaluate("state")

    def test_timeout_and_unanswered_calls_are_distinct(self):
        trial(self.jobs[1], "demo", status="timed_out")
        path = self.native / "trajectory.json"
        data = oe.read_object(path)
        data["steps"].pop()
        write(path, data)
        self.assertEqual(
            self.evaluate()["tasks"][0]["buckets"], {"status:timed_out": 1, "no_answer": 1}
        )

    def test_observed_state_survives_timeout(self):
        trial(self.jobs[1], "demo", status="timed_out")
        snapshot = Path("artifacts/logs/artifacts/outcome.json")
        write(self.root / snapshot, {"state": 123})
        partial = self.evaluate("state")["tasks"][0]
        self.assertIn("status:timed_out", partial["buckets"])
        write(self.other / snapshot, {"state": 123})
        complete = self.evaluate("state")["tasks"][0]
        self.assertEqual(complete["entropy_nats"], 0)
        self.assertEqual([r["status"] for r in complete["runs"]], ["finished", "timed_out"])

    def test_incomplete_job_and_missing_trial_fail_closed(self):
        path = self.jobs[0] / "result.json"
        summary = oe.read_object(path)
        write(path, {**summary, "finished_at": None})
        with self.assertRaisesRegex(ValueError, "finished Harbor job"):
            self.evaluate()
        write(path, {**summary, "n_total_trials": 2})
        with self.assertRaisesRegex(ValueError, "incomplete trial roster"):
            self.evaluate()

    def test_mismatched_jobs_and_reused_invocations_fail_closed(self):
        with self.assertRaisesRegex(ValueError, "repeat"):
            oe.evaluate(self.jobs[:1], "answer")
        with self.assertRaisesRegex(ValueError, "duplicate Bamboo"):
            oe.evaluate(self.jobs * 2, "answer")
        trial(self.jobs[1], "extra")
        run = self.cli()
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("roster mismatch", run.stderr)
        self.assertEqual(run.stdout, "")

    def test_rejects_drift_between_repeats(self):
        for path, field, value, error in [
            (self.other / "result.json", "task_checksum", "v2", "checksum"),
            (self.acp / "run.json", "settings", {"provider": "p", "model": "y"}, "settings"),
            (self.acp / "trajectory.json", "trajectory_id", "stale", "ID mismatch"),
            (self.acp / "trajectory.json", "extra", {"status": "running"}, "stale"),
            (self.acp / "trajectory.json", "steps", [{"source": "user", "message": "x"}], "prompt"),
        ]:
            with self.subTest(error=error):
                original = oe.read_object(path)
                write(path, {**original, field: value})
                with self.assertRaisesRegex(ValueError, error):
                    self.evaluate()
                write(path, original)

    def test_ambiguous_prompt_is_not_silently_selected(self):
        write(self.other / "agent/bamboo/session/second/run.json", {})
        with self.assertRaisesRegex(ValueError, "exactly one"):
            self.evaluate()


if __name__ == "__main__":
    unittest.main()
