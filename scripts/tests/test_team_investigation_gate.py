"""Six-turn acceptance compares paired observations, including interruptions."""

import json
from pathlib import Path
import subprocess
import sys
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from team_investigation_gate import evaluate
sys.path.pop(0)


class Gate(unittest.TestCase):
    def setUp(self):
        self.seeds = [17, 18]
        self.rows = [
            dict(arm=arm, seed=seed, turn=t, kind="open", status="ok", useful=False,
                 calls=3, billed_calls=3, usd_micro=80 if arm == "base" else 75)
            for arm in ("base", "candidate") for seed in self.seeds for t in range(1, 7)
        ]
        self.rows[12]["useful"] = True

    def run_gate(self):
        return evaluate(self.seeds, self.rows)

    def test_requires_measured_improvement(self):
        self.rows.reverse()
        result = self.run_gate()
        self.assertTrue(result["passed"])
        self.assertEqual(result["candidate"]["whole"], 2)
        self.assertEqual(result["candidate"]["calls"], 36)
        self.assertEqual(result["candidate"]["useful"], 1)
        self.assertEqual(result["candidate"]["usd_micro"], 900)
        for r in self.rows:
            r["useful"] = False
        self.assertFalse(self.run_gate()["passed"])

    def test_whole_session_loss_overrides_turn_gains(self):
        for i in (0, 1, 2, 13, 19):
            self.rows[i]["status"] = "failed"
        result = self.run_gate()
        self.assertEqual(result["turns"], {"gains": 2, "losses": 1})
        self.assertEqual(result["sessions"], {"gains": 0, "losses": 1})
        self.assertTrue(result["checks"]["turn_success"])
        self.assertFalse(result["checks"]["session_success"])
        self.assertFalse(result["passed"])

    def test_failed_calls_still_cost_money(self):
        self.rows[2]["status"] = "failed"
        self.rows[14].update(status="failed", usd_micro=150)
        result = self.run_gate()
        self.assertEqual(result["candidate"]["usd_micro"], 975)
        self.assertFalse(result["checks"]["lower_spend"])
        self.assertFalse(result["passed"])

    def test_interrupted_tail_does_not_earn_savings(self):
        for i in (4, 16):
            self.rows[i]["status"] = "failed"
            self.rows[i + 1].update(status="missing", calls=0, billed_calls=0, usd_micro=0)
        result = self.run_gate()
        self.assertEqual(result["candidate"]["missing"], 1)
        self.assertEqual(result["candidate"]["ok"], 10)
        self.assertFalse(result["passed"])
        self.rows[16].update(status="missing", calls=0, billed_calls=0, usd_micro=0)
        self.rows[17].update(status="ok", calls=1, billed_calls=1, usd_micro=1)
        with self.assertRaises(ValueError):
            self.run_gate()

    def test_zero_call_failure_cannot_create_savings(self):
        self.rows[1]["status"] = "failed"
        self.rows[13].update(status="failed", calls=0, billed_calls=0, usd_micro=0)
        self.assertFalse(self.run_gate()["passed"])

    def test_no_price_or_no_baseline_success(self):
        self.rows[13]["billed_calls"] = 2
        result = self.run_gate()
        self.assertFalse(result["checks"]["complete_billing"])
        self.assertIsNone(result["candidate"]["micro_per_success"])
        self.assertFalse(result["passed"])
        self.rows[13]["billed_calls"] = 3
        for row in self.rows[:12]:
            row["status"] = "failed"
        self.assertFalse(self.run_gate()["passed"])

    def test_reject_unpaired_duplicate_or_mixed_cases(self):
        for seeds, rows in [
            ([], []), ([17, 17], self.rows), ([True, 18], self.rows),
            (self.seeds, self.rows[:-1]), (self.seeds, self.rows + self.rows[:1]),
            ([17, 18, 19], self.rows),
        ]:
            with self.assertRaises(ValueError):
                evaluate(seeds, rows)
        for key, value in [
            ("seed", True), ("turn", True), ("turn", 7), ("status", "missing"),
            ("kind", "owner"), ("kind", "flat"), ("arm", "joint"), ("calls", 0),
            ("usd_micro", -1), ("usd_micro", 0.5), ("useful", 1), ("billed_calls", 4),
        ]:
            with self.subTest(key=key), self.assertRaises(ValueError):
                evaluate(self.seeds, [dict(self.rows[0], **{key: value})] + self.rows[1:])
        self.rows[12]["status"] = "failed"
        with self.assertRaises(ValueError):
            self.run_gate()

    def test_cli_exit_status_distinguishes_rejection_from_invalid_data(self):
        for code in (0, 1, 2):
            if code == 1:
                self.rows[12]["useful"] = False
            if code == 2:
                self.rows.pop()
            proc = subprocess.run(
                [sys.executable, "-B", str(SCRIPTS / "team_investigation_gate.py")],
                input=json.dumps(dict(seeds=self.seeds, rows=self.rows)),
                capture_output=True, text=True, timeout=10,
            )
            self.assertEqual(proc.returncode, code)
            if code != 2:
                self.assertEqual(json.loads(proc.stdout), self.run_gate())
