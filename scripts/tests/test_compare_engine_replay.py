"""Compare the public fingerprint envelope without exposing untrusted log contents."""

from copy import deepcopy
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from scripts import compare_engine_replay as replay


def fixture():
    return {
        "case": "frozen-read", "input": "0" * 64, "version": 1,
        "steps": [
            {"stage": stage, **{k: "a" * 64 for k in fields}}
            for stage, fields in replay.STAGES
        ],
    }


class EngineReplay(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.base = Path(folder.name) / "base.log"
        self.head = Path(folder.name) / "head.log"
        self.write(self.base, fixture())

    @staticmethod
    def write(path, data):
        path.write_text("compiler log\nBAMBOO_REPLAY " + json.dumps(data) + "\n", encoding="utf-8")

    def run_cli(self):
        return subprocess.run(
            [sys.executable, "-B", replay.__file__, self.base, self.head],
            capture_output=True, text=True, check=False,
        )

    def test_first_divergence_is_ordered_and_contains_no_values(self):
        data = fixture()
        self.write(self.head, data)
        result = self.run_cli()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIsNone(json.loads(result.stdout)["first_difference"])
        data["steps"][0]["capabilities"] = "b" * 64
        data["steps"][1]["call"] = "c" * 64
        self.write(self.head, data)
        result = self.run_cli()
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stdout)["first_difference"],
                         {"stage": "request", "field": "capabilities"})
        self.assertNotIn("b" * 64, result.stdout)

    def test_every_observation_is_compared(self):
        original = fixture()
        for i, (stage, fields) in enumerate(replay.STAGES):
            for field in fields:
                candidate = deepcopy(original)
                candidate["steps"][i][field] = "f" * 64
                self.assertEqual(replay.compare(original, candidate), {"stage": stage, "field": field})

    def test_mismatched_input_is_not_an_engine_difference(self):
        data = fixture()
        data["input"] = "1" * 64
        self.write(self.head, data)
        self.assertEqual(self.run_cli().returncode, 2)

    def test_unknown_malformed_or_duplicate_fields_fail_without_echo(self):
        data = fixture()
        data["steps"][1]["PRIVATE"] = "PRIVATE"
        self.write(self.head, data)
        result = self.run_cli()
        self.assertEqual(result.returncode, 2)
        self.assertNotIn("PRIVATE", result.stderr)
        self.assertEqual(result.stdout, "")
        text = self.base.read_text()
        for bad in ("", text + text, text.replace('"version": 1', '"version": 1, "version": 1')):
            self.head.write_text(bad)
            with self.assertRaises(ValueError):
                replay.load(self.head)

    def test_invalid_coverage_or_version_rejected(self):
        steps = fixture()["steps"]
        for update in (
            {"version": True}, {"version": 2}, {"case": "other"}, {"input": None},
            {"steps": steps[:-1]}, {"steps": steps[::-1]},
            {"steps": [{**steps[0], "model": "short"}, *steps[1:]]},
            {"steps": [steps[0], {"stage": "dispatch"}, *steps[2:]]},
        ):
            with self.subTest(update=update):
                self.write(self.head, {**fixture(), **update})
                with self.assertRaises(ValueError):
                    replay.load(self.head)
