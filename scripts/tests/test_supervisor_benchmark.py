"""Offline grading and routing tests with no provider, Bamboo profile or API calls."""

import hashlib
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import supervisor_benchmark as bench

sys.path.pop(0)


def stopped():
    return {
        "ticket": {"id": "a", "current_submission": "s", "contract_revision": 1},
        "submissions": [
            {
                "id": "s",
                "work_id": "a",
                "stale": False,
                "contract_revision": 1,
                "assignment_id": "worker",
                "artifacts": [{"sha256": hashlib.sha256(b"RESULT=25").hexdigest()}],
            }
        ],
        "controls": {
            "process_stopped": True,
            "assignment_id": "worker",
            "submission_id": "s",
        },
    }


class SupervisorTests(unittest.TestCase):
    def test_exact_stopped_artifact(self):
        self.assertEqual(bench.score(stopped(), "worker", "RESULT=25"), ("s", True))
        self.assertEqual(bench.score(stopped(), "worker", "RESULT=0"), ("s", False))
        page = stopped()
        page["submissions"][0]["artifacts"].append({"sha256": "extra"})
        self.assertEqual(bench.score(page, "worker", "RESULT=25"), ("s", False))

    def test_reject_stale_unstopped_and_wrong_assignment(self):
        for key, bad in [
            ("stale", True),
            ("work_id", "b"),
            ("contract_revision", 2),
            ("assignment_id", "other"),
        ]:
            page = stopped()
            page["submissions"][0][key] = bad
            with self.assertRaises(RuntimeError):
                bench.score(page, "worker", "RESULT=25")
        page = stopped()
        page["controls"]["process_stopped"] = False
        with self.assertRaises(RuntimeError):
            bench.score(page, "worker", "RESULT=25")

    @patch.object(bench, "http")
    def test_receipts_and_fail_closed(self, http):
        model = bench.Decisions(
            "http://127.0.0.1:3425/v1", "opencode-go/deepseek-v4.1-flash"
        )
        response = {
            "model": model.model,
            "usage": {"prompt_tokens": 2, "completion_tokens": 1, "total_tokens": 3},
            "choices": [{"finish_reason": "stop", "message": {"content": "A1"}}],
        }
        http.return_value = response
        model.schedule({}, "A1")
        self.assertEqual(model.calls[0]["total_tokens"], 3)
        with self.assertRaisesRegex(RuntimeError, "incorrect_dispatch"):
            model.schedule({}, "B1")
        response["usage"]["total_tokens"] = 100
        with self.assertRaisesRegex(RuntimeError, "usage_invalid"):
            model.schedule({}, "A1")
        response["model"] = "fallback"
        with self.assertRaisesRegex(RuntimeError, "model_mismatch"):
            model.schedule({}, "A1")

    def test_live_requires_loopback_and_deepseek(self):
        for endpoint, model in [
            ("https://example.org", "deepseek"),
            ("http://127.0.0.1:1234/v1", "other"),
        ]:
            with self.assertRaises(RuntimeError):
                bench.Decisions(endpoint, model)

    def test_worker_requires_its_own_read_result(self):
        gate = SimpleNamespace(
            label="A1",
            phase=0,
            file="fixture.txt",
            fault=False,
            model=bench.Decisions(None, None),
        )
        handler = SimpleNamespace(server=gate)
        req = {"messages": [{"role": "user", "content": "Reconcile A1"}]}
        delta, _ = bench.Provider.response(handler, req)
        rows = bench.ROWS["A"]
        tool = {
            "role": "tool",
            "tool_call_id": "other",
            "content": json.dumps(
                {"content": rows, "sha256": hashlib.sha256(rows.encode()).hexdigest()}
            ),
        }
        req["messages"].append(tool)
        with self.assertRaisesRegex(RuntimeError, "unmatched_read"):
            bench.Provider.response(handler, req)
        req["messages"].insert(1, {"role": "assistant", **delta})
        with self.assertRaisesRegex(RuntimeError, "unmatched_read"):
            bench.Provider.response(handler, req)
        tool["tool_call_id"] = "read_fixture"
        self.assertEqual(
            bench.Provider.response(handler, req), ({"content": "RESULT=25"}, "stop")
        )
