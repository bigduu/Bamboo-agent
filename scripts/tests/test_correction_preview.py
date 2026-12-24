"""Check the study protocol without a Jiandu installation."""

import json
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import correction_preview as study

sys.path.pop(0)


class PreviewStudy(unittest.TestCase):
    def test_same_input_opposite_profiles_and_corrupted_advice(self):
        # A deliberately over-eager host makes every recalled lesson applicable.
        stores = {}

        def host(binary, root, method, *args):
            if method == "learning_capabilities":
                return {"feedback_generation": 1, "lesson_applicability": 1}
            if method == "reflect_guarded":
                self.assertNotIn(root, stores)
                stores[root] = {
                    "id": args[1],
                    "generation": "new",
                    "scope": "project",
                    "content": args[2]["content"],
                }
                return stores[root]
            if method == "record_feedback_guarded":
                if args[-1] == "corrected":
                    stores.pop(root)
                    return {"status": "contradicted"}
                stores[root].update(status="active", generation="fresh")
                return stores[root]
            if method == "set_lesson_examples":
                self.assertEqual(args[2], "fresh")
                return True
            if method == "recall_lessons_guarded":
                return [stores[root]] if root in stores else []
            self.assertEqual(method, "preview_lesson")
            self.assertEqual(args[2], "fresh")
            return "applicable"

        with patch.object(study, "call", host):
            result = study.run(Path("local"))
        self.assertEqual(result["total"]["errors"], 0)
        self.assertTrue(all(not Path(root).exists() for root in stores))
        groups = result["by_kind"]
        self.assertEqual(groups["override"]["recalled"], 6)
        self.assertEqual(groups["override"]["verdicts"], {"veto": 6})
        self.assertEqual(groups["override"]["policy"]["raw"]["used"], 0)
        self.assertEqual(
            groups["override"]["execution"], {"baseline": 6, "raw": 6, "preview": 6}
        )
        self.assertEqual(groups["withdrawn"]["verdicts"], {"miss": 6})
        self.assertEqual(groups["reversal"]["execution"]["preview"], 6)
        self.assertEqual(groups["positive"]["execution"]["preview"], 6)
        self.assertEqual(groups["wrong_advice"]["execution"]["preview"], 0)
        self.assertEqual(
            groups["wrong_advice"]["policy"]["preview"]["incorrect_when_used"], 6
        )
        self.assertEqual(
            groups["negative_wins"]["policy"]["preview"]["on_irrelevant_tasks"], 6
        )
        for row in result["rows"]:
            if row["kind"] == "wrong_advice":
                self.assertNotEqual(row["outputs"]["preview"], row["expected"])

    def test_policy_and_execution_are_independent(self):
        family = study.FAMILIES[0]
        history, tasks = next(study.schedule(family, 0))
        task = tasks[0]
        hit = {"scope": "project", "id": "x", "generation": "g", "content": history[0]}

        def assess(verdict, candidate=hit):
            rpc = Mock(side_effect=[[candidate], verdict])
            return study.measure(rpc, ("x", "g"), family, 0, history, task, None)

        rows = [assess(v) for v in ("applicable", "unknown", "excluded", "invalid")]
        rows.append(assess("applicable", dict(hit, generation="stale")))
        rows.append(assess("applicable", dict(hit, content="arbitrary input")))
        result = study.summarize(rows)
        self.assertEqual(result["n"], 6)
        self.assertEqual(result["errors"], 3)
        self.assertEqual(result["execution"], {"baseline": 0, "raw": 4, "preview": 1})
        self.assertEqual(result["policy"]["preview"]["missed_relevant_tasks"], 5)
        self.assertEqual(rows[0]["outputs"]["preview"], 'West, Bay|5\n"East ""A"""|8\n')
        self.assertEqual(rows[1]["outputs"]["preview"], rows[1]["outputs"]["baseline"])

    def test_broken_host_retains_all_assignments(self):
        with patch.object(
            study, "call", side_effect=subprocess.TimeoutExpired("host", 5)
        ):
            report = study.run(Path("unavailable"))
        self.assertEqual(report["total"]["n"], 66)
        self.assertEqual(report["total"]["errors"], 66)
        self.assertEqual(
            report["total"]["execution"], {"baseline": 36, "raw": 0, "preview": 0}
        )
        for group in report["by_kind"].values():
            self.assertEqual(group["n"], 6)
        self.assertEqual(report["adoption"], "unknown")

    def test_private_host_process_has_no_inherited_environment(self):
        with patch.object(subprocess, "run") as run:
            run.return_value.stdout = '{"ok":"unknown"}\n'
            self.assertEqual(
                study.call(
                    "/local/jiandu",
                    "/private",
                    "preview_lesson",
                    "project",
                    "x",
                    "g",
                    "a\nb",
                ),
                "unknown",
            )
            args, kwargs = run.call_args
            self.assertEqual(
                args[0], ["/local/jiandu", "host-v1", "--data-dir", "/private"]
            )
            self.assertEqual(kwargs["env"], {"HOME": "/private"})
            self.assertEqual(kwargs["cwd"], "/private")
            self.assertEqual(len(kwargs["input"].splitlines()), 1)
            self.assertEqual(json.loads(kwargs["input"])["args"][-1], "a\nb")
            run.return_value.stdout = '{"error":"missing"}\n'
            with self.assertRaises(ValueError):
                study.call("/local/jiandu", "/private", "preview_lesson")
