import json
import sys
import tempfile
import time
import unittest
from itertools import permutations
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from paired_benchmark import StartupMeter, installed_plugins, is_task_request, schedule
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

    def test_installed_order_balances_every_position(self):
        rows = list(schedule("startup", 6, installed=True))
        self.assertCountEqual(
            [order for _, _, order in rows],
            permutations(("default", "installed", "background")),
        )

    def test_count_only_committed_local_plugins(self):
        with tempfile.TemporaryDirectory() as temp:
            data = Path(temp)
            self.assertEqual(installed_plugins(data), {})
            directory = data / "plugins" / "jiandu"
            directory.mkdir(parents=True)
            registry = directory.parent / "installed.json"
            item = {
                "id": "jiandu",
                "version": "1.2.3",
                "plugin_dir": str(directory),
                "status": "installing",
            }
            registry.write_text(json.dumps({"plugins": [item]}))
            self.assertEqual(installed_plugins(data), {})
            del item["status"]  # committed legacy record
            registry.write_text(json.dumps({"plugins": [item]}))
            with self.assertRaises(ValueError):
                installed_plugins(data)
            (directory / "plugin.json").write_text("{}")
            self.assertEqual(installed_plugins(data), {"jiandu": "1.2.3"})
            registry.write_text(json.dumps({"plugins": [item, item]}))
            with self.assertRaises(ValueError):
                installed_plugins(data)

    def test_startup_clocks_separate_task_from_auxiliary_requests(self):
        prompt = paired_prompt("sum", "solo")
        user = {"role": "user", "content": prompt}
        tools = [{"function": {"name": "Read"}}]
        for message in (
            {"messages": [user]},
            {"messages": [dict(user, role="system")], "tools": tools},
            {"messages": [dict(user, content="memory")], "tools": tools},
        ):
            self.assertFalse(is_task_request(message))
        request = {"messages": [user], "tools": tools}
        self.assertTrue(is_task_request(request))
        user["content"] = [{"type": "text", "text": prompt}]
        self.assertTrue(is_task_request(request))
        with tempfile.TemporaryDirectory() as temp:
            meter = StartupMeter("https://example.invalid", "m", "unused", 3)
            meter.prepare_trial(None, None, Path(temp), {})
            start = time.monotonic()
            meter.reserve({"messages": [user]})
            self.assertIsNone(meter.task_at)
            meter.reserve(request)
            first = meter.task_at
            meter.reserve(request)
            self.assertEqual(first, meter.task_at)
            self.assertLessEqual(start, meter.first_request_at)
            self.assertLessEqual(meter.first_request_at, first)
            self.assertNotIn(prompt, json.dumps(meter.trial_metrics(start)))

    def test_unreadable_registry_does_not_break_forwarding(self):
        with tempfile.TemporaryDirectory() as temp:
            data = Path(temp)
            meter = StartupMeter("https://example.invalid", "m", "unused", 1)
            meter.prepare_trial(None, None, data, {})
            (data / "plugins").mkdir()
            (data / "plugins" / "installed.json").write_text("{")
            request = {
                "messages": [{"role": "user", "content": paired_prompt("sum", "solo")}],
                "tools": [{"function": {"name": "Read"}}],
            }
            start = time.monotonic()
            index = meter.reserve(request)
            self.assertEqual(index, 0)
            meter.finish(index)
            self.assertFalse(meter.pending)
            result = meter.trial_metrics(start)
            self.assertTrue(result["plugin_observation_error"])
            self.assertIsNone(result["plugins_at_task"])
            self.assertIsNone(result["plugins_after"])

    def test_unexpected_model_traffic_before_timing_is_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            meter = StartupMeter("https://example.invalid", "m", "unused", 3)
            self.assertIsNone(meter.reserve({}))
            with self.assertRaises(RuntimeError):
                meter.prepare_trial(None, None, Path(temp), {})
            self.assertEqual(meter.observations, [])
