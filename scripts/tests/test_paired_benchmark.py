import io
import json
import os
import sys
import tempfile
import time
import unittest
from contextlib import nullcontext, redirect_stderr
from itertools import permutations
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from paired_benchmark import (
    StartupMeter,
    installed_plugins,
    is_task_request,
    main,
    prime_plugins,
    schedule,
)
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

    def test_defaults_only_requires_startup_and_baseline(self):
        common = [
            "paired",
            "--live",
            "--binary",
            "new",
            "--defaults-only",
            "--output",
            "unused",
        ]
        for flags in (
            ["--scenario", "startup"],
            ["--scenario", "delegation", "--baseline", "old"],
            ["--scenario", "startup", "--with-installed"],
        ):
            with self.subTest(flags=flags), patch.object(sys, "argv", common + flags):
                with (
                    redirect_stderr(io.StringIO()) as errors,
                    self.assertRaises(SystemExit),
                ):
                    main()
                self.assertIn("--defaults-only requires", errors.getvalue())

    @unittest.skipUnless(os.name == "posix", "the runner requires POSIX")
    def test_defaults_only_alternates_binaries_and_requires_task_evidence(self):
        seen = []

        def simulate(exe, kind, seed, model, meter, timeout, *, mode, background, plugins):
            self.assertTrue(plugins)
            self.assertIsInstance(meter, StartupMeter)
            self.assertFalse(meter.prime or background)
            self.assertEqual((kind, mode), ("sum", "solo"))
            seen.append((seed, exe.name))
            return {
                "passed": True,
                "model_match": True,
                "effort_match": True,
                "tokens": 10,
                "task_request_s": None if len(seen) == 2 else 1.0,
                "plugin_observation_error": len(seen) == 3,
            }

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            for name in ("old", "new"):
                (root / name).write_text(name)
                (root / name).chmod(0o700)
            output = root / "output.jsonl"
            args = [
                "paired",
                "--live",
                "--scenario",
                "startup",
                "--defaults-only",
                "--pairs",
                "2",
                "--baseline",
                str(root / "old"),
                "--binary",
                str(root / "new"),
                "--output",
                str(output),
            ]
            env = {
                "BAMBOO_OPENAI_BASE_URL": "https://example.invalid",
                "BAMBOO_OPENAI_MODEL": "test",
                "BAMBOO_OPENAI_API_KEY": "unused",
            }
            env.update(BAMBOO_PLUGIN_CACHE_DIR="/private/path", BAMBOO_PLUGIN_NPM_MIRROR="tencent")
            with (
                patch.object(sys, "argv", args),
                patch.dict(os.environ, env, clear=True),
                patch("paired_benchmark.trial", simulate),
            ):
                self.assertEqual(main(), 1)
            meta, *rows = map(json.loads, output.read_text().splitlines())
            self.assertTrue(meta["defaults_only"])
            self.assertTrue(meta["shared_plugin_cache"])
            self.assertEqual(meta["plugin_mirror"], "tencent")
            self.assertNotIn("/private/path", output.read_text())
            self.assertNotEqual(meta["binary_sha256"], meta["baseline_sha256"])
            self.assertEqual(seen, [(11, "old"), (11, "new"), (12, "new"), (12, "old")])
            self.assertEqual(
                [r["arm"] for r in rows], ["previous", "default", "default", "previous"]
            )
            self.assertEqual([r["passed"] for r in rows], [True, False, False, True])

    def test_setup_failure_preserves_the_untimed_trial(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "runs.jsonl"
            argv = [
                "paired",
                "--live",
                "--scenario",
                "startup",
                "--with-installed",
                "--binary",
                sys.executable,
                "--output",
                str(path),
            ]
            env = {
                "BAMBOO_OPENAI_BASE_URL": "https://example.invalid",
                "BAMBOO_OPENAI_MODEL": "test",
                "BAMBOO_OPENAI_API_KEY": "unused",
            }
            with (
                patch.object(sys, "argv", argv),
                patch.object(sys, "platform", "darwin"),
                patch.dict(os.environ, {**env, "HOME": "/parent"}, clear=True),
                patch.object(
                    StartupMeter,
                    "listen",
                    return_value=nullcontext("http://127.0.0.1:1/v1"),
                ),
                patch(
                    "paired_benchmark.prime_plugins",
                    side_effect=RuntimeError("sensitive detail"),
                ) as setup,
            ):
                self.assertEqual(main(), 1)
            child = setup.call_args.args[-1]
            self.assertEqual(child["BAMBOO_PLUGIN_CACHE_DIR"], "/parent/Library/Caches/bamboo/benchmarks")
            self.assertNotEqual(child["HOME"], "/parent")
            self.assertNotIn("BAMBOO_PLUGIN_STARTUP", child)
            self.assertNotIn("BAMBOO_PLUGIN_NPM_MIRROR", child)
            _, row = map(json.loads, path.read_text().splitlines())
            self.assertEqual(
                (row["arm"], row["seed"], row["phase"], row["error"]),
                ("installed", 11, "setup", "RuntimeError"),
            )
            self.assertFalse(row["timed"] or row["passed"])
            self.assertNotIn("sensitive detail", path.read_text())

    def test_malformed_task_shape_still_releases_the_reservation(self):
        with tempfile.TemporaryDirectory() as temp:
            meter = StartupMeter("https://example.invalid", "m", "unused", 2)
            meter.prepare_trial(None, None, Path(temp), {})
            for body in (
                {"tools": 1, "messages": []},
                {"tools": [{"function": {"name": "Read"}}], "messages": 1},
            ):
                index = meter.reserve(body)
                meter.finish(index)
                self.assertFalse(meter.pending)
                self.assertIsNone(meter.task_at)

    def test_only_untimed_setup_requests_installation(self):
        env = {"HOME": "/temporary", "BAMBOO_PLUGIN_CACHE_DIR": "/shared"}
        with (
            patch("paired_benchmark.subprocess.Popen") as start,
            patch("paired_benchmark.installed_plugins", return_value={"jiandu": "1", "nova": "2"}),
        ):
            start.return_value.returncode = 0
            prime_plugins("bamboo", "workspace", "data", env)
        self.assertEqual(start.call_args.kwargs["env"],
                         {**env, "BAMBOO_PLUGIN_STARTUP": "background"})
        self.assertEqual(env, {"HOME": "/temporary", "BAMBOO_PLUGIN_CACHE_DIR": "/shared"})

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
