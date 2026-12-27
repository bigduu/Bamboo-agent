"""Run paired delegation or first-request experiments with trusted CLIs."""

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

from team_benchmark import EFFORT, Meter, fingerprint, plugin_metadata, trial
from team_tasks import paired_prompt


def installed_plugins(data):
    """Only count committed installations in the current disposable home."""
    registry = data / "plugins" / "installed.json"
    if not registry.exists():
        return {}
    rows = json.loads(registry.read_bytes())["plugins"]
    result = {}
    for item in rows:
        name = item["id"]
        if (
            name not in ("jiandu", "nova")
            or item.get("status", "installed") != "installed"
        ):
            continue
        directory = data / "plugins" / name
        if (
            name in result
            or Path(item["plugin_dir"]) != directory
            or not (directory / "plugin.json").is_file()
        ):
            raise ValueError("Unexpected installation in trial home")
        result[name] = item["version"]
    return result


def prime_plugins(exe, work, data, env):
    """Let the CLI install both signed plugins before the timed process."""
    proc = subprocess.Popen(
        [
            exe,
            "serve",
            "--bind",
            "127.0.0.1",
            "--port",
            "0",
            "--workers",
            "1",
            "--data-dir",
            data,
        ],
        cwd=work,
        # Preinstall only in the separate, untimed setup process.
        env={**env, "BAMBOO_PLUGIN_STARTUP": "background"},
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    try:
        end = time.monotonic() + 200
        while len(installed_plugins(data)) != 2:
            if proc.poll() is not None or time.monotonic() >= end:
                raise RuntimeError(
                    "Both official plugins must finish installing before timing"
                )
            time.sleep(0.2)
    finally:
        if proc.poll() is None:
            proc.send_signal(signal.SIGINT)
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
                raise
    if proc.returncode != 0 or len(installed_plugins(data)) != 2:
        raise RuntimeError("Plugin setup did not stop cleanly")


def is_task_request(message):
    """Distinguish the file task from title or memory requests without saving text."""
    if not isinstance(message, dict) or not isinstance(message.get("messages"), list):
        return False
    if not isinstance(message.get("tools"), list) or not any(
        tool.get("function", {}).get("name") == "Read"
        for tool in message["tools"]
        if isinstance(tool, dict) and isinstance(tool.get("function"), dict)
    ):
        return False
    prompt = paired_prompt("sum", "solo")
    for item in message["messages"]:
        if not isinstance(item, dict) or item.get("role") != "user":
            continue
        content = item.get("content")
        if isinstance(content, str) and prompt in content:
            return True
        if isinstance(content, list) and any(
            isinstance(part, dict)
            and isinstance(part.get("text"), str)
            and prompt in part["text"]
            for part in content
        ):
            return True
    return False


class StartupMeter(Meter):
    def __init__(self, *args, prime=False):
        super().__init__(*args)
        self.prime = prime
        self.ready = False
        self.setup_traffic = False
        self.observation_error = False
        self.task_at = self.task_plugins = self.setup_s = None

    def prepare_trial(self, exe, work, data, env):
        self.data = data
        if self.prime:
            started = time.monotonic()
            prime_plugins(exe, work, data, env)
            self.setup_s = round(time.monotonic() - started, 3)
        self.before = installed_plugins(data)
        with self.lock:
            if self.setup_traffic:
                raise RuntimeError("Unexpected model traffic during plugin setup")
            self.ready = True

    def observe_plugins(self):
        # A racing registry write must never abort forwarding or strand the
        # meter reservation. Fail the evidence check, not the user's request.
        try:
            return installed_plugins(self.data)
        except (OSError, ValueError, KeyError, TypeError):
            self.observation_error = True
            return None

    def reserve(self, message=None):
        with self.lock:
            if not self.ready:
                self.setup_traffic = True
                return None
            index = super().reserve(message)
            now = time.monotonic()
            if index is not None and self.task_at is None and is_task_request(message):
                self.task_at = now
                self.task_plugins = self.observe_plugins()
            return index

    def trial_metrics(self, start):
        return {
            "task_request_s": round(self.task_at - start, 3) if self.task_at else None,
            "setup_s": self.setup_s,
            "plugins_before": self.before,
            "plugins_at_task": self.task_plugins,
            "plugins_after": self.observe_plugins(),
            "plugin_observation_error": self.observation_error,
        }


def schedule(scenario, pairs, baseline=False, installed=False, defaults_only=False):
    if scenario == "startup":
        for i in range(pairs):
            if defaults_only:
                arms = ("previous", "default")
            elif baseline or installed:
                # Rotate the starting arm, reversing alternate blocks. All six
                # orderings occur once per six inputs, without choosing a winner.
                arms = (
                    "installed" if installed else "previous",
                    "default",
                    "background",
                )
                offset = i % 3
                arms = arms[offset:] + arms[:offset]
            else:
                arms = ("default", "background")
            yield "sum", 11 + i, arms[::-1] if i % 2 else arms
    else:
        for i in range(pairs):
            for index, kind in enumerate(("sum", "join")):
                arms = ("solo", "team")
                yield kind, 1 + i, arms[::-1] if (i + index) % 2 else arms


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--live", action="store_true", required=True)
    cli.add_argument("--binary", type=Path, required=True)
    comparison = cli.add_mutually_exclusive_group()
    comparison.add_argument(
        "--with-installed",
        action="store_true",
        help="On macOS, also time the default after a loopback server installs both plugins",
    )
    comparison.add_argument(
        "--baseline",
        type=Path,
        help="Also time the previous CLI with its defaults in startup runs",
    )
    cli.add_argument(
        "--defaults-only",
        action="store_true",
        help="Compare fresh defaults only with --baseline. Use an even pair count to balance order.",
    )
    cli.add_argument("--scenario", choices=("delegation", "startup"), required=True)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--pairs", type=int, default=1, help="Pairs per task type")
    args = cli.parse_args()
    if args.defaults_only and (not args.baseline or args.scenario != "startup"):
        cli.error("--defaults-only requires --baseline and --scenario startup")
    if args.with_installed and args.scenario != "startup":
        cli.error("--with-installed requires --scenario startup")
    # The isolated CLI environment has no display. Linux skips Nova in
    # that case, so waiting for both official installations cannot succeed.
    if args.with_installed and sys.platform != "darwin":
        cli.error("--with-installed requires macOS for both isolated plugin installs")
    binary = args.binary.resolve()
    baseline = args.baseline.resolve() if args.baseline else None
    if baseline and (
        args.scenario != "startup"
        or not baseline.is_file()
        or not os.access(baseline, os.X_OK)
    ):
        cli.error("--baseline requires an executable and --scenario startup")
    if (
        os.name != "posix"
        or args.pairs < 1
        or not binary.is_file()
        or not os.access(binary, os.X_OK)
    ):
        cli.error("Requires POSIX, an executable CLI and a positive pair count")
    url, model, key = (
        os.getenv("BAMBOO_OPENAI_" + k) for k in ("BASE_URL", "MODEL", "API_KEY")
    )
    if not url or not model or not key:
        cli.error(
            "Set BAMBOO_OPENAI_BASE_URL, BAMBOO_OPENAI_MODEL and BAMBOO_OPENAI_API_KEY"
        )
    observe_startup = args.with_installed or args.defaults_only
    complete = True
    with args.output.open("x", encoding="utf8") as out:

        def record(**row):
            print(json.dumps(row, sort_keys=True), file=out, flush=True)

        record(
            scenario=args.scenario,
            plugins=args.scenario == "startup",
            **plugin_metadata(args.scenario == "startup"),
            with_installed=args.with_installed,
            defaults_only=args.defaults_only,
            pairs=args.pairs,
            binary_sha256=fingerprint(binary),
            baseline_sha256=fingerprint(baseline) if baseline else None,
            model=model,
            reasoning_effort=EFFORT,
            timeout=180,
            max_requests=22,
        )
        for kind, seed, arms in schedule(
            args.scenario,
            args.pairs,
            baseline=baseline is not None,
            installed=args.with_installed,
            defaults_only=args.defaults_only,
        ):
            for arm in arms:
                start = datetime.now().astimezone().isoformat()
                meter = (
                    StartupMeter(url, model, key, 22, prime=arm == "installed")
                    if observe_startup
                    else Meter(url, model, key, 22)
                )
                try:
                    row = trial(
                        baseline if arm == "previous" else binary,
                        kind,
                        seed,
                        model,
                        meter,
                        180,
                        mode="team" if arm == "team" else "solo",
                        background=arm == "background",
                        plugins=args.scenario == "startup",
                    )
                except (
                    OSError,
                    RuntimeError,
                    ValueError,
                    KeyError,
                    TypeError,
                    subprocess.SubprocessError,
                ) as exc:
                    if not isinstance(meter, StartupMeter) or meter.ready:
                        raise
                    # No timed process was started. Avoid persisting paths or credentials.
                    record(
                        kind=kind,
                        seed=seed,
                        arm=arm,
                        start=start,
                        end=datetime.now().astimezone().isoformat(),
                        phase="setup",
                        timed=False,
                        error=type(exc).__name__,
                        passed=False,
                    )
                    return 1
                if observe_startup and (
                    row["task_request_s"] is None or row["plugin_observation_error"]
                ):
                    row["passed"] = False
                record(
                    kind=kind,
                    seed=seed,
                    arm=arm,
                    start=start,
                    end=datetime.now().astimezone().isoformat(),
                    **row,
                )
                complete &= row["passed"] and row["tokens"] is not None
                if not row["model_match"] or not row["effort_match"]:
                    return 2
    return int(not complete)


if __name__ == "__main__":
    raise SystemExit(main())
