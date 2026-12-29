"""Run a matched natural-language Team benchmark. Live runs spend provider tokens."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path
from types import SimpleNamespace

from team_benchmark import fingerprint
from team_recovery_benchmark import auto_schedule, run
from team_recovery_score import compare, success


def pairs(seeds, transfers=False):
    """Adjacent trials have the same task. Alternate the first binary by seed."""
    rounds = {seed: i for i, seed in enumerate(seeds)}
    for seed, case in auto_schedule(seeds, transfers):
        order = ("before", "after") if rounds[seed] % 2 == 0 else ("after", "before")
        for arm in order:
            yield arm, seed, case


def capture(args):
    if not os.environ.get("TEAM_API_KEY"):
        raise ValueError("Set TEAM_API_KEY for the chosen provider")
    if len(set(args.seeds)) != len(args.seeds) or args.timeout < 1 or args.limit < 1:
        raise ValueError("Use distinct seeds and positive limits")
    executables = {arm: getattr(args, arm).resolve(strict=True) for arm in ("before", "after")}
    schema = "team-transfer-v1" if args.transfers else "team-auto-review-v1"
    headers = {arm: dict(schema=schema, model=args.model, seeds=args.seeds,
                         jobs=args.jobs, limit=args.limit, timeout=args.timeout,
                         binary_sha256=fingerprint(path)) for arm, path in executables.items()}
    if args.transfers:
        args.latency = True
    if args.latency:
        for meta in headers.values():
            meta["latency"] = True
    params = {arm: SimpleNamespace(binary=exe, auto_review=True, **vars(args))
              for arm, exe in executables.items()}
    args.output.mkdir()
    paths = {arm: args.output / f"{arm}.jsonl" for arm in executables}

    def measure(pair):
        arm, seed, case = pair
        return arm, run(params[arm], seed, case)

    with ExitStack() as stack:
        files = {arm: stack.enter_context(path.open("x")) for arm, path in paths.items()}
        for arm, header in headers.items():
            print(json.dumps(header), file=files[arm], flush=True)
        pool = stack.enter_context(ThreadPoolExecutor(args.jobs))
        for arm, trial in pool.map(measure, pairs(args.seeds, args.transfers)):
            print(json.dumps(trial), file=files[arm], flush=True)
            row = trial["row"]
            print(arm, trial["seed"], trial["case"], trial["injected"], success(trial),
                  row["requests"], row["tokens"], row["seconds"],
                  row.get("recovery", {}).get("review_seen"), flush=True)
    report = compare([paths["before"]], [paths["after"]])
    (args.output / "summary.json").write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=Path, required=True)
    parser.add_argument("--after", type=Path, required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--seeds", type=int, nargs="+", default=[41, 42, 43, 44, 45, 46])
    parser.add_argument("--limit", type=int, default=22)
    parser.add_argument("--jobs", type=int, choices=(1, 2, 3), default=1)
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--output", type=Path, required=True, help="New directory")
    parser.add_argument("--latency", action="store_true", help="Capture first request, handoffs and wait-only rounds")
    parser.add_argument("--transfers", action="store_true", help="Time budget, drop and truncation faults separately")
    capture(parser.parse_args())
