#!/usr/bin/env python3
"""Paired live CLI restarts. Reuse only disposable synthetic history, never a user's home."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
import os
from pathlib import Path

from team_benchmark import TrialHistory, fingerprint
from team_recovery_benchmark import run

ARMS = ("before", "after")
CASES = ("clean_sum", "clean_join", "clean_reuse")


def series(start, position):
    return [(start + i, CASES[(position + i) % len(CASES)]) for i in range(len(CASES))]


def capture(args):
    if not os.environ.get("TEAM_API_KEY"):
        raise ValueError("Set TEAM_API_KEY for the trusted provider")
    tasks = [series(seed, i) for i, seed in enumerate(args.seeds)]
    if not tasks or len({s for group in tasks for s, _ in group}) != len(tasks) * len(CASES):
        raise ValueError("Use separate seed ranges for each sequence")
    args.output.mkdir()
    with ExitStack() as stack:
        sides, files = {}, {}
        for arm in ARMS:
            binary = getattr(args, arm).resolve(strict=True)
            sides[arm] = argparse.Namespace(binary=binary, url=args.url, model=args.model,
                                           latency=True, auto_review=True, timeout=180, limit=22)
            files[arm] = stack.enter_context((args.output / (arm + ".jsonl")).open("x"))
            header = dict(schema="team-history-v1", model=args.model, seeds=args.seeds,
                          cases=CASES, jobs=2, timeout=180, limit=22, binary_sha256=fingerprint(binary))
            print(json.dumps(header), file=files[arm], flush=True)
        pool = stack.enter_context(ThreadPoolExecutor(2))
        for position, group in enumerate(tasks):
            with ExitStack() as histories:
                homes = {a: histories.enter_context(TrialHistory()) for a in ARMS}
                for step, (seed, case) in enumerate(group):
                    order = ARMS if (position + step) % 2 == 0 else ARMS[::-1]
                    pending = {a: pool.submit(run, sides[a], seed, case, history=homes[a]) for a in order}
                    for arm, future in pending.items():
                        trial = future.result()
                        trial.update(sequence=position, step=step)
                        print(json.dumps(trial), file=files[arm], flush=True)
                        row = trial["row"]
                        print(arm, seed, case, row["previous_roots"], row["created_roots"],
                              row["answer_status"], row["requests"], row["tokens"], row["seconds"], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("before", "after", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--url", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--seeds", type=int, nargs="+", required=True)
    capture(parser.parse_args())
