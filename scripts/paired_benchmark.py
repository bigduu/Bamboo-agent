"""Run paired delegation or first-request experiments with trusted CLIs."""

import argparse
import json
import os
from datetime import datetime
from pathlib import Path

from team_benchmark import EFFORT, Meter, fingerprint, trial


def schedule(scenario, pairs, baseline=False):
    if scenario == "startup":
        for i in range(pairs):
            if baseline:
                # Rotate the starting arm, reversing alternate blocks. All six
                # orderings occur once per six inputs, without choosing a winner.
                arms = ("previous", "default", "background")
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
    cli.add_argument(
        "--baseline",
        type=Path,
        help="Also time the previous CLI with its defaults in startup runs",
    )
    cli.add_argument("--scenario", choices=("delegation", "startup"), required=True)
    cli.add_argument("--output", type=Path, required=True)
    cli.add_argument("--pairs", type=int, default=1, help="Pairs per task type")
    args = cli.parse_args()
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
    complete = True
    with args.output.open("x", encoding="utf8") as out:

        def record(**row):
            print(json.dumps(row, sort_keys=True), file=out, flush=True)

        record(
            scenario=args.scenario,
            pairs=args.pairs,
            binary_sha256=fingerprint(binary),
            baseline_sha256=fingerprint(baseline) if baseline else None,
            model=model,
            reasoning_effort=EFFORT,
            timeout=180,
            max_requests=22,
        )
        for kind, seed, arms in schedule(
            args.scenario, args.pairs, baseline is not None
        ):
            for arm in arms:
                start = datetime.now().astimezone().isoformat()
                row = trial(
                    baseline if arm == "previous" else binary,
                    kind,
                    seed,
                    model,
                    Meter(url, model, key, 22),
                    180,
                    mode="team" if arm == "team" else "solo",
                    background=arm == "background",
                )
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
